use anyhow::{Context, Result};
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

use crate::protocol::VcsKind;

/// Hint from path-based classification of VCS-internal filesystem events.
/// Ordered by severity: higher variants require more expensive refresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum VcsChangeHint {
    /// Stash, conflict state files — only metadata changed.
    MetadataOnly,
    /// Git index changed — staged stats invalid but HEAD tree likely unchanged.
    IndexChanged,
    /// HEAD/branch ref changed or jj op_heads changed — commit tree may differ.
    HeadMayHaveChanged,
}

#[derive(Debug)]
pub enum WatchEvent {
    /// A client query missed the cache — start a full refresh immediately
    /// (no debounce) unless one is already in flight for the repo.
    QueryMiss {
        repo_path: PathBuf,
        vcs_kind: VcsKind,
    },
    Change {
        repo_path: PathBuf,
        vcs_kind: VcsKind,
        working_copy_changed: bool,
        /// Hint classifying what kind of VCS-internal change occurred, if any.
        /// `None` means no VCS-internal paths were in the event (pure working copy change).
        vcs_change_hint: Option<VcsChangeHint>,
        /// Absolute paths of changed files (non-ignored working copy files only).
        changed_paths: Vec<PathBuf>,
        /// The OS event queue overflowed and events were lost (e.g. FSEvents
        /// kFSEventStreamEventFlagMustScanSubDirs). Cached diff state can no
        /// longer be trusted — a full resync is required.
        rescan: bool,
    },
    Flush(tokio::sync::oneshot::Sender<()>),
}

/// Classify a VCS-internal path to determine what kind of refresh is needed.
/// Returns `None` for irrelevant paths that should be skipped entirely.
fn classify_git_internal_path(vcs_dir: &Path, path: &Path) -> Option<VcsChangeHint> {
    let rel = path.strip_prefix(vcs_dir).ok()?;
    let first = rel.components().next()?.as_os_str().to_str()?;
    match first {
        "HEAD" => Some(VcsChangeHint::HeadMayHaveChanged),
        "packed-refs" => Some(VcsChangeHint::HeadMayHaveChanged),
        "index" => Some(VcsChangeHint::IndexChanged),
        "index.lock" => None, // transient lock file
        "MERGE_HEAD" | "REBASE_HEAD" | "CHERRY_PICK_HEAD" => Some(VcsChangeHint::MetadataOnly),
        "COMMIT_EDITMSG" | "FETCH_HEAD" => None,
        "refs" => {
            let second = rel.components().nth(1).and_then(|c| c.as_os_str().to_str());
            match second {
                Some("heads") => Some(VcsChangeHint::HeadMayHaveChanged),
                Some("stash") => Some(VcsChangeHint::MetadataOnly),
                Some("remotes") | Some("tags") => None,
                _ => Some(VcsChangeHint::HeadMayHaveChanged), // conservative
            }
        }
        "logs" | "objects" | "info" | "hooks" | "modules" => None,
        _ => Some(VcsChangeHint::HeadMayHaveChanged), // conservative default
    }
}

/// Classify a jj-internal path. All op_heads changes are HeadMayHaveChanged;
/// we cannot distinguish operation types from filesystem paths alone.
fn classify_jj_internal_path(_vcs_dir: &Path, _path: &Path) -> Option<VcsChangeHint> {
    Some(VcsChangeHint::HeadMayHaveChanged)
}

/// Compute the merged hint from all VCS-internal paths in an event.
/// Returns `None` if all paths classified as skip (irrelevant).
fn merge_vcs_hints(vcs_dir: &Path, vcs_kind: VcsKind, paths: &[PathBuf]) -> Option<VcsChangeHint> {
    let classify = match vcs_kind {
        VcsKind::Jj => classify_jj_internal_path,
        VcsKind::Git => classify_git_internal_path,
    };
    paths
        .iter()
        .filter(|p| p.starts_with(vcs_dir))
        .filter_map(|p| classify(vcs_dir, p))
        .max() // PartialOrd: HeadMayHaveChanged > IndexChanged > MetadataOnly
}

/// Result of processing an event's paths through the ignore filter.
pub struct EventVerdict {
    /// All working-copy paths in the event are ignored — skip the event entirely.
    pub all_ignored: bool,
    /// Non-ignored working-copy paths for incremental diffs.
    pub changed_paths: Vec<PathBuf>,
    /// An ignore file was discovered, changed or removed while processing
    /// this event, so the set of ignored directories may differ.
    pub rules_changed: bool,
}

/// Lazily discovers and incorporates nested `.gitignore`/`.jjignore` files as
/// filesystem events arrive. Thread-safe: `Arc<Mutex<>>` is internal, all public
/// methods handle locking.
#[derive(Clone)]
pub struct IgnoreFilter {
    inner: Arc<Mutex<IgnoreFilterInner>>,
}

struct IgnoreFilterInner {
    matcher: Gitignore,
    /// Relative directories (from repo root) we have already probed for ignore files.
    checked_dirs: HashSet<PathBuf>,
    /// Absolute paths of all ignore files currently loaded into the matcher.
    loaded_files: HashSet<PathBuf>,
    canonical_root: PathBuf,
    vcs_kind: VcsKind,
    global_ignore: Option<PathBuf>,
}

impl IgnoreFilter {
    /// Create a new filter, loading root-level ignore files and the global gitignore.
    pub fn new(repo_path: &Path, vcs_kind: VcsKind) -> Self {
        let canonical_root = repo_path
            .canonicalize()
            .unwrap_or_else(|_| repo_path.to_path_buf());
        let global_ignore = global_gitignore_path().filter(|g| g.exists());

        let mut loaded_files = HashSet::new();

        // Always add root .gitignore (both jj and git respect it)
        let gitignore = canonical_root.join(".gitignore");
        if gitignore.exists() {
            loaded_files.insert(gitignore);
        }

        if vcs_kind == VcsKind::Jj {
            let jjignore = canonical_root.join(".jjignore");
            if jjignore.exists() {
                loaded_files.insert(jjignore);
            }
        }

        let mut checked_dirs = HashSet::new();
        checked_dirs.insert(PathBuf::new()); // root dir is checked

        let matcher = Self::build_matcher(&canonical_root, &loaded_files, global_ignore.as_deref());

        IgnoreFilter {
            inner: Arc::new(Mutex::new(IgnoreFilterInner {
                matcher,
                checked_dirs,
                loaded_files,
                canonical_root,
                vcs_kind,
                global_ignore,
            })),
        }
    }

    /// Process an event's paths: lazily discover ignore files, then filter.
    ///
    /// Ignore files are incorporated *before* filtering so the matcher is always
    /// up-to-date. Only working-copy paths (outside VCS dirs) are considered.
    /// `extra_vcs_dir` is used for colocated jj+git repos where `.git/` is also VCS-internal.
    pub fn process_event(
        &self,
        vcs_dir: &Path,
        extra_vcs_dir: Option<&Path>,
        paths: &[PathBuf],
    ) -> EventVerdict {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        // Phase 1: discover and incorporate any new ignore files before filtering.
        let rules_changed = inner.discover_ignore_files(paths, vcs_dir);

        // Phase 2: filter paths.
        let is_vcs_path =
            |p: &PathBuf| p.starts_with(vcs_dir) || extra_vcs_dir.is_some_and(|d| p.starts_with(d));
        let wc_paths: Vec<&PathBuf> = paths.iter().filter(|p| !is_vcs_path(p)).collect();

        if wc_paths.is_empty() {
            return EventVerdict {
                all_ignored: false,
                changed_paths: Vec::new(),
                rules_changed,
            };
        }

        let is_ignored = |inner: &IgnoreFilterInner, p: &Path| inner.is_ignored(p, p.is_dir());

        let all_ignored = wc_paths.iter().all(|p| is_ignored(&inner, p));

        let changed_paths = if all_ignored {
            Vec::new()
        } else {
            wc_paths
                .into_iter()
                .filter(|p| !is_ignored(&inner, p))
                .cloned()
                .collect()
        };

        EventVerdict {
            all_ignored,
            changed_paths,
            rules_changed,
        }
    }

    /// Whether working-copy directory `dir` is ignored, probing its ancestors
    /// for not-yet-loaded ignore files first (the same lazy discovery events
    /// get, so the watch set and the event filter agree on every rule).
    pub fn is_dir_ignored(&self, vcs_dir: &Path, dir: &Path) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.discover_ignore_files(&[dir.to_path_buf()], vcs_dir);
        inner.is_ignored(dir, true)
    }

    /// Drop the negative discovery cache and re-validate loaded ignore files.
    ///
    /// `discover_ignore_files` records every ancestor directory it probes in
    /// `checked_dirs` and never re-probes it — so a nested `.gitignore`/`.jjignore`
    /// created *after* its directory was first probed is only picked up if an
    /// event names that ignore file directly. When the OS event queue overflows
    /// (`need_rescan`), that creation event can be among the lost ones, leaving
    /// the matcher permanently blind to the new ignore file (e.g. a
    /// `.workspaces/.gitignore` of `*` guarding nested workspaces, whose files
    /// would then leak into the parent repo's incremental diff). Overflow means
    /// "trust nothing": clear `checked_dirs` so ancestors are re-probed, and drop
    /// any loaded ignore file that no longer exists on disk, then rebuild.
    pub fn reset_discovery(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.checked_dirs.clear();
        inner.checked_dirs.insert(PathBuf::new()); // root stays checked
        inner.loaded_files.retain(|f| f.exists());
        inner.matcher = Self::build_matcher(
            &inner.canonical_root,
            &inner.loaded_files,
            inner.global_ignore.as_deref(),
        );
    }

    /// Build a `Gitignore` matcher from all loaded files plus the global ignore.
    fn build_matcher(
        canonical_root: &Path,
        loaded_files: &HashSet<PathBuf>,
        global_ignore: Option<&Path>,
    ) -> Gitignore {
        let mut builder = GitignoreBuilder::new(canonical_root);

        if let Some(global) = global_ignore {
            builder.add(global);
        }

        // Sort by path depth (shallowest first) so deeper files override shallower
        // via addition order — the ignore crate gives later additions higher priority.
        let mut sorted: Vec<&PathBuf> = loaded_files.iter().collect();
        sorted.sort_by_key(|p| p.components().count());
        for file in sorted {
            builder.add(file);
        }

        builder
            .build()
            .unwrap_or_else(|_| GitignoreBuilder::new(canonical_root).build().unwrap())
    }
}

impl IgnoreFilterInner {
    /// Match an absolute path against the loaded rules.
    ///
    /// Maps to repo-relative before matching: the `ignore` crate panics on
    /// paths outside its root, and event paths may use a non-canonical
    /// prefix (macOS /var vs /private/var). Unmappable paths are treated
    /// as not ignored (conservative: they trigger a refresh).
    fn is_ignored(&self, p: &Path, is_dir: bool) -> bool {
        let Some(rel) = crate::jj::abs_to_repo_relative(&self.canonical_root, p) else {
            return false;
        };
        self.matcher
            .matched_path_or_any_parents(Path::new(&rel), is_dir)
            .is_ignore()
    }

    /// Check event paths for new ignore files and rebuild the matcher if needed.
    /// Returns whether the matcher was rebuilt (the ignore rules may have changed).
    fn discover_ignore_files(&mut self, paths: &[PathBuf], vcs_dir: &Path) -> bool {
        let mut needs_rebuild = false;

        for path in paths {
            // Skip VCS-internal paths
            if path.starts_with(vcs_dir) {
                continue;
            }

            // Check if this path IS an ignore file (create/modify/delete)
            if self.is_ignore_filename(path) {
                if path.exists() {
                    // Created or modified — add/re-add
                    self.loaded_files.insert(path.clone());
                    needs_rebuild = true;
                } else if self.loaded_files.remove(path) {
                    // Deleted — remove
                    needs_rebuild = true;
                }
            }

            // Walk ancestor directories from this path up to repo root,
            // probing unchecked directories for ignore files.
            if let Ok(rel) = path.strip_prefix(&self.canonical_root) {
                // Iterate over ancestor directories of the relative path
                let mut dir = rel;
                loop {
                    dir = match dir.parent() {
                        Some(d) => d,
                        None => break,
                    };
                    if dir.as_os_str().is_empty() {
                        break; // reached repo root, already checked at init
                    }
                    if !self.checked_dirs.insert(dir.to_path_buf()) {
                        // Already checked this dir (and therefore all its ancestors)
                        break;
                    }

                    let abs_dir = self.canonical_root.join(dir);
                    let gitignore = abs_dir.join(".gitignore");
                    if gitignore.exists() && self.loaded_files.insert(gitignore) {
                        needs_rebuild = true;
                    }
                    if self.vcs_kind == VcsKind::Jj {
                        let jjignore = abs_dir.join(".jjignore");
                        if jjignore.exists() && self.loaded_files.insert(jjignore) {
                            needs_rebuild = true;
                        }
                    }
                }
            }
        }

        if needs_rebuild {
            self.matcher = IgnoreFilter::build_matcher(
                &self.canonical_root,
                &self.loaded_files,
                self.global_ignore.as_deref(),
            );
        }
        needs_rebuild
    }

    fn is_ignore_filename(&self, path: &Path) -> bool {
        let Some(name) = path.file_name() else {
            return false;
        };
        name == ".gitignore" || (self.vcs_kind == VcsKind::Jj && name == ".jjignore")
    }
}

/// Find the global gitignore path from git config or the default location.
/// Cached process-wide: it costs a `git config` subprocess and is queried on
/// every filter construction (per full refresh in the jj diff engine).
fn global_gitignore_path() -> Option<PathBuf> {
    static CACHE: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();
    CACHE.get_or_init(global_gitignore_path_uncached).clone()
}

fn global_gitignore_path_uncached() -> Option<PathBuf> {
    // Try `core.excludesFile` via git config
    let output = std::process::Command::new("git")
        .args(["config", "--global", "core.excludesFile"])
        .output()
        .ok()?;
    if output.status.success() {
        let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !path.is_empty() {
            // Expand ~ if present
            if let Some(rest) = path.strip_prefix("~/")
                && let Some(home) = dirs::home_dir()
            {
                return Some(home.join(rest));
            }
            return Some(PathBuf::from(path));
        }
    }

    // Default: ~/.config/git/ignore
    dirs::home_dir().map(|h| h.join(".config/git/ignore"))
}

/// Whether the platform's recommended notify backend watches a tree natively
/// (FSEvents, ReadDirectoryChangesW). Elsewhere (inotify, kqueue) notify
/// emulates `RecursiveMode::Recursive` with one OS watch per directory —
/// `node_modules/`, `target/` and every other ignored tree included, which
/// exhausts the per-user inotify watch budget. There we manage per-directory
/// watches ourselves and skip directories nothing would act on.
const NATIVE_RECURSIVE: bool = cfg!(any(target_os = "macos", target_os = "windows"));

pub struct RepoWatcher {
    _backend: WatchBackend,
    /// Count of filesystem events skipped because all paths matched ignore rules.
    pub ignored_events: Arc<AtomicU64>,
}

/// Held only for its `Drop`: dropping either variant stops the watching.
#[expect(dead_code, reason = "fields are held for their Drop, never read")]
enum WatchBackend {
    Native(RecommendedWatcher),
    PerDir(DirWatchHandle),
}

impl RepoWatcher {
    /// Block until the directory-watch manager has applied all work queued
    /// before this call. Test hook: lets a test know a directory created
    /// mid-run is watched before it writes inside it.
    #[cfg(test)]
    fn settle(&self) {
        if let WatchBackend::PerDir(h) = &self._backend {
            let (ack_tx, ack_rx) = std::sync::mpsc::channel();
            if h.work.send(DirWork::Barrier(ack_tx)).is_ok() {
                let _ = ack_rx.recv();
            }
        }
    }
}

/// Owner-side handle to the directory-watch manager thread. The manager owns
/// the notify watcher, whose callback holds a work sender, so the channel can
/// never close by itself — dropping the handle sends an explicit shutdown.
struct DirWatchHandle {
    work: std::sync::mpsc::Sender<DirWork>,
}

impl Drop for DirWatchHandle {
    fn drop(&mut self) {
        let _ = self.work.send(DirWork::Shutdown);
    }
}

/// Work for the directory-watch manager thread.
enum DirWork {
    /// A path was created, removed or renamed: watch its subtree if it is now
    /// a wanted directory, forget its subtree otherwise.
    Sync(PathBuf),
    /// Ignore rules changed or events were lost: recompute the whole set.
    Rewalk,
    /// Reply once all earlier work is applied (see `RepoWatcher::settle`).
    #[cfg_attr(not(test), expect(dead_code, reason = "only tests settle"))]
    Barrier(std::sync::mpsc::Sender<()>),
    Shutdown,
}

/// Decides which directories of a repo deserve an OS watch: the one rule
/// both the initial walk and every later adjustment go through.
struct WatchScope {
    canonical_root: PathBuf,
    vcs_kind: VcsKind,
    vcs_dir: PathBuf,
    colocated_git_dir: Option<PathBuf>,
    filter: IgnoreFilter,
}

impl WatchScope {
    /// Whether events from inside `dir` could ever reach the daemon.
    fn wants(&self, dir: &Path) -> bool {
        if dir == self.canonical_root {
            return true;
        }
        // Colocated jj: `.git/` events are VCS-internal but never yield a hint
        // (`merge_vcs_hints` only classifies `.jj/`), so the callback drops them.
        if self
            .colocated_git_dir
            .as_ref()
            .is_some_and(|gd| dir.starts_with(gd))
        {
            return false;
        }
        if dir.starts_with(&self.vcs_dir) {
            return match self.vcs_kind {
                // Every `.jj/` path is HeadMayHaveChanged.
                VcsKind::Jj => true,
                // A skipped classification covers the whole subtree (it keys on
                // the first one or two components), e.g. `objects/`, `logs/`,
                // `refs/remotes/`. The `.git` dir itself classifies as skip
                // but holds `HEAD`/`index`, so it is always wanted.
                VcsKind::Git => {
                    dir == self.vcs_dir || classify_git_internal_path(&self.vcs_dir, dir).is_some()
                }
            };
        }
        !self.filter.is_dir_ignored(&self.vcs_dir, dir)
    }
}

/// Per-directory watch set, owned by the manager thread.
struct DirWatchSet {
    watcher: RecommendedWatcher,
    /// Directories with a live watch. Ordered so a subtree is a contiguous range.
    watched: std::collections::BTreeSet<PathBuf>,
    scope: WatchScope,
}

impl DirWatchSet {
    /// Watch every wanted directory under `start` (inclusive) not yet watched,
    /// recording every wanted directory seen in `seen`.
    fn watch_tree(&mut self, start: PathBuf, seen: &mut HashSet<PathBuf>) {
        let mut failures = 0usize;
        let mut first_error = None;
        let mut stack = vec![start];
        while let Some(dir) = stack.pop() {
            if !self.watched.contains(&dir) {
                match self.watcher.watch(&dir, RecursiveMode::NonRecursive) {
                    Ok(()) => {
                        self.watched.insert(dir.clone());
                    }
                    Err(e) => {
                        // Usually a directory removed mid-walk; its removal
                        // event re-syncs it. Or the inotify watch limit.
                        failures += 1;
                        first_error.get_or_insert(e);
                        continue;
                    }
                }
            }
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            // Symlinked directories are not followed: they may point outside
            // the repo or form cycles, and the VCS does not descend them either.
            for entry in entries.flatten() {
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    let child = entry.path();
                    if self.scope.wants(&child) {
                        stack.push(child);
                    }
                }
            }
            seen.insert(dir);
        }
        if let Some(e) = first_error {
            tracing::warn!(
                repo = %self.scope.canonical_root.display(),
                failures,
                error = %e,
                "failed to watch some directories"
            );
        }
    }

    /// Drop the watches on `path` and every directory below it.
    fn forget_tree(&mut self, path: &Path) {
        let doomed: Vec<PathBuf> = self
            .watched
            .range(path.to_path_buf()..)
            .take_while(|p| p.starts_with(path))
            .cloned()
            .collect();
        for p in doomed {
            self.watched.remove(&p);
            // notify already dropped watches on deleted directories itself.
            let _ = self.watcher.unwatch(&p);
        }
    }

    fn sync(&mut self, path: PathBuf) {
        let is_dir = std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir());
        if is_dir && path.starts_with(&self.scope.canonical_root) && self.scope.wants(&path) {
            self.watch_tree(path, &mut HashSet::new());
        } else {
            self.forget_tree(&path);
        }
    }

    /// Recompute the watch set from disk: add newly wanted directories, drop
    /// ones that are gone or newly ignored.
    fn rewalk(&mut self) {
        let mut seen = HashSet::new();
        self.watch_tree(self.scope.canonical_root.clone(), &mut seen);
        let stale: Vec<PathBuf> = self
            .watched
            .iter()
            .filter(|p| !seen.contains(*p))
            .cloned()
            .collect();
        for p in stale {
            self.watched.remove(&p);
            let _ = self.watcher.unwatch(&p);
        }
    }

    fn run(mut self, work: std::sync::mpsc::Receiver<DirWork>) {
        while let Ok(first) = work.recv() {
            // Coalesce a burst (e.g. `npm install` creating thousands of
            // directories); one rewalk subsumes every sync in it.
            let batch: Vec<DirWork> = std::iter::once(first).chain(work.try_iter()).collect();
            let mut rewalk = false;
            let mut syncs = Vec::new();
            let mut barriers = Vec::new();
            for item in batch {
                match item {
                    DirWork::Shutdown => return,
                    DirWork::Rewalk => rewalk = true,
                    DirWork::Sync(p) => syncs.push(p),
                    DirWork::Barrier(ack) => barriers.push(ack),
                }
            }
            if rewalk {
                self.rewalk();
            } else {
                for p in syncs {
                    self.sync(p);
                }
            }
            for ack in barriers {
                let _ = ack.send(());
            }
        }
    }
}

pub fn watch_repo(
    repo_path: &Path,
    vcs_kind: VcsKind,
    tx: mpsc::UnboundedSender<WatchEvent>,
) -> Result<RepoWatcher> {
    let repo_path_owned = repo_path.to_path_buf();
    let canonical_root = repo_path
        .canonicalize()
        .unwrap_or_else(|_| repo_path.to_path_buf());
    let vcs_dir = match vcs_kind {
        VcsKind::Jj => canonical_root.join(".jj"),
        VcsKind::Git => canonical_root.join(".git"),
    };
    // Colocated jj+git repos: .git/ paths are also VCS-internal, not working copy.
    let colocated_git_dir = if vcs_kind == VcsKind::Jj {
        let git_dir = canonical_root.join(".git");
        git_dir.exists().then_some(git_dir)
    } else {
        None
    };
    let filter = IgnoreFilter::new(repo_path, vcs_kind);
    let ignored_events = Arc::new(AtomicU64::new(0));
    let ignored_events_cb = ignored_events.clone();

    // Per-directory backends: the callback runs on notify's event loop, which
    // `watch()` blocks on, so watch-set changes go to a manager thread.
    let (work_tx, work_rx) = std::sync::mpsc::channel::<DirWork>();
    let dir_work = (!NATIVE_RECURSIVE).then(|| work_tx.clone());

    let scope = WatchScope {
        canonical_root: canonical_root.clone(),
        vcs_kind,
        vcs_dir: vcs_dir.clone(),
        colocated_git_dir: colocated_git_dir.clone(),
        filter: filter.clone(),
    };

    let mut watcher =
        notify::recommended_watcher(move |res: std::result::Result<Event, notify::Error>| {
            let Ok(event) = res else { return };

            // OS event queue overflow (FSEvents MustScanSubDirs, inotify queue
            // overflow): arbitrary events were lost, so incremental state is
            // untrustworthy. Signal a rescan BEFORE the kind filter — these
            // events have kind Other and would be dropped by it.
            if event.need_rescan() {
                // Lost events may include a nested ignore-file creation, which
                // would otherwise leave the matcher permanently blind to it.
                filter.reset_discovery();
                // ...or directory creations, leaving new subtrees unwatched.
                if let Some(work) = &dir_work {
                    let _ = work.send(DirWork::Rewalk);
                }
                let _ = tx.send(WatchEvent::Change {
                    repo_path: repo_path_owned.clone(),
                    vcs_kind,
                    working_copy_changed: true,
                    vcs_change_hint: None,
                    changed_paths: Vec::new(),
                    rescan: true,
                });
                return;
            }

            // Skip non-modification events
            if !event.kind.is_modify() && !event.kind.is_create() && !event.kind.is_remove() {
                return;
            }

            // A path is VCS-internal if it's under the primary VCS dir (.jj/ or .git/)
            // or under .git/ in a colocated jj+git repo.
            let is_vcs_internal = |p: &Path| {
                p.starts_with(&vcs_dir)
                    || colocated_git_dir
                        .as_ref()
                        .is_some_and(|gd| p.starts_with(gd))
            };

            // Classify paths as working copy vs VCS-internal.
            let working_copy_changed = event.paths.iter().any(|p| !is_vcs_internal(p));
            let vcs_change_hint = merge_vcs_hints(&vcs_dir, vcs_kind, &event.paths);

            // Lazily discover ignore files and filter paths in one step.
            // Ignore files are incorporated before filtering so the matcher
            // is always up-to-date when we check paths.
            let verdict =
                filter.process_event(&vcs_dir, colocated_git_dir.as_deref(), &event.paths);

            // Keep the watch set in step with the tree. Queued before the
            // change is reported, so whoever sees the change and then calls
            // `RepoWatcher::settle` knows the new directory is watched.
            if let Some(work) = &dir_work {
                if verdict.rules_changed {
                    let _ = work.send(DirWork::Rewalk);
                } else if may_change_directories(&event.kind) {
                    for p in &event.paths {
                        let _ = work.send(DirWork::Sync(p.clone()));
                    }
                }
            }

            // Drop events where all working-copy paths are ignored and there's
            // no relevant VCS-internal change.
            if working_copy_changed && vcs_change_hint.is_none() && verdict.all_ignored {
                ignored_events_cb.fetch_add(1, Ordering::Relaxed);
                return;
            }

            // Drop events that are purely VCS-internal noise (all paths classified as skip).
            if !working_copy_changed && vcs_change_hint.is_none() {
                return;
            }

            let _ = tx.send(WatchEvent::Change {
                repo_path: repo_path_owned.clone(),
                vcs_kind,
                working_copy_changed,
                vcs_change_hint,
                changed_paths: verdict.changed_paths,
                rescan: false,
            });
        })?;

    if NATIVE_RECURSIVE {
        // A single recursive watch on the repo root covers everything, including
        // `.jj/` and `.git/` internals. Do not add separate watches for VCS dirs:
        // overlapping watches deliver each event once per covering watch, which
        // doubles (or triples) refresh work for every VCS operation.
        watcher
            .watch(repo_path, RecursiveMode::Recursive)
            .context("failed to watch repo")?;
        return Ok(RepoWatcher {
            _backend: WatchBackend::Native(watcher),
            ignored_events,
        });
    }

    // One non-recursive watch per wanted directory. Each directory is watched
    // exactly once, so no event is delivered twice.
    watcher
        .watch(&canonical_root, RecursiveMode::NonRecursive)
        .context("failed to watch repo")?;
    let mut set = DirWatchSet {
        watcher,
        watched: std::collections::BTreeSet::from([canonical_root]),
        scope,
    };
    set.rewalk();
    std::thread::Builder::new()
        .name("vcs-dir-watch".into())
        .spawn(move || set.run(work_rx))
        .context("failed to spawn directory watch thread")?;

    Ok(RepoWatcher {
        _backend: WatchBackend::PerDir(DirWatchHandle { work: work_tx }),
        ignored_events,
    })
}

/// Event kinds that can create, remove or move a directory. File creates and
/// removes are excluded: they cannot change which directories exist.
fn may_change_directories(kind: &notify::EventKind) -> bool {
    use notify::EventKind;
    use notify::event::{CreateKind, ModifyKind, RemoveKind};
    match kind {
        EventKind::Create(CreateKind::File) | EventKind::Remove(RemoveKind::File) => false,
        EventKind::Create(_) | EventKind::Remove(_) => true,
        EventKind::Modify(ModifyKind::Name(_)) => true,
        EventKind::Modify(_) | EventKind::Access(_) | EventKind::Any | EventKind::Other => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::process::Command;
    use tokio::time::{Duration, timeout};

    use crate::test_util::create_jj_repo_async as create_jj_repo;

    #[test]
    fn cold_nested_gitignore_star_ignores_descendants() {
        use std::fs;
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();
        // Mimic travel-planner: .workspaces/.gitignore = "*" ignores everything
        // under .workspaces/ (nested jj workspaces live there).
        fs::create_dir_all(root.join(".jj")).unwrap();
        fs::create_dir_all(root.join(".workspaces/onb-flake/demos")).unwrap();
        fs::write(root.join(".workspaces/.gitignore"), "*\n").unwrap();
        let foo = root.join(".workspaces/onb-flake/demos/foo.txt");
        fs::write(&foo, "hi").unwrap();

        let filter = IgnoreFilter::new(&root, VcsKind::Jj);
        let vcs_dir = root.join(".jj");

        // A deep event under .workspaces/ is ignored: lazy discovery finds
        // .workspaces/.gitignore on the ancestor walk.
        let verdict = filter.process_event(&vcs_dir, None, std::slice::from_ref(&foo));
        assert!(
            verdict.all_ignored,
            "file under .workspaces/ (star-ignored) must be ignored"
        );
    }

    // Regression: a nested `.gitignore` whose creation event is lost to an OS
    // event-queue overflow must not permanently leak descendants into the
    // parent repo's diff. This is the travel-planner "+4 files/+931 lines on an
    // empty commit" bug — nested-workspace files under a `.workspaces/.gitignore`
    // of `*` slipped past the poisoned negative discovery cache. `reset_discovery`
    // (called on `need_rescan`) must re-probe and pick up the ignore file.
    #[test]
    fn overflow_reset_rediscovers_nested_gitignore() {
        use std::fs;
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();
        fs::create_dir_all(root.join(".jj")).unwrap();
        fs::create_dir_all(root.join(".workspaces/onb-flake/demos")).unwrap();
        // NOTE: .workspaces/.gitignore does NOT exist yet.
        let foo = root.join(".workspaces/onb-flake/demos/foo.txt");
        fs::write(&foo, "hi").unwrap();

        let filter = IgnoreFilter::new(&root, VcsKind::Jj);
        let vcs_dir = root.join(".jj");

        // Event 1: deep path arrives before the ignore file exists. This probes
        // and permanently marks .workspaces / onb-flake / demos as "checked".
        let v1 = filter.process_event(&vcs_dir, None, std::slice::from_ref(&foo));
        assert!(!v1.all_ignored, "before .gitignore exists, not ignored");

        // Workspace tooling writes .workspaces/.gitignore = "*", but its creation
        // event is dropped by an OS queue overflow — never named in an event.
        fs::write(root.join(".workspaces/.gitignore"), "*\n").unwrap();

        // Without a reset the negative cache stays poisoned: a fresh deep path is
        // still (wrongly) reported as not-ignored.
        let bar = root.join(".workspaces/onb-flake/demos/bar.txt");
        fs::write(&bar, "hi").unwrap();
        let poisoned = filter.process_event(&vcs_dir, None, std::slice::from_ref(&bar));
        assert!(
            !poisoned.all_ignored,
            "sanity: poisoned cache still leaks the file until reset"
        );

        // The overflow signals a rescan, which resets discovery.
        filter.reset_discovery();

        let healed = filter.process_event(&vcs_dir, None, std::slice::from_ref(&bar));
        assert!(
            healed.all_ignored,
            "after overflow reset, deep paths under .workspaces/ must be ignored"
        );
    }

    #[tokio::test]
    async fn test_watcher_detects_jj_op() {
        let dir = create_jj_repo().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watcher = watch_repo(dir.path(), VcsKind::Jj, tx).unwrap();

        // Make a jj operation
        Command::new(crate::test_util::jj_bin())
            .args(["describe", "-m", "test"])
            .current_dir(dir.path())
            .output()
            .await
            .unwrap();

        // Should receive at least one event
        let event = timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timeout waiting for watch event")
            .expect("channel closed");
        match event {
            WatchEvent::Change { repo_path, .. } => assert_eq!(repo_path, dir.path()),
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_watcher_detects_file_change() {
        let dir = create_jj_repo().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watcher = watch_repo(dir.path(), VcsKind::Jj, tx).unwrap();

        // Write a file to working copy
        tokio::fs::write(dir.path().join("hello.txt"), "hello")
            .await
            .unwrap();

        // Drain events looking for a working_copy_changed=true event
        let mut found = false;
        for _ in 0..20 {
            match timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(WatchEvent::Change {
                    working_copy_changed: true,
                    ..
                })) => {
                    found = true;
                    break;
                }
                Ok(Some(_)) => continue,
                _ => break,
            }
        }
        assert!(found, "expected working_copy_changed event");
    }

    #[tokio::test]
    async fn test_watcher_ignores_gitignored_files() {
        let dir = create_jj_repo().await;

        // Create .gitignore and build/ directory BEFORE starting the watcher
        // so these writes don't generate events
        std::fs::write(dir.path().join(".gitignore"), "build/\n").unwrap();
        std::fs::create_dir(dir.path().join("build")).unwrap();

        // Small delay to let any jj-internal events from init settle
        tokio::time::sleep(Duration::from_millis(500)).await;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watcher = watch_repo(dir.path(), VcsKind::Jj, tx).unwrap();

        // Drain any startup events
        tokio::time::sleep(Duration::from_millis(500)).await;
        while rx.try_recv().is_ok() {}

        // Write to an ignored path — should NOT produce a working_copy_changed event
        tokio::fs::write(dir.path().join("build/output.o"), "binary")
            .await
            .unwrap();

        // Give the watcher time to fire
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Drain: we should not see any working_copy_changed=true events
        let mut saw_wc_change = false;
        while let Ok(event) = rx.try_recv() {
            if let WatchEvent::Change {
                working_copy_changed: true,
                ..
            } = event
            {
                saw_wc_change = true;
            }
        }
        assert!(
            !saw_wc_change,
            "should not see working_copy_changed for gitignored file"
        );
    }

    #[tokio::test]
    async fn test_watcher_passes_tracked_files_with_ignore_active() {
        let dir = create_jj_repo().await;

        // Create .gitignore and build/ directory BEFORE starting the watcher
        std::fs::write(dir.path().join(".gitignore"), "build/\n").unwrap();
        std::fs::create_dir(dir.path().join("build")).unwrap();

        // Let jj-internal events from init settle
        tokio::time::sleep(Duration::from_millis(500)).await;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watcher = watch_repo(dir.path(), VcsKind::Jj, tx).unwrap();

        // Drain any startup events
        tokio::time::sleep(Duration::from_millis(500)).await;
        while rx.try_recv().is_ok() {}

        // 1) Write to an ignored path — should NOT produce a working_copy_changed event
        tokio::fs::write(dir.path().join("build/output.o"), "binary")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        let mut saw_ignored = false;
        while let Ok(event) = rx.try_recv() {
            if let WatchEvent::Change {
                working_copy_changed: true,
                ..
            } = event
            {
                saw_ignored = true;
            }
        }
        assert!(
            !saw_ignored,
            "should not see working_copy_changed for gitignored file"
        );

        // 2) Write to a tracked path — SHOULD produce a working_copy_changed event
        tokio::fs::write(dir.path().join("src.txt"), "code")
            .await
            .unwrap();

        let mut found = false;
        for _ in 0..20 {
            match timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(WatchEvent::Change {
                    working_copy_changed: true,
                    ..
                })) => {
                    found = true;
                    break;
                }
                Ok(Some(_)) => continue,
                _ => break,
            }
        }
        assert!(
            found,
            "expected working_copy_changed for tracked file while ignore is active"
        );
    }

    #[tokio::test]
    async fn test_watcher_discovers_nested_gitignore() {
        let dir = create_jj_repo().await;

        // Create sub/.gitignore that ignores *.log BEFORE starting the watcher
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/.gitignore"), "*.log\n").unwrap();

        tokio::time::sleep(Duration::from_millis(500)).await;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watcher = watch_repo(dir.path(), VcsKind::Jj, tx).unwrap();

        // Drain startup events
        tokio::time::sleep(Duration::from_millis(500)).await;
        while rx.try_recv().is_ok() {}

        // Write to an ignored path in sub/ — should NOT produce working_copy_changed
        tokio::fs::write(dir.path().join("sub/debug.log"), "log data")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        let mut saw_wc_change = false;
        while let Ok(event) = rx.try_recv() {
            if let WatchEvent::Change {
                working_copy_changed: true,
                ..
            } = event
            {
                saw_wc_change = true;
            }
        }
        assert!(
            !saw_wc_change,
            "should not see working_copy_changed for file matched by nested .gitignore"
        );

        // Write to a non-ignored path in sub/ — SHOULD produce working_copy_changed
        tokio::fs::write(dir.path().join("sub/code.rs"), "fn main() {}")
            .await
            .unwrap();

        let mut found = false;
        for _ in 0..20 {
            match timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(WatchEvent::Change {
                    working_copy_changed: true,
                    ..
                })) => {
                    found = true;
                    break;
                }
                Ok(Some(_)) => continue,
                _ => break,
            }
        }
        assert!(
            found,
            "expected working_copy_changed for non-ignored file in sub/"
        );
    }

    #[tokio::test]
    async fn test_watcher_lazy_discovers_new_gitignore() {
        let dir = create_jj_repo().await;

        tokio::time::sleep(Duration::from_millis(500)).await;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watcher = watch_repo(dir.path(), VcsKind::Jj, tx).unwrap();

        // Drain startup events
        tokio::time::sleep(Duration::from_millis(500)).await;
        while rx.try_recv().is_ok() {}

        // Create sub/ and sub/.gitignore — the watcher discovers it lazily
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/.gitignore"), "*.o\n").unwrap();

        // Let the watcher process the .gitignore creation events
        tokio::time::sleep(Duration::from_millis(500)).await;
        while rx.try_recv().is_ok() {}

        // Now write to a path that the new ignore file should ignore
        tokio::fs::write(dir.path().join("sub/output.o"), "binary")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        let mut saw_wc_change = false;
        while let Ok(event) = rx.try_recv() {
            if let WatchEvent::Change {
                working_copy_changed: true,
                ..
            } = event
            {
                saw_wc_change = true;
            }
        }
        assert!(
            !saw_wc_change,
            "should not see working_copy_changed for file matched by lazily-discovered .gitignore"
        );
    }

    #[tokio::test]
    async fn test_nested_gitignore_no_sibling_effect() {
        let dir = create_jj_repo().await;

        // Create sub_a/.gitignore that ignores *.tmp, but sub_b/ has no ignore file
        std::fs::create_dir(dir.path().join("sub_a")).unwrap();
        std::fs::write(dir.path().join("sub_a/.gitignore"), "*.tmp\n").unwrap();
        std::fs::create_dir(dir.path().join("sub_b")).unwrap();

        tokio::time::sleep(Duration::from_millis(500)).await;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watcher = watch_repo(dir.path(), VcsKind::Jj, tx).unwrap();

        // Drain startup events
        tokio::time::sleep(Duration::from_millis(500)).await;
        while rx.try_recv().is_ok() {}

        // Write *.tmp in sub_b/ — should NOT be ignored (sibling directory)
        tokio::fs::write(dir.path().join("sub_b/file.tmp"), "temp data")
            .await
            .unwrap();

        let mut found = false;
        for _ in 0..20 {
            match timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(WatchEvent::Change {
                    working_copy_changed: true,
                    ..
                })) => {
                    found = true;
                    break;
                }
                Ok(Some(_)) => continue,
                _ => break,
            }
        }
        assert!(found, "sub_a/.gitignore should not affect files in sub_b/");
    }

    // --- Path classification unit tests ---

    #[test]
    fn test_classify_git_head() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/HEAD")),
            Some(VcsChangeHint::HeadMayHaveChanged)
        );
    }

    #[test]
    fn test_classify_git_index() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/index")),
            Some(VcsChangeHint::IndexChanged)
        );
    }

    #[test]
    fn test_classify_git_index_lock_skipped() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/index.lock")),
            None
        );
    }

    #[test]
    fn test_classify_git_refs_heads() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/refs/heads/main")),
            Some(VcsChangeHint::HeadMayHaveChanged)
        );
    }

    #[test]
    fn test_classify_git_refs_stash() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/refs/stash")),
            Some(VcsChangeHint::MetadataOnly)
        );
    }

    #[test]
    fn test_classify_git_refs_remotes_skipped() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/refs/remotes/origin/main")),
            None
        );
    }

    #[test]
    fn test_classify_git_refs_tags_skipped() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/refs/tags/v1.0")),
            None
        );
    }

    #[test]
    fn test_classify_git_packed_refs() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/packed-refs")),
            Some(VcsChangeHint::HeadMayHaveChanged)
        );
    }

    #[test]
    fn test_classify_git_merge_head() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/MERGE_HEAD")),
            Some(VcsChangeHint::MetadataOnly)
        );
    }

    #[test]
    fn test_classify_git_commit_editmsg_skipped() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/COMMIT_EDITMSG")),
            None
        );
    }

    #[test]
    fn test_classify_git_objects_skipped() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/objects/ab/cd1234")),
            None
        );
    }

    #[test]
    fn test_classify_git_logs_skipped() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/logs/HEAD")),
            None
        );
    }

    #[test]
    fn test_classify_git_unknown_conservative() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(
            classify_git_internal_path(vcs_dir, Path::new("/repo/.git/some_unknown_file")),
            Some(VcsChangeHint::HeadMayHaveChanged)
        );
    }

    #[test]
    fn test_classify_jj_always_head_may_have_changed() {
        let vcs_dir = Path::new("/repo/.jj");
        assert_eq!(
            classify_jj_internal_path(vcs_dir, Path::new("/repo/.jj/repo/op_heads/heads/abc")),
            Some(VcsChangeHint::HeadMayHaveChanged)
        );
    }

    #[test]
    fn test_merge_hints_takes_max_severity() {
        let vcs_dir = Path::new("/repo/.git");
        let paths = vec![
            PathBuf::from("/repo/.git/refs/stash"), // MetadataOnly
            PathBuf::from("/repo/.git/index"),      // IndexChanged
        ];
        assert_eq!(
            merge_vcs_hints(vcs_dir, VcsKind::Git, &paths),
            Some(VcsChangeHint::IndexChanged)
        );
    }

    #[test]
    fn test_merge_hints_head_wins_over_all() {
        let vcs_dir = Path::new("/repo/.git");
        let paths = vec![
            PathBuf::from("/repo/.git/refs/stash"),      // MetadataOnly
            PathBuf::from("/repo/.git/index"),           // IndexChanged
            PathBuf::from("/repo/.git/refs/heads/main"), // HeadMayHaveChanged
        ];
        assert_eq!(
            merge_vcs_hints(vcs_dir, VcsKind::Git, &paths),
            Some(VcsChangeHint::HeadMayHaveChanged)
        );
    }

    #[test]
    fn test_merge_hints_all_skipped_returns_none() {
        let vcs_dir = Path::new("/repo/.git");
        let paths = vec![
            PathBuf::from("/repo/.git/objects/ab/cd1234"),
            PathBuf::from("/repo/.git/logs/HEAD"),
            PathBuf::from("/repo/.git/COMMIT_EDITMSG"),
        ];
        assert_eq!(merge_vcs_hints(vcs_dir, VcsKind::Git, &paths), None);
    }

    #[test]
    fn test_merge_hints_ignores_non_vcs_paths() {
        let vcs_dir = Path::new("/repo/.git");
        let paths = vec![
            PathBuf::from("/repo/src/main.rs"), // not under .git
            PathBuf::from("/repo/.git/refs/stash"),
        ];
        assert_eq!(
            merge_vcs_hints(vcs_dir, VcsKind::Git, &paths),
            Some(VcsChangeHint::MetadataOnly)
        );
    }

    #[test]
    fn test_merge_hints_empty_returns_none() {
        let vcs_dir = Path::new("/repo/.git");
        assert_eq!(merge_vcs_hints(vcs_dir, VcsKind::Git, &[]), None);
    }

    /// Build a per-directory watch set over `root` with a no-op event handler.
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    fn dir_watch_set(root: &Path, vcs_kind: VcsKind) -> DirWatchSet {
        let canonical_root = root.canonicalize().unwrap();
        let vcs_dir = canonical_root.join(match vcs_kind {
            VcsKind::Jj => ".jj",
            VcsKind::Git => ".git",
        });
        let colocated_git_dir = (vcs_kind == VcsKind::Jj)
            .then(|| canonical_root.join(".git"))
            .filter(|d| d.exists());
        let mut set = DirWatchSet {
            watcher: notify::recommended_watcher(|_: notify::Result<Event>| {}).unwrap(),
            watched: std::collections::BTreeSet::new(),
            scope: WatchScope {
                canonical_root: canonical_root.clone(),
                vcs_kind,
                vcs_dir,
                colocated_git_dir,
                filter: IgnoreFilter::new(&canonical_root, vcs_kind),
            },
        };
        set.rewalk();
        set
    }

    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    fn watched_rel(set: &DirWatchSet) -> HashSet<String> {
        let root = &set.scope.canonical_root;
        set.watched
            .iter()
            .map(|p| p.strip_prefix(root).unwrap().to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    fn dir_watches_skip_ignored_trees_and_git_noise() {
        use std::fs;
        let dir = crate::test_util::create_git_repo();
        let root = dir.path();
        fs::write(root.join(".gitignore"), "node_modules/\n").unwrap();
        fs::create_dir_all(root.join("node_modules/pkg/lib")).unwrap();
        fs::create_dir_all(root.join("src/a")).unwrap();
        fs::create_dir_all(root.join(".git/objects/ab")).unwrap();
        fs::create_dir_all(root.join(".git/refs/heads/feature")).unwrap();
        fs::create_dir_all(root.join(".git/refs/remotes/origin")).unwrap();
        // Nested ignore file, discovered during the walk itself.
        fs::create_dir_all(root.join(".workspaces/ws1/src")).unwrap();
        fs::write(root.join(".workspaces/.gitignore"), "*\n").unwrap();

        let watched = watched_rel(&dir_watch_set(root, VcsKind::Git));

        for want in [
            "",
            "src",
            "src/a",
            ".git",
            ".git/refs",
            ".git/refs/heads/feature",
            ".workspaces",
        ] {
            assert!(
                watched.contains(want),
                "{want:?} should be watched: {watched:?}"
            );
        }
        for skip in [
            "node_modules",
            "node_modules/pkg",
            ".git/objects",
            ".git/objects/ab",
            ".git/refs/remotes",
            ".workspaces/ws1",
        ] {
            assert!(
                !watched.contains(skip),
                "{skip:?} should not be watched: {watched:?}"
            );
        }
    }

    #[test]
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    fn dir_watches_skip_colocated_git_dir() {
        let dir = crate::test_util::create_jj_repo();
        let watched = watched_rel(&dir_watch_set(dir.path(), VcsKind::Jj));
        assert!(watched.contains(".jj/repo"), "{watched:?}");
        assert!(
            !watched.iter().any(|p| p.starts_with(".git")),
            "colocated .git events are always dropped, so it is not watched: {watched:?}"
        );
    }

    #[test]
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    fn dir_watches_follow_ignore_rule_changes() {
        use std::fs;
        let dir = crate::test_util::create_git_repo();
        let root = dir.path().canonicalize().unwrap();
        fs::create_dir_all(root.join("gen/out")).unwrap();
        let mut set = dir_watch_set(&root, VcsKind::Git);
        assert!(watched_rel(&set).contains("gen/out"));

        // Ignoring an already-watched tree drops its watches...
        let gitignore = root.join(".gitignore");
        fs::write(&gitignore, "gen/\n").unwrap();
        let v = set.scope.filter.process_event(
            &root.join(".git"),
            None,
            std::slice::from_ref(&gitignore),
        );
        assert!(v.rules_changed);
        set.rewalk();
        let watched = watched_rel(&set);
        assert!(
            !watched.contains("gen") && !watched.contains("gen/out"),
            "{watched:?}"
        );

        // ...and un-ignoring it brings them back.
        fs::write(&gitignore, "").unwrap();
        set.scope
            .filter
            .process_event(&root.join(".git"), None, std::slice::from_ref(&gitignore));
        set.rewalk();
        assert!(watched_rel(&set).contains("gen/out"));
    }

    #[test]
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    fn dir_watch_sync_adds_and_forgets_subtrees() {
        use std::fs;
        let dir = crate::test_util::create_git_repo();
        let root = dir.path().canonicalize().unwrap();
        let mut set = dir_watch_set(&root, VcsKind::Git);

        // `mkdir -p new/deep` races the watch on `new`: syncing `new` must
        // pick up `new/deep` too.
        fs::create_dir_all(root.join("new/deep")).unwrap();
        set.sync(root.join("new"));
        assert!(watched_rel(&set).contains("new/deep"));

        fs::rename(root.join("new"), root.join("moved")).unwrap();
        set.sync(root.join("new"));
        set.sync(root.join("moved"));
        let watched = watched_rel(&set);
        assert!(
            !watched.contains("new") && !watched.contains("new/deep"),
            "{watched:?}"
        );
        assert!(watched.contains("moved/deep"), "{watched:?}");
    }

    /// End to end: events inside an ignored tree never reach the callback,
    /// and a directory created after startup gets watched.
    #[tokio::test]
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    async fn test_watcher_does_not_watch_ignored_dirs() {
        let dir = create_jj_repo().await;
        let root = dir.path().canonicalize().unwrap();
        std::fs::write(root.join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::create_dir_all(root.join("node_modules/pkg")).unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let watcher = watch_repo(&root, VcsKind::Jj, tx).unwrap();

        // Wait until an event for `marker` arrives. inotify delivers one
        // instance's events in order, so anything written before it has
        // been seen (or was never watched).
        async fn wait_for(rx: &mut mpsc::UnboundedReceiver<WatchEvent>, marker: &Path) {
            let found = timeout(Duration::from_secs(10), async {
                while let Some(ev) = rx.recv().await {
                    if let WatchEvent::Change { changed_paths, .. } = ev
                        && changed_paths.iter().any(|p| p == marker)
                    {
                        return;
                    }
                }
            })
            .await;
            assert!(found.is_ok(), "no event for {}", marker.display());
        }

        std::fs::write(root.join("node_modules/pkg/index.js"), "x").unwrap();
        let marker = root.join("marker1.txt");
        std::fs::write(&marker, "x").unwrap();
        wait_for(&mut rx, &marker).await;
        assert_eq!(
            watcher.ignored_events.load(Ordering::Relaxed),
            0,
            "node_modules/pkg must not be watched at all"
        );

        std::fs::create_dir(root.join("fresh")).unwrap();
        wait_for(&mut rx, &root.join("fresh")).await;
        watcher.settle();
        let inner = root.join("fresh/code.rs");
        std::fs::write(&inner, "fn main() {}").unwrap();
        wait_for(&mut rx, &inner).await;
    }
}
