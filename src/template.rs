use serde::{Deserialize, Serialize};
use tera::Tera;

/// Shared detail template — included by ascii, nerdfont, and unicode templates.
/// Expects `{% set %}` variables for icons/symbols to be defined before inclusion.
pub const DETAIL_FORMAT: &str = include_str!("templates/detail.tera");

/// Built-in "ascii" template — works in any terminal.
///
/// jj: `JJ xlvlt main [3 +10-5]`
/// git: `+- main [3 +10-5]`  (detached: `+- abc1234`)
pub const ASCII_FORMAT: &str = include_str!("templates/ascii.tera");

/// Built-in "nerdfont" template — requires a Nerd Font.
///
/// jj: `󱗆 xlvlt main [3 +10 -5]`
/// git: `󰊢 main abc1234 [3 +10 -5]`
pub const NERDFONT_FORMAT: &str = include_str!("templates/nerdfont.tera");

/// Built-in "unicode" template — uses Unicode symbols (no Nerd Fonts needed).
///
/// jj: `⋈ xlvlt ≡ main [3 +10 -5]`
/// git: `± main abc1234 [3 +10 -5]`
pub const UNICODE_FORMAT: &str = include_str!("templates/unicode.tera");

/// Built-in "simple" template — branch/bookmark with compact diff indicators.
///
/// jj: `main [~+-?]` or `xlvlt [~+-?]`  git: `main [~+-?]`
pub const SIMPLE_FORMAT: &str = include_str!("templates/simple.tera");

/// Built-in "minimal" template — just branch/bookmark, color-coded by dirty state.
///
/// Clean: green branch name. Dirty: yellow branch name.
/// jj: `main` or `xlvlt`  git: `main`
pub const MINIMAL_FORMAT: &str = include_str!("templates/minimal.tera");

/// Built-in "gitstatus" template — clones the gitstatus / Powerlevel10k lean prompt style.
///
/// Colors: green=clean, yellow=modified, blue=untracked, red=conflicted.
/// git: `main ~1 +2 !3 ?4`  jj: `xlvlt main !3 +2`
pub const GITSTATUS_FORMAT: &str = include_str!("templates/gitstatus.tera");

/// Built-in "starship" template — clones Starship's default git style.
///
/// git: `on  main [+1 !2 ?3]`  jj: `on  xlvlt main [!2 +1]`
pub const STARSHIP_FORMAT: &str = include_str!("templates/starship.tera");

/// Built-in "ohmyzsh" template — clones the oh-my-zsh git-prompt plugin style.
///
/// git: `(main|●1 ✚2 …)` or `(main|✔)` when clean
/// jj: `(xlvlt main|✚2 +1)` or `(xlvlt main|✔)` when clean
pub const OHMYZSH_FORMAT: &str = include_str!("templates/ohmyzsh.tera");

/// Built-in "pure" template — clones sindresorhus/pure's minimal style.
///
/// git: `main*`  jj: `main*`  (no counts, just dirty indicator)
pub const PURE_FORMAT: &str = include_str!("templates/pure.tera");

/// Built-in "not ready" template for when the daemon hasn't cached status yet.
/// Only color variables are available — no repo status values.
pub const NOT_READY_ASCII: &str = include_str!("templates/not_ready.tera");
pub const NOT_READY_NERDFONT: &str = include_str!("templates/not_ready.tera");

/// Tracking status of a bookmark relative to its remote counterpart.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrackingStatus {
    /// No tracked remote bookmark, or not applicable (git).
    #[default]
    Untracked,
    /// Local and remote point to the same commit.
    Tracked,
    /// Local is ahead of remote (local has commits remote doesn't).
    Ahead,
    /// Local is behind remote (remote has commits local doesn't).
    Behind,
    /// Local and remote have diverged (neither is ancestor of the other).
    Sideways,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Bookmark {
    pub name: String,
    pub distance: u32,
    /// Pre-formatted display string: "main" or "main+2"
    pub display: String,
    /// Tracking status relative to the remote bookmark (jj only).
    pub tracking: TrackingStatus,
}

/// VCS status for a single repository, used as the template rendering context.
///
/// **Metadata fields** (branch, description, bookmarks, conflict, etc.) are updated
/// by `jj::update_base_status_metadata` during metadata-only refreshes. If you add
/// a new metadata field here, you must also update that function to propagate it.
/// Diff stats fields (lines_added_*, file_mad_count_*, etc.) are managed by the
/// incremental overlay and should NOT be copied there.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepoStatus {
    // VCS type flags
    pub is_jj: bool,
    pub is_git: bool,

    // Shared
    pub commit_id: String,
    pub description: String,
    pub empty: bool,
    pub conflict: bool,

    // Unstaged changes (working tree vs index for git, full @ diff for jj)
    pub file_mad_count_working_tree: u32,
    pub lines_added_working_tree: u32,
    pub lines_removed_working_tree: u32,
    pub files_modified_working_tree: u32,
    pub files_added_working_tree: u32,
    pub files_deleted_working_tree: u32,

    // Staged changes (index vs HEAD for git, always 0 for jj)
    pub file_mad_count_staged: u32,
    pub lines_added_staged: u32,
    pub lines_removed_staged: u32,
    pub files_modified_staged: u32,
    pub files_added_staged: u32,
    pub files_deleted_staged: u32,

    // Total changes (working tree vs HEAD for git, same as unstaged for jj)
    pub file_mad_count: u32,
    pub lines_added_total: u32,
    pub lines_removed_total: u32,
    pub files_modified_total: u32,
    pub files_added_total: u32,
    pub files_deleted_total: u32,

    // Git-only: files not in index or HEAD
    pub untracked: u32,

    // jj-specific
    pub change_id: String,
    /// Number of reverse-hex chars that form the shortest unique prefix
    /// (for colorized display). Defaults to the full length of `change_id`.
    pub change_id_prefix_len: usize,
    /// Number of hex chars that form the shortest unique prefix for commit_id.
    pub commit_id_prefix_len: usize,
    pub bookmarks: Vec<Bookmark>,
    pub divergent: bool,
    pub hidden: bool,
    pub immutable: bool,

    // git-specific
    pub branch: String,
    pub rebasing: bool,
    pub ahead: u32,
    pub behind: u32,
    pub stashes: u32,

    // Workspace/worktree
    pub workspace_name: String,
    pub is_default_workspace: bool,

    // Staleness (set when refresh fails with cached data)
    pub is_stale: bool,
    pub refresh_error: String,
}

impl Default for RepoStatus {
    fn default() -> Self {
        Self {
            is_jj: false,
            is_git: false,
            commit_id: String::new(),
            description: String::new(),
            empty: false,
            conflict: false,
            file_mad_count_working_tree: 0,
            lines_added_working_tree: 0,
            lines_removed_working_tree: 0,
            files_modified_working_tree: 0,
            files_added_working_tree: 0,
            files_deleted_working_tree: 0,
            file_mad_count_staged: 0,
            lines_added_staged: 0,
            lines_removed_staged: 0,
            files_modified_staged: 0,
            files_added_staged: 0,
            files_deleted_staged: 0,
            file_mad_count: 0,
            lines_added_total: 0,
            lines_removed_total: 0,
            files_modified_total: 0,
            files_added_total: 0,
            files_deleted_total: 0,
            untracked: 0,
            change_id: String::new(),
            change_id_prefix_len: usize::MAX,
            commit_id_prefix_len: usize::MAX,
            bookmarks: Vec::new(),
            divergent: false,
            hidden: false,
            immutable: false,
            branch: String::new(),
            rebasing: false,
            ahead: 0,
            behind: 0,
            stashes: 0,
            workspace_name: String::new(),
            is_default_workspace: true,
            is_stale: false,
            refresh_error: String::new(),
        }
    }
}

/// Build a color filter function that wraps its input in ANSI codes.
/// When `color` is false, the filter is a no-op (returns input unchanged).
///
/// Tera hands filters undefined values rather than failing the lookup, so the
/// filter rejects them itself: `{{ typo | red }}` must error like `{{ typo }}`
/// does, not render as an empty string.
fn make_color_filter(
    code: &'static str,
    color: bool,
) -> impl Fn(&tera::Value, tera::Kwargs, &tera::State) -> tera::TeraResult<tera::Value>
+ Send
+ Sync
+ 'static {
    move |value, _kwargs, _state| {
        if value.is_undefined() {
            return Err(tera::Error::message(
                "Tried to color a variable that is undefined",
            ));
        }
        let s = value.to_string();
        if color {
            Ok(tera::Value::from(format!("{code}{s}\x1b[0m")))
        } else {
            Ok(tera::Value::from(s))
        }
    }
}

/// Simple glob matching: `*` matches any sequence of characters.
/// Supports patterns like `bwm/*`, `*/main`, `*feature*`.
fn glob_match(pattern: &str, name: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        // No wildcards — exact match
        return pattern == name;
    }
    let mut pos = 0;
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if i == 0 {
            // First segment must match the start
            if !name.starts_with(part) {
                return false;
            }
            pos = part.len();
        } else if i == parts.len() - 1 {
            // Last segment must match the end
            if !name[pos..].ends_with(part) {
                return false;
            }
            pos = name.len();
        } else {
            // Middle segments can appear anywhere after pos
            match name[pos..].find(part) {
                Some(idx) => pos += idx + part.len(),
                None => return false,
            }
        }
    }
    true
}

/// Tera filter that limits a bookmark array, with optional glob-based prioritization.
///
/// Usage: `{{ bookmarks | limit_bookmarks(count=3, prioritize="bwm/*") }}`
///
/// If the array has more than `count` items, it is truncated and a synthetic
/// bookmark with `display: "(+N more)"` is appended.
fn make_limit_bookmarks_filter()
-> impl Fn(&tera::Value, tera::Kwargs, &tera::State) -> tera::TeraResult<tera::Value>
+ Send
+ Sync
+ 'static {
    move |value, kwargs, _state| {
        let arr = value
            .as_array()
            .ok_or_else(|| tera::Error::message("limit_bookmarks: expected an array"))?;

        let count = kwargs
            .get::<&tera::Value>("count")?
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .ok_or_else(|| tera::Error::message("limit_bookmarks: `count` argument is required"))?
            as usize;

        let prioritize = kwargs
            .get::<&tera::Value>("prioritize")?
            .and_then(|v| v.as_str())
            .unwrap_or("");

        // Partition into prioritized and rest, preserving relative order
        let mut prioritized = Vec::new();
        let mut rest = Vec::new();
        for item in arr {
            let name = item
                .get_from_path("name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if !prioritize.is_empty() && glob_match(prioritize, name) {
                prioritized.push(item.clone());
            } else {
                rest.push(item.clone());
            }
        }

        let mut sorted: Vec<tera::Value> = prioritized;
        sorted.extend(rest);

        if sorted.len() <= count {
            return Ok(tera::Value::from(sorted));
        }

        let overflow = sorted.len() - count;
        sorted.truncate(count);

        // Append synthetic "(+N more)" bookmark
        sorted.push(tera::Value::try_from_serializable(&Bookmark {
            name: String::new(),
            distance: 0,
            display: format!("(+{overflow} more)"),
            tracking: TrackingStatus::Untracked,
        })?);

        Ok(tera::Value::from(sorted))
    }
}

/// Format a tera error with its full cause chain for actionable diagnostics.
///
/// Tera's syntax and rendering errors are rustc-style reports that start with
/// `error: `; that prefix is dropped since callers prepend `template error: `.
fn format_tera_error(err: &tera::Error) -> String {
    let report = err.to_string();
    let mut msg = match report.strip_prefix("error: ") {
        Some(rest) => rest.to_string(),
        None => report,
    };
    let mut source = std::error::Error::source(err);
    while let Some(cause) = source {
        msg.push_str(&format!("\n  caused by: {cause}"));
        source = std::error::Error::source(cause);
    }
    msg
}

/// Create a Tera instance with color filters registered.
fn build_tera(template: &str, color: bool) -> Result<Tera, tera::Error> {
    let mut tera = Tera::default();

    // Register a filter for each color name (lowercase).
    // Usage: {{ branch | green }}, {{ "CONFLICT" | bright_red }}
    let colors: &[(&str, &str)] = &[
        ("bold", "\x1b[1m"),
        ("dim", "\x1b[2m"),
        ("italic", "\x1b[3m"),
        ("underline", "\x1b[4m"),
        ("black", "\x1b[30m"),
        ("red", "\x1b[31m"),
        ("green", "\x1b[32m"),
        ("yellow", "\x1b[33m"),
        ("blue", "\x1b[34m"),
        ("magenta", "\x1b[35m"),
        ("cyan", "\x1b[36m"),
        ("white", "\x1b[37m"),
        ("bright_black", "\x1b[90m"),
        ("bright_red", "\x1b[91m"),
        ("bright_green", "\x1b[92m"),
        ("bright_yellow", "\x1b[93m"),
        ("bright_blue", "\x1b[94m"),
        ("bright_magenta", "\x1b[95m"),
        ("bright_cyan", "\x1b[96m"),
        ("bright_white", "\x1b[97m"),
    ];
    for &(name, code) in colors {
        tera.register_filter(name, make_color_filter(code, color));
    }

    tera.register_filter("limit_bookmarks", make_limit_bookmarks_filter());

    // Tera rejects templates that reference unregistered filters, so templates
    // are added only after every filter is registered.
    // Only parse the shared detail template when it's actually referenced —
    // parsing it dominates compile cost for templates that don't include it.
    if template.contains("detail.tera") {
        tera.add_raw_template("detail.tera", DETAIL_FORMAT)?;
    }
    tera.add_raw_template("tpl", template)?;

    Ok(tera)
}

/// Destination for the template variables produced by [`insert_template_vars`].
trait TemplateVarSink {
    fn put<T: Serialize + ?Sized>(&mut self, name: &'static str, value: &T);
}

impl TemplateVarSink for tera::Context {
    fn put<T: Serialize + ?Sized>(&mut self, name: &'static str, value: &T) {
        self.insert(name, value);
    }
}

impl TemplateVarSink for serde_json::Map<String, serde_json::Value> {
    fn put<T: Serialize + ?Sized>(&mut self, name: &'static str, value: &T) {
        self.insert(name.to_string(), serde_json::json!(value));
    }
}

/// Build the Tera template context for a `RepoStatus`.
fn build_template_context(status: &RepoStatus) -> tera::Context {
    let mut ctx = tera::Context::new();
    insert_template_vars(status, &mut ctx);
    ctx
}

/// Insert the template variables for a `RepoStatus` into `ctx`.
///
/// This is the exact set of variables available to templates.
fn insert_template_vars(status: &RepoStatus, ctx: &mut impl TemplateVarSink) {
    // VCS type
    ctx.put("is_jj", &status.is_jj);
    ctx.put("is_git", &status.is_git);

    // Shared
    ctx.put("commit_id", &status.commit_id);
    ctx.put("description", &status.description);
    ctx.put("empty", &status.empty);
    ctx.put("conflict", &status.conflict);

    // Unstaged changes (working tree vs index for git, full @ diff for jj)
    ctx.put(
        "file_mad_count_working_tree",
        &status.file_mad_count_working_tree,
    );
    ctx.put("lines_added_working_tree", &status.lines_added_working_tree);
    ctx.put(
        "lines_removed_working_tree",
        &status.lines_removed_working_tree,
    );
    ctx.put(
        "files_modified_working_tree",
        &status.files_modified_working_tree,
    );
    ctx.put("files_added_working_tree", &status.files_added_working_tree);
    ctx.put(
        "files_deleted_working_tree",
        &status.files_deleted_working_tree,
    );

    // Staged changes (index vs HEAD for git, always 0 for jj)
    ctx.put("file_mad_count_staged", &status.file_mad_count_staged);
    ctx.put("lines_added_staged", &status.lines_added_staged);
    ctx.put("lines_removed_staged", &status.lines_removed_staged);
    ctx.put("files_modified_staged", &status.files_modified_staged);
    ctx.put("files_added_staged", &status.files_added_staged);
    ctx.put("files_deleted_staged", &status.files_deleted_staged);

    // Total changes (working tree vs HEAD for git, same as unstaged for jj)
    ctx.put("file_mad_count", &status.file_mad_count);
    ctx.put("lines_added_total", &status.lines_added_total);
    ctx.put("lines_removed_total", &status.lines_removed_total);
    ctx.put("files_modified_total", &status.files_modified_total);
    ctx.put("files_added_total", &status.files_added_total);
    ctx.put("files_deleted_total", &status.files_deleted_total);

    // Git-only: untracked files
    ctx.put("untracked", &status.untracked);

    // jj-specific
    ctx.put("change_id", &status.change_id);
    let change_pfx = status.change_id_prefix_len.min(status.change_id.len());
    ctx.put("change_id_prefix", &status.change_id[..change_pfx]);
    ctx.put("change_id_rest", &status.change_id[change_pfx..]);
    let commit_pfx = status.commit_id_prefix_len.min(status.commit_id.len());
    ctx.put("commit_id_prefix", &status.commit_id[..commit_pfx]);
    ctx.put("commit_id_rest", &status.commit_id[commit_pfx..]);
    ctx.put("bookmarks", &status.bookmarks);
    ctx.put("has_bookmarks", &!status.bookmarks.is_empty());
    ctx.put("divergent", &status.divergent);
    ctx.put("hidden", &status.hidden);
    ctx.put("immutable", &status.immutable);

    // git-specific
    ctx.put("branch", &status.branch);
    ctx.put("has_branch", &!status.branch.is_empty());
    ctx.put("rebasing", &status.rebasing);
    ctx.put("ahead", &status.ahead);
    ctx.put("behind", &status.behind);
    ctx.put("stashes", &status.stashes);

    // Workspace/worktree
    ctx.put("workspace_name", &status.workspace_name);
    ctx.put("is_default_workspace", &status.is_default_workspace);

    // Staleness
    ctx.put("is_stale", &status.is_stale);
    ctx.put("refresh_error", &status.refresh_error);
}

/// A pre-compiled template ready for repeated rendering.
///
/// Building a `Tera` instance (parsing templates, registering filters) costs
/// roughly 45x as much as a single render, so long-lived callers (the daemon)
/// should compile once and render many times via this type. One-shot callers
/// can keep using [`format_status`] / [`format_status_with_vars`], which
/// compile-and-render in a single call.
#[derive(Debug)]
pub struct CompiledTemplate {
    tera: Tera,
}

impl CompiledTemplate {
    /// Compile `template` with the color filters registered.
    ///
    /// On failure, returns the same `"template error: ..."` message that
    /// [`format_status`] would have produced as its output string.
    pub fn new(template: &str, color: bool) -> Result<Self, String> {
        match build_tera(template, color) {
            Ok(tera) => Ok(Self { tera }),
            Err(e) => Err(format!("template error: {}", format_tera_error(&e))),
        }
    }

    /// Render a repo status with user-defined variables injected.
    ///
    /// On render failure, returns the error message as the output string
    /// (same behavior as [`format_status_with_vars`]).
    pub fn render(
        &self,
        status: &RepoStatus,
        vars: &std::collections::HashMap<String, String>,
    ) -> String {
        let mut ctx = build_template_context(status);
        for (key, value) in vars {
            ctx.insert(key.clone(), value);
        }
        self.render_context(&ctx)
    }

    /// Render with an empty context — only color filters are available, no
    /// repo status values. Matches the semantics of [`format_not_ready`].
    pub fn render_not_ready(&self) -> String {
        self.render_context(&tera::Context::new())
    }

    fn render_context(&self, ctx: &tera::Context) -> String {
        match self.tera.render("tpl", ctx) {
            Ok(rendered) => rendered.trim().to_string(),
            Err(e) => format!("template error: {}", format_tera_error(&e)),
        }
    }
}

pub fn format_status(status: &RepoStatus, template: &str, color: bool) -> String {
    format_status_with_vars(status, template, color, &std::collections::HashMap::new())
}

pub fn format_status_with_vars(
    status: &RepoStatus,
    template: &str,
    color: bool,
    vars: &std::collections::HashMap<String, String>,
) -> String {
    match CompiledTemplate::new(template, color) {
        Ok(compiled) => compiled.render(status, vars),
        Err(e) => e,
    }
}

/// Return the template variables for a `RepoStatus` as a JSON object.
///
/// This includes derived variables (`change_id_prefix`, `has_bookmarks`, etc.)
/// that are available in templates but not directly on the struct.
pub fn template_variables(status: &RepoStatus) -> serde_json::Value {
    let mut vars = serde_json::Map::new();
    insert_template_vars(status, &mut vars);
    serde_json::Value::Object(vars)
}

/// Result of annotating a template with variable values.
pub struct DebugTemplateOutput {
    /// The template source with variable values annotated inline.
    pub annotated: String,
    /// Variables available in the template context but not referenced in the template,
    /// sorted by name. Each entry is `(name, formatted_value)`.
    pub unused: Vec<(String, String)>,
}

/// Annotate a template with current variable values for debugging.
///
/// Uses a regex to find every identifier in the template and, if it matches
/// a known template variable, appends `=value` in a distinct color inline.
/// Also returns any template variables that were not referenced.
pub fn debug_template(status: &RepoStatus, template: &str, color: bool) -> DebugTemplateOutput {
    use regex::Regex;
    use std::collections::{HashMap, HashSet};
    use std::sync::LazyLock;

    // Alternation: match string literals (group 1) to skip them, then identifiers (group 2).
    // String literals are consumed first so their contents are never matched as variables.
    static RE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')|\b([a-z_][a-z0-9_]*)\b"#).unwrap()
    });

    let resolved = inline_includes(template);

    // Build lookup map from template context
    let ctx_json = template_variables(status);
    let vars: HashMap<&str, &serde_json::Value> = match &ctx_json {
        serde_json::Value::Object(map) => map.iter().map(|(k, v)| (k.as_str(), v)).collect(),
        _ => HashMap::new(),
    };

    let val_open = if color { "\x1b[94m" } else { "" }; // bright blue
    let val_close = if color { "\x1b[0m" } else { "" };

    // Tera keywords / filter names that should not be annotated
    let skip: &[&str] = &[
        "set",
        "if",
        "elif",
        "else",
        "endif",
        "for",
        "in",
        "endfor",
        "include",
        "block",
        "endblock",
        "macro",
        "endmacro",
        "raw",
        "endraw",
        "filter",
        "endfilter",
        "not",
        "and",
        "or",
        "true",
        "false",
        "is",
        "as",
        // Color filters
        "bold",
        "dim",
        "italic",
        "underline",
        "black",
        "red",
        "green",
        "yellow",
        "blue",
        "magenta",
        "cyan",
        "white",
        "bright_black",
        "bright_red",
        "bright_green",
        "bright_yellow",
        "bright_blue",
        "bright_magenta",
        "bright_cyan",
        "bright_white",
    ];

    let mut used = HashSet::new();

    let annotated = RE
        .replace_all(&resolved, |caps: &regex::Captures| {
            // Group 1: string literal — pass through unchanged
            if caps.get(1).is_some() {
                return caps[0].to_string();
            }
            // Group 2: identifier
            let name = &caps[2];
            if skip.contains(&name) {
                return caps[0].to_string();
            }
            if let Some(val) = vars.get(name) {
                used.insert(name.to_string());
                let display = format_debug_value(val);
                format!("{name}{val_open}={display}{val_close}")
            } else {
                caps[0].to_string()
            }
        })
        .into_owned();

    let mut unused: Vec<(String, String)> = vars
        .iter()
        .filter(|(k, _)| !used.contains(**k))
        .map(|(k, v)| (k.to_string(), format_debug_value(v)))
        .collect();
    unused.sort_by(|(a, _), (b, _)| a.cmp(b));

    DebugTemplateOutput { annotated, unused }
}

/// Format a JSON value for inline debug display.
fn format_debug_value(val: &serde_json::Value) -> String {
    match val {
        serde_json::Value::String(s) if s.is_empty() => "\"\"".to_string(),
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(arr) if arr.is_empty() => "[]".to_string(),
        serde_json::Value::Array(arr) => {
            let items: Vec<String> = arr
                .iter()
                .map(|v| {
                    if let Some(d) = v.get("display") {
                        d.as_str().unwrap_or(&v.to_string()).to_string()
                    } else {
                        v.to_string()
                    }
                })
                .collect();
            format!("[{}]", items.join(", "))
        }
        other => other.to_string(),
    }
}

/// Validate a Tera template by rendering it with dummy data.
/// Returns `Ok(())` if the template is valid, or `Err(message)` if not.
pub fn validate_template(template: &str) -> Result<(), String> {
    let status = RepoStatus::default();
    let rendered = format_status(&status, template, false);
    if rendered.starts_with("template error:") {
        Err(rendered)
    } else {
        Ok(())
    }
}

/// All built-in template names, in display order.
pub const BUILTIN_NAMES: &[&str] = &[
    "ascii",
    "nerdfont",
    "unicode",
    "simple",
    "minimal",
    "gitstatus",
    "starship",
    "ohmyzsh",
    "pure",
];

/// Representative sample statuses for template previews.
pub fn sample_statuses() -> Vec<(&'static str, RepoStatus)> {
    vec![
        (
            "jj: clean, on bookmark",
            RepoStatus {
                is_jj: true,
                change_id: "xlvltmpk".into(),
                change_id_prefix_len: 2,
                commit_id: "abc12345".into(),
                description: "refactor auth".into(),
                empty: true,
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 0,
                    display: "main".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
        (
            "jj: dirty, bookmark ahead",
            RepoStatus {
                is_jj: true,
                change_id: "mrtunzqw".into(),
                change_id_prefix_len: 2,
                commit_id: "def23456".into(),
                description: "add tests".into(),
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 1,
                    display: "main+1".into(),
                    ..Default::default()
                }],
                file_mad_count_working_tree: 3,
                files_modified_total: 1,
                files_added_total: 2,
                files_deleted_total: 3,
                lines_added_working_tree: 10,
                lines_removed_working_tree: 5,
                file_mad_count: 3,
                lines_added_total: 10,
                lines_removed_total: 5,
                ..Default::default()
            },
        ),
        (
            "jj: conflict",
            RepoStatus {
                is_jj: true,
                change_id: "npqrsvyx".into(),
                change_id_prefix_len: 2,
                commit_id: "ghi34567".into(),
                conflict: true,
                empty: true,
                bookmarks: vec![Bookmark {
                    name: "feat".into(),
                    distance: 0,
                    display: "feat".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
        (
            "jj: divergent",
            RepoStatus {
                is_jj: true,
                change_id: "wkqolyzp".into(),
                change_id_prefix_len: 2,
                commit_id: "jkl45678".into(),
                divergent: true,
                empty: true,
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 1,
                    display: "main+1".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
        (
            "jj: named workspace",
            RepoStatus {
                is_jj: true,
                change_id: "bfglmprs".into(),
                change_id_prefix_len: 2,
                commit_id: "pqr56789".into(),
                empty: true,
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 0,
                    display: "main".into(),
                    ..Default::default()
                }],
                workspace_name: "secondary".into(),
                is_default_workspace: false,
                ..Default::default()
            },
        ),
        (
            "jj: bookmark behind remote",
            RepoStatus {
                is_jj: true,
                change_id: "kpqwvxyz".into(),
                change_id_prefix_len: 2,
                commit_id: "tuv67890".into(),
                empty: true,
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 0,
                    display: "main".into(),
                    tracking: TrackingStatus::Behind,
                }],
                ..Default::default()
            },
        ),
        (
            "jj: bookmark sideways",
            RepoStatus {
                is_jj: true,
                change_id: "lmnopqrs".into(),
                change_id_prefix_len: 2,
                commit_id: "wxy89012".into(),
                empty: true,
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 1,
                    display: "main+1".into(),
                    tracking: TrackingStatus::Sideways,
                }],
                ..Default::default()
            },
        ),
        (
            "jj: stale (refresh error)",
            RepoStatus {
                is_jj: true,
                change_id: "xlvltmpk".into(),
                change_id_prefix_len: 2,
                commit_id: "abc12345".into(),
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 0,
                    display: "main".into(),
                    ..Default::default()
                }],
                is_stale: true,
                refresh_error: "jj exited with status 1".into(),
                ..Default::default()
            },
        ),
        (
            "git: clean",
            RepoStatus {
                is_git: true,
                branch: "main".into(),
                commit_id: "abc1234".into(),
                description: "initial commit".into(),
                ..Default::default()
            },
        ),
        (
            "git: staged only",
            RepoStatus {
                is_git: true,
                branch: "feature".into(),
                commit_id: "def5678".into(),
                description: "wip".into(),
                file_mad_count_staged: 2,
                files_modified_staged: 2,
                lines_added_staged: 15,
                lines_removed_staged: 3,
                file_mad_count: 2,
                files_modified_total: 2,
                lines_added_total: 15,
                lines_removed_total: 3,
                ..Default::default()
            },
        ),
        (
            "git: unstaged changes",
            RepoStatus {
                is_git: true,
                branch: "develop".into(),
                commit_id: "789abcd".into(),
                description: "fix bug".into(),
                file_mad_count_working_tree: 1,
                files_modified_working_tree: 1,
                lines_added_working_tree: 4,
                lines_removed_working_tree: 2,
                file_mad_count: 1,
                files_modified_total: 1,
                lines_added_total: 4,
                lines_removed_total: 2,
                ..Default::default()
            },
        ),
        (
            "git: rebasing",
            RepoStatus {
                is_git: true,
                branch: "feature".into(),
                commit_id: "uvw8901".into(),
                description: "wip".into(),
                rebasing: true,
                conflict: true,
                ..Default::default()
            },
        ),
        (
            "git: linked worktree",
            RepoStatus {
                is_git: true,
                branch: "hotfix".into(),
                commit_id: "stu7890".into(),
                description: "urgent fix".into(),
                workspace_name: "hotfix-wt".into(),
                is_default_workspace: false,
                ..Default::default()
            },
        ),
        (
            "git: ahead/behind + stash",
            RepoStatus {
                is_git: true,
                branch: "feature".into(),
                commit_id: "xyz3456".into(),
                description: "wip".into(),
                ahead: 3,
                behind: 1,
                stashes: 2,
                file_mad_count_working_tree: 1,
                files_modified_working_tree: 1,
                file_mad_count: 1,
                files_modified_total: 1,
                ..Default::default()
            },
        ),
    ]
}

/// Inline `{% include "detail.tera" %}` directives with the actual template source.
pub fn inline_includes(template: &str) -> String {
    template.replace(r#"{% include "detail.tera" %}"#, DETAIL_FORMAT)
}

/// Look up a built-in template by name.
pub fn builtin_template(name: &str) -> Option<&'static str> {
    match name {
        "ascii" => Some(ASCII_FORMAT),
        "nerdfont" => Some(NERDFONT_FORMAT),
        "unicode" => Some(UNICODE_FORMAT),
        "simple" => Some(SIMPLE_FORMAT),
        "minimal" => Some(MINIMAL_FORMAT),
        "gitstatus" => Some(GITSTATUS_FORMAT),
        "starship" => Some(STARSHIP_FORMAT),
        "ohmyzsh" => Some(OHMYZSH_FORMAT),
        "pure" => Some(PURE_FORMAT),
        _ => None,
    }
}

/// Look up a built-in not-ready template by name.
pub fn builtin_not_ready_template(name: &str) -> &'static str {
    match name {
        "nerdfont" => NOT_READY_NERDFONT,
        _ => NOT_READY_ASCII,
    }
}

/// Render a "not ready" template with only color variables available.
pub fn format_not_ready(template: &str, color: bool) -> String {
    match CompiledTemplate::new(template, color) {
        Ok(compiled) => compiled.render_not_ready(),
        Err(e) => e,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::collections::HashMap;

    #[test]
    fn test_format_jj_with_metrics() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            commit_id: "abc1".to_string(),
            description: "test".to_string(),
            empty: false,
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            file_mad_count_working_tree: 3,
            lines_added_working_tree: 10,
            lines_removed_working_tree: 5,
            files_modified_working_tree: 2,
            files_added_working_tree: 1,
            file_mad_count: 3,
            lines_added_total: 10,
            lines_removed_total: 5,
            files_modified_total: 2,
            files_added_total: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert_eq!(formatted, "JJ mrtu main [f~2+1 l+10-5]");
    }

    #[test]
    fn test_format_jj_empty() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            commit_id: "abc1".to_string(),
            empty: true,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert_eq!(formatted, "JJ mrtu (EMPTY)");
    }

    #[test]
    fn test_format_git_with_metrics() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            commit_id: "abc1234".to_string(),
            file_mad_count: 3,
            lines_added_total: 10,
            lines_removed_total: 5,
            files_modified_total: 1,
            files_added_total: 1,
            files_deleted_total: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert_eq!(formatted, "+- main [f~1+1-1 l+10-5]");
    }

    #[test]
    fn test_format_git_empty() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            commit_id: "abc1234".to_string(),
            empty: true,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert_eq!(formatted, "+- main (EMPTY)");
    }

    #[test]
    fn test_format_custom_template() {
        let status = RepoStatus {
            change_id: "mrtu".to_string(),
            commit_id: "abc1".to_string(),
            description: "my change".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let tmpl = "{{ commit_id }}:{{ change_id }} {{ description }}";
        let formatted = format_status(&status, tmpl, false);
        assert_eq!(formatted, "abc1:mrtu my change");
    }

    #[test]
    fn test_format_toml_multiline_matches_default() {
        let toml_str = r#"
[template]
format = '''
{% set jj_icon = "JJ" -%}
{% set git_icon = "+-" -%}
{% set bookmark_prefix = "" -%}
{% set rebasing_icon = "REBASING" -%}
{% set conflict_icon = "CONFLICT" -%}
{% set divergent_icon = "DIVERGENT" -%}
{% set hidden_icon = "HIDDEN" -%}
{% set immutable_icon = "IMMUTABLE" -%}
{% set empty_icon = "(EMPTY)" -%}
{% set stale_icon = "STALE" -%}
{% set files_icon = "f" -%}
{% set lines_icon = "l" -%}
{% set workspace_open = "/" -%}
{% set workspace_close = "\\" -%}
{% include "detail.tera" %}'''
"#;
        let config: Config = toml::from_str(toml_str).unwrap();

        let cases = [
            RepoStatus {
                is_jj: true,
                change_id: "mrtu".into(),
                empty: true,
                ..Default::default()
            },
            RepoStatus {
                is_jj: true,
                change_id: "mrtu".into(),
                bookmarks: vec![Bookmark {
                    name: "main".into(),
                    distance: 0,
                    display: "main".into(),
                    ..Default::default()
                }],
                file_mad_count: 3,
                lines_added_total: 10,
                lines_removed_total: 5,
                files_modified_total: 2,
                files_added_total: 1,
                ..Default::default()
            },
            RepoStatus {
                is_jj: true,
                change_id: "abcd".into(),
                bookmarks: vec![
                    Bookmark {
                        name: "feat".into(),
                        distance: 0,
                        display: "feat".into(),
                        ..Default::default()
                    },
                    Bookmark {
                        name: "main".into(),
                        distance: 2,
                        display: "main+2".into(),
                        ..Default::default()
                    },
                ],
                file_mad_count: 1,
                lines_added_total: 7,
                lines_removed_total: 0,
                files_modified_total: 1,
                ..Default::default()
            },
            RepoStatus {
                is_jj: true,
                change_id: "zzzz".into(),
                conflict: true,
                empty: true,
                ..Default::default()
            },
            RepoStatus {
                is_git: true,
                branch: "main".into(),
                commit_id: "abc1234".into(),
                file_mad_count: 3,
                lines_added_total: 10,
                lines_removed_total: 5,
                files_modified_total: 1,
                files_added_total: 1,
                files_deleted_total: 1,
                ..Default::default()
            },
            RepoStatus {
                is_git: true,
                branch: "develop".into(),
                commit_id: "def5678".into(),
                empty: true,
                ..Default::default()
            },
        ];

        for (i, status) in cases.iter().enumerate() {
            let from_default = format_status(status, ASCII_FORMAT, false);
            let from_toml = format_status(status, &config.resolved_format(), false);
            assert_eq!(
                from_default, from_toml,
                "case {i}: ASCII_FORMAT and TOML multi-line produced different output\n  default: {from_default:?}\n  toml:    {from_toml:?}"
            );
        }
    }

    #[test]
    fn test_format_conflict_state() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            conflict: true,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert!(formatted.contains("CONFLICT"));
    }

    #[test]
    fn test_nerdfont_jj() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            file_mad_count: 3,
            lines_added_total: 10,
            lines_removed_total: 5,
            ..Default::default()
        };
        let formatted = format_status(&status, NERDFONT_FORMAT, false);
        assert!(formatted.contains("󱗆"), "expected jj icon: {formatted:?}");
        assert!(
            formatted.contains("mrtu"),
            "expected change_id: {formatted:?}"
        );
        assert!(
            formatted.contains(" main"),
            "expected bookmark icon: {formatted:?}"
        );
        assert!(
            formatted.contains("+10"),
            "expected additions: {formatted:?}"
        );
    }

    #[test]
    fn test_nerdfont_git() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            commit_id: "abc1234".to_string(),
            file_mad_count: 2,
            lines_added_total: 7,
            lines_removed_total: 3,
            ..Default::default()
        };
        let formatted = format_status(&status, NERDFONT_FORMAT, false);
        assert!(formatted.contains(""), "expected git icon: {formatted:?}");
        assert!(formatted.contains("main"), "expected branch: {formatted:?}");
        assert!(
            !formatted.contains("abc1234"),
            "commit_id should not appear when on a branch: {formatted:?}",
        );
    }

    #[test]
    fn test_nerdfont_empty() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            empty: true,
            ..Default::default()
        };
        let formatted = format_status(&status, NERDFONT_FORMAT, false);
        assert!(
            formatted.contains("∅"),
            "expected empty symbol: {formatted:?}"
        );
        assert!(
            !formatted.contains("EMPTY"),
            "nerdfont should use ∅ not EMPTY: {formatted:?}"
        );
    }

    #[test]
    fn test_unicode_jj() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            file_mad_count: 3,
            lines_added_total: 10,
            lines_removed_total: 5,
            ..Default::default()
        };
        let formatted = format_status(&status, UNICODE_FORMAT, false);
        assert!(
            formatted.contains("\u{22C8}"),
            "expected bowtie: {formatted:?}"
        );
        assert!(
            formatted.contains("mrtu"),
            "expected change_id: {formatted:?}"
        );
        assert!(
            formatted.contains("\u{2261}"),
            "expected equiv sign for bookmark: {formatted:?}"
        );
        assert!(
            formatted.contains("main"),
            "expected bookmark: {formatted:?}"
        );
        assert!(
            formatted.contains("["),
            "expected left bracket: {formatted:?}"
        );
    }

    #[test]
    fn test_unicode_git() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            commit_id: "abc1234".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, UNICODE_FORMAT, false);
        assert!(
            formatted.contains("\u{00B1}"),
            "expected plus-minus sign: {formatted:?}"
        );
        assert!(formatted.contains("main"), "expected branch: {formatted:?}");
    }

    #[test]
    fn test_unicode_workspace() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            workspace_name: "secondary".to_string(),
            is_default_workspace: false,
            ..Default::default()
        };
        let formatted = format_status(&status, UNICODE_FORMAT, false);
        assert!(
            formatted.contains("\u{6728}"),
            "expected kanji tree: {formatted:?}"
        );
        assert!(
            formatted.contains("secondary"),
            "expected workspace name: {formatted:?}"
        );
    }

    #[test]
    fn test_simple_jj_on_bookmark() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, SIMPLE_FORMAT, true);
        assert!(
            formatted.contains("main"),
            "expected bookmark: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[32m"),
            "expected green ANSI: {formatted:?}"
        );
    }

    #[test]
    fn test_simple_jj_with_changes() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            change_id_prefix_len: 2,
            file_mad_count: 2,
            files_modified_total: 1,
            files_added_total: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, SIMPLE_FORMAT, false);
        assert!(
            formatted.contains("mrtu"),
            "expected change_id: {formatted:?}"
        );
        assert!(
            formatted.contains("[~+]"),
            "expected diff indicators: {formatted:?}"
        );
    }

    #[test]
    fn test_simple_git_clean() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, SIMPLE_FORMAT, false);
        assert!(formatted.contains("main"), "expected branch: {formatted:?}");
        // No diff indicators when clean
        assert!(
            !formatted.contains("["),
            "expected no diff indicators: {formatted:?}"
        );
    }

    #[test]
    fn test_simple_git_with_changes() {
        let status = RepoStatus {
            is_git: true,
            branch: "develop".to_string(),
            file_mad_count: 3,
            files_modified_total: 1,
            files_deleted_total: 1,
            untracked: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, SIMPLE_FORMAT, false);
        assert!(
            formatted.contains("develop"),
            "expected branch: {formatted:?}"
        );
        assert!(
            formatted.contains("[~-?]"),
            "expected diff indicators: {formatted:?}"
        );
    }

    // --- minimal template tests ---

    #[test]
    fn test_minimal_jj_on_bookmark() {
        // Case 1: on a bookmark → always green, show bookmark name
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            file_mad_count_working_tree: 3, // dirty doesn't matter — still green
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("main"),
            "expected bookmark: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[32m"),
            "expected green ANSI: {formatted:?}"
        );
    }

    #[test]
    fn test_minimal_jj_described() {
        // Case 1: has description, no bookmark → always green, show description
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            description: "fix auth".to_string(),
            file_mad_count_working_tree: 2,
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("fix auth"),
            "expected description: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[32m"),
            "expected green ANSI: {formatted:?}"
        );
    }

    #[test]
    fn test_minimal_jj_one_ahead_empty() {
        // Case 2: undescribed, 1 ahead of bookmark, empty → green, show bookmark
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            empty: true,
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 1,
                display: "main+1".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("main"),
            "expected bookmark: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[32m"),
            "expected green ANSI: {formatted:?}"
        );
    }

    #[test]
    fn test_minimal_jj_one_ahead_dirty() {
        // Case 2: undescribed, 1 ahead of bookmark, has changes → yellow, show bookmark
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            empty: false,
            file_mad_count_working_tree: 2,
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 1,
                display: "main+1".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("main"),
            "expected bookmark: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[33m"),
            "expected yellow ANSI: {formatted:?}"
        );
    }

    #[test]
    fn test_minimal_jj_no_nearby_bookmark_empty() {
        // Case 3: no bookmark or description, empty → green, show change_id
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            empty: true,
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("mrtu"),
            "expected change_id: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[32m"),
            "expected green ANSI: {formatted:?}"
        );
    }

    #[test]
    fn test_minimal_jj_no_nearby_bookmark_dirty() {
        // Case 3: no bookmark or description, has changes → yellow, show change_id
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            empty: false,
            file_mad_count_working_tree: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("mrtu"),
            "expected change_id: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[33m"),
            "expected yellow ANSI: {formatted:?}"
        );
    }

    #[test]
    fn test_minimal_jj_far_bookmark_falls_through() {
        // Bookmark at distance 3, undescribed → case 3 (show change_id)
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            empty: false,
            file_mad_count_working_tree: 1,
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 3,
                display: "main+3".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, false);
        assert_eq!(formatted, "mrtu");
    }

    #[test]
    fn test_minimal_git_clean() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, false);
        assert_eq!(formatted, "main");
    }

    #[test]
    fn test_minimal_git_unstaged() {
        let status = RepoStatus {
            is_git: true,
            branch: "develop".to_string(),
            file_mad_count_working_tree: 2,
            file_mad_count: 2,
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("develop"),
            "expected branch: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[31m"),
            "expected red ANSI for unstaged: {formatted:?}"
        );
    }

    #[test]
    fn test_minimal_git_staged_only() {
        let status = RepoStatus {
            is_git: true,
            branch: "feature".to_string(),
            file_mad_count_staged: 1,
            lines_added_staged: 3,
            file_mad_count: 1,
            lines_added_total: 3,
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, true);
        assert!(
            formatted.contains("feature"),
            "expected branch: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[33m"),
            "expected yellow ANSI for staged: {formatted:?}"
        );
    }

    #[test]
    fn test_format_stale_ascii() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            is_stale: true,
            refresh_error: "jj-lib error".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert!(
            formatted.contains("STALE"),
            "expected STALE indicator: {formatted:?}"
        );
        // Original status data should still be present
        assert!(
            formatted.contains("mrtu"),
            "expected change_id preserved: {formatted:?}"
        );
    }

    #[test]
    fn test_format_stale_nerdfont() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            is_stale: true,
            refresh_error: "error".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, NERDFONT_FORMAT, false);
        assert!(
            formatted.contains("󰇘"),
            "expected nerdfont stale icon: {formatted:?}"
        );
    }

    #[test]
    fn test_format_stale_unicode() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            commit_id: "abc1234".to_string(),
            is_stale: true,
            refresh_error: "git2 error".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, UNICODE_FORMAT, false);
        assert!(
            formatted.contains("⟳"),
            "expected unicode stale icon: {formatted:?}"
        );
        assert!(
            formatted.contains("main"),
            "expected branch preserved: {formatted:?}"
        );
    }

    #[test]
    fn test_format_not_stale_no_indicator() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            is_stale: false,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert!(
            !formatted.contains("STALE"),
            "non-stale status should not show STALE: {formatted:?}"
        );
    }

    #[test]
    fn test_format_stale_custom_template_with_error() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            is_stale: true,
            refresh_error: "workspace load failed".to_string(),
            ..Default::default()
        };
        let tmpl = "{{ change_id }}{% if is_stale %} STALE({{ refresh_error }}){% endif %}";
        let formatted = format_status(&status, tmpl, false);
        assert_eq!(formatted, "mrtu STALE(workspace load failed)");
    }

    #[test]
    fn test_format_not_ready_no_color() {
        let formatted = format_not_ready(NOT_READY_ASCII, false);
        assert_eq!(formatted, "…");
    }

    #[test]
    fn test_format_not_ready_with_color() {
        let formatted = format_not_ready(NOT_READY_ASCII, true);
        assert!(formatted.contains("…"), "expected …: {formatted:?}");
        assert!(
            formatted.contains("\x1b["),
            "expected ANSI codes: {formatted:?}"
        );
    }

    #[test]
    fn test_format_not_ready_custom_template() {
        let tmpl = "{{ \"loading\" | yellow }}";
        let formatted = format_not_ready(tmpl, false);
        assert_eq!(formatted, "loading");

        let formatted = format_not_ready(tmpl, true);
        assert!(
            formatted.contains("\x1b[33m"),
            "expected yellow: {formatted:?}"
        );
        assert!(
            formatted.contains("loading"),
            "expected text: {formatted:?}"
        );
    }

    #[test]
    fn test_color_filters() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "mrtu".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            conflict: true,
            ..Default::default()
        };
        let tmpl = r#"{{ change_id | blue }} {{ bookmarks[0].name | green }} {{ "CONFLICT" | bright_red }}"#;

        // With color off: filters are no-ops
        let formatted = format_status(&status, tmpl, false);
        assert_eq!(formatted, "mrtu main CONFLICT");

        // With color on: filters wrap in ANSI
        let formatted = format_status(&status, tmpl, true);
        assert!(
            formatted.contains("\x1b[34mmrtu\x1b[0m"),
            "expected blue change_id: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[32mmain\x1b[0m"),
            "expected green bookmark: {formatted:?}"
        );
        assert!(
            formatted.contains("\x1b[91mCONFLICT\x1b[0m"),
            "expected bright_red CONFLICT: {formatted:?}"
        );
    }

    #[test]
    fn test_template_error_includes_location() {
        let status = RepoStatus::default();
        let broken = "{{ foo";
        let formatted = format_status(&status, broken, false);
        assert_eq!(
            formatted,
            "template error: Unexpected end of input\n --> tpl:1:7\n  |\n1 | {{ foo\n  |       ^"
        );
    }

    #[test]
    fn test_color_filter_rejects_undefined() {
        let status = RepoStatus::default();
        let formatted = format_status(&status, "{{ typo | red }}", false);
        assert!(
            formatted.starts_with("template error: Tried to color a variable that is undefined"),
            "expected undefined error: {formatted:?}"
        );
    }

    #[test]
    fn test_concat_is_colored_whole() {
        // `"~" ~ n | color` colors only `n`, so built-in templates parenthesize
        // the concatenation to color the symbol along with the count.
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            file_mad_count: 1,
            files_modified_total: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, true);
        assert!(
            formatted.contains("\x1b[93m~1\x1b[0m"),
            "expected symbol and count colored together: {formatted:?}"
        );
    }

    #[test]
    fn test_ascii_workspace_backslash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            workspace_name: "wt".to_string(),
            is_default_workspace: false,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert_eq!(formatted, "+- main /wt\\");
    }

    // ── gitstatus template ──────────────────────────────────────────

    #[test]
    fn test_gitstatus_git_dirty() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            file_mad_count_staged: 2,
            files_added_staged: 1,
            files_modified_staged: 1,
            file_mad_count_working_tree: 3,
            files_modified_working_tree: 2,
            files_added_working_tree: 1,
            untracked: 4,
            ..Default::default()
        };
        let formatted = format_status(&status, GITSTATUS_FORMAT, false);
        assert_eq!(formatted, "main +2 !3 ?4");
    }

    #[test]
    fn test_gitstatus_git_clean() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, GITSTATUS_FORMAT, false);
        assert_eq!(formatted, "main");
    }

    #[test]
    fn test_gitstatus_jj_dirty() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            file_mad_count: 3,
            files_modified_total: 2,
            files_added_total: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, GITSTATUS_FORMAT, false);
        assert_eq!(formatted, "xlvlt main !2 +1");
    }

    // ── starship template ───────────────────────────────────────────

    #[test]
    fn test_starship_git_dirty() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            files_added_staged: 1,
            file_mad_count_staged: 1,
            files_modified_working_tree: 2,
            file_mad_count_working_tree: 2,
            untracked: 3,
            ..Default::default()
        };
        let formatted = format_status(&status, STARSHIP_FORMAT, false);
        assert_eq!(formatted, "on  main [+1 !2 ?3]");
    }

    #[test]
    fn test_starship_git_clean() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, STARSHIP_FORMAT, false);
        assert_eq!(formatted, "on  main");
    }

    #[test]
    fn test_starship_jj() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            file_mad_count: 2,
            files_modified_total: 2,
            ..Default::default()
        };
        let formatted = format_status(&status, STARSHIP_FORMAT, false);
        assert_eq!(formatted, "on  xlvlt main [!2]");
    }

    // ── ohmyzsh template ────────────────────────────────────────────

    #[test]
    fn test_ohmyzsh_git_dirty() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            file_mad_count_staged: 1,
            files_modified_staged: 1,
            files_modified_working_tree: 2,
            file_mad_count_working_tree: 2,
            untracked: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, OHMYZSH_FORMAT, false);
        assert_eq!(formatted, "(main|●1 ✚2 …)");
    }

    #[test]
    fn test_ohmyzsh_git_clean() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, OHMYZSH_FORMAT, false);
        assert_eq!(formatted, "(main|✔)");
    }

    #[test]
    fn test_ohmyzsh_jj_clean() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, OHMYZSH_FORMAT, false);
        assert_eq!(formatted, "(xlvlt main|✔)");
    }

    // ── pure template ───────────────────────────────────────────────

    #[test]
    fn test_pure_git_dirty() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            file_mad_count_working_tree: 1,
            files_modified_working_tree: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, PURE_FORMAT, false);
        assert_eq!(formatted, "main*");
    }

    #[test]
    fn test_pure_git_clean() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ..Default::default()
        };
        let formatted = format_status(&status, PURE_FORMAT, false);
        assert_eq!(formatted, "main");
    }

    #[test]
    fn test_pure_jj_dirty() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            file_mad_count: 3,
            files_modified_total: 3,
            ..Default::default()
        };
        let formatted = format_status(&status, PURE_FORMAT, false);
        assert_eq!(formatted, "main*");
    }

    #[test]
    fn test_pure_jj_clean() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, PURE_FORMAT, false);
        assert_eq!(formatted, "main");
    }

    // ── ahead/behind/stash tests ────────────────────────────────────

    #[test]
    fn test_gitstatus_ahead_behind_stash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 3,
            behind: 2,
            stashes: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, GITSTATUS_FORMAT, false);
        assert_eq!(formatted, "main ⇣2 ⇡3 *1");
    }

    #[test]
    fn test_starship_ahead_behind_stash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 1,
            behind: 2,
            stashes: 3,
            ..Default::default()
        };
        let formatted = format_status(&status, STARSHIP_FORMAT, false);
        assert_eq!(formatted, "on  main [$3 ⇕]");
    }

    #[test]
    fn test_starship_ahead_only() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 5,
            ..Default::default()
        };
        let formatted = format_status(&status, STARSHIP_FORMAT, false);
        assert_eq!(formatted, "on  main [⇡5]");
    }

    #[test]
    fn test_ohmyzsh_ahead_behind_stash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 1,
            behind: 2,
            stashes: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, OHMYZSH_FORMAT, false);
        assert_eq!(formatted, "(main|↓2 ↑1 ⚑1)");
    }

    #[test]
    fn test_pure_ahead_behind_stash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 1,
            behind: 2,
            stashes: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, PURE_FORMAT, false);
        assert_eq!(formatted, "main ⇣ ⇡ ≡");
    }

    #[test]
    fn test_ascii_ahead_behind_stash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 3,
            behind: 1,
            stashes: 2,
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert_eq!(formatted, "+- main v1 ^3 *2");
    }

    #[test]
    fn test_nerdfont_ahead_behind() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 5,
            behind: 3,
            ..Default::default()
        };
        let formatted = format_status(&status, NERDFONT_FORMAT, false);
        assert_eq!(formatted, "󰊢  main ⇣3 ⇡5");
    }

    #[test]
    fn test_unicode_stash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            stashes: 4,
            ..Default::default()
        };
        let formatted = format_status(&status, UNICODE_FORMAT, false);
        assert_eq!(formatted, "± main ≡4");
    }

    #[test]
    fn test_simple_ahead_behind() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            ahead: 2,
            behind: 1,
            ..Default::default()
        };
        let formatted = format_status(&status, SIMPLE_FORMAT, false);
        assert_eq!(formatted, "main ⇣ ⇡");
    }

    #[test]
    fn test_minimal_stash() {
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            stashes: 2,
            ..Default::default()
        };
        let formatted = format_status(&status, MINIMAL_FORMAT, false);
        assert_eq!(formatted, "main *");
    }

    // ── bookmark tracking status tests ──────────────────────────────

    #[test]
    fn test_ascii_jj_bookmark_ahead() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                tracking: TrackingStatus::Ahead,
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert!(
            formatted.contains("main^"),
            "expected 'main^' for ahead tracking: {formatted:?}"
        );
    }

    #[test]
    fn test_ascii_jj_bookmark_behind() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                tracking: TrackingStatus::Behind,
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert!(
            formatted.contains("mainv"),
            "expected 'mainv' for behind tracking: {formatted:?}"
        );
    }

    #[test]
    fn test_gitstatus_jj_bookmark_sideways() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                tracking: TrackingStatus::Sideways,
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, GITSTATUS_FORMAT, false);
        assert!(
            formatted.contains("main⇕"),
            "expected 'main⇕' for sideways tracking: {formatted:?}"
        );
    }

    #[test]
    fn test_pure_jj_bookmark_behind() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                tracking: TrackingStatus::Behind,
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, PURE_FORMAT, false);
        assert!(
            formatted.contains("main⇣"),
            "expected 'main⇣' for behind tracking: {formatted:?}"
        );
    }

    #[test]
    fn test_jj_bookmark_tracked_no_indicator() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                distance: 0,
                display: "main".into(),
                tracking: TrackingStatus::Tracked,
            }],
            ..Default::default()
        };
        let formatted = format_status(&status, ASCII_FORMAT, false);
        // "Tracked" (in sync) should not show any arrow
        assert_eq!(formatted, "JJ xlvlt main");
    }

    #[test]
    fn test_glob_match() {
        assert!(glob_match("bwm/*", "bwm/feature"));
        assert!(glob_match("bwm/*", "bwm/"));
        assert!(!glob_match("bwm/*", "other/feature"));
        assert!(glob_match("*/main", "origin/main"));
        assert!(!glob_match("*/main", "origin/develop"));
        assert!(glob_match("*feature*", "my-feature-branch"));
        assert!(!glob_match("*feature*", "main"));
        assert!(glob_match("main", "main"));
        assert!(!glob_match("main", "develop"));
        assert!(glob_match("*", "anything"));
    }

    #[test]
    fn test_limit_bookmarks_no_limit() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![
                Bookmark {
                    name: "main".into(),
                    display: "main".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "feat".into(),
                    display: "feat".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        // Without max_bookmarks, all bookmarks shown
        let formatted = format_status(&status, ASCII_FORMAT, false);
        assert!(
            formatted.contains("main"),
            "should contain main: {formatted}"
        );
        assert!(
            formatted.contains("feat"),
            "should contain feat: {formatted}"
        );
    }

    #[test]
    fn test_limit_bookmarks_truncates() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![
                Bookmark {
                    name: "a".into(),
                    display: "a".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "b".into(),
                    display: "b".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "c".into(),
                    display: "c".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "d".into(),
                    display: "d".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut vars = HashMap::new();
        vars.insert("max_bookmarks".to_string(), "2".to_string());
        let formatted = format_status_with_vars(&status, ASCII_FORMAT, false, &vars);
        assert!(
            formatted.contains("a"),
            "should contain first bookmark: {formatted}"
        );
        assert!(
            formatted.contains("b"),
            "should contain second bookmark: {formatted}"
        );
        assert!(
            formatted.contains("(+2 more)"),
            "should contain overflow indicator: {formatted}"
        );
        assert!(
            !formatted.contains(" c"),
            "should not contain third bookmark: {formatted}"
        );
    }

    #[test]
    fn test_limit_bookmarks_prioritize() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![
                Bookmark {
                    name: "other/a".into(),
                    display: "other/a".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "bwm/my-feat".into(),
                    display: "bwm/my-feat".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "other/b".into(),
                    display: "other/b".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "bwm/fix".into(),
                    display: "bwm/fix".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut vars = HashMap::new();
        vars.insert("max_bookmarks".to_string(), "2".to_string());
        vars.insert("prioritize_branches".to_string(), "bwm/*".to_string());
        let formatted = format_status_with_vars(&status, ASCII_FORMAT, false, &vars);
        // Should prioritize bwm/* bookmarks
        assert!(
            formatted.contains("bwm/my-feat"),
            "should contain prioritized bookmark: {formatted}"
        );
        assert!(
            formatted.contains("bwm/fix"),
            "should contain second prioritized bookmark: {formatted}"
        );
        assert!(
            formatted.contains("(+2 more)"),
            "should contain overflow: {formatted}"
        );
    }

    #[test]
    fn test_limit_bookmarks_no_truncation_needed() {
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![Bookmark {
                name: "main".into(),
                display: "main".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut vars = HashMap::new();
        vars.insert("max_bookmarks".to_string(), "5".to_string());
        let formatted = format_status_with_vars(&status, ASCII_FORMAT, false, &vars);
        assert!(
            formatted.contains("main"),
            "should contain bookmark: {formatted}"
        );
        assert!(
            !formatted.contains("more"),
            "should not contain overflow: {formatted}"
        );
    }

    // ── CompiledTemplate ────────────────────────────────────────────

    #[test]
    fn test_compiled_template_matches_format_status() {
        let compiled = CompiledTemplate::new(ASCII_FORMAT, true).unwrap();
        let no_vars = HashMap::new();
        for (label, status) in &sample_statuses() {
            assert_eq!(
                compiled.render(status, &no_vars),
                format_status(status, ASCII_FORMAT, true),
                "compiled render diverged from format_status for {label:?}"
            );
        }
    }

    #[test]
    fn test_compiled_template_reuse_with_vars() {
        let compiled = CompiledTemplate::new(ASCII_FORMAT, false).unwrap();
        let status = RepoStatus {
            is_jj: true,
            change_id: "xlvlt".to_string(),
            bookmarks: vec![
                Bookmark {
                    name: "a".into(),
                    display: "a".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "b".into(),
                    display: "b".into(),
                    ..Default::default()
                },
                Bookmark {
                    name: "c".into(),
                    display: "c".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut vars = HashMap::new();
        vars.insert("max_bookmarks".to_string(), "1".to_string());
        // Repeated renders from the same instance stay consistent
        let first = compiled.render(&status, &vars);
        let second = compiled.render(&status, &vars);
        assert_eq!(first, second);
        assert_eq!(
            first,
            format_status_with_vars(&status, ASCII_FORMAT, false, &vars)
        );
        assert!(first.contains("(+2 more)"), "vars should apply: {first}");
    }

    #[test]
    fn test_compiled_template_not_ready() {
        let compiled = CompiledTemplate::new(NOT_READY_ASCII, false).unwrap();
        assert_eq!(
            compiled.render_not_ready(),
            format_not_ready(NOT_READY_ASCII, false)
        );

        let colored = CompiledTemplate::new(NOT_READY_ASCII, true).unwrap();
        assert_eq!(
            colored.render_not_ready(),
            format_not_ready(NOT_READY_ASCII, true)
        );
    }

    #[test]
    fn test_compiled_template_invalid() {
        let err = CompiledTemplate::new("{{ foo", false).unwrap_err();
        assert!(
            err.starts_with("template error:"),
            "expected template error prefix: {err:?}"
        );
        assert!(
            err.contains("--> tpl:1:7"),
            "expected error location: {err:?}"
        );
    }

    #[test]
    fn test_compiled_template_without_detail_include() {
        // Templates that don't reference detail.tera skip parsing it entirely
        let compiled =
            CompiledTemplate::new("{{ branch }}{% if conflict %}!{% endif %}", false).unwrap();
        let status = RepoStatus {
            is_git: true,
            branch: "main".to_string(),
            conflict: true,
            ..Default::default()
        };
        assert_eq!(compiled.render(&status, &HashMap::new()), "main!");
    }
}
