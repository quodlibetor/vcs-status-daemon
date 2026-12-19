use std::path::Path;
use tempfile::TempDir;

/// Async wrapper: create a jj repo via spawn_blocking.
pub async fn create_jj_repo_async() -> TempDir {
    tokio::task::spawn_blocking(create_jj_repo).await.unwrap()
}

/// Async wrapper: create a git repo via spawn_blocking.
pub async fn create_git_repo_async() -> TempDir {
    tokio::task::spawn_blocking(create_git_repo).await.unwrap()
}

/// Wait for a Unix socket file to appear (polls every 5ms, up to 10s).
pub async fn wait_for_socket(socket_path: &Path) {
    for _ in 0..2000 {
        if socket_path.exists() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("socket never appeared at {}", socket_path.display());
}

/// Parse a `git diff --stat` / `jj diff --stat` summary line into (files, insertions, deletions).
pub fn parse_diff_stat_summary(output: &str) -> (u32, u32, u32) {
    let Some(summary) = output.lines().rev().find(|l| l.contains("changed")) else {
        return (0, 0, 0);
    };
    let mut files = 0u32;
    let mut insertions = 0u32;
    let mut deletions = 0u32;
    for part in summary.split(',') {
        let part = part.trim();
        if part.contains("changed") {
            files = part
                .split_whitespace()
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
        } else if part.contains("insertion") {
            insertions = part
                .split_whitespace()
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
        } else if part.contains("deletion") {
            deletions = part
                .split_whitespace()
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
        }
    }
    (files, insertions, deletions)
}

/// Removes the external per-repo jj config dir (`<config root>/jj/repos/<id>`)
/// that `jj config set --repo` creates, so tests that set repo config don't
/// litter the user's config directory. Runs on drop, including panics.
pub struct RepoConfigCleanup {
    repo_root: std::path::PathBuf,
}

impl RepoConfigCleanup {
    pub fn new(repo_root: &Path) -> Self {
        RepoConfigCleanup {
            repo_root: repo_root.to_path_buf(),
        }
    }
}

impl Drop for RepoConfigCleanup {
    fn drop(&mut self) {
        let Ok(config_id) = std::fs::read_to_string(self.repo_root.join(".jj/repo/config-id"))
        else {
            return;
        };
        let config_id = config_id.trim();
        if config_id.is_empty() || !config_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return;
        }
        for root in crate::jj::jj_config_roots() {
            let _ = std::fs::remove_dir_all(root.join("repos").join(config_id));
        }
    }
}

/// Create a jj repo (colocated with git) using jj-lib directly — no CLI subprocess.
pub fn create_jj_repo() -> TempDir {
    use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
    use jj_lib::ref_name::WorkspaceName;
    use jj_lib::settings::UserSettings;
    use jj_lib::workspace::Workspace;

    let dir = TempDir::new().unwrap();
    let mut config = StackedConfig::with_defaults();
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    layer.set_value("user.name", "Test").unwrap();
    layer.set_value("user.email", "test@test").unwrap();
    config.add_layer(layer);
    let settings = UserSettings::from_config_and_home_dir(config, None).unwrap();
    // Use pollster for a minimal block_on — avoids requiring an async runtime,
    // which matters for spawn_blocking contexts and sync tests.
    pollster::block_on(Workspace::init_colocated_git(
        &settings,
        dir.path(),
        WorkspaceName::DEFAULT,
        // gix's default object hash is SHA-1, the format `jj git init` uses.
        Default::default(),
    ))
    .unwrap();
    dir
}

/// Create a git repo with an initial commit using git2 — no CLI subprocess.
pub fn create_git_repo() -> TempDir {
    let dir = TempDir::new().unwrap();
    create_git_repo_in(dir.path());
    dir
}

/// Initialise a git repo with an initial commit at `path` using git2.
pub fn create_git_repo_in(path: &Path) {
    let repo = git2::Repository::init(path).unwrap();
    {
        let mut config = repo.config().unwrap();
        config.set_str("user.email", "test@test.com").unwrap();
        config.set_str("user.name", "Test").unwrap();
    }
    std::fs::write(path.join("README"), "init\n").unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(std::path::Path::new("README")).unwrap();
    index.write().unwrap();
    let tree_oid = index.write_tree().unwrap();
    let tree = repo.find_tree(tree_oid).unwrap();
    let sig = repo.signature().unwrap();
    repo.commit(Some("HEAD"), &sig, &sig, "initial", &tree, &[])
        .unwrap();
}

/// Environment variable naming the `jj` binary tests run. Unset means `jj`
/// from `PATH`, which must then be the same version as the jj-lib we build
/// against (`mise run test` arranges that); set it to test against another
/// jj, such as the latest release (`mise run test:jj-latest`).
const TEST_JJ_ENV: &str = "VCS_STATUS_DAEMON_TEST_JJ";

/// The `jj` binary every test that shells out to the jj CLI must spawn.
pub fn jj_bin() -> std::ffi::OsString {
    std::env::var_os(TEST_JJ_ENV).unwrap_or_else(|| "jj".into())
}

/// The jj-lib version in Cargo.lock: the jj CLI version tests are pinned to.
fn locked_jj_lib_version() -> String {
    let lock_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.lock");
    let lock: toml::Table = std::fs::read_to_string(&lock_path)
        .unwrap()
        .parse()
        .unwrap();
    let packages = lock["package"].as_array().unwrap();
    let jj_lib = packages
        .iter()
        .find(|p| p["name"].as_str() == Some("jj-lib"))
        .unwrap();
    jj_lib["version"].as_str().unwrap().to_string()
}

#[test]
fn jj_cli_matches_jj_lib() {
    if std::env::var_os(TEST_JJ_ENV).is_some() {
        // An explicitly chosen jj is allowed to differ from jj-lib.
        return;
    }
    let output = std::process::Command::new(jj_bin())
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success(), "`jj --version` failed");
    // `jj 0.48.0-<commit>` for builds from git, `jj 0.48.0` for releases.
    let stdout = String::from_utf8(output.stdout).unwrap();
    let cli_version = stdout
        .trim()
        .strip_prefix("jj ")
        .and_then(|v| v.split('-').next())
        .unwrap()
        .to_string();
    let lib_version = locked_jj_lib_version();
    assert_eq!(
        cli_version, lib_version,
        "the jj on PATH is {cli_version} but jj-lib is {lib_version}; tests that \
         compare against the jj CLI need the same version. Run `mise run test`, \
         or set {TEST_JJ_ENV} to test against a specific jj."
    );
}

#[test]
fn tests_spawn_jj_through_jj_bin() {
    let needle = concat!("Command::new(", "\"jj\")");
    let mut offenders = Vec::new();
    let mut dirs = vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "rs")
                && std::fs::read_to_string(&path).unwrap().contains(needle)
            {
                offenders.push(path);
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "spawn jj with `Command::new(test_util::jj_bin())` so the pinned/latest \
         jj selection applies: {offenders:?}"
    );
}
