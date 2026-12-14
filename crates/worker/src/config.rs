use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub display_name: String,
    pub hub_ws_url: String,
    pub hub_ws_token_env: String,
    pub work_root: String,
    #[serde(default = "default_git_host")]
    pub default_git_host: String,
    #[serde(default = "default_wrapper_script")]
    pub wrapper_script: String,
    /// Idle seconds before auto-killing an unattached `agent-t-*` tmux session
    /// that has returned to an idle shell prompt (default: 43200 = 12h; 0 disables).
    #[serde(default = "default_idle_kill_session")]
    pub idle_kill_session_secs: u64,
    #[serde(default)]
    pub executors: BTreeMap<String, ExecutorConfig>,
    #[serde(default)]
    pub deploy_targets: BTreeMap<String, DeployTargetConfig>,
}

fn default_git_host() -> String {
    "https://github.com".to_string()
}

fn default_wrapper_script() -> String {
    "/usr/local/bin/agent-run-wrapper.sh".to_string()
}

fn default_idle_kill_session() -> u64 {
    43_200
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExecutorConfig {
    pub command: String,
    /// Execution mode: "oneshot" (default) or "interactive" (persistent TUI + bracketed paste + hook-event).
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(default)]
    pub base_args: Vec<String>,
    /// Optional flag preceding prompt content (e.g. "-p"); used in oneshot mode.
    #[serde(default)]
    pub prompt_flag: String,
    /// Optional flag for resuming a previous session (e.g. "--resume").
    #[serde(default)]
    pub resume_flag: String,
    /// Session ID parser strategy: "claude_stream_json" or "none" (used in oneshot mode).
    #[serde(default = "default_session_parser")]
    pub session_parser: String,
    /// Hook source for interactive mode: "claude" or "codex".
    #[allow(dead_code)]
    #[serde(default)]
    pub hook_source: String,
    /// Seconds to wait after starting a fresh interactive TUI before pasting the first prompt.
    #[serde(default = "default_startup_wait")]
    pub startup_wait_secs: u64,
    /// Idle seconds before auto-hibernating an unattached interactive CLI (0 disables).
    #[serde(default = "default_idle_hibernate")]
    pub idle_hibernate_secs: u64,
    /// Auto-push work_branch after a successful interactive turn.
    #[serde(default = "default_auto_push")]
    pub auto_push: bool,
    #[serde(default = "default_timeout")]
    pub timeout_secs: u64,
}

fn default_mode() -> String {
    "oneshot".to_string()
}

fn default_startup_wait() -> u64 {
    6
}

fn default_idle_hibernate() -> u64 {
    1800
}

fn default_auto_push() -> bool {
    true
}

fn default_session_parser() -> String {
    "none".to_string()
}

fn default_timeout() -> u64 {
    1800
}

#[derive(Debug, Clone, Deserialize)]
pub struct DeployTargetConfig {
    pub repo: String,
    pub deploy_dir: String,
    pub deploy_cmd: String,
    pub health_cmd: Option<String>,
}

impl WorkerConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let raw = fs::read_to_string(path.as_ref())
            .with_context(|| format!("failed to read worker config: {}", path.as_ref().display()))?;
        let cfg: Self = toml::from_str(&raw)?;
        Ok(cfg)
    }

    pub fn resolve_git_url(&self, repo: &str) -> String {
        if repo.starts_with("http://")
            || repo.starts_with("https://")
            || repo.starts_with("ssh://")
            || repo.starts_with("git@")
        {
            repo.to_string()
        } else {
            let host = self.default_git_host.trim_end_matches('/');
            format!("{host}/{repo}.git")
        }
    }

    pub fn deploy_targets_summary(&self) -> BTreeMap<String, Vec<String>> {
        let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (target_name, target_cfg) in &self.deploy_targets {
            map.entry(target_cfg.repo.clone())
                .or_default()
                .push(target_name.clone());
        }
        map
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_toml(extra: &str) -> String {
        format!(
            r#"
worker_id = "w1"
display_name = "Worker 1"
hub_ws_url = "wss://hub.example.com/ws/worker"
hub_ws_token_env = "TOKEN"
work_root = "/tmp/work"
{extra}
"#
        )
    }

    #[test]
    fn idle_kill_session_secs_defaults_to_12_hours() {
        let cfg: WorkerConfig = toml::from_str(&minimal_toml("")).unwrap();
        assert_eq!(cfg.idle_kill_session_secs, 43_200);
    }

    #[test]
    fn idle_kill_session_secs_is_configurable_and_zero_disables() {
        let custom: WorkerConfig =
            toml::from_str(&minimal_toml("idle_kill_session_secs = 7200")).unwrap();
        assert_eq!(custom.idle_kill_session_secs, 7200);

        let disabled: WorkerConfig =
            toml::from_str(&minimal_toml("idle_kill_session_secs = 0")).unwrap();
        assert_eq!(disabled.idle_kill_session_secs, 0);
    }
}
