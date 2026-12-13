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

#[derive(Debug, Clone, Deserialize)]
pub struct ExecutorConfig {
    pub command: String,
    #[serde(default)]
    pub base_args: Vec<String>,
    /// Optional flag preceding prompt content (e.g. "-p"); if empty, prompt is passed as a positional argument.
    #[serde(default)]
    pub prompt_flag: String,
    /// Optional flag for resuming a previous session (e.g. "--resume").
    #[serde(default)]
    pub resume_flag: String,
    /// Session ID parser strategy: "claude_stream_json" or "none".
    #[serde(default = "default_session_parser")]
    pub session_parser: String,
    #[serde(default = "default_timeout")]
    pub timeout_secs: u64,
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
