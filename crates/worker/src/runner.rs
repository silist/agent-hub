use crate::config::WorkerConfig;
use agent_protocol::{DispatchRunPayload, RunFinishedPayload};
use anyhow::{anyhow, Context, Result};
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use tokio::time::{sleep, Duration};

/// Extensible execution backend abstraction (default: TmuxRunner; future: Docker, systemd-run, PTY).
pub trait RunnerBackend: Send + Sync {
    fn list_active_sessions(&self) -> Vec<String>;
    fn session_name(&self, task_id: &str, repo: &str) -> String;
    fn cancel_session(&self, session: &str);
}

#[derive(Debug, Default, Clone)]
pub struct TmuxRunner;

impl RunnerBackend for TmuxRunner {
    fn list_active_sessions(&self) -> Vec<String> {
        let out = Command::new("tmux")
            .args(["list-sessions", "-F", "#{session_name}"])
            .output();
        match out {
            Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
                .lines()
                .filter(|l| l.starts_with("agent-"))
                .map(|s| s.to_string())
                .collect(),
            _ => Vec::new(),
        }
    }

    fn session_name(&self, task_id: &str, repo: &str) -> String {
        let repo_short = repo
            .trim_end_matches(".git")
            .rsplit('/')
            .next()
            .unwrap_or(repo);
        let raw = format!("agent-{task_id}-{repo_short}");
        raw.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .take(40)
            .collect()
    }

    fn cancel_session(&self, session: &str) {
        let _ = Command::new("tmux")
            .args(["send-keys", "-t", session, "C-c"])
            .status();
    }
}

pub async fn execute_run_in_tmux(
    runner: &TmuxRunner,
    cfg: &WorkerConfig,
    req: &DispatchRunPayload,
) -> Result<(String, String, RunFinishedPayload)> {
    let exec_cfg = cfg
        .executors
        .get(&req.executor)
        .ok_or_else(|| anyhow!("unknown executor: {}", req.executor))?;

    let root = PathBuf::from(&cfg.work_root);
    let repos_dir = root.join("repos");
    let worktrees_dir = root.join("worktrees");
    let logs_dir = root.join("logs");
    fs::create_dir_all(&repos_dir)?;
    fs::create_dir_all(&worktrees_dir)?;
    fs::create_dir_all(&logs_dir)?;

    let repo_slug: String = req
        .repo
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let bare_path = repos_dir.join(format!("{repo_slug}.git"));
    let worktree_path = worktrees_dir.join(&req.task_id);
    let log_path = logs_dir.join(format!("{}.log", req.task_id));
    let done_marker = worktree_path.join(format!(".agent-done-{}.json", req.run_id));
    let prompt_file = worktree_path.join(".agent-prompt.md");

    // 1. Ensure bare mirror & isolated worktree
    if !bare_path.exists() {
        let clone_url = cfg.resolve_git_url(&req.repo);
        let out = Command::new("git")
            .args(["clone", "--bare", &clone_url, bare_path.to_str().unwrap()])
            .output()
            .context("git clone --bare failed to spawn")?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(anyhow!(
                "git clone --bare failed for {} ({}): {}",
                req.repo,
                clone_url,
                stderr
            ));
        }
    } else {
        let _ = Command::new("git")
            .args(["-C", bare_path.to_str().unwrap(), "fetch", "--all", "--prune"])
            .status();
    }

    if !worktree_path.exists() {
        let out = Command::new("git")
            .args([
                "-C",
                bare_path.to_str().unwrap(),
                "worktree",
                "add",
                "-B",
                &req.work_branch,
                worktree_path.to_str().unwrap(),
                &req.base_branch,
            ])
            .output()
            .context("git worktree add failed to spawn")?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(anyhow!(
                "git worktree add failed for {} (base={}): {}",
                req.task_id,
                req.base_branch,
                stderr
            ));
        }
    }

    // 2. Write task prompt file
    let prompt_content = format!(
        "# Task {task_id}\n\n## Instructions / Spec\n{spec}\n\n## Collaboration Protocol\n- Repository: `{repo}`, Branch: `{branch}`\n- If you hit ambiguity or need architectural input, call Hub MCP `post_message(task_id=\"{task_id}\", from_client=\"{worker}:{exec}\", to_client=\"{orch}\", kind=\"question\", set_status=\"waiting_input\")` and stop.\n- Do not commit `.agent-prompt.md`, `.agent-stream-*.jsonl`, or `.agent-done-*.json`.\n",
        task_id = req.task_id,
        spec = req.prompt_md,
        repo = req.repo,
        branch = req.work_branch,
        worker = cfg.worker_id,
        exec = req.executor,
        orch = req.orchestrator_id,
    );
    fs::write(&prompt_file, prompt_content)?;
    let _ = fs::remove_file(&done_marker);

    // 3. Create or reuse tmux session
    let session = runner.session_name(&req.task_id, &req.repo);
    let has_session = Command::new("tmux")
        .args(["has-session", "-t", &session])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);

    if !has_session {
        let out = Command::new("tmux")
            .args([
                "new-session",
                "-d",
                "-s",
                &session,
                "-c",
                worktree_path.to_str().unwrap(),
            ])
            .output()
            .context("tmux new-session failed to spawn")?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(anyhow!(
                "failed to create tmux session {session}: {stderr}"
            ));
        }
        let _ = Command::new("tmux")
            .args(["set-option", "-t", &session, "remain-on-exit", "on"])
            .status();
        let _ = Command::new("tmux")
            .args([
                "pipe-pane",
                "-t",
                &session,
                "-o",
                &format!("cat >> {}", log_path.display()),
            ])
            .status();
    }

    // 4. Launch generic run-wrapper.sh inside tmux
    let resume_flag_on = if req.resume { "1" } else { "0" };
    let prev_sid = req.executor_session_id.as_deref().unwrap_or("");
    let verify_cmd = req.verify_cmd.as_deref().unwrap_or("");
    let cmd_line = format!(
        "AGENT_TASK_ID='{}' AGENT_RUN_ID='{}' AGENT_CMD='{}' AGENT_BASE_ARGS='{}' AGENT_PROMPT_FLAG='{}' AGENT_RESUME_FLAG='{}' AGENT_SESSION_PARSER='{}' AGENT_RESUME='{}' AGENT_SESSION_ID='{}' AGENT_BASE_BRANCH='{}' AGENT_WORK_BRANCH='{}' AGENT_VERIFY_CMD='{}' AGENT_DONE_FILE='{}' bash '{}'",
        req.task_id,
        req.run_id,
        exec_cfg.command,
        exec_cfg.base_args.join(" ").replace('\'', "'\\''"),
        exec_cfg.prompt_flag,
        exec_cfg.resume_flag,
        exec_cfg.session_parser,
        resume_flag_on,
        prev_sid,
        req.base_branch,
        req.work_branch,
        verify_cmd.replace('\'', "'\\''"),
        done_marker.display(),
        cfg.wrapper_script,
    );

    Command::new("tmux")
        .args(["send-keys", "-t", &session, &cmd_line, "C-m"])
        .status()
        .context("tmux send-keys failed")?;

    // 5. Wait for done marker file
    let deadline = tokio::time::Instant::now() + Duration::from_secs(exec_cfg.timeout_secs);
    while tokio::time::Instant::now() < deadline {
        if done_marker.exists() {
            let raw = fs::read_to_string(&done_marker)?;
            let parsed: serde_json::Value = serde_json::from_str(&raw)?;
            let exit_code = parsed["exit_code"].as_i64().unwrap_or(1) as i32;
            let status = if exit_code == 0 {
                "succeeded".to_string()
            } else {
                "failed".to_string()
            };
            let log_tail = read_log_tail(&log_path, 8192);
            let finished = RunFinishedPayload {
                run_id: req.run_id.clone(),
                task_id: req.task_id.clone(),
                status,
                exit_code,
                executor_session_id: parsed["executor_session_id"]
                    .as_str()
                    .map(|s| s.to_string()),
                latest_commit: parsed["latest_commit"].as_str().map(|s| s.to_string()),
                diff_summary: parsed["diff_summary"].as_str().map(|s| s.to_string()),
                log_tail,
            };
            return Ok((session, worktree_path.display().to_string(), finished));
        }
        sleep(Duration::from_secs(2)).await;
    }

    runner.cancel_session(&session);
    Ok((
        session,
        worktree_path.display().to_string(),
        RunFinishedPayload {
            run_id: req.run_id.clone(),
            task_id: req.task_id.clone(),
            status: "failed".to_string(),
            exit_code: 124,
            executor_session_id: None,
            latest_commit: None,
            diff_summary: Some("Timed out waiting for executor completion.".to_string()),
            log_tail: read_log_tail(&log_path, 8192),
        },
    ))
}

fn read_log_tail(path: &PathBuf, max_bytes: usize) -> Option<String> {
    let raw = fs::read_to_string(path).ok()?;
    if raw.len() <= max_bytes {
        Some(raw)
    } else {
        let start = raw.ceil_char_boundary(raw.len() - max_bytes);
        Some(raw[start..].to_string())
    }
}
