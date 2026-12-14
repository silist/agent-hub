use crate::config::{ExecutorConfig, WorkerConfig};
use crate::hook::HookTurnEvent;
use agent_protocol::{DispatchRunPayload, LogChunkPayload, RunFinishedPayload, WsEnvelope};
use anyhow::{anyhow, Context, Result};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};

/// Extensible execution backend abstraction (default: TmuxRunner; future: Docker, systemd-run, PTY).
pub trait RunnerBackend: Send + Sync {
    fn list_active_sessions(&self) -> Vec<String>;
    fn session_name(&self, task_id: &str, repo: &str) -> String;
    fn cancel_session(&self, session: &str);
    fn kill_session(&self, session: &str);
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
                .filter(|l| l.starts_with("agent-t-"))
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

    fn kill_session(&self, session: &str) {
        let _ = Command::new("tmux")
            .args(["kill-session", "-t", session])
            .status();
    }
}

fn emit_log_chunk(
    tx: &mpsc::UnboundedSender<String>,
    run_id: &str,
    task_id: &str,
    text: &str,
) {
    let cleaned = strip_ansi(text);
    if cleaned.trim().is_empty() {
        return;
    }
    let payload = LogChunkPayload {
        run_id: run_id.to_string(),
        task_id: task_id.to_string(),
        text: cleaned,
    };
    if let Ok(s) = serde_json::to_string(&WsEnvelope::new(
        "log_chunk",
        serde_json::to_value(&payload).unwrap(),
    )) {
        let _ = tx.send(s);
    }
}

pub fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            match chars.peek() {
                Some('[') => {
                    chars.next();
                    for ch in chars.by_ref() {
                        if ('@'..='~').contains(&ch) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    while let Some(ch) = chars.next() {
                        if ch == '\x07' {
                            break;
                        }
                        if ch == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some('k') => {
                    chars.next();
                    while let Some(ch) = chars.next() {
                        if ch == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
        } else if c != '\r' {
            out.push(c);
        }
    }
    out
}

fn read_new_log_bytes(path: &Path, offset: &mut u64, max_bytes: usize) -> Option<String> {
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len <= *offset {
        return None;
    }
    file.seek(SeekFrom::Start(*offset)).ok()?;
    let to_read = ((len - *offset) as usize).min(max_bytes);
    let mut buf = vec![0u8; to_read];
    let n = file.read(&mut buf).ok()?;
    *offset += n as u64;
    if n == 0 {
        return None;
    }
    Some(String::from_utf8_lossy(&buf[..n]).to_string())
}

pub async fn execute_run_in_tmux(
    runner: &TmuxRunner,
    cfg: &WorkerConfig,
    req: &DispatchRunPayload,
    tx: &mpsc::UnboundedSender<String>,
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
    emit_log_chunk(
        tx,
        &req.run_id,
        &req.task_id,
        &format!("[agent-worker] Syncing repository {}...\n", req.repo),
    );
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
        emit_log_chunk(
            tx,
            &req.run_id,
            &req.task_id,
            &format!(
                "[agent-worker] Creating worktree on branch {} (base {})...\n",
                req.work_branch, req.base_branch
            ),
        );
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
    fs::write(&prompt_file, &prompt_content)?;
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

    if exec_cfg.mode.eq_ignore_ascii_case("interactive") {
        let finished = execute_interactive_in_tmux(
            &session,
            &root,
            &worktree_path,
            exec_cfg,
            req,
            &prompt_content,
            tx,
        )
        .await?;
        return Ok((session, worktree_path.display().to_string(), finished));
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

    let mut log_offset = fs::metadata(&log_path).map(|m| m.len()).unwrap_or(0);
    emit_log_chunk(
        tx,
        &req.run_id,
        &req.task_id,
        &format!(
            "[agent-worker] Launched executor '{}' in tmux session '{}'\n",
            req.executor, session
        ),
    );

    Command::new("tmux")
        .args(["send-keys", "-t", &session, &cmd_line, "C-m"])
        .status()
        .context("tmux send-keys failed")?;

    // 5. Wait for done marker file while streaming live log chunks to Hub
    let deadline = tokio::time::Instant::now() + Duration::from_secs(exec_cfg.timeout_secs);
    while tokio::time::Instant::now() < deadline {
        if let Some(chunk) = read_new_log_bytes(&log_path, &mut log_offset, 4096) {
            emit_log_chunk(tx, &req.run_id, &req.task_id, &chunk);
        }
        if done_marker.exists() {
            if let Some(chunk) = read_new_log_bytes(&log_path, &mut log_offset, 8192) {
                emit_log_chunk(tx, &req.run_id, &req.task_id, &chunk);
            }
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
    let raw = strip_ansi(&fs::read_to_string(path).ok()?);
    if raw.len() <= max_bytes {
        Some(raw)
    } else {
        let start = raw.ceil_char_boundary(raw.len() - max_bytes);
        Some(raw[start..].to_string())
    }
}

pub fn is_shell_command(cmd: &str) -> bool {
    let base = cmd
        .trim()
        .rsplit('/')
        .next()
        .unwrap_or(cmd.trim())
        .trim_start_matches('-');
    matches!(base, "bash" | "zsh" | "sh" | "fish" | "dash" | "ash" | "")
}

fn tmux_pane_info(session: &str) -> Option<(String, String, String)> {
    let out = Command::new("tmux")
        .args([
            "display-message",
            "-p",
            "-t",
            session,
            "#{session_attached}\t#{pane_current_command}\t#{pane_in_mode}",
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let line = String::from_utf8_lossy(&out.stdout);
    let parts: Vec<&str> = line.trim_end_matches('\n').split('\t').collect();
    if parts.len() != 3 {
        return None;
    }
    Some((
        parts[0].to_string(),
        parts[1].to_string(),
        parts[2].to_string(),
    ))
}

fn tmux_bracketed_paste(session: &str, buf_name: &str, text: &str) -> Result<()> {
    let mut child = Command::new("tmux")
        .args(["load-buffer", "-b", buf_name, "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to spawn tmux load-buffer")?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(text.as_bytes())?;
    }
    let out = child.wait_with_output()?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(anyhow!("tmux load-buffer failed: {stderr}"));
    }

    let paste_out = Command::new("tmux")
        .args(["paste-buffer", "-p", "-b", buf_name, "-t", session, "-d"])
        .output()
        .context("failed to run tmux paste-buffer")?;
    if !paste_out.status.success() {
        let stderr = String::from_utf8_lossy(&paste_out.stderr).trim().to_string();
        return Err(anyhow!("tmux paste-buffer failed: {stderr}"));
    }
    Ok(())
}

fn shell_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

fn capture_pane_tail(session: &str, lines: i32) -> Option<String> {
    let out = Command::new("tmux")
        .args([
            "capture-pane",
            "-pt",
            session,
            "-S",
            &format!("-{lines}"),
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

fn git_output(worktree: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(worktree)
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

async fn execute_interactive_in_tmux(
    session: &str,
    work_root: &Path,
    worktree_path: &Path,
    exec_cfg: &ExecutorConfig,
    req: &DispatchRunPayload,
    prompt_content: &str,
    tx: &mpsc::UnboundedSender<String>,
) -> Result<RunFinishedPayload> {
    let events_dir = work_root.join("events");
    fs::create_dir_all(&events_dir)?;
    let event_file = events_dir.join(format!("{}.event.json", req.task_id));
    let active_run_file = events_dir.join(format!("{}.active_run", req.task_id));

    let _ = fs::remove_file(&event_file);
    fs::write(&active_run_file, &req.run_id)?;

    // Process liveness guard: never paste instructions into a bare shell
    let (_, current_cmd, in_mode) = tmux_pane_info(session)
        .ok_or_else(|| anyhow!("unable to inspect tmux pane for session {session}"))?;
    if in_mode == "1" {
        let _ = Command::new("tmux")
            .args(["send-keys", "-t", session, "q"])
            .status();
        sleep(Duration::from_millis(200)).await;
    }

    let mut launched_fresh = false;
    if is_shell_command(&current_cmd) {
        let mut cmd_parts = vec![
            format!("AGENT_HUB_TASK_ID={}", shell_single_quote(&req.task_id)),
            format!(
                "AGENT_HUB_EVENT_DIR={}",
                shell_single_quote(&events_dir.display().to_string())
            ),
            shell_single_quote(&exec_cfg.command),
        ];
        let mut skip_next = false;
        for arg in &exec_cfg.base_args {
            if skip_next {
                skip_next = false;
                continue;
            }
            match arg.as_str() {
                "--output-format" | "--input-format" => {
                    skip_next = true;
                }
                "--verbose" | "-p" | "--print" => {}
                other => cmd_parts.push(shell_single_quote(other)),
            }
        }
        if req.resume && !exec_cfg.resume_flag.is_empty() {
            if let Some(sid) = req.executor_session_id.as_deref() {
                if !sid.trim().is_empty() {
                    cmd_parts.push(shell_single_quote(&exec_cfg.resume_flag));
                    cmd_parts.push(shell_single_quote(sid));
                }
            }
        }
        let launch_line = cmd_parts.join(" ");
        Command::new("tmux")
            .args(["send-keys", "-t", session, &launch_line, "C-m"])
            .status()
            .context("failed to launch interactive CLI in tmux")?;
        launched_fresh = true;
    }

    if launched_fresh {
        sleep(Duration::from_secs(exec_cfg.startup_wait_secs.max(2))).await;
        // Verify CLI actually stayed alive after launch
        if let Some((_, post_cmd, _)) = tmux_pane_info(session) {
            if is_shell_command(&post_cmd) {
                let _ = fs::remove_file(&active_run_file);
                return Ok(RunFinishedPayload {
                    run_id: req.run_id.clone(),
                    task_id: req.task_id.clone(),
                    status: "failed".to_string(),
                    exit_code: 1,
                    executor_session_id: req.executor_session_id.clone(),
                    latest_commit: git_output(worktree_path, &["rev-parse", "HEAD"]),
                    diff_summary: None,
                    log_tail: capture_pane_tail(session, 60)
                        .or_else(|| Some("Interactive CLI exited immediately after launch.".to_string())),
                });
            }
        }
    }

    // Inject instruction via bracketed paste + Enter (same proven pattern as agent-relay)
    let buf_name = format!("agent-hub-{}", req.task_id);
    tmux_bracketed_paste(session, &buf_name, prompt_content)?;
    sleep(Duration::from_millis(400)).await;
    Command::new("tmux")
        .args(["send-keys", "-t", session, "Enter"])
        .status()
        .context("tmux send-keys Enter failed")?;

    emit_log_chunk(
        tx,
        &req.run_id,
        &req.task_id,
        &format!(
            "[agent-worker] Injected instruction into interactive tmux session '{}'\n",
            session
        ),
    );

    // Wait for Stop / notify hook event while streaming periodic pane progress
    let deadline = tokio::time::Instant::now() + Duration::from_secs(exec_cfg.timeout_secs);
    let mut last_snapshot = String::new();
    let mut poll_count: u32 = 0;
    while tokio::time::Instant::now() < deadline {
        poll_count = poll_count.wrapping_add(1);
        if poll_count % 4 == 0 {
            if let Some(snap) = capture_pane_tail(session, 25) {
                if snap != last_snapshot {
                    let tail_preview = snap.lines().rev().take(8).collect::<Vec<_>>().into_iter().rev().collect::<Vec<_>>().join("\n");
                    emit_log_chunk(
                        tx,
                        &req.run_id,
                        &req.task_id,
                        &format!("[live snapshot]\n{tail_preview}\n"),
                    );
                    last_snapshot = snap;
                }
            }
        }
        if event_file.exists() {
            let raw = fs::read_to_string(&event_file)?;
            let _ = fs::remove_file(&event_file);
            let _ = fs::remove_file(&active_run_file);
            let ev: HookTurnEvent = serde_json::from_str(&raw)?;

            let mut exit_code = 0;
            let mut log_body = ev.text;

            if let Some(verify_cmd) = req.verify_cmd.as_deref() {
                if !verify_cmd.trim().is_empty() {
                    let vout = Command::new("bash")
                        .args(["-lc", verify_cmd])
                        .current_dir(worktree_path)
                        .output();
                    match vout {
                        Ok(o) => {
                            if !o.status.success() {
                                exit_code = o.status.code().unwrap_or(1);
                                let combined = format!(
                                    "{}\n{}",
                                    String::from_utf8_lossy(&o.stdout),
                                    String::from_utf8_lossy(&o.stderr)
                                );
                                log_body.push_str(&format!(
                                    "\n\n[verify_cmd failed (exit={exit_code})]\n{}",
                                    combined.trim()
                                ));
                            }
                        }
                        Err(e) => {
                            exit_code = 1;
                            log_body.push_str(&format!("\n\n[verify_cmd spawn error: {e}]"));
                        }
                    }
                }
            }

            if exit_code == 0 && exec_cfg.auto_push && !req.work_branch.is_empty() {
                let _ = Command::new("git")
                    .arg("-C")
                    .arg(worktree_path)
                    .args(["push", "-u", "origin", &req.work_branch])
                    .output();
            }

            let latest_commit = git_output(worktree_path, &["rev-parse", "HEAD"]);
            let diff_summary = git_output(
                worktree_path,
                &["diff", "--stat", &format!("{}...HEAD", req.base_branch)],
            );
            let sid = ev.session_id.or_else(|| req.executor_session_id.clone());

            return Ok(RunFinishedPayload {
                run_id: req.run_id.clone(),
                task_id: req.task_id.clone(),
                status: if exit_code == 0 {
                    "succeeded".to_string()
                } else {
                    "failed".to_string()
                },
                exit_code,
                executor_session_id: sid,
                latest_commit,
                diff_summary,
                log_tail: Some(log_body),
            });
        }

        // Detect unexpected interactive CLI crash back to shell
        if let Some((_, cur_cmd, _)) = tmux_pane_info(session) {
            if is_shell_command(&cur_cmd) {
                let _ = fs::remove_file(&active_run_file);
                return Ok(RunFinishedPayload {
                    run_id: req.run_id.clone(),
                    task_id: req.task_id.clone(),
                    status: "failed".to_string(),
                    exit_code: 1,
                    executor_session_id: req.executor_session_id.clone(),
                    latest_commit: git_output(worktree_path, &["rev-parse", "HEAD"]),
                    diff_summary: None,
                    log_tail: capture_pane_tail(session, 60)
                        .or_else(|| Some("Interactive CLI exited before emitting hook event.".to_string())),
                });
            }
        }

        sleep(Duration::from_millis(1500)).await;
    }

    let _ = fs::remove_file(&active_run_file);
    Ok(RunFinishedPayload {
        run_id: req.run_id.clone(),
        task_id: req.task_id.clone(),
        status: "failed".to_string(),
        exit_code: 124,
        executor_session_id: req.executor_session_id.clone(),
        latest_commit: git_output(worktree_path, &["rev-parse", "HEAD"]),
        diff_summary: Some("Timed out waiting for interactive hook event.".to_string()),
        log_tail: capture_pane_tail(session, 60),
    })
}

/// Gracefully exits an idle, unattached interactive CLI inside tmux to reclaim RAM.
/// Next dispatch will seamlessly resurrect the session via `--resume <session_id>`.
pub fn hibernate_session_if_idle(session: &str) -> bool {
    let Some((attached, cmd, _)) = tmux_pane_info(session) else {
        return false;
    };
    if attached != "0" || is_shell_command(&cmd) {
        return false;
    }
    let _ = Command::new("tmux")
        .args(["send-keys", "-t", session, "/exit", "Enter"])
        .status();
    true
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TmuxSessionSnapshot {
    pub name: String,
    pub attached: u32,
    pub activity_epoch: u64,
    pub all_panes_idle_shell: bool,
}

/// Parses `tmux list-panes -a -F "#{session_name}\t#{session_attached}\t#{session_activity}\t#{pane_current_command}\t#{pane_dead}"`
/// and aggregates pane state per managed `agent-t-*` tmux session.
pub fn parse_tmux_panes_snapshot(stdout: &str) -> Vec<TmuxSessionSnapshot> {
    let mut by_session: BTreeMap<String, TmuxSessionSnapshot> = BTreeMap::new();
    for line in stdout.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() != 5 {
            continue;
        }
        let name = parts[0].trim();
        if !name.starts_with("agent-t-") {
            continue;
        }
        let attached = parts[1].trim().parse::<u32>().unwrap_or(1);
        let activity_epoch = parts[2].trim().parse::<u64>().unwrap_or(0);
        let pane_cmd = parts[3];
        let pane_dead = parts[4].trim() == "1";
        let pane_idle_shell = pane_dead || is_shell_command(pane_cmd);

        by_session
            .entry(name.to_string())
            .and_modify(|entry| {
                entry.attached = entry.attached.max(attached);
                entry.activity_epoch = entry.activity_epoch.max(activity_epoch);
                entry.all_panes_idle_shell &= pane_idle_shell;
            })
            .or_insert(TmuxSessionSnapshot {
                name: name.to_string(),
                attached,
                activity_epoch,
                all_panes_idle_shell: pane_idle_shell,
            });
    }
    by_session.into_values().collect()
}

/// Lists all Agent Hub managed (`agent-t-*`) tmux sessions with attach/activity/pane state.
pub fn list_managed_tmux_sessions() -> Vec<TmuxSessionSnapshot> {
    let out = Command::new("tmux")
        .args([
            "list-panes",
            "-a",
            "-F",
            "#{session_name}\t#{session_attached}\t#{session_activity}\t#{pane_current_command}\t#{pane_dead}",
        ])
        .output();
    match out {
        Ok(o) if o.status.success() => {
            parse_tmux_panes_snapshot(&String::from_utf8_lossy(&o.stdout))
        }
        _ => Vec::new(),
    }
}

/// Tracks managed tmux sessions and selects unattached idle-shell sessions
/// that have remained idle for at least `idle_kill_secs`.
#[derive(Debug, Default)]
pub struct IdleShellCleanupTracker {
    last_busy_epoch: HashMap<String, u64>,
}

impl IdleShellCleanupTracker {
    pub fn select_sessions_to_kill(
        &mut self,
        sessions: &[TmuxSessionSnapshot],
        active_sessions: &HashSet<String>,
        now_epoch: u64,
        idle_kill_secs: u64,
    ) -> Vec<String> {
        if idle_kill_secs == 0 {
            self.last_busy_epoch.clear();
            return Vec::new();
        }

        let live_names: HashSet<&str> = sessions.iter().map(|s| s.name.as_str()).collect();
        self.last_busy_epoch
            .retain(|name, _| live_names.contains(name.as_str()));

        let mut to_kill = Vec::new();
        for s in sessions {
            if active_sessions.contains(&s.name) || s.attached > 0 || !s.all_panes_idle_shell {
                self.last_busy_epoch.insert(s.name.clone(), now_epoch);
                continue;
            }

            let last_active = s
                .activity_epoch
                .max(self.last_busy_epoch.get(&s.name).copied().unwrap_or(0));
            if last_active == 0 {
                self.last_busy_epoch.insert(s.name.clone(), now_epoch);
                continue;
            }

            if now_epoch.saturating_sub(last_active) >= idle_kill_secs {
                to_kill.push(s.name.clone());
            }
        }
        to_kill
    }

    pub fn forget(&mut self, session: &str) {
        self.last_busy_epoch.remove(session);
    }
}

/// Re-verifies right before killing that the tmux session is still unattached and
/// every pane is at an idle shell (or dead), preventing TOCTOU races with manual attach.
pub fn kill_session_if_idle_shell(session: &str) -> bool {
    let list_target = format!("={session}:");
    let kill_target = format!("={session}");
    let out = Command::new("tmux")
        .args([
            "list-panes",
            "-s",
            "-t",
            &list_target,
            "-F",
            "#{session_attached}\t#{pane_current_command}\t#{pane_dead}",
        ])
        .output();
    let Ok(o) = out else {
        return false;
    };
    if !o.status.success() {
        return false;
    }

    let stdout = String::from_utf8_lossy(&o.stdout);
    let mut saw_pane = false;
    for line in stdout.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() != 3 {
            return false;
        }
        saw_pane = true;
        let attached = parts[0].trim().parse::<u32>().unwrap_or(1);
        let pane_cmd = parts[1];
        let pane_dead = parts[2].trim() == "1";
        if attached > 0 || (!pane_dead && !is_shell_command(pane_cmd)) {
            return false;
        }
    }
    if !saw_pane {
        return false;
    }

    Command::new("tmux")
        .args(["kill-session", "-t", &kill_target])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_ansi_escape_codes() {
        let raw = "\x1b[1m\x1b[34m#\x1b[00m hello\r\n\x1b]2;title\x1b\\world";
        assert_eq!(strip_ansi(raw), "# hello\nworld");
    }

    #[test]
    fn detects_common_shells() {
        assert!(is_shell_command("zsh"));
        assert!(is_shell_command("-zsh"));
        assert!(is_shell_command("/bin/bash"));
        assert!(is_shell_command("-bash"));
        assert!(is_shell_command(""));
        assert!(!is_shell_command("claude"));
        assert!(!is_shell_command("node"));
    }

    #[test]
    fn parses_managed_tmux_panes_and_aggregates_multi_pane_sessions() {
        let raw = "personal-work\t0\t1000\tzsh\t0
agent-t-1-repo\t0\t1000\tzsh\t0
agent-t-2-repo\t0\t1000\tbash\t0
agent-t-2-repo\t0\t1050\tvim\t0
agent-t-3-repo\t1\t2000\tbash\t0
agent-t-4-repo\t0\t1500\tclaude\t1
";

        let snaps = parse_tmux_panes_snapshot(raw);
        assert_eq!(snaps.len(), 4);

        assert_eq!(snaps[0].name, "agent-t-1-repo");
        assert_eq!(snaps[0].attached, 0);
        assert_eq!(snaps[0].activity_epoch, 1000);
        assert!(snaps[0].all_panes_idle_shell);

        assert_eq!(snaps[1].name, "agent-t-2-repo");
        assert_eq!(snaps[1].activity_epoch, 1050);
        assert!(!snaps[1].all_panes_idle_shell);

        assert_eq!(snaps[2].name, "agent-t-3-repo");
        assert_eq!(snaps[2].attached, 1);
        assert!(snaps[2].all_panes_idle_shell);

        // Dead pane with remain-on-exit counts as idle shell
        assert_eq!(snaps[3].name, "agent-t-4-repo");
        assert!(snaps[3].all_panes_idle_shell);

        // Unparseable attached field fails closed (treated as attached = 1)
        let bad_attached = parse_tmux_panes_snapshot("agent-t-5-repo\t?\t1000\tzsh\t0\n");
        assert_eq!(bad_attached.len(), 1);
        assert_eq!(bad_attached[0].attached, 1);
    }

    #[test]
    fn idle_shell_cleanup_respects_ttl_attach_active_runs_and_disable() {
        let mut tracker = IdleShellCleanupTracker::default();
        let ttl = 43_200; // 12h
        let now = 100_000;

        let sessions = vec![
            // Idle > 12h, unattached, shell -> should kill (works even across worker restart)
            TmuxSessionSnapshot {
                name: "agent-t-old-repo".to_string(),
                attached: 0,
                activity_epoch: now - ttl - 10,
                all_panes_idle_shell: true,
            },
            // Idle < 12h -> keep
            TmuxSessionSnapshot {
                name: "agent-t-fresh-repo".to_string(),
                attached: 0,
                activity_epoch: now - 3600,
                all_panes_idle_shell: true,
            },
            // Attached even though activity_epoch is old -> keep & reset clock
            TmuxSessionSnapshot {
                name: "agent-t-attached-repo".to_string(),
                attached: 1,
                activity_epoch: now - ttl - 100,
                all_panes_idle_shell: true,
            },
            // Running CLI process -> keep
            TmuxSessionSnapshot {
                name: "agent-t-busy-repo".to_string(),
                attached: 0,
                activity_epoch: now - ttl - 100,
                all_panes_idle_shell: false,
            },
            // In-flight worker run -> keep
            TmuxSessionSnapshot {
                name: "agent-t-active-repo".to_string(),
                attached: 0,
                activity_epoch: now - ttl - 100,
                all_panes_idle_shell: true,
            },
        ];

        let active: HashSet<String> = ["agent-t-active-repo".to_string()].into_iter().collect();
        let to_kill = tracker.select_sessions_to_kill(&sessions, &active, now, ttl);
        assert_eq!(to_kill, vec!["agent-t-old-repo".to_string()]);

        // After read-only attach detaches, session should NOT be killed immediately
        let after_detach = vec![TmuxSessionSnapshot {
            name: "agent-t-attached-repo".to_string(),
            attached: 0,
            activity_epoch: now - ttl - 100,
            all_panes_idle_shell: true,
        }];
        let to_kill_soon =
            tracker.select_sessions_to_kill(&after_detach, &HashSet::new(), now + 60, ttl);
        assert!(to_kill_soon.is_empty());

        // Once full TTL elapses after detach, it becomes eligible
        let to_kill_later =
            tracker.select_sessions_to_kill(&after_detach, &HashSet::new(), now + ttl, ttl);
        assert_eq!(to_kill_later, vec!["agent-t-attached-repo".to_string()]);

        // ttl == 0 disables cleanup completely
        let disabled = tracker.select_sessions_to_kill(&after_detach, &HashSet::new(), now + ttl, 0);
        assert!(disabled.is_empty());
    }
}
