mod config;
mod deploy;
mod hook;
mod runner;

use agent_protocol::{
    CancelRunPayload, DispatchDeployPayload, DispatchRunPayload, RunFinishedPayload,
    RunStartedPayload, WorkerHeartbeatPayload, WorkerRegisterPayload, WsEnvelope,
};
use anyhow::Result;
use config::WorkerConfig;
use futures_util::{SinkExt, StreamExt};
use runner::{RunnerBackend, TmuxRunner};
use std::collections::{HashMap, HashSet};
use std::env;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, Mutex};
use tokio::time::{interval, sleep, Duration};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

fn init_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn main() -> Result<()> {
    let cli_args: Vec<String> = env::args().collect();
    if cli_args.get(1).map(|s| s.as_str()) == Some("hook-event") {
        let code = hook::handle_hook_event_cli(&cli_args[2..]);
        std::process::exit(code);
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async_main())
}

async fn async_main() -> Result<()> {
    init_crypto_provider();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "agent_worker=info".into()),
        )
        .init();

    let cfg_path = env::args()
        .nth(1)
        .unwrap_or_else(|| "/etc/agent-hub/agent-worker.toml".to_string());
    let cfg = Arc::new(WorkerConfig::load(&cfg_path)?);
    let runner = Arc::new(TmuxRunner);
    let token = env::var(&cfg.hub_ws_token_env).unwrap_or_default();
    let seen_runs: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let in_flight_runs: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let active_handles: Arc<Mutex<HashMap<String, (String, tokio::task::JoinHandle<()>)>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let active_sessions: Arc<std::sync::Mutex<HashMap<String, usize>>> =
        Arc::new(std::sync::Mutex::new(HashMap::new()));
    let idle_sessions: Arc<Mutex<HashMap<String, (Instant, u64)>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // Background reaper:
    // 1) Auto-hibernates unattached idle interactive CLIs to reclaim RAM.
    // 2) Auto-kills unattached `agent-t-*` tmux sessions that have returned to an idle shell
    //    prompt for >= `cfg.idle_kill_session_secs` (default 12h; 0 disables).
    let reaper_idle = idle_sessions.clone();
    let reaper_active_sessions = active_sessions.clone();
    let idle_kill_session_secs = cfg.idle_kill_session_secs;
    tokio::spawn(async move {
        let mut tick = interval(Duration::from_secs(60));
        let mut shell_cleanup = runner::IdleShellCleanupTracker::default();
        loop {
            tick.tick().await;
            let mut due = Vec::new();
            {
                let guard = reaper_idle.lock().await;
                let now = Instant::now();
                for (sess, (since, limit_secs)) in guard.iter() {
                    if *limit_secs > 0 && now.duration_since(*since).as_secs() >= *limit_secs {
                        due.push(sess.clone());
                    }
                }
            }
            for sess in due {
                let sess_for_hib = sess.clone();
                let hibernated = tokio::task::spawn_blocking(move || {
                    runner::hibernate_session_if_idle(&sess_for_hib)
                })
                .await
                .unwrap_or(false);
                if hibernated {
                    info!("Auto-hibernated idle interactive session: {sess}");
                    reaper_idle.lock().await.remove(&sess);
                }
            }

            if idle_kill_session_secs > 0 {
                let active_snapshot: HashSet<String> = reaper_active_sessions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .cloned()
                    .collect();
                let now_epoch = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                let sessions = tokio::task::spawn_blocking(runner::list_managed_tmux_sessions)
                    .await
                    .unwrap_or_default();
                let to_kill = shell_cleanup.select_sessions_to_kill(
                    &sessions,
                    &active_snapshot,
                    now_epoch,
                    idle_kill_session_secs,
                );
                for sess in to_kill {
                    // Re-check active_sessions right before killing to prevent dispatch-vs-kill TOCTOU
                    let still_active = reaper_active_sessions
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .contains_key(&sess);
                    if still_active {
                        continue;
                    }
                    let sess_for_kill = sess.clone();
                    let killed = tokio::task::spawn_blocking(move || {
                        runner::kill_session_if_idle_shell(&sess_for_kill)
                    })
                    .await
                    .unwrap_or(false);
                    if killed {
                        info!(
                            "Auto-killed idle shell tmux session (idle >= {}s): {sess}",
                            idle_kill_session_secs
                        );
                        shell_cleanup.forget(&sess);
                        reaper_idle.lock().await.remove(&sess);
                    }
                }
            }
        }
    });

    // Persistent reconnect-safe outbox for task lifecycle events (run_started, log_chunk,
    // run_finished, deploy_finished) so transient WebSocket drops never lose callbacks.
    let (outbox_tx, mut outbox_rx) = mpsc::unbounded_channel::<String>();
    let mut pending_retry: Option<String> = None;

    let mut backoff = 1u64;
    loop {
        info!("Connecting to Hub WebSocket: {}", cfg.hub_ws_url);
        let mut req = cfg.hub_ws_url.clone().into_client_request()?;
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {token}").parse().unwrap(),
        );

        match tokio_tungstenite::connect_async(req).await {
            Ok((ws_stream, _)) => {
                backoff = 1;
                info!("Connected to Hub as worker '{}'", cfg.worker_id);
                let (mut sink, mut stream) = ws_stream.split();

                // Always register first on every fresh connection
                let reg = WorkerRegisterPayload {
                    worker_id: cfg.worker_id.clone(),
                    display_name: cfg.display_name.clone(),
                    executors: cfg.executors.keys().cloned().collect(),
                    deploy_targets: cfg.deploy_targets_summary(),
                    active_sessions: runner.list_active_sessions(),
                };
                let reg_msg = serde_json::to_string(&WsEnvelope::new(
                    "register",
                    serde_json::to_value(&reg)?,
                ))?;
                if sink.send(Message::Text(reg_msg.into())).await.is_err() {
                    warn!("Failed to send register frame; reconnecting...");
                    sleep(Duration::from_secs(backoff)).await;
                    backoff = (backoff * 2).min(30);
                    continue;
                }

                // Flush any message whose send failed on the previous connection
                if let Some(retry_msg) = pending_retry.take() {
                    if sink.send(Message::Text(retry_msg.clone().into())).await.is_err() {
                        pending_retry = Some(retry_msg);
                        warn!("Failed to resend queued event after reconnect; retrying...");
                        sleep(Duration::from_secs(backoff)).await;
                        backoff = (backoff * 2).min(30);
                        continue;
                    }
                }

                // Per-connection heartbeat channel (never buffered across disconnects)
                let (hb_tx, mut hb_rx) = mpsc::unbounded_channel::<String>();
                let hb_wid = cfg.worker_id.clone();
                let hb_runner = runner.clone();
                let hb_in_flight = in_flight_runs.clone();
                let hb_handle = tokio::spawn(async move {
                    let mut tick = interval(Duration::from_secs(30));
                    loop {
                        tick.tick().await;
                        let sessions = hb_runner.list_active_sessions();
                        let active_count = hb_in_flight.lock().await.len() as i64;
                        let hb = WorkerHeartbeatPayload {
                            worker_id: hb_wid.clone(),
                            active_runs: active_count,
                            active_sessions: sessions,
                            load_avg: None,
                        };
                        if let Ok(s) = serde_json::to_string(&WsEnvelope::new(
                            "heartbeat",
                            serde_json::to_value(&hb).unwrap(),
                        )) {
                            if hb_tx.send(s).is_err() {
                                break;
                            }
                        }
                    }
                });

                let mut ping_tick = interval(Duration::from_secs(25));
                ping_tick.tick().await;

                loop {
                    tokio::select! {
                        Some(msg_str) = outbox_rx.recv() => {
                            if sink.send(Message::Text(msg_str.clone().into())).await.is_err() {
                                pending_retry = Some(msg_str);
                                break;
                            }
                        }
                        Some(hb_str) = hb_rx.recv() => {
                            if sink.send(Message::Text(hb_str.into())).await.is_err() {
                                break;
                            }
                        }
                        _ = ping_tick.tick() => {
                            if sink.send(Message::Ping(Vec::new().into())).await.is_err() {
                                break;
                            }
                        }
                        maybe = stream.next() => {
                            let Some(Ok(msg)) = maybe else { break; };
                            match msg {
                                Message::Text(txt) => {
                                    if let Ok(env) = serde_json::from_str::<WsEnvelope>(&txt) {
                                        handle_hub_command(
                                            env,
                                            cfg.clone(),
                                            runner.clone(),
                                            outbox_tx.clone(),
                                            seen_runs.clone(),
                                            in_flight_runs.clone(),
                                            active_handles.clone(),
                                            active_sessions.clone(),
                                            idle_sessions.clone(),
                                        ).await;
                                    }
                                }
                                Message::Ping(data) => {
                                    if sink.send(Message::Pong(data)).await.is_err() {
                                        break;
                                    }
                                }
                                Message::Pong(_) => {}
                                Message::Close(_) => break,
                                _ => {}
                            }
                        }
                    }
                }
                hb_handle.abort();
                warn!("Disconnected from Hub; reconnecting...");
            }
            Err(e) => {
                error!("WebSocket connect error: {e}; retrying in {backoff}s");
            }
        }
        sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(30);
    }
}

async fn handle_hub_command(
    env: WsEnvelope,
    cfg: Arc<WorkerConfig>,
    runner: Arc<TmuxRunner>,
    tx: mpsc::UnboundedSender<String>,
    seen_runs: Arc<Mutex<HashSet<String>>>,
    in_flight_runs: Arc<Mutex<HashSet<String>>>,
    active_handles: Arc<Mutex<HashMap<String, (String, tokio::task::JoinHandle<()>)>>>,
    active_sessions: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    idle_sessions: Arc<Mutex<HashMap<String, (Instant, u64)>>>,
) {
    match env.msg_type.as_str() {
        "dispatch_run" => {
            if let Ok(req) = serde_json::from_value::<DispatchRunPayload>(env.payload) {
                let mut seen = seen_runs.lock().await;
                if !seen.insert(req.run_id.clone()) {
                    warn!("Duplicate run_id ignored: {}", req.run_id);
                    return;
                }
                drop(seen);

                let session = runner.session_name(&req.task_id, &req.repo);
                let started = RunStartedPayload {
                    run_id: req.run_id.clone(),
                    task_id: req.task_id.clone(),
                    runner_session: session,
                    worktree_path: format!("{}/worktrees/{}", cfg.work_root, req.task_id),
                };
                if let Ok(s) = serde_json::to_string(&WsEnvelope::new(
                    "run_started",
                    serde_json::to_value(&started).unwrap(),
                )) {
                    let _ = tx.send(s);
                }

                let session_for_idle = started.runner_session.clone();
                let session_guard = ActiveSessionGuard::acquire(
                    active_sessions.clone(),
                    started.runner_session.clone(),
                );
                idle_sessions.lock().await.remove(&session_for_idle);
                in_flight_runs.lock().await.insert(req.run_id.clone());
                let idle_tracker = idle_sessions.clone();
                let in_flight_tracker = in_flight_runs.clone();
                let handles_tracker = active_handles.clone();
                let task_id_key = req.task_id.clone();
                let run_id_key = req.run_id.clone();
                let handle = tokio::spawn(async move {
                    let _session_guard = session_guard;
                    let hibernate_secs = cfg
                        .executors
                        .get(&req.executor)
                        .filter(|e| e.mode.eq_ignore_ascii_case("interactive"))
                        .map(|e| e.idle_hibernate_secs)
                        .unwrap_or(0);
                    let run_result = runner::execute_run_in_tmux(&runner, &cfg, &req, &tx).await;
                    in_flight_tracker.lock().await.remove(&req.run_id);
                    handles_tracker.lock().await.remove(&req.task_id);
                    match run_result {
                        Ok((sess, _wt, finished)) => {
                            if hibernate_secs > 0 {
                                idle_tracker
                                    .lock()
                                    .await
                                    .insert(sess, (Instant::now(), hibernate_secs));
                            }
                            if let Ok(s) = serde_json::to_string(&WsEnvelope::new(
                                "run_finished",
                                serde_json::to_value(&finished).unwrap(),
                            )) {
                                let _ = tx.send(s);
                            }
                        }
                        Err(e) => {
                            error!("execute_run_in_tmux failed: {e:#}");
                            let failed = RunFinishedPayload {
                                run_id: req.run_id.clone(),
                                task_id: req.task_id.clone(),
                                status: "failed".to_string(),
                                exit_code: -1,
                                executor_session_id: None,
                                latest_commit: None,
                                diff_summary: None,
                                log_tail: Some(format!("[agent-worker] preflight/execution error: {e:#}")),
                            };
                            if let Ok(s) = serde_json::to_string(&WsEnvelope::new(
                                "run_finished",
                                serde_json::to_value(&failed).unwrap(),
                            )) {
                                let _ = tx.send(s);
                            }
                        }
                    }
                });
                active_handles
                    .lock()
                    .await
                    .insert(task_id_key, (run_id_key, handle));
            }
        }
        "cancel_run" => {
            if let Ok(req) = serde_json::from_value::<CancelRunPayload>(env.payload) {
                info!(
                    "Cancelling task {} (session={}, kill_session={})",
                    req.task_id, req.runner_session, req.kill_session
                );
                if let Some((old_run_id, h)) = active_handles.lock().await.remove(&req.task_id) {
                    h.abort();
                    in_flight_runs.lock().await.remove(&old_run_id);
                }
                if !req.run_id.is_empty() {
                    in_flight_runs.lock().await.remove(&req.run_id);
                }
                idle_sessions.lock().await.remove(&req.runner_session);
                let events_dir = std::path::PathBuf::from(&cfg.work_root).join("events");
                let _ = std::fs::remove_file(events_dir.join(format!("{}.active_run", req.task_id)));
                let _ = std::fs::remove_file(events_dir.join(format!("{}.event.json", req.task_id)));
                if req.kill_session {
                    runner.kill_session(&req.runner_session);
                } else {
                    runner.cancel_session(&req.runner_session);
                }
            }
        }
        "dispatch_deploy" => {
            if let Ok(req) = serde_json::from_value::<DispatchDeployPayload>(env.payload) {
                tokio::task::spawn_blocking(move || {
                    let finished = deploy::execute_whitelisted_deploy(&cfg, &req);
                    if let Ok(s) = serde_json::to_string(&WsEnvelope::new(
                        "deploy_finished",
                        serde_json::to_value(&finished).unwrap(),
                    )) {
                        let _ = tx.send(s);
                    }
                });
            }
        }
        _ => {}
    }
}

struct ActiveSessionGuard {
    sessions: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    session: String,
}

impl ActiveSessionGuard {
    fn acquire(sessions: Arc<std::sync::Mutex<HashMap<String, usize>>>, session: String) -> Self {
        {
            let mut guard = sessions.lock().unwrap_or_else(|e| e.into_inner());
            *guard.entry(session.clone()).or_insert(0) += 1;
        }
        Self { sessions, session }
    }
}

impl Drop for ActiveSessionGuard {
    fn drop(&mut self) {
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = guard.get_mut(&self.session) {
            if *count <= 1 {
                guard.remove(&self.session);
            } else {
                *count -= 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rustls_client_config_initializes_without_panic() {
        init_crypto_provider();
        let _builder = rustls::ClientConfig::builder();
    }
}
