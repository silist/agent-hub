mod config;
mod deploy;
mod runner;

use agent_protocol::{
    CancelRunPayload, DispatchDeployPayload, DispatchRunPayload, RunFinishedPayload,
    RunStartedPayload, WorkerHeartbeatPayload, WorkerRegisterPayload, WsEnvelope,
};
use anyhow::Result;
use config::WorkerConfig;
use futures_util::{SinkExt, StreamExt};
use runner::{RunnerBackend, TmuxRunner};
use std::collections::HashSet;
use std::env;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio::time::{interval, sleep, Duration};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

fn init_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[tokio::main]
async fn main() -> Result<()> {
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
                let (tx, mut rx) = mpsc::unbounded_channel::<String>();

                let reg = WorkerRegisterPayload {
                    worker_id: cfg.worker_id.clone(),
                    display_name: cfg.display_name.clone(),
                    executors: cfg.executors.keys().cloned().collect(),
                    deploy_targets: cfg.deploy_targets_summary(),
                    active_sessions: runner.list_active_sessions(),
                };
                let _ = tx.send(
                    serde_json::to_string(&WsEnvelope::new(
                        "register",
                        serde_json::to_value(&reg)?,
                    ))?,
                );

                let hb_tx = tx.clone();
                let hb_wid = cfg.worker_id.clone();
                let hb_runner = runner.clone();
                let hb_handle = tokio::spawn(async move {
                    let mut tick = interval(Duration::from_secs(30));
                    loop {
                        tick.tick().await;
                        let sessions = hb_runner.list_active_sessions();
                        let hb = WorkerHeartbeatPayload {
                            worker_id: hb_wid.clone(),
                            active_runs: sessions.len() as i64,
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

                loop {
                    tokio::select! {
                        Some(msg_str) = rx.recv() => {
                            if sink.send(Message::Text(msg_str.into())).await.is_err() {
                                break;
                            }
                        }
                        maybe = stream.next() => {
                            let Some(Ok(msg)) = maybe else { break; };
                            if let Message::Text(txt) = msg {
                                if let Ok(env) = serde_json::from_str::<WsEnvelope>(&txt) {
                                    handle_hub_command(
                                        env,
                                        cfg.clone(),
                                        runner.clone(),
                                        tx.clone(),
                                        seen_runs.clone(),
                                    ).await;
                                }
                            } else if matches!(msg, Message::Close(_)) {
                                break;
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

                tokio::spawn(async move {
                    match runner::execute_run_in_tmux(&runner, &cfg, &req).await {
                        Ok((_sess, _wt, finished)) => {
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
            }
        }
        "cancel_run" => {
            if let Ok(req) = serde_json::from_value::<CancelRunPayload>(env.payload) {
                runner.cancel_session(&req.runner_session);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rustls_client_config_initializes_without_panic() {
        init_crypto_provider();
        let _builder = rustls::ClientConfig::builder();
    }
}
