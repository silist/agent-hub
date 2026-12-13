use crate::AppState;
use agent_protocol::{
    DeployFinishedPayload, LogChunkPayload, RunFinishedPayload, RunStartedPayload,
    WorkerHeartbeatPayload, WorkerRegisterPayload, WsEnvelope,
};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tracing::{info, warn};

#[derive(Clone, Default)]
pub struct WsHub {
    workers: Arc<RwLock<HashMap<String, mpsc::UnboundedSender<String>>>>,
}

impl WsHub {
    pub async fn register(&self, worker_id: String, tx: mpsc::UnboundedSender<String>) {
        self.workers.write().await.insert(worker_id, tx);
    }

    pub async fn unregister(&self, worker_id: &str) {
        self.workers.write().await.remove(worker_id);
    }

    pub async fn send_to_worker(&self, worker_id: &str, env: WsEnvelope) -> bool {
        let guard = self.workers.read().await;
        if let Some(tx) = guard.get(worker_id) {
            if let Ok(text) = serde_json::to_string(&env) {
                return tx.send(text).is_ok();
            }
        }
        false
    }
}

pub async fn ws_worker_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    let authed = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|t| t.trim() == state.config.worker_ws_token)
        .unwrap_or(false);

    if !authed {
        return (StatusCode::UNAUTHORIZED, "Invalid worker token").into_response();
    }

    ws.on_upgrade(move |socket| handle_worker_socket(socket, state))
}

async fn handle_worker_socket(mut socket: WebSocket, state: AppState) {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let mut registered_worker_id: Option<String> = None;

    loop {
        tokio::select! {
            Some(out_text) = rx.recv() => {
                if socket.send(Message::Text(out_text.into())).await.is_err() {
                    break;
                }
            }
            maybe_msg = socket.recv() => {
                let Some(Ok(msg)) = maybe_msg else {
                    break;
                };
                match msg {
                    Message::Text(txt) => {
                        match serde_json::from_str::<WsEnvelope>(&txt) {
                            Ok(env) => {
                                handle_incoming_frame(&state, &tx, &mut registered_worker_id, env).await;
                            }
                            Err(e) => warn!("Invalid WS JSON frame: {e}"),
                        }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
        }
    }

    if let Some(wid) = registered_worker_id {
        state.ws_hub.unregister(&wid).await;
        let _ = state.db.mark_worker_offline(&wid);
        info!("Worker disconnected: {wid}");
    }
}

async fn handle_incoming_frame(
    state: &AppState,
    tx: &mpsc::UnboundedSender<String>,
    registered_worker_id: &mut Option<String>,
    env: WsEnvelope,
) {
    let default_orch = state.config.default_orchestrator_id.as_str();
    match env.msg_type.as_str() {
        "register" => {
            if let Ok(reg) = serde_json::from_value::<WorkerRegisterPayload>(env.payload) {
                info!("Worker registered: {}", reg.worker_id);
                let _ = state.db.upsert_worker(&reg);
                state.ws_hub.register(reg.worker_id.clone(), tx.clone()).await;
                *registered_worker_id = Some(reg.worker_id);
            }
        }
        "heartbeat" => {
            if let Ok(hb) = serde_json::from_value::<WorkerHeartbeatPayload>(env.payload) {
                let _ = state.db.update_worker_heartbeat(&hb.worker_id, hb.active_runs);
            }
        }
        "run_started" => {
            if let Ok(p) = serde_json::from_value::<RunStartedPayload>(env.payload) {
                let _ = state
                    .db
                    .mark_run_started(&p.run_id, &p.task_id, &p.runner_session);
            }
        }
        "log_chunk" => {
            if let Ok(p) = serde_json::from_value::<LogChunkPayload>(env.payload) {
                let _ = state.db.append_run_log(&p.run_id, &p.text);
            }
        }
        "run_finished" => {
            if let Ok(p) = serde_json::from_value::<RunFinishedPayload>(env.payload) {
                let _ = state.db.mark_run_finished(
                    &p.run_id,
                    &p.task_id,
                    &p.status,
                    p.exit_code,
                    p.executor_session_id.as_deref(),
                    p.latest_commit.as_deref(),
                    p.diff_summary.as_deref(),
                    p.log_tail.as_deref(),
                    false,
                );
                let task_rec = state.db.get_task(&p.task_id).ok().flatten();
                let recipient = task_rec
                    .as_ref()
                    .map(|t| t.created_by.clone())
                    .unwrap_or_else(|| default_orch.to_string());
                let tmux_line = task_rec
                    .as_ref()
                    .and_then(|t| t.runner_session.as_deref())
                    .map(|s| format!("\nTmux: `tmux attach -t {}`", s))
                    .unwrap_or_default();
                let session_line = p
                    .executor_session_id
                    .as_deref()
                    .or_else(|| task_rec.as_ref().and_then(|t| t.executor_session_id.as_deref()))
                    .map(|s| format!("\nSession: `{}`", s))
                    .unwrap_or_default();
                let summary = format!(
                    "Run `{}` finished with status `{}` (exit_code={}).{}{} \n\nCommit: `{}`\n\nDiff:\n```text\n{}\n```",
                    p.run_id,
                    p.status,
                    p.exit_code,
                    tmux_line,
                    session_line,
                    p.latest_commit.as_deref().unwrap_or("none"),
                    p.diff_summary.as_deref().unwrap_or("(no diff)")
                );
                let _ = state.db.post_message(
                    &p.task_id,
                    registered_worker_id.as_deref().unwrap_or("worker"),
                    Some(&recipient),
                    "status_update",
                    &summary,
                    Some(&json!({"run_id": p.run_id, "exit_code": p.exit_code})),
                    None,
                );
            }
        }
        "deploy_finished" => {
            if let Ok(p) = serde_json::from_value::<DeployFinishedPayload>(env.payload) {
                let _ = state.db.mark_run_finished(
                    &p.run_id,
                    &p.task_id,
                    &p.status,
                    p.exit_code,
                    None,
                    None,
                    None,
                    p.log_tail.as_deref(),
                    true,
                );
                let recipient = state
                    .db
                    .get_task(&p.task_id)
                    .ok()
                    .flatten()
                    .map(|t| t.created_by)
                    .unwrap_or_else(|| default_orch.to_string());
                let report = format!(
                    "Deploy target `{}` finished: status=`{}`, exit_code={}, health_ok={}",
                    p.target, p.status, p.exit_code, p.health_ok
                );
                let _ = state.db.post_message(
                    &p.task_id,
                    registered_worker_id.as_deref().unwrap_or("deployer"),
                    Some(&recipient),
                    "deploy_report",
                    &report,
                    Some(&json!({"run_id": p.run_id, "health_ok": p.health_ok})),
                    None,
                );
            }
        }
        other => warn!("Unhandled WS frame type: {other}"),
    }
}
