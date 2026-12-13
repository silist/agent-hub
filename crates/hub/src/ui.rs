use crate::oauth::verify_admin_basic_auth;
use crate::AppState;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

pub async fn healthz() -> impl IntoResponse {
    Json(json!({ "ok": true, "service": "agent-hub", "version": env!("CARGO_PKG_VERSION") }))
}

fn unauthorized_basic() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Basic realm=\"Agent Hub\"")],
        "Authentication required (use any username + ADMIN_PASSCODE)",
    )
        .into_response()
}

pub async fn index_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !verify_admin_basic_auth(&state, &headers) {
        return unauthorized_basic();
    }
    Html(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Agent Hub Dashboard</title>
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, sans-serif; background:#0b1120; color:#e2e8f0; margin:0; padding:20px; }
  h1 { font-size:20px; margin:0 0 16px; }
  .grid { display:grid; gap:16px; max-width:1100px; margin:0 auto; }
  .card { background:#111827; border:1px solid #1f2937; border-radius:10px; padding:16px; overflow-x:auto; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { text-align:left; padding:8px; border-bottom:1px solid #1f2937; }
  .badge { display:inline-block; padding:2px 8px; border-radius:999px; font-size:12px; background:#1e293b; color:#93c5fd; }
  .online { color:#4ade80; }
  .offline { color:#f87171; }
  button { background:#1d4ed8; color:white; border:none; border-radius:6px; padding:4px 10px; cursor:pointer; font-size:12px; }
</style>
</head>
<body>
<div class="grid">
  <h1>Agent Hub — Multi-Agent Coding Control Plane</h1>
  <div class="card">
    <h3>Workers</h3>
    <div id="workers">Loading...</div>
  </div>
  <div class="card">
    <h3>Tasks</h3>
    <div id="tasks">Loading...</div>
  </div>
</div>
<script>
async function refresh() {
  const res = await fetch('/api/overview');
  if (!res.ok) return;
  const data = await res.json();
  document.getElementById('workers').innerHTML = data.workers.length ?
    '<table><tr><th>ID</th><th>Status</th><th>Executors</th><th>Active</th><th>Last Seen</th></tr>' +
    data.workers.map(w => `<tr><td>${w.worker_id}</td><td class="${w.status}">${w.status}</td><td>${w.executors.join(', ')}</td><td>${w.active_runs}</td><td>${w.last_seen_at}</td></tr>`).join('') + '</table>'
    : '<p>No workers registered yet.</p>';
  document.getElementById('tasks').innerHTML = data.tasks.length ?
    '<table><tr><th>ID</th><th>Title</th><th>Repo / Branch</th><th>Status</th><th>Assignee</th><th>Session</th><th>Control</th></tr>' +
    data.tasks.map(t => `<tr><td><code>${t.task_id}</code></td><td>${t.title}</td><td>${t.repo}<br/><small>${t.work_branch}</small></td><td><span class="badge">${t.status}</span></td><td>${t.assignee}</td><td><code>${t.runner_session || '-'}</code></td><td><button onclick="toggleManual('${t.task_id}', ${!t.manual_override})">${t.manual_override ? 'Manual (Resume Auto)' : 'Auto'}</button></td></tr>`).join('') + '</table>'
    : '<p>No tasks yet.</p>';
}
async function toggleManual(id, enabled) {
  await fetch('/api/tasks/' + id + '/manual-override', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ enabled })
  });
  refresh();
}
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>"#,
    )
    .into_response()
}

pub async fn api_overview(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !verify_admin_basic_auth(&state, &headers) {
        return unauthorized_basic();
    }
    let workers = state.db.list_workers(false).unwrap_or_default();
    let tasks = state.db.list_tasks(None, None, None, None, 50).unwrap_or_default();
    Json(json!({ "workers": workers, "tasks": tasks })).into_response()
}

#[derive(Deserialize)]
pub struct ManualOverrideReq {
    pub enabled: bool,
}

pub async fn api_manual_override(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    Json(req): Json<ManualOverrideReq>,
) -> Response {
    if !verify_admin_basic_auth(&state, &headers) {
        return unauthorized_basic();
    }
    match state.db.set_manual_override(&task_id, req.enabled) {
        Ok(()) => (StatusCode::OK, Json(json!({"ok": true, "manual_override": req.enabled}))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"ok": false, "error": e.to_string()})),
        )
            .into_response(),
    }
}
