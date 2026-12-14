use crate::oauth::{authenticate_mcp_request, AuthRole};
use crate::AppState;
use agent_protocol::{CancelRunPayload, DispatchDeployPayload, DispatchRunPayload, WsEnvelope};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Debug, Deserialize)]
pub struct JsonRpcRequest {
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

pub async fn mcp_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    let Some(role) = authenticate_mcp_request(&state, &headers) else {
        let www_auth = format!(
            "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource\"",
            state.config.base_url
        );
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, www_auth)],
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    };

    if req.id.is_none() && req.method.starts_with("notifications/") {
        return StatusCode::ACCEPTED.into_response();
    }

    let id = req.id.unwrap_or(Value::Null);
    let resp = match req.method.as_str() {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2025-03-26",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "agent-hub",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }
        }),
        "ping" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {}
        }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": tool_definitions(&role)
            }
        }),
        "tools/call" => handle_tool_call(&state, &role, id, &req.params).await,
        other => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32601,
                "message": format!("Method not found: {other}")
            }
        }),
    };

    Json(resp).into_response()
}

async fn handle_tool_call(state: &AppState, role: &AuthRole, id: Value, params: &Value) -> Value {
    let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));

    if *role == AuthRole::Worker
        && !matches!(name, "list_tasks" | "get_task_thread" | "post_message")
    {
        return tool_error(
            id,
            &format!("Permission denied: worker role cannot call tool '{name}'"),
        );
    }

    let orch_id = match role {
        AuthRole::Orchestrator(cid) => cid.as_str(),
        AuthRole::Worker => state.config.default_orchestrator_id.as_str(),
    };

    let result = match name {
        "list_workers" => call_list_workers(state, &args),
        "list_tasks" => call_list_tasks(state, &args),
        "create_task" => call_create_task(state, orch_id, &args),
        "get_task_thread" => call_get_task_thread(state, &args),
        "post_message" => call_post_message(state, &args),
        "dispatch_task" => call_dispatch_task(state, orch_id, &args).await,
        "request_deploy" => call_request_deploy(state, &args).await,
        "cancel_task" => call_cancel_task(state, orch_id, &args).await,
        _ => Err(format!("Unknown tool: {name}")),
    };

    match result {
        Ok(val) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "content": [{
                    "type": "text",
                    "text": serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string())
                }],
                "isError": false
            }
        }),
        Err(msg) => tool_error(id, &msg),
    }
}

fn tool_error(id: Value, msg: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{
                "type": "text",
                "text": msg
            }],
            "isError": true
        }
    })
}

fn call_list_workers(state: &AppState, args: &Value) -> Result<Value, String> {
    let only_online = args
        .get("only_online")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let workers = state
        .db
        .list_workers(only_online)
        .map_err(|e| e.to_string())?;
    Ok(json!({ "workers": workers }))
}

fn call_list_tasks(state: &AppState, args: &Value) -> Result<Value, String> {
    let statuses: Option<Vec<String>> = args.get("status").and_then(|v| {
        v.as_array().map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(|s| s.to_string()))
                .collect()
        })
    });
    let repo = args.get("repo").and_then(|v| v.as_str());
    let assignee = args.get("assignee").and_then(|v| v.as_str());
    let unread_for = args.get("unread_for").and_then(|v| v.as_str());
    let limit = args
        .get("limit")
        .and_then(|v| v.as_u64())
        .unwrap_or(20)
        .clamp(1, 50) as usize;

    let tasks = state
        .db
        .list_tasks(statuses.as_deref(), repo, assignee, unread_for, limit)
        .map_err(|e| e.to_string())?;
    Ok(json!({ "tasks": tasks }))
}

fn call_create_task(state: &AppState, orch_id: &str, args: &Value) -> Result<Value, String> {
    let title = args
        .get("title")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: title")?;
    let repo = args
        .get("repo")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: repo")?;
    let spec_md = args
        .get("spec_md")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: spec_md")?;
    let base_branch = args
        .get("base_branch")
        .and_then(|v| v.as_str())
        .unwrap_or("main");
    let work_branch = args.get("work_branch").and_then(|v| v.as_str());
    let verify_cmd = args.get("verify_cmd").and_then(|v| v.as_str());
    let assignee = args
        .get("assignee")
        .and_then(|v| v.as_str())
        .unwrap_or(orch_id);

    let task = state
        .db
        .create_task(
            title,
            repo,
            base_branch,
            work_branch,
            spec_md,
            verify_cmd,
            assignee,
            orch_id,
        )
        .map_err(|e| e.to_string())?;
    Ok(json!({ "task": task }))
}

fn call_get_task_thread(state: &AppState, args: &Value) -> Result<Value, String> {
    let task_id = args
        .get("task_id")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: task_id")?;
    let include_log_tail = args
        .get("include_log_tail")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let mark_read_for = args.get("mark_read_for").and_then(|v| v.as_str());

    let task = state
        .db
        .get_task(task_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Task not found: {task_id}"))?;
    let messages = state
        .db
        .list_messages(task_id, mark_read_for)
        .map_err(|e| e.to_string())?;
    let mut latest_run = state.db.latest_run(task_id).map_err(|e| e.to_string())?;
    if !include_log_tail {
        if let Some(ref mut r) = latest_run {
            r.log_tail = None;
        }
    }

    Ok(json!({
        "task": task,
        "latest_run": latest_run,
        "messages": messages
    }))
}

fn call_post_message(state: &AppState, args: &Value) -> Result<Value, String> {
    let task_id = args
        .get("task_id")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: task_id")?;
    let from_client = args
        .get("from_client")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: from_client")?;
    let kind = args
        .get("kind")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: kind")?;
    let content = args
        .get("content")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: content")?;
    let to_client = args.get("to_client").and_then(|v| v.as_str());
    let set_status = args.get("set_status").and_then(|v| v.as_str());

    if state
        .db
        .get_task(task_id)
        .map_err(|e| e.to_string())?
        .is_none()
    {
        return Err(format!("Task not found: {task_id}"));
    }

    let msg = state
        .db
        .post_message(
            task_id,
            from_client,
            to_client,
            kind,
            content,
            None,
            set_status,
        )
        .map_err(|e| e.to_string())?;
    Ok(json!({ "message": msg }))
}

async fn call_dispatch_task(
    state: &AppState,
    orch_id: &str,
    args: &Value,
) -> Result<Value, String> {
    let task_id = args
        .get("task_id")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: task_id")?;
    let executor = args
        .get("executor")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: executor")?;
    let requested_worker = args.get("worker_id").and_then(|v| v.as_str());
    let instruction = args.get("instruction").and_then(|v| v.as_str());
    let explicit_resume = args.get("resume").and_then(|v| v.as_bool());

    let task = state
        .db
        .get_task(task_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Task not found: {task_id}"))?;

    let prev_executor = task.assignee.split_once(':').map(|(_, ex)| ex);
    let has_session = task
        .executor_session_id
        .as_deref()
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false);
    let resume = match explicit_resume {
        Some(v) => v,
        None => has_session && prev_executor == Some(executor),
    };

    if task.manual_override {
        return Err(format!(
            "Task {task_id} has manual_override enabled (user is managing it manually). Disable manual_override first."
        ));
    }

    let worker = state
        .db
        .select_worker_for_executor(requested_worker, executor)
        .map_err(|e| e.to_string())?;

    let assignee = format!("{}:{executor}", worker.worker_id);
    let run = state
        .db
        .create_run(
            task_id,
            &worker.worker_id,
            "code",
            executor,
            "queued",
            Some(&assignee),
        )
        .map_err(|e| e.to_string())?;

    let prompt_md = instruction.unwrap_or(&task.spec_md).to_string();
    let payload = DispatchRunPayload {
        run_id: run.run_id.clone(),
        task_id: task.task_id.clone(),
        repo: task.repo.clone(),
        base_branch: task.base_branch.clone(),
        work_branch: task.work_branch.clone(),
        executor: executor.to_string(),
        prompt_md: prompt_md.clone(),
        verify_cmd: task.verify_cmd.clone(),
        resume,
        executor_session_id: task.executor_session_id.clone(),
        orchestrator_id: orch_id.to_string(),
    };

    let env = WsEnvelope::new("dispatch_run", serde_json::to_value(&payload).unwrap());
    let delivered = state.ws_hub.send_to_worker(&worker.worker_id, env).await;

    let _ = state.db.post_message(
        task_id,
        orch_id,
        Some(&assignee),
        "handoff",
        &prompt_md,
        Some(&json!({"run_id": run.run_id, "resume": resume, "delivered_live": delivered})),
        None,
    );

    Ok(json!({
        "run": run,
        "selected_worker": worker.worker_id,
        "worker_online_delivered": delivered,
        "resumed": resume
    }))
}

async fn call_request_deploy(state: &AppState, args: &Value) -> Result<Value, String> {
    let task_id = args
        .get("task_id")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: task_id")?;
    let requested_worker = args.get("worker_id").and_then(|v| v.as_str());
    let target = args
        .get("target")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: target")?;

    let task = state
        .db
        .get_task(task_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Task not found: {task_id}"))?;
    let branch = args
        .get("branch")
        .and_then(|v| v.as_str())
        .unwrap_or(&task.work_branch)
        .to_string();

    let worker = state
        .db
        .select_worker_for_deploy(requested_worker, &task.repo, target)
        .map_err(|e| e.to_string())?;

    let run = state
        .db
        .create_run(
            task_id,
            &worker.worker_id,
            "deploy",
            "deployer",
            "deploying",
            None,
        )
        .map_err(|e| e.to_string())?;

    let payload = DispatchDeployPayload {
        run_id: run.run_id.clone(),
        task_id: task.task_id.clone(),
        repo: task.repo.clone(),
        branch: branch.clone(),
        target: target.to_string(),
    };

    let env = WsEnvelope::new("dispatch_deploy", serde_json::to_value(&payload).unwrap());
    let delivered = state.ws_hub.send_to_worker(&worker.worker_id, env).await;

    Ok(json!({
        "run": run,
        "selected_worker": worker.worker_id,
        "target": target,
        "branch": branch,
        "worker_online_delivered": delivered
    }))
}


async fn call_cancel_task(
    state: &AppState,
    orch_id: &str,
    args: &Value,
) -> Result<Value, String> {
    let task_id = args
        .get("task_id")
        .and_then(|v| v.as_str())
        .ok_or("Missing required field: task_id")?;
    let kill_session = args
        .get("kill_session")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let reason = args
        .get("reason")
        .and_then(|v| v.as_str())
        .unwrap_or("Cancelled by orchestrator");

    let task = state
        .db
        .get_task(task_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Task not found: {task_id}"))?;
    let latest_run = state.db.latest_run(task_id).map_err(|e| e.to_string())?;

    state
        .db
        .cancel_task_runs(task_id)
        .map_err(|e| e.to_string())?;

    let worker_id = latest_run
        .as_ref()
        .map(|r| r.worker_id.clone())
        .or_else(|| task.assignee.split_once(':').map(|(w, _)| w.to_string()))
        .or_else(|| {
            if !task.assignee.is_empty() && task.assignee != "unassigned" {
                Some(task.assignee.clone())
            } else {
                None
            }
        });
    let run_id = latest_run
        .as_ref()
        .map(|r| r.run_id.clone())
        .unwrap_or_default();

    let mut worker_notified = false;
    if let (Some(wid), Some(session)) = (worker_id.as_deref(), task.runner_session.as_deref()) {
        if !session.trim().is_empty() {
            let payload = CancelRunPayload {
                run_id: run_id.clone(),
                task_id: task_id.to_string(),
                runner_session: session.to_string(),
                kill_session,
            };
            let env = WsEnvelope::new("cancel_run", serde_json::to_value(&payload).unwrap());
            worker_notified = state.ws_hub.send_to_worker(wid, env).await;
        }
    }

    let action_desc = if kill_session {
        "killed tmux session"
    } else {
        "sent Ctrl-C interrupt"
    };
    let _ = state.db.post_message(
        task_id,
        orch_id,
        None,
        "status_update",
        &format!(
            "Task cancelled ({action_desc}; worker_notified={worker_notified}). Reason: {reason}"
        ),
        Some(&json!({
            "kill_session": kill_session,
            "worker_notified": worker_notified
        })),
        None,
    );

    Ok(json!({
        "task_id": task_id,
        "status": "cancelled",
        "worker_id": worker_id,
        "runner_session": task.runner_session,
        "kill_session": kill_session,
        "worker_notified": worker_notified
    }))
}

fn tool_definitions(role: &AuthRole) -> Vec<Value> {
    let mut tools = vec![
        json!({
            "name": "list_tasks",
            "description": "List coding tasks with optional filters by status, repository, assignee, or unread messages addressed to a specific client.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "status": {
                        "type": "array",
                        "items": {
                            "type": "string",
                            "enum": [
                                "inbox", "designing", "queued", "running",
                                "waiting_input", "in_review", "ready_to_deploy",
                                "deploying", "deployed", "failed", "cancelled"
                            ]
                        }
                    },
                    "repo": { "type": "string" },
                    "assignee": { "type": "string" },
                    "unread_for": {
                        "type": "string",
                        "description": "Filter tasks with unread messages addressed to this client_id."
                    },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50, "default": 20 }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_task_thread",
            "description": "Fetch full details of a task, including spec, git diff summary, latest run logs, and inter-client message history.",
            "inputSchema": {
                "type": "object",
                "required": ["task_id"],
                "properties": {
                    "task_id": { "type": "string" },
                    "include_log_tail": { "type": "boolean", "default": true },
                    "mark_read_for": { "type": "string" }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "post_message",
            "description": "Post a structured message to a task thread for inter-agent communication (spec, handoff, question, answer, review, status_update).",
            "inputSchema": {
                "type": "object",
                "required": ["task_id", "from_client", "kind", "content"],
                "properties": {
                    "task_id": { "type": "string" },
                    "from_client": { "type": "string" },
                    "to_client": { "type": "string" },
                    "kind": {
                        "type": "string",
                        "enum": ["spec", "handoff", "question", "answer", "review", "status_update"]
                    },
                    "content": { "type": "string" },
                    "set_status": {
                        "type": "string",
                        "enum": ["designing", "waiting_input", "in_review", "ready_to_deploy", "cancelled"]
                    }
                },
                "additionalProperties": false
            }
        }),
    ];

    if matches!(role, AuthRole::Orchestrator(_)) {
        tools.insert(
            0,
            json!({
                "name": "list_workers",
                "description": "List registered execution workers, their online status, dynamically registered executors, active runs, and whitelisted deploy targets.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "only_online": { "type": "boolean", "default": false }
                    },
                    "additionalProperties": false
                }
            }),
        );
        tools.push(json!({
            "name": "create_task",
            "description": "Create a new coding task bound to a Git repository (owner/repo or full Git URL) and isolated work branch.",
            "inputSchema": {
                "type": "object",
                "required": ["title", "repo", "spec_md"],
                "properties": {
                    "title": { "type": "string", "minLength": 1, "maxLength": 120 },
                    "repo": { "type": "string", "description": "Repository in 'owner/repo' format or full Git URL." },
                    "base_branch": { "type": "string", "default": "main" },
                    "work_branch": { "type": "string" },
                    "spec_md": { "type": "string" },
                    "verify_cmd": { "type": "string" },
                    "assignee": { "type": "string" }
                },
                "additionalProperties": false
            }
        }));
        tools.push(json!({
            "name": "dispatch_task",
            "description": "Dispatch or resume a coding task on a worker using any registered executor. Omit worker_id to auto-select the least-loaded online worker supporting the executor.",
            "inputSchema": {
                "type": "object",
                "required": ["task_id", "executor"],
                "properties": {
                    "task_id": { "type": "string" },
                    "executor": { "type": "string", "description": "Executor name registered by the target worker (discover via list_workers)." },
                    "worker_id": { "type": "string", "description": "Optional worker ID; auto-selected if omitted." },
                    "instruction": { "type": "string" },
                    "resume": { "type": "boolean", "description": "Resume existing executor session. Defaults to true automatically when the task already has a session ID on the same executor; pass false to force a fresh session." }
                },
                "additionalProperties": false
            }
        }));
        tools.push(json!({
            "name": "cancel_task",
            "description": "Cancel a running or stuck task and interrupt or kill its worker tmux session to immediately free processes and memory.",
            "inputSchema": {
                "type": "object",
                "required": ["task_id"],
                "properties": {
                    "task_id": { "type": "string" },
                    "kill_session": {
                        "type": "boolean",
                        "default": true,
                        "description": "When true (default), runs tmux kill-session to terminate all processes in the session; when false, sends Ctrl-C while keeping the tmux session alive."
                    },
                    "reason": { "type": "string" }
                },
                "additionalProperties": false
            }
        }));
        tools.push(json!({
            "name": "request_deploy",
            "description": "Trigger a whitelisted deployment target on an online worker for an approved branch. Omit worker_id to auto-select the worker owning the target.",
            "inputSchema": {
                "type": "object",
                "required": ["task_id", "target"],
                "properties": {
                    "task_id": { "type": "string" },
                    "target": { "type": "string" },
                    "worker_id": { "type": "string", "description": "Optional worker ID; auto-resolved from deploy_targets if omitted." },
                    "branch": { "type": "string" }
                },
                "additionalProperties": false
            }
        }));
    }

    tools
}
