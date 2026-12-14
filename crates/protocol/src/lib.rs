use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerRecord {
    pub worker_id: String,
    pub display_name: String,
    pub status: String,
    pub executors: Vec<String>,
    pub deploy_targets: BTreeMap<String, Vec<String>>,
    pub active_runs: i64,
    pub last_seen_at: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub task_id: String,
    pub title: String,
    pub repo: String,
    pub base_branch: String,
    pub work_branch: String,
    pub status: String,
    pub assignee: String,
    pub spec_md: String,
    pub verify_cmd: Option<String>,
    pub runner_session: Option<String>,
    pub executor_session_id: Option<String>,
    pub manual_override: bool,
    pub latest_commit: Option<String>,
    pub diff_summary: Option<String>,
    pub created_by: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRecord {
    pub message_id: i64,
    pub task_id: String,
    pub from_client: String,
    pub to_client: Option<String>,
    pub kind: String,
    pub content: String,
    pub metadata_json: Option<Value>,
    pub read_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRunRecord {
    pub run_id: String,
    pub task_id: String,
    pub worker_id: String,
    pub run_type: String,
    pub executor: String,
    pub status: String,
    pub exit_code: Option<i32>,
    pub log_tail: Option<String>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsEnvelope {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub ts: String,
    pub payload: Value,
}

impl WsEnvelope {
    pub fn new(msg_type: impl Into<String>, payload: Value) -> Self {
        Self {
            msg_type: msg_type.into(),
            ts: chrono::Utc::now().to_rfc3339(),
            payload,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerRegisterPayload {
    pub worker_id: String,
    pub display_name: String,
    pub executors: Vec<String>,
    pub deploy_targets: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub active_sessions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHeartbeatPayload {
    pub worker_id: String,
    pub active_runs: i64,
    #[serde(default)]
    pub active_sessions: Vec<String>,
    pub load_avg: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchRunPayload {
    pub run_id: String,
    pub task_id: String,
    pub repo: String,
    pub base_branch: String,
    pub work_branch: String,
    pub executor: String,
    pub prompt_md: String,
    pub verify_cmd: Option<String>,
    pub resume: bool,
    pub executor_session_id: Option<String>,
    pub orchestrator_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelRunPayload {
    pub run_id: String,
    pub task_id: String,
    pub runner_session: String,
    #[serde(default)]
    pub kill_session: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchDeployPayload {
    pub run_id: String,
    pub task_id: String,
    pub repo: String,
    pub branch: String,
    pub target: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunStartedPayload {
    pub run_id: String,
    pub task_id: String,
    pub runner_session: String,
    pub worktree_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogChunkPayload {
    pub run_id: String,
    pub task_id: String,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunFinishedPayload {
    pub run_id: String,
    pub task_id: String,
    pub status: String,
    pub exit_code: i32,
    pub executor_session_id: Option<String>,
    pub latest_commit: Option<String>,
    pub diff_summary: Option<String>,
    pub log_tail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployFinishedPayload {
    pub run_id: String,
    pub task_id: String,
    pub target: String,
    pub status: String,
    pub exit_code: i32,
    pub health_ok: bool,
    pub log_tail: Option<String>,
}
