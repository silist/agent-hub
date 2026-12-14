use agent_protocol::{
    MessageRecord, TaskRecord, TaskRunRecord, WorkerRecord, WorkerRegisterPayload,
};
use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Db {
    conn: Arc<Mutex<Connection>>,
}

impl Db {
    pub fn open(path: &str) -> Result<Self> {
        let conn = if path == ":memory:" {
            Connection::open_in_memory()?
        } else {
            Connection::open(path).with_context(|| format!("failed to open sqlite db: {path}"))?
        };
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS workers (
                worker_id       TEXT PRIMARY KEY,
                display_name    TEXT NOT NULL,
                status          TEXT NOT NULL CHECK (status IN ('online', 'offline')),
                executors_json  TEXT NOT NULL,
                deploy_targets  TEXT NOT NULL,
                active_runs     INTEGER NOT NULL DEFAULT 0,
                last_seen_at    TEXT NOT NULL,
                created_at      TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS tasks (
                task_id             TEXT PRIMARY KEY,
                title               TEXT NOT NULL,
                repo                TEXT NOT NULL,
                base_branch         TEXT NOT NULL DEFAULT 'main',
                work_branch         TEXT NOT NULL,
                status              TEXT NOT NULL CHECK (status IN (
                                        'inbox', 'designing', 'queued', 'running',
                                        'waiting_input', 'in_review', 'ready_to_deploy',
                                        'deploying', 'deployed', 'failed', 'cancelled'
                                    )),
                assignee            TEXT NOT NULL,
                spec_md             TEXT NOT NULL,
                verify_cmd          TEXT,
                runner_session      TEXT,
                executor_session_id TEXT,
                manual_override     INTEGER NOT NULL DEFAULT 0,
                latest_commit       TEXT,
                diff_summary        TEXT,
                created_by          TEXT NOT NULL,
                created_at          TEXT NOT NULL,
                updated_at          TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
            CREATE INDEX IF NOT EXISTS idx_tasks_assignee ON tasks(assignee);

            CREATE TABLE IF NOT EXISTS messages (
                message_id    INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id       TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
                from_client   TEXT NOT NULL,
                to_client     TEXT,
                kind          TEXT NOT NULL CHECK (kind IN (
                                  'spec', 'handoff', 'question', 'answer',
                                  'review', 'status_update', 'deploy_report'
                              )),
                content       TEXT NOT NULL,
                metadata_json TEXT,
                read_at       TEXT,
                created_at    TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_messages_task ON messages(task_id, message_id);
            CREATE INDEX IF NOT EXISTS idx_messages_inbox ON messages(to_client, read_at);

            CREATE TABLE IF NOT EXISTS task_runs (
                run_id        TEXT PRIMARY KEY,
                task_id       TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
                worker_id     TEXT NOT NULL REFERENCES workers(worker_id),
                run_type      TEXT NOT NULL CHECK (run_type IN ('code', 'deploy')),
                executor      TEXT NOT NULL,
                status        TEXT NOT NULL CHECK (status IN ('dispatched', 'running', 'succeeded', 'failed', 'cancelled')),
                exit_code     INTEGER,
                log_tail      TEXT,
                started_at    TEXT,
                finished_at   TEXT,
                created_at    TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_runs_task ON task_runs(task_id, created_at);

            CREATE TABLE IF NOT EXISTS oauth_codes (
                code           TEXT PRIMARY KEY,
                client_id      TEXT NOT NULL,
                redirect_uri   TEXT NOT NULL,
                code_challenge TEXT NOT NULL,
                scope          TEXT NOT NULL,
                expires_at     TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS oauth_tokens (
                token_hash     TEXT PRIMARY KEY,
                token_type     TEXT NOT NULL CHECK (token_type IN ('access', 'refresh')),
                client_id      TEXT NOT NULL,
                scope          TEXT NOT NULL,
                expires_at     TEXT,
                revoked_at     TEXT,
                created_at     TEXT NOT NULL
            );
            ",
        )?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn upsert_worker(&self, reg: &WorkerRegisterPayload) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let executors_json = serde_json::to_string(&reg.executors)?;
        let deploy_targets = serde_json::to_string(&reg.deploy_targets)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO workers (worker_id, display_name, status, executors_json, deploy_targets, active_runs, last_seen_at, created_at)
             VALUES (?1, ?2, 'online', ?3, ?4, 0, ?5, ?5)
             ON CONFLICT(worker_id) DO UPDATE SET
                display_name = excluded.display_name,
                status = 'online',
                executors_json = excluded.executors_json,
                deploy_targets = excluded.deploy_targets,
                last_seen_at = excluded.last_seen_at",
            params![reg.worker_id, reg.display_name, executors_json, deploy_targets, now],
        )?;
        Ok(())
    }

    pub fn update_worker_heartbeat(&self, worker_id: &str, active_runs: i64) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE workers SET status = 'online', active_runs = ?2, last_seen_at = ?3 WHERE worker_id = ?1",
            params![worker_id, active_runs, now],
        )?;
        Ok(())
    }

    pub fn mark_worker_offline(&self, worker_id: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE workers SET status = 'offline', last_seen_at = ?2 WHERE worker_id = ?1",
            params![worker_id, now],
        )?;
        Ok(())
    }

    pub fn list_workers(&self, only_online: bool) -> Result<Vec<WorkerRecord>> {
        let conn = self.conn.lock().unwrap();
        let sql = if only_online {
            "SELECT worker_id, display_name, status, executors_json, deploy_targets, active_runs, last_seen_at, created_at
             FROM workers WHERE status = 'online' ORDER BY active_runs ASC, worker_id ASC"
        } else {
            "SELECT worker_id, display_name, status, executors_json, deploy_targets, active_runs, last_seen_at, created_at
             FROM workers ORDER BY active_runs ASC, worker_id ASC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([], |row| {
            let exec_str: String = row.get(3)?;
            let dep_str: String = row.get(4)?;
            Ok(WorkerRecord {
                worker_id: row.get(0)?,
                display_name: row.get(1)?,
                status: row.get(2)?,
                executors: serde_json::from_str(&exec_str).unwrap_or_default(),
                deploy_targets: serde_json::from_str::<BTreeMap<String, Vec<String>>>(&dep_str)
                    .unwrap_or_default(),
                active_runs: row.get(5)?,
                last_seen_at: row.get(6)?,
                created_at: row.get(7)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn select_worker_for_executor(
        &self,
        worker_id: Option<&str>,
        executor: &str,
    ) -> Result<WorkerRecord> {
        let workers = self.list_workers(true)?;
        if let Some(wid) = worker_id {
            let w = workers
                .into_iter()
                .find(|w| w.worker_id == wid)
                .ok_or_else(|| anyhow!("Worker '{wid}' is not online"))?;
            if !w.executors.iter().any(|e| e == executor) {
                return Err(anyhow!(
                    "Worker '{wid}' does not support executor '{executor}' (available: {:?})",
                    w.executors
                ));
            }
            return Ok(w);
        }
        workers
            .into_iter()
            .find(|w| w.executors.iter().any(|e| e == executor))
            .ok_or_else(|| anyhow!("No online worker supports executor '{executor}'"))
    }

    pub fn select_worker_for_deploy(
        &self,
        worker_id: Option<&str>,
        repo: &str,
        target: &str,
    ) -> Result<WorkerRecord> {
        let workers = self.list_workers(true)?;
        let matches_target = |w: &WorkerRecord| {
            w.deploy_targets
                .get(repo)
                .map(|ts| ts.iter().any(|t| t == target))
                .unwrap_or(false)
        };
        if let Some(wid) = worker_id {
            let w = workers
                .into_iter()
                .find(|w| w.worker_id == wid)
                .ok_or_else(|| anyhow!("Worker '{wid}' is not online"))?;
            if !matches_target(&w) {
                return Err(anyhow!(
                    "Worker '{wid}' does not whitelist deploy target '{target}' for repo '{repo}'"
                ));
            }
            return Ok(w);
        }
        workers
            .into_iter()
            .find(matches_target)
            .ok_or_else(|| {
                anyhow!("No online worker whitelists deploy target '{target}' for repo '{repo}'")
            })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_task(
        &self,
        title: &str,
        repo: &str,
        base_branch: &str,
        work_branch: Option<&str>,
        spec_md: &str,
        verify_cmd: Option<&str>,
        assignee: &str,
        created_by: &str,
    ) -> Result<TaskRecord> {
        let now = Utc::now();
        let now_str = now.to_rfc3339();
        let short_rand = &uuid::Uuid::new_v4().simple().to_string()[..6];
        let task_id = format!("t-{}-{}", now.format("%Y%m%d"), short_rand);
        let work_branch = work_branch
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("agent/{task_id}"));

        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO tasks (
                task_id, title, repo, base_branch, work_branch, status, assignee,
                spec_md, verify_cmd, manual_override, created_by, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, 'inbox', ?6, ?7, ?8, 0, ?9, ?10, ?10)",
            params![
                task_id,
                title,
                repo,
                base_branch,
                work_branch,
                assignee,
                spec_md,
                verify_cmd,
                created_by,
                now_str
            ],
        )?;

        conn.execute(
            "INSERT INTO messages (task_id, from_client, to_client, kind, content, created_at)
             VALUES (?1, ?2, NULL, 'spec', ?3, ?4)",
            params![task_id, created_by, spec_md, now_str],
        )?;

        drop(conn);
        self.get_task(&task_id)?
            .ok_or_else(|| anyhow!("created task missing"))
    }

    pub fn get_task(&self, task_id: &str) -> Result<Option<TaskRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT task_id, title, repo, base_branch, work_branch, status, assignee,
                    spec_md, verify_cmd, runner_session, executor_session_id, manual_override,
                    latest_commit, diff_summary, created_by, created_at, updated_at
             FROM tasks WHERE task_id = ?1",
            params![task_id],
            map_task_row,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_tasks(
        &self,
        statuses: Option<&[String]>,
        repo: Option<&str>,
        assignee: Option<&str>,
        unread_for: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TaskRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT task_id, title, repo, base_branch, work_branch, status, assignee,
                    spec_md, verify_cmd, runner_session, executor_session_id, manual_override,
                    latest_commit, diff_summary, created_by, created_at, updated_at
             FROM tasks ORDER BY updated_at DESC LIMIT 200",
        )?;
        let all = stmt
            .query_map([], map_task_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let unread_task_ids: Option<Vec<String>> = if let Some(client) = unread_for {
            let mut mstmt = conn.prepare(
                "SELECT DISTINCT task_id FROM messages WHERE to_client = ?1 AND read_at IS NULL",
            )?;
            let ids = mstmt
                .query_map(params![client], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Some(ids)
        } else {
            None
        };

        let filtered = all
            .into_iter()
            .filter(|t| {
                if let Some(st) = statuses {
                    if !st.is_empty() && !st.iter().any(|s| s == &t.status) {
                        return false;
                    }
                }
                if let Some(r) = repo {
                    if t.repo != r {
                        return false;
                    }
                }
                if let Some(a) = assignee {
                    if t.assignee != a {
                        return false;
                    }
                }
                if let Some(ref ids) = unread_task_ids {
                    if !ids.contains(&t.task_id) {
                        return false;
                    }
                }
                true
            })
            .take(limit)
            .collect();

        Ok(filtered)
    }

    pub fn list_messages(
        &self,
        task_id: &str,
        mark_read_for: Option<&str>,
    ) -> Result<Vec<MessageRecord>> {
        let conn = self.conn.lock().unwrap();
        if let Some(client) = mark_read_for {
            let now = Utc::now().to_rfc3339();
            conn.execute(
                "UPDATE messages SET read_at = ?3 WHERE task_id = ?1 AND to_client = ?2 AND read_at IS NULL",
                params![task_id, client, now],
            )?;
        }
        let mut stmt = conn.prepare(
            "SELECT message_id, task_id, from_client, to_client, kind, content, metadata_json, read_at, created_at
             FROM messages WHERE task_id = ?1 ORDER BY message_id ASC",
        )?;
        let rows = stmt.query_map(params![task_id], |row| {
            let meta_str: Option<String> = row.get(6)?;
            Ok(MessageRecord {
                message_id: row.get(0)?,
                task_id: row.get(1)?,
                from_client: row.get(2)?,
                to_client: row.get(3)?,
                kind: row.get(4)?,
                content: row.get(5)?,
                metadata_json: meta_str.and_then(|s| serde_json::from_str(&s).ok()),
                read_at: row.get(7)?,
                created_at: row.get(8)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn post_message(
        &self,
        task_id: &str,
        from_client: &str,
        to_client: Option<&str>,
        kind: &str,
        content: &str,
        metadata: Option<&Value>,
        set_status: Option<&str>,
    ) -> Result<MessageRecord> {
        let now = Utc::now().to_rfc3339();
        let meta_str = metadata.map(|v| v.to_string());
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO messages (task_id, from_client, to_client, kind, content, metadata_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![task_id, from_client, to_client, kind, content, meta_str, now],
        )?;
        let message_id = conn.last_insert_rowid();

        if let Some(status) = set_status {
            conn.execute(
                "UPDATE tasks SET status = ?2, updated_at = ?3 WHERE task_id = ?1",
                params![task_id, status, now],
            )?;
        } else {
            conn.execute(
                "UPDATE tasks SET updated_at = ?2 WHERE task_id = ?1",
                params![task_id, now],
            )?;
        }

        Ok(MessageRecord {
            message_id,
            task_id: task_id.to_string(),
            from_client: from_client.to_string(),
            to_client: to_client.map(|s| s.to_string()),
            kind: kind.to_string(),
            content: content.to_string(),
            metadata_json: metadata.cloned(),
            read_at: None,
            created_at: now,
        })
    }

    pub fn set_manual_override(&self, task_id: &str, enabled: bool) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE tasks SET manual_override = ?2, updated_at = ?3 WHERE task_id = ?1",
            params![task_id, if enabled { 1 } else { 0 }, now],
        )?;
        Ok(())
    }

    pub fn create_run(
        &self,
        task_id: &str,
        worker_id: &str,
        run_type: &str,
        executor: &str,
        new_task_status: &str,
        new_assignee: Option<&str>,
    ) -> Result<TaskRunRecord> {
        let now = Utc::now().to_rfc3339();
        let run_id = uuid::Uuid::now_v7().to_string();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO task_runs (run_id, task_id, worker_id, run_type, executor, status, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'dispatched', ?6)",
            params![run_id, task_id, worker_id, run_type, executor, now],
        )?;
        if let Some(assignee) = new_assignee {
            conn.execute(
                "UPDATE tasks SET status = ?2, assignee = ?3, updated_at = ?4 WHERE task_id = ?1",
                params![task_id, new_task_status, assignee, now],
            )?;
        } else {
            conn.execute(
                "UPDATE tasks SET status = ?2, updated_at = ?3 WHERE task_id = ?1",
                params![task_id, new_task_status, now],
            )?;
        }
        Ok(TaskRunRecord {
            run_id,
            task_id: task_id.to_string(),
            worker_id: worker_id.to_string(),
            run_type: run_type.to_string(),
            executor: executor.to_string(),
            status: "dispatched".to_string(),
            exit_code: None,
            log_tail: None,
            started_at: None,
            finished_at: None,
            created_at: now,
        })
    }

    pub fn mark_run_started(&self, run_id: &str, task_id: &str, runner_session: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE task_runs SET status = 'running', started_at = ?2 WHERE run_id = ?1",
            params![run_id, now],
        )?;
        conn.execute(
            "UPDATE tasks SET status = 'running', runner_session = ?2, updated_at = ?3 WHERE task_id = ?1",
            params![task_id, runner_session, now],
        )?;
        Ok(())
    }

    pub fn append_run_log(&self, run_id: &str, chunk: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let existing: Option<String> = conn
            .query_row(
                "SELECT log_tail FROM task_runs WHERE run_id = ?1",
                params![run_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        let mut combined = existing.unwrap_or_default();
        combined.push_str(chunk);
        if combined.len() > 16_384 {
            let start = combined.len() - 16_384;
            let safe_start = combined.ceil_char_boundary(start);
            combined = combined[safe_start..].to_string();
        }
        conn.execute(
            "UPDATE task_runs SET log_tail = ?2 WHERE run_id = ?1",
            params![run_id, combined],
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn mark_run_finished(
        &self,
        run_id: &str,
        task_id: &str,
        run_status: &str,
        exit_code: i32,
        executor_session_id: Option<&str>,
        latest_commit: Option<&str>,
        diff_summary: Option<&str>,
        log_tail: Option<&str>,
        is_deploy: bool,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE task_runs SET status = ?2, exit_code = ?3, log_tail = COALESCE(?4, log_tail), finished_at = ?5 WHERE run_id = ?1",
            params![run_id, run_status, exit_code, log_tail, now],
        )?;

        let current_status: String = conn
            .query_row(
                "SELECT status FROM tasks WHERE task_id = ?1",
                params![task_id],
                |r| r.get(0),
            )
            .unwrap_or_else(|_| "running".to_string());

        let next_task_status = if current_status == "waiting_input" && !is_deploy {
            "waiting_input"
        } else if run_status == "succeeded" {
            if is_deploy {
                "deployed"
            } else {
                "in_review"
            }
        } else if run_status == "cancelled" {
            "cancelled"
        } else {
            "failed"
        };

        conn.execute(
            "UPDATE tasks
             SET status = ?2,
                 executor_session_id = COALESCE(?3, executor_session_id),
                 latest_commit = COALESCE(?4, latest_commit),
                 diff_summary = COALESCE(?5, diff_summary),
                 updated_at = ?6
             WHERE task_id = ?1",
            params![
                task_id,
                next_task_status,
                executor_session_id,
                latest_commit,
                diff_summary,
                now
            ],
        )?;
        Ok(())
    }

    pub fn cancel_task_runs(&self, task_id: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE task_runs SET status = 'cancelled', finished_at = COALESCE(finished_at, ?2)
             WHERE task_id = ?1 AND status IN ('queued', 'running')",
            params![task_id, now],
        )?;
        conn.execute(
            "UPDATE tasks SET status = 'cancelled', updated_at = ?2 WHERE task_id = ?1",
            params![task_id, now],
        )?;
        Ok(())
    }

    pub fn latest_run(&self, task_id: &str) -> Result<Option<TaskRunRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT run_id, task_id, worker_id, run_type, executor, status, exit_code, log_tail, started_at, finished_at, created_at
             FROM task_runs WHERE task_id = ?1 ORDER BY created_at DESC LIMIT 1",
            params![task_id],
            |row| {
                Ok(TaskRunRecord {
                    run_id: row.get(0)?,
                    task_id: row.get(1)?,
                    worker_id: row.get(2)?,
                    run_type: row.get(3)?,
                    executor: row.get(4)?,
                    status: row.get(5)?,
                    exit_code: row.get(6)?,
                    log_tail: row.get(7)?,
                    started_at: row.get(8)?,
                    finished_at: row.get(9)?,
                    created_at: row.get(10)?,
                })
            },
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn save_oauth_code(
        &self,
        code: &str,
        client_id: &str,
        redirect_uri: &str,
        code_challenge: &str,
        scope: &str,
        expires_at: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO oauth_codes (code, client_id, redirect_uri, code_challenge, scope, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![code, client_id, redirect_uri, code_challenge, scope, expires_at],
        )?;
        Ok(())
    }

    pub fn consume_oauth_code(
        &self,
        code: &str,
    ) -> Result<Option<(String, String, String, String, String)>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT client_id, redirect_uri, code_challenge, scope, expires_at FROM oauth_codes WHERE code = ?1",
                params![code],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;
        if row.is_some() {
            conn.execute("DELETE FROM oauth_codes WHERE code = ?1", params![code])?;
        }
        Ok(row)
    }

    pub fn save_oauth_token(
        &self,
        token_hash: &str,
        token_type: &str,
        client_id: &str,
        scope: &str,
        expires_at: Option<&str>,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO oauth_tokens (token_hash, token_type, client_id, scope, expires_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![token_hash, token_type, client_id, scope, expires_at, now],
        )?;
        Ok(())
    }

    pub fn verify_oauth_token(
        &self,
        token_hash: &str,
        expected_type: &str,
    ) -> Result<Option<(String, String)>> {
        let conn = self.conn.lock().unwrap();
        let row: Option<(String, String, Option<String>, Option<String>)> = conn
            .query_row(
                "SELECT client_id, scope, expires_at, revoked_at FROM oauth_tokens
                 WHERE token_hash = ?1 AND token_type = ?2",
                params![token_hash, expected_type],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        if let Some((client_id, scope, expires_at, revoked_at)) = row {
            if revoked_at.is_some() {
                return Ok(None);
            }
            if let Some(exp) = expires_at {
                if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(&exp) {
                    if dt < Utc::now() {
                        return Ok(None);
                    }
                }
            }
            return Ok(Some((client_id, scope)));
        }
        Ok(None)
    }
}

fn map_task_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRecord> {
    let manual: i64 = row.get(11)?;
    Ok(TaskRecord {
        task_id: row.get(0)?,
        title: row.get(1)?,
        repo: row.get(2)?,
        base_branch: row.get(3)?,
        work_branch: row.get(4)?,
        status: row.get(5)?,
        assignee: row.get(6)?,
        spec_md: row.get(7)?,
        verify_cmd: row.get(8)?,
        runner_session: row.get(9)?,
        executor_session_id: row.get(10)?,
        manual_override: manual != 0,
        latest_commit: row.get(12)?,
        diff_summary: row.get(13)?,
        created_by: row.get(14)?,
        created_at: row.get(15)?,
        updated_at: row.get(16)?,
    })
}
