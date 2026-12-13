use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::env;
use std::fs;
use std::io::{self, Read};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HookTurnEvent {
    pub task_id: String,
    pub run_id: Option<String>,
    pub src: String,
    pub session_id: Option<String>,
    pub text: String,
    pub ts_ms: u128,
}

/// Entrypoint for `agent-worker hook-event --src <claude|codex>`.
/// Always returns 0 so CLI hooks are never blocked.
pub fn handle_hook_event_cli(args: &[String]) -> i32 {
    let mut src = "claude".to_string();
    let mut extra_json_arg: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        if args[i] == "--src" && i + 1 < args.len() {
            src = args[i + 1].clone();
            i += 2;
        } else {
            if args[i].trim_start().starts_with('{') {
                extra_json_arg = Some(args[i].clone());
            }
            i += 1;
        }
    }

    let _ = process_hook_event(&src, extra_json_arg.as_deref());
    0
}

fn process_hook_event(src: &str, extra_json_arg: Option<&str>) -> Option<()> {
    // Only activate inside Agent Hub managed interactive tmux panes;
    // coexists cleanly with manual sessions and agent-relay.
    let event_dir = env::var("AGENT_HUB_EVENT_DIR").ok()?;
    let task_id = env::var("AGENT_HUB_TASK_ID").ok()?;
    if event_dir.trim().is_empty() || task_id.trim().is_empty() {
        return None;
    }

    let mut stdin_buf = String::new();
    let _ = io::stdin().read_to_string(&mut stdin_buf);
    let payload = parse_payload(&stdin_buf, extra_json_arg)?;

    let (text, session_id) = extract_turn_output(src, &payload)?;
    if text.trim().is_empty() {
        return None;
    }

    let dir = PathBuf::from(&event_dir);
    fs::create_dir_all(&dir).ok()?;

    let active_run_path = dir.join(format!("{task_id}.active_run"));
    let run_id = fs::read_to_string(&active_run_path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);

    let event = HookTurnEvent {
        task_id: task_id.clone(),
        run_id,
        src: src.to_string(),
        session_id,
        text,
        ts_ms,
    };

    let tmp_path = dir.join(format!("{task_id}.event.tmp"));
    let final_path = dir.join(format!("{task_id}.event.json"));
    let serialized = serde_json::to_string_pretty(&event).ok()?;
    fs::write(&tmp_path, serialized).ok()?;
    fs::rename(&tmp_path, &final_path).ok()?;
    Some(())
}

pub fn parse_payload(stdin_raw: &str, cli_arg: Option<&str>) -> Option<Value> {
    if !stdin_raw.trim().is_empty() {
        if let Ok(v) = serde_json::from_str::<Value>(stdin_raw) {
            return Some(v);
        }
    }
    if let Some(arg) = cli_arg {
        if let Ok(v) = serde_json::from_str::<Value>(arg) {
            return Some(v);
        }
    }
    None
}

pub fn extract_turn_output(src: &str, payload: &Value) -> Option<(String, Option<String>)> {
    if src == "claude" {
        let bg_non_empty = payload
            .get("background_tasks")
            .and_then(|v| v.as_array())
            .map(|a| !a.is_empty())
            .unwrap_or(false);

        let mut text = payload
            .get("last_assistant_message")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        if text.trim().is_empty() {
            if let Some(tp) = payload.get("transcript_path").and_then(|v| v.as_str()) {
                text = read_claude_transcript_tail(tp).unwrap_or_default();
            }
        }

        if bg_non_empty && !looks_like_request(&text) {
            return None;
        }

        let sid = payload
            .get("session_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .filter(|s| !s.is_empty());

        Some((text, sid))
    } else {
        // codex notify payload: last-assistant-message / thread-id
        let text = payload
            .get("last-assistant-message")
            .or_else(|| payload.get("last_assistant_message"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let sid = payload
            .get("thread-id")
            .or_else(|| payload.get("session_id"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .filter(|s| !s.is_empty());
        Some((text, sid))
    }
}

fn looks_like_request(text: &str) -> bool {
    let lower = text.to_lowercase();
    text.contains('?')
        || text.contains('？')
        || lower.contains("please confirm")
        || lower.contains("should i")
        || lower.contains("waiting for your")
        || lower.contains("waiting for input")
        || lower.contains("waiting for approval")
        || text.contains("请确认")
        || text.contains("是否")
        || text.contains("需要你")
}

fn read_claude_transcript_tail(path: &str) -> Option<String> {
    let raw = fs::read_to_string(path).ok()?;
    for line in raw.lines().rev() {
        let Ok(obj) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if obj.get("type").and_then(|v| v.as_str()) == Some("assistant") {
            if let Some(blocks) = obj
                .get("message")
                .and_then(|m| m.get("content"))
                .and_then(|c| c.as_array())
            {
                let mut parts = Vec::new();
                for blk in blocks {
                    if blk.get("type").and_then(|v| v.as_str()) == Some("text") {
                        if let Some(t) = blk.get("text").and_then(|v| v.as_str()) {
                            parts.push(t);
                        }
                    }
                }
                if !parts.is_empty() {
                    return Some(parts.join("\n"));
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extracts_claude_stop_payload() {
        let p = json!({
            "session_id": "sid-123",
            "last_assistant_message": "All tests pass.",
            "background_tasks": []
        });
        let (text, sid) = extract_turn_output("claude", &p).unwrap();
        assert_eq!(text, "All tests pass.");
        assert_eq!(sid.as_deref(), Some("sid-123"));
    }

    #[test]
    fn skips_claude_background_idle_turn_unless_request() {
        let idle = json!({
            "session_id": "sid-123",
            "last_assistant_message": "Waiting for background build.",
            "background_tasks": [{"id": "bg1"}]
        });
        assert!(extract_turn_output("claude", &idle).is_none());

        let asking = json!({
            "session_id": "sid-123",
            "last_assistant_message": "Build is running; should I also update the schema?",
            "background_tasks": [{"id": "bg1"}]
        });
        assert!(extract_turn_output("claude", &asking).is_some());
    }

    #[test]
    fn extracts_codex_notify_payload() {
        let p = json!({
            "thread-id": "th-999",
            "last-assistant-message": "Refactored module."
        });
        let (text, sid) = extract_turn_output("codex", &p).unwrap();
        assert_eq!(text, "Refactored module.");
        assert_eq!(sid.as_deref(), Some("th-999"));
    }
}
