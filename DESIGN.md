# Agent Hub — Architecture & Protocol Design

## 1. Overview

`agent-hub` is a lightweight, self-hosted control plane for coordinating heterogeneous coding agents across devices. It separates **code synchronization (Git branches + worktrees)** from **control and inter-agent communication (Streamable HTTP Remote MCP + WebSocket)**.

### Core Principles

- **Client-Agnostic Orchestration**: Any MCP-compatible client (Gemini App, Claude Desktop, Cursor, custom scripts) can connect as an orchestrator over Streamable HTTP + OAuth 2.1 (PKCE).
- **Dynamic, Config-Driven Workers**: Workers register their own executors (`claude-default`, `codex`, `aider`, custom CLIs) and whitelisted deployment targets at runtime.
- **Human-Friendly Execution (`tmux` + `git worktree`)**: Workers execute tasks inside detached `tmux` sessions via a pluggable `RunnerBackend` trait, allowing operators to `tmux attach`, inspect, or take over manually at any time (`manual_override = 1`).
- **Minimal Footprint**: Single Rust binary + bundled SQLite (WAL mode), using ~20–50 MB RAM on a 1C1G VPS.

## 2. Authentication & Security

- **Streamable HTTP MCP (`POST /mcp`)**:
  - Unauthenticated calls return `401 Unauthorized` with `WWW-Authenticate: Bearer resource_metadata="<HUB_BASE_URL>/.well-known/oauth-protected-resource"`.
  - Built-in single-user OAuth 2.1 endpoints (`/.well-known/oauth-protected-resource`, `/.well-known/oauth-authorization-server`, `/oauth/authorize`, `/oauth/token`) supporting PKCE S256 and persistent refresh tokens.
  - Worker-side CLI agents authenticate via static scoped `WORKER_MCP_TOKEN` (restricted to `list_tasks`, `get_task_thread`, `post_message`).
- **Web Dashboard (`GET /`, `/api/*`)**: Protected by HTTP Basic Auth using `ADMIN_PASSCODE`.
- **Whitelisted Deployments**: `request_deploy` accepts only a target name and branch; the actual command is mapped locally in `agent-worker.toml`.

## 3. MCP Tools (7 Core Tools)

| Tool | Role Scope | Summary |
| :--- | :--- | :--- |
| `list_workers` | Orchestrator | List registered workers, online status, executors, active runs, and deploy targets |
| `list_tasks` | All | Filter tasks by status, repo, assignee, or `unread_for` inbox |
| `create_task` | Orchestrator | Create a task bound to a Git repo (`owner/repo` or full Git URL) and isolated work branch |
| `get_task_thread` | All | Fetch task metadata, `runner_session`, `diff_summary`, latest run logs, and message history |
| `post_message` | All | Exchange structured messages (`spec`, `handoff`, `question`, `answer`, `review`, `status_update`) |
| `dispatch_task` | Orchestrator | Dispatch or resume a task on any registered executor (auto-selects least-loaded worker if `worker_id` omitted) |
| `request_deploy` | Orchestrator | Trigger a whitelisted deployment target (auto-resolves worker from `deploy_targets` if `worker_id` omitted) |

## 4. Worker WebSocket Protocol (`/ws/worker`)

All frames follow `{"type": "...", "ts": "...", "payload": {...}}`.

- **Worker → Hub**: `register`, `heartbeat`, `run_started`, `log_chunk`, `run_finished`, `deploy_finished`
- **Hub → Worker**: `dispatch_run`, `cancel_run`, `dispatch_deploy`

## 5. Worker Execution Lifecycle (`TmuxRunner`)

1. Resolve repository URL via `default_git_host` or full Git URL (`https://`, `ssh://`, `git@`), update bare mirror, and create/reuse isolated `git worktree`.
2. Write `.agent-prompt.md` with task spec and collaboration instructions.
3. Create/reuse detached `tmux` session (`agent-<task_id>-<repo>`) with `remain-on-exit on` and `pipe-pane` log capture.
4. Execute `scripts/run-wrapper.sh` driven by `agent-worker.toml` (`command`, `base_args`, `prompt_flag`, `resume_flag`, `session_parser`), run optional `verify_cmd`, push `work_branch`, and report `run_finished` (including extracted `executor_session_id`, `latest_commit`, and `diff_summary`).
