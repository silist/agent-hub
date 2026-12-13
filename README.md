# agent-hub

A lightweight, self-hosted **multi-agent coding orchestration & deployment control plane** built in Rust.

- **Control Plane (`agent-hub`)**: Single-binary Rust + SQLite server (~20–50 MB RAM, ideal for a 1C1G VPS). Exposes a **Streamable HTTP Remote MCP** (`POST /mcp`) with built-in single-user **OAuth 2.1 (PKCE + persistent refresh tokens)** for remote MCP clients (Gemini App, Claude Desktop, Cursor, etc.), a `/ws/worker` WebSocket gateway, and a Basic-Auth-protected Web Dashboard (`GET /`).
- **Execution Plane (`agent-worker`)**: Outbound WebSocket daemon for any Linux/macOS host (NAS, home server, workstation, WSL). Runs any config-driven CLI coding agent (Claude Code, Codex, OpenCode, Aider, Antigravity, custom scripts) inside isolated `git worktree` + `tmux` sessions so humans can `tmux attach` and take over at any time.
- **Dual-Bus Collaboration**: **Git branches/worktrees** sync code across any Git host (GitHub, GitLab, Gitea, self-hosted SSH); the Hub's **Task-Scoped Message Bus** lets orchestrators and workers exchange specs, questions, answers, reviews, and deployment reports.

## Highlights

- **Dynamic Executor Registry**: Register any CLI agent in `agent-worker.toml` (`command`, `base_args`, `prompt_flag`, `resume_flag`, `session_parser`) — no hub recompilation needed.
- **Auto-Routing**: Omit `worker_id` on `dispatch_task` or `request_deploy` to automatically pick the least-loaded online worker supporting that executor or whitelisted deploy target.
- **Zero Arbitrary Shell Execution**: Deployments only accept whitelisted target names mapped to local commands in `agent-worker.toml`.
- **Static Linux Binaries**: Prebuilt `x86_64-unknown-linux-musl` (and `aarch64` via GitHub Actions) tarballs with zero glibc dependency.

## Quick Start

### 1. Deploy `agent-hub` on a public server (1C1G is plenty)

Download a release tarball or build from source (`cargo build --release -p agent-hub`):

```bash
sudo install -m 755 agent-hub /usr/local/bin/agent-hub
sudo mkdir -p /etc/agent-hub /var/lib/agent-hub
sudo cp deploy/agent-hub.env.example /etc/agent-hub/agent-hub.env
# Edit /etc/agent-hub/agent-hub.env (set HUB_BASE_URL, OAUTH_CLIENT_SECRET, ADMIN_PASSCODE, tokens)
sudo cp deploy/agent-hub.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now agent-hub
```

Put Caddy (`deploy/Caddyfile.example`) or Nginx (`deploy/nginx-agent-hub.conf.example`) in front of `127.0.0.1:8787` with HTTPS.

### 2. Connect your Remote MCP Client

- **MCP Server URL**: `https://hub.example.com/mcp` (Streamable HTTP)
- **OAuth Client ID / Secret**: values from `OAUTH_CLIENT_ID` / `OAUTH_CLIENT_SECRET`
- Approve the OAuth consent page using `ADMIN_PASSCODE`.
- Access the Web Dashboard at `https://hub.example.com/` using HTTP Basic Auth (any username + `ADMIN_PASSCODE`).

### 3. Deploy `agent-worker` on one or more execution hosts

```bash
sudo install -m 755 agent-worker /usr/local/bin/agent-worker
sudo install -m 755 scripts/run-wrapper.sh /usr/local/bin/agent-run-wrapper.sh
sudo mkdir -p /etc/agent-hub
sudo cp deploy/agent-worker.toml.example /etc/agent-hub/agent-worker.toml
# Edit executors, default_git_host, and deploy_targets in /etc/agent-hub/agent-worker.toml
sudo cp deploy/agent-worker.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now agent-worker
```

See [`DESIGN.md`](./DESIGN.md) for the full architecture, SQLite schema, MCP tool definitions, and WebSocket protocol.
