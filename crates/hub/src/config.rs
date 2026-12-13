use anyhow::Result;
use std::env;

#[derive(Debug, Clone)]
pub struct HubConfig {
    pub bind_addr: String,
    pub base_url: String,
    pub db_path: String,
    pub default_orchestrator_id: String,
    pub oauth_client_id: String,
    pub oauth_client_secret: String,
    pub admin_passcode: String,
    pub worker_mcp_token: String,
    pub worker_ws_token: String,
    pub orchestrator_static_token: Option<String>,
    pub access_token_ttl_secs: i64,
}

impl HubConfig {
    pub fn from_env() -> Result<Self> {
        let base_url = env::var("HUB_BASE_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8787".to_string())
            .trim_end_matches('/')
            .to_string();

        Ok(Self {
            bind_addr: env::var("HUB_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8787".to_string()),
            base_url,
            db_path: env::var("HUB_DB_PATH").unwrap_or_else(|_| "./agent-hub.db".to_string()),
            default_orchestrator_id: env::var("DEFAULT_ORCHESTRATOR_ID")
                .unwrap_or_else(|_| "orchestrator".to_string()),
            oauth_client_id: env::var("OAUTH_CLIENT_ID")
                .unwrap_or_else(|_| "agent-hub-client".to_string()),
            oauth_client_secret: env::var("OAUTH_CLIENT_SECRET")
                .unwrap_or_else(|_| "change-me-oauth-secret".to_string()),
            admin_passcode: env::var("ADMIN_PASSCODE")
                .unwrap_or_else(|_| "change-me-passcode".to_string()),
            worker_mcp_token: env::var("WORKER_MCP_TOKEN")
                .unwrap_or_else(|_| "change-me-worker-mcp-token".to_string()),
            worker_ws_token: env::var("WORKER_WS_TOKEN")
                .unwrap_or_else(|_| "change-me-worker-ws-token".to_string()),
            orchestrator_static_token: env::var("ORCHESTRATOR_STATIC_TOKEN")
                .ok()
                .filter(|s| !s.trim().is_empty()),
            access_token_ttl_secs: env::var("ACCESS_TOKEN_TTL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3600),
        })
    }
}
