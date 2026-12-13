mod config;
mod db;
mod mcp;
mod oauth;
mod ui;
mod ws;

use anyhow::Result;
use axum::routing::{get, post};
use axum::Router;
use config::HubConfig;
use db::Db;
use std::sync::Arc;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing::info;
use ws::WsHub;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<HubConfig>,
    pub db: Db,
    pub ws_hub: WsHub,
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(ui::healthz))
        .route("/", get(ui::index_page))
        .route("/api/overview", get(ui::api_overview))
        .route(
            "/api/tasks/{task_id}/manual-override",
            post(ui::api_manual_override),
        )
        .route(
            "/.well-known/oauth-protected-resource",
            get(oauth::protected_resource_metadata),
        )
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(oauth::protected_resource_metadata),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(oauth::authorization_server_metadata),
        )
        .route(
            "/.well-known/openid-configuration",
            get(oauth::authorization_server_metadata),
        )
        .route(
            "/oauth/authorize",
            get(oauth::authorize_get).post(oauth::authorize_post),
        )
        .route("/oauth/token", post(oauth::token_endpoint))
        .route("/mcp", post(mcp::mcp_post))
        .route("/ws/worker", get(ws::ws_worker_handler))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "agent_hub=info,tower_http=info".into()),
        )
        .init();

    let config = HubConfig::from_env()?;
    let db = Db::open(&config.db_path)?;
    let bind_addr = config.bind_addr.clone();
    let base_url = config.base_url.clone();

    let state = AppState {
        config: Arc::new(config),
        db,
        ws_hub: WsHub::default(),
    };

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    info!("agent-hub listening on http://{bind_addr} (public base: {base_url})");
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_protocol::WorkerRegisterPayload;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
    use base64::Engine;
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    use tower::ServiceExt;

    fn test_state() -> AppState {
        let config = HubConfig {
            bind_addr: "127.0.0.1:0".into(),
            base_url: "https://hub.example.com".into(),
            db_path: ":memory:".into(),
            default_orchestrator_id: "orchestrator".into(),
            oauth_client_id: "test-client".into(),
            oauth_client_secret: "test-secret".into(),
            admin_passcode: "top-secret".into(),
            worker_mcp_token: "worker-mcp-tok".into(),
            worker_ws_token: "worker-ws-tok".into(),
            orchestrator_static_token: Some("orch-static-tok".into()),
            access_token_ttl_secs: 3600,
        };
        AppState {
            config: Arc::new(config),
            db: Db::open(":memory:").unwrap(),
            ws_hub: WsHub::default(),
        }
    }

    #[tokio::test]
    async fn web_ui_requires_basic_auth() {
        let app = build_router(test_state());
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/api/overview").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        let auth = format!("Basic {}", STANDARD.encode("admin:top-secret"));
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/api/overview")
                    .header("authorization", auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn oauth_pkce_dynamic_dispatch_and_scope_flow() {
        let state = test_state();
        // Register a generic worker supporting custom executor 'codex' and deploy target 'demo-prod'
        let mut deploy_targets = BTreeMap::new();
        deploy_targets.insert("owner/demo".to_string(), vec!["demo-prod".to_string()]);
        state
            .db
            .upsert_worker(&WorkerRegisterPayload {
                worker_id: "worker-1".into(),
                display_name: "Linux Worker 1".into(),
                executors: vec!["claude-default".into(), "codex".into()],
                deploy_targets,
                active_sessions: vec![],
            })
            .unwrap();

        let app = build_router(state);

        // 1. Unauthenticated /mcp -> 401 with resource_metadata
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // 2. OAuth PKCE authorize + token exchange
        let verifier = "pkce-verifier-for-generic-agent-hub-123456";
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let form_body = format!(
            "client_id=test-client&redirect_uri=https%3A%2F%2Fclient.example.com%2Fcallback&state=xyz&scope=mcp%3Aorchestrator&code_challenge={challenge}&passcode=top-secret"
        );
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/oauth/authorize")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(Body::from(form_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SEE_OTHER);
        let loc = res.headers().get("location").unwrap().to_str().unwrap().to_string();
        let code = loc.split("code=").nth(1).unwrap().split('&').next().unwrap();

        let token_body = format!(
            "grant_type=authorization_code&code={code}&redirect_uri=https%3A%2F%2Fclient.example.com%2Fcallback&client_id=test-client&client_secret=test-secret&code_verifier={verifier}"
        );
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/oauth/token")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(Body::from(token_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), 1024 * 64).await.unwrap();
        let tok: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let access_token = tok["access_token"].as_str().unwrap().to_string();

        // 3. Create task + auto-route dispatch_task without specifying worker_id
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {access_token}"))
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"create_task","arguments":{"title":"Add health endpoint","repo":"owner/demo","spec_md":"Add GET /health"}}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = axum::body::to_bytes(res.into_body(), 1024 * 64).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let created: serde_json::Value =
            serde_json::from_str(v["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        let task_id = created["task"]["task_id"].as_str().unwrap().to_string();

        let dispatch_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "dispatch_task",
                "arguments": { "task_id": task_id, "executor": "codex" }
            }
        });
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {access_token}"))
                    .body(Body::from(dispatch_req.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = axum::body::to_bytes(res.into_body(), 1024 * 64).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["result"]["isError"], false);
        let d: serde_json::Value =
            serde_json::from_str(v["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(d["selected_worker"], "worker-1");

        // 4. Worker role cannot call request_deploy
        let deny_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "request_deploy",
                "arguments": {"task_id": task_id, "target": "demo-prod"}
            }
        });
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer worker-mcp-tok")
                    .body(Body::from(deny_req.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = axum::body::to_bytes(res.into_body(), 1024 * 64).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["result"]["isError"], true);
    }
}
