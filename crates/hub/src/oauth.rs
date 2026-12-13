use crate::AppState;
use axum::extract::{Form, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::Json;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use chrono::{Duration, Utc};
use rand::RngCore;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthRole {
    Orchestrator(String),
    Worker,
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

fn random_token(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(&buf)
}

pub fn verify_admin_basic_auth(state: &AppState, headers: &HeaderMap) -> bool {
    let (_user, pass) = extract_basic_auth(headers);
    pass.as_deref() == Some(state.config.admin_passcode.as_str())
}

pub fn authenticate_mcp_request(state: &AppState, headers: &HeaderMap) -> Option<AuthRole> {
    let auth = headers.get("authorization")?.to_str().ok()?;
    let token = auth.strip_prefix("Bearer ")?.trim();
    if token.is_empty() {
        return None;
    }

    if let Some(ref static_tok) = state.config.orchestrator_static_token {
        if token == static_tok {
            return Some(AuthRole::Orchestrator(
                state.config.default_orchestrator_id.clone(),
            ));
        }
    }

    if token == state.config.worker_mcp_token {
        return Some(AuthRole::Worker);
    }

    let token_hash = sha256_hex(token);
    if let Ok(Some((client_id, scope))) = state.db.verify_oauth_token(&token_hash, "access") {
        if scope.contains("mcp:worker") && !scope.contains("mcp:orchestrator") {
            return Some(AuthRole::Worker);
        }
        let orch_id = if client_id.is_empty() {
            state.config.default_orchestrator_id.clone()
        } else {
            client_id
        };
        return Some(AuthRole::Orchestrator(orch_id));
    }

    None
}

pub async fn protected_resource_metadata(State(state): State<AppState>) -> impl IntoResponse {
    Json(json!({
        "resource": format!("{}/mcp", state.config.base_url),
        "authorization_servers": [state.config.base_url],
        "scopes_supported": ["mcp:orchestrator", "mcp:worker"],
        "bearer_methods_supported": ["header"]
    }))
}

pub async fn authorization_server_metadata(State(state): State<AppState>) -> impl IntoResponse {
    let base = &state.config.base_url;
    Json(json!({
        "issuer": base,
        "authorization_endpoint": format!("{base}/oauth/authorize"),
        "token_endpoint": format!("{base}/oauth/token"),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["client_secret_post", "client_secret_basic", "none"],
        "scopes_supported": ["mcp:orchestrator", "mcp:worker"]
    }))
}

#[derive(Debug, Deserialize)]
pub struct AuthorizeQuery {
    pub client_id: String,
    pub redirect_uri: String,
    pub state: Option<String>,
    pub scope: Option<String>,
    pub code_challenge: Option<String>,
}

pub async fn authorize_get(
    State(state): State<AppState>,
    Query(q): Query<AuthorizeQuery>,
) -> Response {
    if q.client_id != state.config.oauth_client_id {
        return (StatusCode::BAD_REQUEST, "Invalid client_id").into_response();
    }
    let scope = q.scope.unwrap_or_else(|| "mcp:orchestrator".to_string());
    let st = q.state.unwrap_or_default();
    let cc = q.code_challenge.unwrap_or_default();
    let html = format!(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Agent Hub OAuth Authorization</title>
<style>
body {{ font-family: -apple-system, BlinkMacSystemFont, sans-serif; background:#0f172a; color:#e2e8f0; display:flex; align-items:center; justify-content:center; min-height:100vh; margin:0; padding:16px; }}
.card {{ background:#1e293b; border:1px solid #334155; border-radius:12px; padding:24px; max-width:420px; width:100%; }}
h1 {{ font-size:20px; margin:0 0 12px; }}
p {{ font-size:13px; color:#94a3b8; word-break:break-all; }}
input[type=password] {{ width:100%; box-sizing:border-box; padding:10px 12px; border-radius:8px; border:1px solid #475569; background:#0f172a; color:#f8fafc; margin:12px 0 16px; font-size:15px; }}
button {{ width:100%; padding:10px 16px; border:none; border-radius:8px; background:#3b82f6; color:white; font-weight:600; font-size:15px; cursor:pointer; }}
button:hover {{ background:#2563eb; }}
</style>
</head>
<body>
<div class="card">
  <h1>Authorize Agent Hub MCP</h1>
  <p>Client: <strong>{client_id}</strong></p>
  <p>Scope: <code>{scope}</code></p>
  <p>Redirect: <code>{redirect_uri}</code></p>
  <form method="post" action="/oauth/authorize">
    <input type="hidden" name="client_id" value="{client_id}"/>
    <input type="hidden" name="redirect_uri" value="{redirect_uri}"/>
    <input type="hidden" name="state" value="{st}"/>
    <input type="hidden" name="scope" value="{scope}"/>
    <input type="hidden" name="code_challenge" value="{cc}"/>
    <label for="passcode">Admin Passcode (ADMIN_PASSCODE)</label>
    <input id="passcode" name="passcode" type="password" required autofocus placeholder="Enter passcode"/>
    <button type="submit">Approve</button>
  </form>
</div>
</body>
</html>"#,
        client_id = html_escape(&q.client_id),
        scope = html_escape(&scope),
        redirect_uri = html_escape(&q.redirect_uri),
        st = html_escape(&st),
        cc = html_escape(&cc),
    );
    Html(html).into_response()
}

#[derive(Debug, Deserialize)]
pub struct AuthorizeForm {
    pub client_id: String,
    pub redirect_uri: String,
    pub state: Option<String>,
    pub scope: Option<String>,
    pub code_challenge: Option<String>,
    pub passcode: String,
}

pub async fn authorize_post(
    State(state): State<AppState>,
    Form(form): Form<AuthorizeForm>,
) -> Response {
    if form.client_id != state.config.oauth_client_id {
        return (StatusCode::BAD_REQUEST, "Invalid client_id").into_response();
    }
    if form.passcode != state.config.admin_passcode {
        return (StatusCode::FORBIDDEN, "Invalid passcode").into_response();
    }

    let code = random_token(24);
    let scope = form.scope.unwrap_or_else(|| "mcp:orchestrator".to_string());
    let challenge = form.code_challenge.unwrap_or_default();
    let expires_at = (Utc::now() + Duration::minutes(5)).to_rfc3339();

    if let Err(e) = state.db.save_oauth_code(
        &code,
        &form.client_id,
        &form.redirect_uri,
        &challenge,
        &scope,
        &expires_at,
    ) {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("DB error: {e}")).into_response();
    }

    let sep = if form.redirect_uri.contains('?') { "&" } else { "?" };
    let mut target = format!("{}{sep}code={code}", form.redirect_uri);
    if let Some(st) = form.state {
        if !st.is_empty() {
            target.push_str(&format!("&state={st}"));
        }
    }
    Redirect::to(&target).into_response()
}

#[derive(Debug, Deserialize)]
pub struct TokenForm {
    pub grant_type: String,
    pub code: Option<String>,
    pub redirect_uri: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub code_verifier: Option<String>,
    pub refresh_token: Option<String>,
}

pub async fn token_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<TokenForm>,
) -> Response {
    let (basic_id, basic_secret) = extract_basic_auth(&headers);
    let client_id = form.client_id.or(basic_id).unwrap_or_default();
    let client_secret = form.client_secret.or(basic_secret);

    if client_id != state.config.oauth_client_id {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "invalid_client", "error_description": "Unknown client_id"})),
        )
            .into_response();
    }
    if let Some(ref secret) = client_secret {
        if secret != &state.config.oauth_client_secret {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "invalid_client", "error_description": "Invalid client_secret"})),
            )
                .into_response();
        }
    }

    match form.grant_type.as_str() {
        "authorization_code" => {
            let Some(code) = form.code else {
                return (StatusCode::BAD_REQUEST, Json(json!({"error": "invalid_request"})))
                    .into_response();
            };
            let record = match state.db.consume_oauth_code(&code) {
                Ok(Some(r)) => r,
                _ => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error": "invalid_grant", "error_description": "Invalid or expired code"})),
                    )
                        .into_response();
                }
            };
            let (stored_client_id, stored_redirect, stored_challenge, scope, expires_at) = record;
            if stored_client_id != client_id {
                return (StatusCode::BAD_REQUEST, Json(json!({"error": "invalid_grant"})))
                    .into_response();
            }
            if let Some(ref redir) = form.redirect_uri {
                if redir != &stored_redirect {
                    return (StatusCode::BAD_REQUEST, Json(json!({"error": "invalid_grant"})))
                        .into_response();
                }
            }
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(&expires_at) {
                if dt < Utc::now() {
                    return (StatusCode::BAD_REQUEST, Json(json!({"error": "invalid_grant"})))
                        .into_response();
                }
            }
            if !stored_challenge.is_empty() {
                let Some(verifier) = form.code_verifier else {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error": "invalid_grant", "error_description": "Missing code_verifier"})),
                    )
                        .into_response();
                };
                let computed = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
                if computed != stored_challenge {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error": "invalid_grant", "error_description": "PKCE verification failed"})),
                    )
                        .into_response();
                }
            }
            issue_token_pair(&state, &client_id, &scope)
        }
        "refresh_token" => {
            let Some(rt) = form.refresh_token else {
                return (StatusCode::BAD_REQUEST, Json(json!({"error": "invalid_request"})))
                    .into_response();
            };
            let rt_hash = sha256_hex(&rt);
            match state.db.verify_oauth_token(&rt_hash, "refresh") {
                Ok(Some((stored_cid, scope))) if stored_cid == client_id => {
                    issue_token_pair(&state, &client_id, &scope)
                }
                _ => (StatusCode::BAD_REQUEST, Json(json!({"error": "invalid_grant"})))
                    .into_response(),
            }
        }
        _ => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "unsupported_grant_type"})),
        )
            .into_response(),
    }
}

fn issue_token_pair(state: &AppState, client_id: &str, scope: &str) -> Response {
    let access_token = random_token(32);
    let refresh_token = random_token(40);
    let ttl = state.config.access_token_ttl_secs;
    let access_exp = (Utc::now() + Duration::seconds(ttl)).to_rfc3339();
    let refresh_exp = (Utc::now() + Duration::days(365)).to_rfc3339();

    if let Err(e) = state.db.save_oauth_token(
        &sha256_hex(&access_token),
        "access",
        client_id,
        scope,
        Some(&access_exp),
    ) {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("DB error: {e}")).into_response();
    }
    if let Err(e) = state.db.save_oauth_token(
        &sha256_hex(&refresh_token),
        "refresh",
        client_id,
        scope,
        Some(&refresh_exp),
    ) {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("DB error: {e}")).into_response();
    }

    Json(json!({
        "access_token": access_token,
        "token_type": "Bearer",
        "expires_in": ttl,
        "refresh_token": refresh_token,
        "scope": scope
    }))
    .into_response()
}

pub fn extract_basic_auth(headers: &HeaderMap) -> (Option<String>, Option<String>) {
    let Some(val) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
        return (None, None);
    };
    let Some(b64) = val.strip_prefix("Basic ") else {
        return (None, None);
    };
    let Ok(bytes) = STANDARD.decode(b64.trim()) else {
        return (None, None);
    };
    let Ok(decoded) = String::from_utf8(bytes) else {
        return (None, None);
    };
    match decoded.split_once(':') {
        Some((id, sec)) => (Some(id.to_string()), Some(sec.to_string())),
        None => (None, None),
    }
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}
