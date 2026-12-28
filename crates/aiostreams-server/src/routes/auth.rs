use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

use aiostreams_core::auth::{
    build_oidc_authorisation_request, complete_oidc_login, get_effective_permissions,
    is_admin_user, is_oidc_available, resolve_oidc_permissions, sanitise_next_path,
    validate_credentials, OidcLoginError, SessionSource,
};
use aiostreams_core::{ApiError, ErrorCode, GLOBAL_CONFIG};

use crate::auth_middleware::{
    attach_session, clear_oidc_state_cookie, clear_session_cookie, read_oidc_state_cookie,
    set_oidc_state_cookie, set_session_cookie,
};
use crate::state::{ApiResponse, AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/login", post(login))
        .route("/logout", post(logout))
        .route("/me", get(me))
        .route("/oidc/start", get(oidc_start))
        .route("/oidc/callback", get(oidc_callback))
}

#[derive(Debug, Deserialize)]
struct LoginRequest {
    username: Option<String>,
    password: Option<String>,
}

async fn login(
    headers: HeaderMap,
    Json(req): Json<LoginRequest>,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.oidc.allow_local_login {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Password login is disabled on this instance",
        )));
    }
    let (Some(raw_username), Some(password)) = (req.username, req.password) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "username and password are required",
        )));
    };
    let username = raw_username.trim().to_string();

    if !validate_credentials(&username, &password) {
        tracing::warn!(
            username = %username,
            configured_users = GLOBAL_CONFIG.auth_users.len(),
            user_exists = GLOBAL_CONFIG.auth_users.contains_key(&username),
            "Failed login attempt"
        );
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Unauthorized,
            "Invalid username or password",
        )));
    }

    let permissions = get_effective_permissions(&username);
    let mut resp_headers = HeaderMap::new();
    set_session_cookie(
        &headers,
        &mut resp_headers,
        &username,
        Some(permissions.clone()),
        SessionSource::Password,
    );

    let body = ApiResponse::ok_detail(
        "Logged in successfully",
        Some(json!({
            "username": username,
            "isAdmin": is_admin_user(&username),
            "permissions": permissions,
            "source": "password",
        })),
    );
    Ok((StatusCode::OK, resp_headers, body).into_response())
}

async fn logout() -> Response {
    let mut resp_headers = HeaderMap::new();
    clear_session_cookie(&mut resp_headers);
    let body = ApiResponse::<serde_json::Value>::ok_detail("Logged out successfully", None);
    (StatusCode::OK, resp_headers, body).into_response()
}

async fn me(headers: HeaderMap) -> Result<impl IntoResponse, ServerError> {
    let user = attach_session(&headers).ok_or_else(|| {
        ServerError(ApiError::new(ErrorCode::Unauthorized))
    })?;
    Ok(ApiResponse::ok(user))
}

#[derive(Debug, Deserialize)]
struct OidcStartQuery {
    next: Option<String>,
}

fn fail_to_login(code: &str, resp_headers: Option<HeaderMap>) -> Response {
    let redir = Redirect::temporary(&format!("/login?error={code}"));
    if let Some(h) = resp_headers {
        (h, redir).into_response()
    } else {
        redir.into_response()
    }
}

async fn oidc_start(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<OidcStartQuery>,
) -> Response {
    if !GLOBAL_CONFIG.oidc.enabled {
        return fail_to_login("oidc_disabled", None);
    }
    if !is_oidc_available() {
        return fail_to_login("oidc_not_configured", None);
    }

    match build_oidc_authorisation_request(&state.http).await {
        Ok(auth_req) => {
            let mut resp_headers = HeaderMap::new();
            let next = sanitise_next_path(q.next.as_deref(), "/dashboard/");
            set_oidc_state_cookie(
                &headers,
                &mut resp_headers,
                &auth_req.state,
                &auth_req.nonce,
                &auth_req.code_verifier,
                &next,
            );
            (resp_headers, Redirect::temporary(&auth_req.url)).into_response()
        }
        Err(err) => {
            tracing::error!("OIDC discovery/request build failed: {:?}", err);
            fail_to_login("oidc_discovery_failed", None)
        }
    }
}

#[derive(Debug, Deserialize)]
struct OidcCallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

async fn oidc_callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<OidcCallbackQuery>,
) -> Response {
    if !is_oidc_available() {
        return fail_to_login("oidc_disabled", None);
    }

    let mut resp_headers = HeaderMap::new();
    let blob = read_oidc_state_cookie(&headers);
    clear_oidc_state_cookie(&mut resp_headers);

    let Some(blob) = blob else {
        tracing::warn!("SSO callback carried no valid state cookie");
        return fail_to_login("oidc_state_invalid", Some(resp_headers));
    };

    if let Some(err_code) = q.error {
        tracing::warn!(
            error = %err_code,
            description = ?q.error_description,
            "SSO provider returned an error"
        );
        return fail_to_login("oidc_denied", Some(resp_headers));
    }

    if q.state.as_deref() != Some(blob.st.as_str()) {
        return fail_to_login("oidc_state_invalid", Some(resp_headers));
    }

    let Some(code) = q.code else {
        return fail_to_login("oidc_exchange_failed", Some(resp_headers));
    };

    let identity = match complete_oidc_login(&state.http, &code, &blob.v, &blob.n).await {
        Ok(id) => id,
        Err(OidcLoginError::ClaimsInvalid(msg)) => {
            tracing::error!("SSO claims invalid: {msg}");
            return fail_to_login("oidc_claims_invalid", Some(resp_headers));
        }
        Err(OidcLoginError::DiscoveryFailed(msg)) | Err(OidcLoginError::ExchangeFailed(msg)) => {
            tracing::warn!("SSO exchange failed: {msg}");
            return fail_to_login("oidc_exchange_failed", Some(resp_headers));
        }
    };

    let is_local_user = GLOBAL_CONFIG.auth_users.contains_key(&identity.username);
    if is_local_user && !GLOBAL_CONFIG.oidc.link_by_username {
        tracing::error!(
            username = %identity.username,
            "SSO login refused due to local username conflict"
        );
        return fail_to_login("oidc_username_conflict", Some(resp_headers));
    }

    let permissions = if is_local_user {
        get_effective_permissions(&identity.username)
    } else {
        let Some(perms) = resolve_oidc_permissions(
            &identity.groups,
            &GLOBAL_CONFIG.oidc.group_permissions,
            &GLOBAL_CONFIG.oidc.default_permissions,
        ) else {
            tracing::warn!(
                username = %identity.username,
                "SSO login refused: no permissions mapped for user groups"
            );
            return fail_to_login("oidc_no_permissions", Some(resp_headers));
        };
        perms
    };

    set_session_cookie(
        &headers,
        &mut resp_headers,
        &identity.username,
        Some(permissions),
        SessionSource::Oidc,
    );
    let next = sanitise_next_path(Some(&blob.nx), "/dashboard/");
    (resp_headers, Redirect::temporary(&next)).into_response()
}
