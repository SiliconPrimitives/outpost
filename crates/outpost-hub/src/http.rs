use crate::state::HubState;
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use outpost_protocol::*;
use serde_json::json;
use std::sync::Arc;

pub fn check_bearer_token(headers: &HeaderMap, expected: Option<&str>) -> bool {
    let Some(expected) = expected else {
        return true;
    };
    let Some(val) = headers.get(axum::http::header::AUTHORIZATION) else {
        return false;
    };
    let Ok(s) = val.to_str() else {
        return false;
    };
    s.strip_prefix("Bearer ") == Some(expected)
}

pub async fn get_info(State(state): State<Arc<HubState>>) -> impl IntoResponse {
    Json(state.hub_info().await)
}

pub async fn get_workers(State(state): State<Arc<HubState>>) -> impl IntoResponse {
    let res = state
        .list_workers(ListWorkersParams {
            include_offline: true,
            ..Default::default()
        })
        .await;
    Json(res)
}

pub async fn get_sessions(State(state): State<Arc<HubState>>) -> impl IntoResponse {
    Json(json!({ "sessions": state.list_sessions().await }))
}

pub async fn post_release_session(
    State(state): State<Arc<HubState>>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    body: Option<Json<ReleaseSessionParams>>,
) -> impl IntoResponse {
    if !check_bearer_token(&headers, state.config.admin_token.as_deref()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        );
    }
    let action = body.map(|b| b.0.action).unwrap_or_else(|| "suspend".into());
    match action.as_str() {
        "purge" => match state.purge_session(&session_id).await {
            Ok(res) => (StatusCode::OK, Json(serde_json::to_value(res).unwrap())),
            Err(e) => (
                StatusCode::NOT_FOUND,
                Json(serde_json::to_value(e).unwrap()),
            ),
        },
        _ => match state.suspend_session(&session_id, "admin_release").await {
            Ok(()) => (
                StatusCode::OK,
                Json(json!({ "session_id": session_id, "state": "suspended" })),
            ),
            Err(e) => (
                StatusCode::NOT_FOUND,
                Json(serde_json::to_value(e).unwrap()),
            ),
        },
    }
}
