use crate::state::HubState;
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
};
use futures_util::stream::{self, Stream};
use outpost_protocol::*;
use serde::Deserialize;
use serde_json::json;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;

#[derive(Debug, Deserialize)]
pub struct EventsQuery {
    #[serde(default = "default_events_limit")]
    pub limit: usize,
}

fn default_events_limit() -> usize {
    100
}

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
    Json(HubSessionsResult {
        sessions: state.list_sessions().await,
    })
}

pub async fn get_session_tasks(
    State(state): State<Arc<HubState>>,
    Path(session_id): Path<String>,
) -> impl IntoResponse {
    match state.list_session_tasks(&session_id).await {
        Ok(res) => (StatusCode::OK, Json(serde_json::to_value(res).unwrap())),
        Err(e) => {
            let code = match e.code {
                ErrorCode::SessionNotFound => StatusCode::NOT_FOUND,
                ErrorCode::WorkerOffline => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (code, Json(serde_json::to_value(e).unwrap()))
        }
    }
}

pub async fn get_events(
    State(state): State<Arc<HubState>>,
    Query(q): Query<EventsQuery>,
) -> impl IntoResponse {
    let limit = q.limit.clamp(1, 300);
    Json(HubEventsResult {
        events: state.list_events(limit).await,
    })
}

pub async fn get_events_stream(
    State(state): State<Arc<HubState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.subscribe_events();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(evt) => {
                    let data = serde_json::to_string(&evt).unwrap_or_default();
                    let sse = Event::default().event("hub_event").data(data);
                    return Some((Ok::<Event, Infallible>(sse), rx));
                }
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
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
