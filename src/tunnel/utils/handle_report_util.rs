use super::super::types::{AppState, Report};

use axum::{
    extract::State,
    response::{IntoResponse, Json, Response},
};

pub async fn handle_report(State(state): State<AppState>) -> Response {
    let listeners: Vec<String> = state
        .listeners
        .iter()
        .map(|listener| listener.id.clone())
        .collect();

    let tunnels: Vec<String> = state
        .tunnels
        .iter()
        .map(|tunnel| tunnel.id.clone())
        .collect();

    let report = Report { listeners, tunnels };

    return Json(report).into_response();
}
