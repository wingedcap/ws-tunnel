use axum::{Router, routing::get};

use tower_http::cors::CorsLayer;

mod tunnel;

use crate::tunnel::{AppState, handle_creator, handle_joiner, handle_listener, handle_report};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let state = AppState::new();

    let router = Router::new()
        .route("/report", get(handle_report))
        .route("/listen/:listener_id", get(handle_listener))
        .route("/join/:tunnel_id", get(handle_joiner))
        .route("/:listener_id", get(handle_creator));

    let app = router.layer(CorsLayer::permissive()).with_state(state);

    let port = std::env::var("PORT").expect("PORT env variable not set");

    let tcp_listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port))
        .await
        .expect("Failed to bind to port");

    axum::serve(tcp_listener, app)
        .await
        .expect("Failed to start tcp listener");
}
