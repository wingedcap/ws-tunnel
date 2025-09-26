use futures_util::{SinkExt, StreamExt};

use tracing::error;

use tokio::sync::mpsc;

use axum::extract::ws::{Message, WebSocket};

use super::super::types::{AppState, Listener};

use axum::{
    extract::{Host, State, WebSocketUpgrade},
    http::StatusCode,
    response::Response,
};

pub async fn handle_listener(
    Host(host): Host,
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> Result<Response, StatusCode> {
    let host_name = host.to_string().split(":").nth(0).unwrap().to_string();

    let listener_id = host_name.split(".").nth(0).unwrap().to_string();

    if state.clone().listeners.get(&listener_id).is_none() {
        Ok(ws.on_upgrade(move |socket| handle_listener_ws(socket, state, listener_id)))
    } else {
        Err(StatusCode::TOO_MANY_REQUESTS)
    }
}

async fn handle_listener_ws(socket: WebSocket, state: AppState, listener_id: String) {
    let (mut listener_writer, mut listener_reader) = socket.split();
    let (listener_tx, mut listener_rx) = mpsc::unbounded_channel::<String>();

    let listener = Listener {
        id: listener_id.clone(),
        listener_tx: listener_tx.clone(),
    };

    state.listeners.insert(listener_id.clone(), listener);

    let to_listener = async {
        loop {
            match listener_rx.recv().await {
                Some(text) => {
                    if listener_writer.send(Message::Text(text)).await.is_err() {
                        error!("listener_writer failed to send: {}", listener_id);
                        break;
                    }
                }
                None => {
                    error!("listener_rx failed to receive: {}", listener_id);
                    break;
                }
            }
        }
    };

    let from_listener = async {
        loop {
            match listener_reader.next().await {
                Some(message_result) => {
                    match message_result {
                        Ok(message) => match message {
                            Message::Text(text) => {
                                if listener_tx.send(text).is_err() {
                                    error!("listener_tx failed to send: {}", listener_id);
                                    break;
                                }
                            }

                            Message::Close(_) => {
                                break;
                            }

                            _ => {}
                        },

                        Err(e) => {
                            error!("listener_reader received error: {}", e);
                            break;
                        }
                    };
                }

                None => {
                    error!("listener_reader failed to receive: {}", listener_id);
                    break;
                }
            }
        }
    };

    tokio::select! {
        _ = to_listener => {}
        _ = from_listener => {}
    }

    // Cleanup
    state.listeners.remove(&listener_id);
}
