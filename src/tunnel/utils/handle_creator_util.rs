use futures_util::{SinkExt, StreamExt};

use tracing::error;

use tokio::sync::mpsc;

use axum::extract::ws::{Message, WebSocket};

use super::super::types::{AppState, Tunnel};

use axum::{
    extract::{Host, State, WebSocketUpgrade},
    http::StatusCode,
    response::Response,
};

pub async fn handle_creator(
    Host(host): Host,
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> Result<Response, StatusCode> {
    let host_name = host.to_string().split(":").nth(0).unwrap().to_string();

    let listener_id = host_name.split(".").nth(0).unwrap().to_string();

    if state.clone().listeners.get(&listener_id).is_some() {
        Ok(ws.on_upgrade(move |socket| handle_creator_ws(socket, listener_id, state)))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn handle_creator_ws(socket: WebSocket, listener_id: String, state: AppState) {
    let tunnel_id = uuid::Uuid::new_v4().to_string();

    let (mut creator_writer, mut creator_reader) = socket.split();
    let (creator_tx, mut creator_rx) = mpsc::unbounded_channel::<String>();

    {
        if let Some(listener) = state.listeners.get(&listener_id) {
            let _ = listener.listener_tx.send(tunnel_id.clone());
        } else {
            error!("Listener not found {}", listener_id);
            return;
        }
    }

    let tunnel = Tunnel {
        id: tunnel_id.clone(),
        creator_tx: creator_tx.clone(),
        joiner_tx: None,
    };

    state.tunnels.insert(tunnel_id.clone(), tunnel);

    let to_creator = async {
        loop {
            match creator_rx.recv().await {
                Some(text) => {
                    if creator_writer.send(Message::Text(text)).await.is_err() {
                        error!("creator_writer failed to send: {}", tunnel_id);
                        break;
                    }
                }

                None => {
                    error!("creator_rx failed to receive: {}", tunnel_id);
                    break;
                }
            }
        }
    };

    let from_creator = async {
        loop {
            match creator_reader.next().await {
                Some(message_result) => match message_result {
                    Ok(message) => match message {
                        Message::Text(text) => {
                            let should_break = loop {
                                let tunnel = state.tunnels.get(&tunnel_id);

                                if let Some(tunnel) = tunnel {
                                    if let Some(joiner_tx) = &tunnel.joiner_tx {
                                        let result = joiner_tx.send(text.clone());

                                        match result {
                                            Ok(_) => break false,

                                            Err(e) => {
                                                error!(
                                                    "joiner_tx failed to send to tunnel {}: {}",
                                                    tunnel_id, e
                                                );

                                                break true;
                                            }
                                        }
                                    }
                                } else {
                                    error!("creator failed to find tunnel {}", tunnel_id);
                                    break true;
                                }

                                tokio::task::yield_now().await;
                            };

                            if should_break {
                                break;
                            }
                        }

                        Message::Close(_) => {
                            break;
                        }

                        _ => {}
                    },

                    Err(e) => {
                        error!("creator_reader received error: {}", e);
                        break;
                    }
                },

                None => {
                    error!("creator_reader failed to receive: {}", tunnel_id);
                    break;
                }
            }
        }
    };

    tokio::select! {
        _ = to_creator => {}
        _ = from_creator => {}
    }

    state.tunnels.remove(&tunnel_id);
}
