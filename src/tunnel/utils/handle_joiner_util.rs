use futures_util::{SinkExt, StreamExt};

use tracing::error;

use tokio::sync::mpsc;

use axum::extract::ws::{Message, WebSocket};

use super::super::types::AppState;

use axum::{
    extract::{Host, State, WebSocketUpgrade},
    http::StatusCode,
    response::Response,
};

pub async fn handle_joiner(
    Host(host): Host,
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> Result<Response, StatusCode> {
    let host_name = host.to_string().split(":").nth(0).unwrap().to_string();

    let tunnel_id = host_name.split(".").nth(0).unwrap().to_string();

    if state.clone().tunnels.get(&tunnel_id).is_some() {
        Ok(ws.on_upgrade(move |socket| handle_joiner_ws(socket, tunnel_id, state)))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn handle_joiner_ws(socket: WebSocket, tunnel_id: String, state: AppState) {
    let (mut joiner_writer, mut joiner_reader) = socket.split();
    let (joiner_tx, mut joiner_rx) = mpsc::unbounded_channel::<String>();

    // Update tunnel with sender information and mark as bound
    {
        if let Some(mut tunnel) = state.tunnels.get_mut(&tunnel_id) {
            if tunnel.joiner_tx.is_some() {
                error!("tunnel {} already joined", tunnel_id);
                return;
            }

            tunnel.joiner_tx = Some(joiner_tx.clone());
        } else {
            error!("Tunnel not found {}", tunnel_id);
            return;
        }
    }

    let to_joiner = async {
        loop {
            match joiner_rx.recv().await {
                Some(text) => {
                    if joiner_writer.send(Message::Text(text)).await.is_err() {
                        error!("joiner_writer failed to send: {}", tunnel_id);
                        break;
                    }
                }

                None => {
                    error!("joiner_rx failed to receive: {}", tunnel_id);
                    break;
                }
            }
        }
    };

    let from_joiner = async {
        loop {
            match joiner_reader.next().await {
                Some(message_result) => {
                    match message_result {
                        Ok(message) => match message {
                            Message::Text(text) => {
                                if let Some(tunnel) = state.tunnels.get(&tunnel_id) {
                                    if tunnel.creator_tx.send(text).is_err() {
                                        error!("creator_tx failed to send: {}", tunnel_id);
                                        break;
                                    }
                                } else {
                                    error!("joiner failed to find tunnel: {}", tunnel_id);
                                    break;
                                }
                            }

                            Message::Close(_) => {
                                break;
                            }

                            _ => {}
                        },

                        Err(e) => {
                            error!("joiner_reader received error: {}", e);
                            break;
                        }
                    };
                }

                None => {
                    error!("joiner_reader failed to receive: {}", tunnel_id);
                    break;
                }
            }
        }
    };

    let check_joiner = async {
        loop {
            if state.tunnels.get(&tunnel_id).is_none() {
                break;
            }

            tokio::task::yield_now().await;
        }
    };

    tokio::select! {
        _ = to_joiner => {}
        _ = from_joiner => {}
        _ = check_joiner => {}
    }
}
