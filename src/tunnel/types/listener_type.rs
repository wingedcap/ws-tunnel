use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct Listener {
    pub id: String,
    pub listener_tx: mpsc::UnboundedSender<String>,
}
