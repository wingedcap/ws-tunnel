use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct Tunnel {
    pub id: String,
    pub creator_tx: mpsc::UnboundedSender<String>,
    pub joiner_tx: Option<mpsc::UnboundedSender<String>>,
}
