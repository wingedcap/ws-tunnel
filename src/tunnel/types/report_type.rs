use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct Report {
    pub listeners: Vec<String>,
    pub tunnels: Vec<String>,
}
