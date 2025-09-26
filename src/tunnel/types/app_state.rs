use std::sync::Arc;

use dashmap::DashMap;

use super::{Listener, Tunnel};

#[derive(Clone)]
pub struct AppState {
    pub listeners: Arc<DashMap<String, Listener>>,
    pub tunnels: Arc<DashMap<String, Tunnel>>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            listeners: Arc::new(DashMap::new()),
            tunnels: Arc::new(DashMap::new()),
        }
    }
}
