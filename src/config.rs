use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub bind_addr: String,
    pub ws_addr: String,
    pub wal_path: String,
    pub snapshot_path: String,
    pub snapshot_interval_ms: u64,
    pub replay_on_start: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:9000".to_string(),
            ws_addr: "127.0.0.1:8080".to_string(),
            wal_path: "order.log".to_string(),
            snapshot_path: "orderbook.snap".to_string(),
            snapshot_interval_ms: 5_000,
            replay_on_start: false,
        }
    }
}


