use std::net::SocketAddr;
use tokio::sync::mpsc::UnboundedSender;
use crate::message::RedisMessage;

#[derive(Debug)]
pub struct ServerConfig {
    pub addr: SocketAddr,
    pub master_repl_offset: u64,
    pub master_config: MasterConfig,
    pub replication_state: Option<ReplicationState>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:6379".parse().unwrap(),
            master_repl_offset: 0,
            master_config: MasterConfig::default(),
            replication_state: None,
        }
    }
}

#[derive(Debug)]
pub struct MasterConfig {
    pub master_replid: String,
    pub replica_channels: Vec<UnboundedSender<RedisMessage>>,
}

impl Default for MasterConfig {
    fn default() -> Self {
        Self {
            master_replid: "0000000000000000000000000000000000000000".to_string(),
            replica_channels: Vec::new(),
        }
    }
}

#[derive(Debug)]
pub struct ReplicationState {
    pub master_addr: SocketAddr,
    pub offset: usize,
}
