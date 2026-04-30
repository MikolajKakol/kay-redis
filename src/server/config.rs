use std::net::SocketAddr;
use std::path::PathBuf;
use tokio::sync::mpsc;
use tokio::sync::watch;
use crate::message::RedisMessage;

#[derive(Debug)]
pub struct ServerConfig {
    pub addr: SocketAddr,
    pub master_config: MasterConfig,
    pub replication_state: Option<ReplicationState>,
    pub dir: PathBuf,
    pub dbfilename: PathBuf,
}

#[derive(Debug)]
pub struct MasterConfig {
    pub master_replid: String,
    pub master_repl_offset: usize,
    pub replica_channels: Vec<mpsc::UnboundedSender<RedisMessage>>,
    pub replica_offset: Vec<watch::Receiver<usize>>,
}

impl Default for MasterConfig {
    fn default() -> Self {
        Self {
            master_replid: "0000000000000000000000000000000000000000".to_string(),
            master_repl_offset: 0,
            replica_channels: Vec::new(),
            replica_offset: Vec::new(),
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:6379".parse().unwrap(),
            master_config: MasterConfig::default(),
            replication_state: None,
            dir: PathBuf::from("."),
            dbfilename: PathBuf::from(""),
        }
    }
}

#[derive(Debug)]
pub struct ReplicationState {
    pub master_addr: SocketAddr,
}
