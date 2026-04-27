mod block;
mod entry;
mod list;
mod stream;

pub use block::Block;
pub use entry::EntryValue;
pub use list::ListKey;
pub use stream::{StreamEntry, StreamEntryId, StreamKey};

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::rc::Rc;
use tokio::sync::Notify;

use crate::commands::RedisCommand;

#[derive(Default)]
pub struct ServerState {
    pub config: ServerConfig,
    pub values: HashMap<String, EntryValue>,
    pub list_values: HashMap<ListKey, VecDeque<String>>,
    pub list_waiters: HashMap<ListKey, Rc<Notify>>,
    pub stream_values: HashMap<StreamKey, Vec<StreamEntry>>,
    pub stream_waiters: HashMap<StreamKey, Rc<Notify>>,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct ServerConfig {
    pub addr: SocketAddr,
    pub master_repl_offset: u64,
    pub role: Role,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:6379".parse().unwrap(),
            master_repl_offset: 0,
            role: Role::Master(MasterConfig::default()),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Role {
    Master(MasterConfig),
    Slave(SlaveConfig),
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct MasterConfig {
    pub master_replid: String,
}

impl Default for MasterConfig {
    fn default() -> Self {
        Self {
            master_replid: "0000000000000000000000000000000000000000".to_string(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct SlaveConfig {
    pub master_addr: SocketAddr,
}

#[derive(Default)]
pub struct ClientState {
    pub transaction: Option<Vec<RedisCommand>>,
}
