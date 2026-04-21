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

pub struct ServerConfig {
    pub addr: SocketAddr,
    pub master_addr: Option<SocketAddr>,
    pub master_replid: String,
    pub master_repl_offset: u64,
    pub role: Role,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:6379".parse().unwrap(),
            master_addr: None,
            master_replid: "8371b4fb1155b71f4a04d3e1b3e65407c2fd2787".to_string(),
            master_repl_offset: 0,
            role: Role::Master,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Role {
    Master,
    Slave,
}

#[derive(Default)]
pub struct ClientState {
    pub transaction: Option<Vec<RedisCommand>>,
}
