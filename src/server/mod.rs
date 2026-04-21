mod block;
mod entry;
mod list;
mod stream;

pub use block::Block;
pub use entry::EntryValue;
pub use list::ListKey;
pub use stream::{StreamEntry, StreamEntryId, StreamKey};

use std::collections::{HashMap, VecDeque};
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

#[derive(Default)]
pub struct ServerConfig {
    pub port: u16,
    pub replicaof: Option<String>,
    pub master_replid: String,
    pub master_repl_offset: u64,
}

#[derive(Default)]
pub struct ClientState {
    pub transaction: Option<Vec<RedisCommand>>,
}
