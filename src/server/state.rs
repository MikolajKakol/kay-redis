use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use tokio::sync::Notify;

use super::config::ServerConfig;
use super::{ListKey, StreamEntry, StreamKey};
use crate::command::RedisCommand;
use crate::rdb::RdbEntry;

pub struct ServerState {
    pub config: ServerConfig,
    pub values: HashMap<String, RdbEntry>,
    pub list_values: HashMap<ListKey, VecDeque<String>>,
    pub list_waiters: HashMap<ListKey, Rc<Notify>>,
    pub stream_values: HashMap<StreamKey, Vec<StreamEntry>>,
    pub stream_waiters: HashMap<StreamKey, Rc<Notify>>,
}

impl ServerState {
    pub fn new(config: ServerConfig, values: HashMap<String, RdbEntry>) -> Self {
        Self {
            config,
            values,
            list_values: HashMap::new(),
            list_waiters: HashMap::new(),
            stream_values: HashMap::new(),
            stream_waiters: HashMap::new(),
        }
    }
}

impl Default for ServerState {
    fn default() -> Self {
        Self {
            config: ServerConfig::default(),
            values: HashMap::new(),
            list_values: HashMap::new(),
            list_waiters: HashMap::new(),
            stream_values: HashMap::new(),
            stream_waiters: HashMap::new(),
        }
    }
}

#[derive(Default)]
pub struct ClientState {
    pub transaction: Option<Vec<RedisCommand>>,
}
