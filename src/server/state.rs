use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use tokio::sync::Notify;

use crate::commands::RedisCommand;
use super::{EntryValue, ListKey, StreamEntry, StreamKey};
use super::config::ServerConfig;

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
pub struct ClientState {
    pub transaction: Option<Vec<RedisCommand>>,
}
