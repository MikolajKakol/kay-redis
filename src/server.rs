use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use tokio::sync::Notify;

#[derive(Default)]
pub struct ServerState {
    pub values: HashMap<String, EntryValue>,
    pub list_values: HashMap<String, VecDeque<String>>,
    pub stream_values: HashMap<String, Vec<StreamEntry>>,
    pub waiters: HashMap<String, Rc<Notify>>,
}

pub struct EntryValue {
    pub value: String,
    pub expiry: Option<u64>,
}

pub struct StreamEntry {
    pub time: u64,
    pub sequence: u64,
    pub value: Vec<(String, String)>,
}
