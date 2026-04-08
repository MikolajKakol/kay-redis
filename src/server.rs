use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use tokio::sync::Notify;

pub struct EntryValue {
    pub value: String,
    pub expiry: Option<u64>,
}

#[derive(Default)]
pub struct ServerState {
    pub values: HashMap<String, EntryValue>,
    pub list_values: HashMap<String, VecDeque<String>>,
    pub waiters: HashMap<String, Rc<Notify>>,
}
