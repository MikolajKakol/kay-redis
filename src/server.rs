use anyhow::Result;
use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use tokio::sync::Notify;

#[derive(Default)]
pub struct ServerState {
    pub values: HashMap<String, EntryValue>,
    pub list_values: HashMap<ListKey, VecDeque<String>>,
    pub list_waiters: HashMap<ListKey, Rc<Notify>>,
    pub stream_values: HashMap<StreamKey, Vec<StreamEntry>>,
    pub stream_waiters: HashMap<StreamKey, Rc<Notify>>,
}

#[derive(Debug, Clone, PartialEq, Hash, Eq)]
pub struct ListKey(pub String);
#[derive(Debug, Clone, PartialEq, Hash, Eq)]
pub struct StreamKey(pub String);

pub struct EntryValue {
    pub value: String,
    pub expiry: Option<u64>,
}

pub struct StreamEntry {
    id: StreamEntryId,
    value: Vec<(String, String)>,
}

impl StreamEntry {
    pub fn new(time: u64, sequence: u64, value: Vec<(String, String)>) -> Self {
        Self {
            id: StreamEntryId::new(time, sequence),
            value,
        }
    }

    pub fn time(&self) -> u64 {
        self.id.time
    }

    pub fn sequence(&self) -> u64 {
        self.id.sequence
    }

    pub fn values_ref(&self) -> &Vec<(String, String)> {
        &self.value
    }

    pub fn id(&self) -> &StreamEntryId {
        &self.id
    }

    pub fn id_string(&self) -> String {
        format!("{}-{}", self.id.time, self.id.sequence)
    }
}

#[derive(Debug, Clone, Eq)]
pub struct StreamEntryId {
    time: u64,
    sequence: u64,
}

impl StreamEntryId {
    pub fn new(time: u64, sequence: u64) -> Self {
        Self { time, sequence }
    }

    pub fn from_str(id: &str) -> Result<Self> {
        let (t, s) = id
            .split_once("-")
            .ok_or_else(|| anyhow::anyhow!("invalid stream entry id"))?;
        Ok(Self::new(t.parse::<u64>()?, s.parse::<u64>()?))
    }
}

impl PartialEq for StreamEntryId {
    fn eq(&self, other: &Self) -> bool {
        self.time == other.time && self.sequence == other.sequence
    }
}

impl Ord for StreamEntryId {
    fn cmp(&self, other: &Self) -> Ordering {
        self.time
            .cmp(&other.time)
            .then(self.sequence.cmp(&other.sequence))
    }
}

impl PartialOrd for StreamEntryId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
