use std::collections::HashMap;

#[derive(Default)]
pub struct RdbFile {
    pub version: u32,
    pub metadata: HashMap<String, String>,
    pub databases: Vec<RdbDatabase>,
}

impl RdbFile {
    pub fn consume_entries(&mut self) -> HashMap<String, RdbEntry> {
        let mut map = HashMap::new();
        self.databases
            .drain(..)
            .into_iter()
            .for_each(|e| map.extend(e.string_entries));
        map
    }
}

pub struct RdbDatabase {
    pub index: u64,
    pub string_entries: HashMap<String, RdbEntry>,
}

pub struct RdbEntry {
    pub value: String,
    /// Expiry as Unix milliseconds. Both FC (ms) and FD (s) are normalised here.
    pub expiry_ms: Option<u64>,
}
