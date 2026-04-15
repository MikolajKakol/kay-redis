use std::collections::HashSet;
use std::collections::hash_map::Keys;

use crate::response::RedisResponse;
use crate::server::{ServerState, StreamEntryId};
use anyhow::{Result, bail};

pub struct XRead {
    pub keys: Vec<(String, StreamEntryId)>,
}

impl XRead {
    fn keys(&self) -> HashSet<&str> {
        self.keys.iter().map(|(key, _)| key.as_str()).collect()
    }
}

impl XRead {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 4 {
            println!("{:?}", args);
            bail!("XREAD requires key and id");
        }

        let half = args.len() / 2 - 1;
        let keys = &args[2..2 + half];
        let ids = &args[2 + half..];

        let keys: Result<Vec<(String, StreamEntryId)>> = keys
            .iter()
            .zip(ids)
            .map(|(key, id_str)| Ok((key.clone(), StreamEntryId::from_str(id_str)?)))
            .collect();

        Ok(XRead { keys: keys? })
    }

    pub fn execute(self, state: &ServerState) -> RedisResponse {
        let key_set: HashSet<&str> = self.keys();
        state
            .stream_values
            .iter()
            .filter(|(key, _)| key_set.contains(key.as_str()))
            .map(|(v, l)| {
                let id = self.keys.iter().find(|k| k.0 == *v).unwrap().1.clone();
                let l = l
                    .iter()
                    .take_while(|e| e.id() >= &id && e.id().time() == id.time())
                    .map(|e| {
                        RedisResponse::Array(vec![
                            RedisResponse::Bulk(e.id_string()),
                            RedisResponse::Array(
                                e.values_ref()
                                    .iter()
                                    .flat_map(|f| vec![f.0.clone(), f.1.clone()])
                                    .map(|s| RedisResponse::Bulk(s))
                                    .collect(),
                            ),
                        ])
                    })
                    .collect();
                RedisResponse::Array(vec![RedisResponse::Array(vec![
                    RedisResponse::Bulk(v.to_string()),
                    RedisResponse::Array(l),
                ])])
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::response::RedisResponse;
    use crate::server::{ServerState, StreamEntry};

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    fn make_entry(time: u64, sequence: u64, fields: &[(&str, &str)]) -> StreamEntry {
        StreamEntry::new(
            time,
            sequence,
            fields
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    fn state_with_entries(key: &str, entries: Vec<StreamEntry>) -> ServerState {
        let mut state = ServerState::default();
        let list = state.stream_values.entry(key.to_string()).or_default();
        for entry in entries {
            list.push(entry);
        }
        state
    }

    // --- parse ---

    #[test]
    fn parse_valid() {
        let cmd = XRead::parse(&args(&["XREAD", "mykey", "1526985054069-0"])).unwrap();
        assert_eq!(cmd.key, "mykey");
        assert_eq!(cmd.id, StreamEntryId::new(1526985054069, 0));
    }

    #[test]
    fn parse_too_few_args() {
        assert!(XRead::parse(&args(&["XREAD", "mykey"])).is_err());
    }

    #[test]
    fn parse_non_numeric_id() {
        assert!(XRead::parse(&args(&["XREAD", "mykey", "abc"])).is_err());
    }

    // --- execute ---

    #[test]
    fn execute_missing_key_returns_null_array() {
        let state = ServerState::default();
        let cmd = XRead {
            key: "missing".to_string(),
            id: StreamEntryId::new(100, 0),
        };
        assert_eq!(cmd.execute(&state), RedisResponse::NullArray);
    }

    #[test]
    fn execute_id_not_found_returns_empty_array() {
        let state = state_with_entries("k", vec![make_entry(100, 0, &[("f", "v")])]);
        let cmd = XRead {
            key: "k".to_string(),
            id: StreamEntryId::new(999, 0),
        };
        let response = cmd.execute(&state);
        assert_eq!(response, RedisResponse::Array(vec![]));
    }

    #[test]
    fn execute_found_entry_returns_id_and_fields() {
        let state = state_with_entries(
            "k",
            vec![make_entry(
                1526985054069,
                0,
                &[("temperature", "36"), ("humidity", "95")],
            )],
        );
        let cmd = XRead {
            key: "k".to_string(),
            id: StreamEntryId::new(1526985054069, 0),
        };
        let response = cmd.execute(&state);

        let RedisResponse::Array(entry) = response else {
            panic!("expected Array, got {response:?}");
        };
        assert_eq!(entry.len(), 2);

        assert_eq!(entry[0], RedisResponse::Bulk("1526985054069-0".to_string()));

        let RedisResponse::Array(fields) = &entry[1] else {
            panic!("expected Array for fields");
        };
        assert_eq!(
            fields,
            &vec![
                RedisResponse::Bulk("temperature".to_string()),
                RedisResponse::Bulk("36".to_string()),
                RedisResponse::Bulk("humidity".to_string()),
                RedisResponse::Bulk("95".to_string()),
            ]
        );
    }

    #[test]
    fn execute_returns_correct_entry_among_multiple() {
        let state = state_with_entries(
            "k",
            vec![
                make_entry(100, 0, &[("f", "first")]),
                make_entry(200, 0, &[("f", "second")]),
                make_entry(300, 0, &[("f", "third")]),
            ],
        );
        let cmd = XRead {
            key: "k".to_string(),
            id: StreamEntryId::new(200, 0),
        };
        let response = cmd.execute(&state);

        let RedisResponse::Array(entry) = response else {
            panic!("expected Array, got {response:?}");
        };
        assert_eq!(entry[0], RedisResponse::Bulk("200-0".to_string()));

        let RedisResponse::Array(fields) = &entry[1] else {
            panic!("expected Array for fields");
        };
        assert_eq!(
            fields,
            &vec![
                RedisResponse::Bulk("f".to_string()),
                RedisResponse::Bulk("second".to_string()),
            ]
        );
    }
}
