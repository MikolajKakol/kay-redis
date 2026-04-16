use crate::response::RedisResponse;
use crate::server::{ServerState, StreamEntryId, StreamKey};
use anyhow::{Result, bail};

pub struct XRange {
    pub key: StreamKey,
    pub time_start: Option<StreamEntryId>,
    pub time_end: Option<StreamEntryId>,
}

impl XRange {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 4 {
            println!("{:?}", args);
            bail!("XRANGE requires key and start/end id");
        }

        Ok(XRange {
            key: StreamKey(args[1].clone()),
            time_start: if args[2] == "-" {
                None
            } else {
                Some(StreamEntryId::from_str(&args[2])?)
            },
            time_end: if args[3] == "+" {
                None
            } else {
                Some(StreamEntryId::from_str(&args[3])?)
            },
        })
    }

    pub fn execute(self, state: &ServerState) -> RedisResponse {
        let Some(list) = state.stream_values.get(&self.key) else {
            return RedisResponse::NullArray;
        };
        let start_id = self.time_start;
        let end_id = self.time_end;
        let l = list
            .iter()
            .skip_while(|e| {
                if let Some(start_id) = &start_id {
                    e.id() < &start_id
                } else {
                    false
                }
            })
            .take_while(|e| {
                if let Some(end_id) = &end_id {
                    e.id() <= end_id
                } else {
                    true
                }
            })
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
            .collect::<Vec<_>>();

        RedisResponse::Array(l)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::response::RedisResponse;
    use crate::server::{ServerState, StreamEntry, StreamKey};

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
        let list = state
            .stream_values
            .entry(StreamKey(key.to_string()))
            .or_default();
        for entry in entries {
            list.push(entry);
        }
        state
    }

    // --- parse ---

    #[test]
    fn parse_valid() {
        let cmd = XRange::parse(&args(&[
            "XRANGE",
            "mykey",
            "1526985054069-0",
            "1526985054079-0",
        ]))
        .unwrap();
        assert_eq!(cmd.key, StreamKey("mykey".to_string()));
        assert_eq!(cmd.time_start, Some(StreamEntryId::new(1526985054069, 0)));
        assert_eq!(cmd.time_end, Some(StreamEntryId::new(1526985054079, 0)));
    }

    #[test]
    fn parse_too_few_args() {
        assert!(XRange::parse(&args(&["XRANGE", "mykey", "100"])).is_err());
    }

    #[test]
    fn parse_non_numeric_start() {
        assert!(XRange::parse(&args(&["XRANGE", "mykey", "abc", "100"])).is_err());
    }

    #[test]
    fn parse_non_numeric_end() {
        assert!(XRange::parse(&args(&["XRANGE", "mykey", "100", "abc"])).is_err());
    }

    // --- execute ---

    #[test]
    fn execute_missing_key_returns_null_array() {
        let state = ServerState::default();
        let cmd = XRange {
            key: StreamKey("missing".to_string()),
            time_start: Some(StreamEntryId::new(0, 0)),
            time_end: Some(StreamEntryId::new(9999, 0)),
        };
        assert_eq!(cmd.execute(&state), RedisResponse::NullArray);
    }

    #[test]
    fn execute_returns_entries_in_range() {
        // Matches the example from the task:
        //   XRANGE some_key 1526985054069 1526985054079
        // Both entries share the same ms timestamp, so both should be returned.
        let state = state_with_entries(
            "some_key",
            vec![
                make_entry(
                    1526985054069,
                    0,
                    &[("temperature", "36"), ("humidity", "95")],
                ),
                make_entry(
                    1526985054079,
                    0,
                    &[("temperature", "37"), ("humidity", "94")],
                ),
            ],
        );
        let cmd = XRange {
            key: StreamKey("some_key".to_string()),
            time_start: Some(StreamEntryId::new(1526985054069, 0)),
            time_end: Some(StreamEntryId::new(1526985054079, 0)),
        };
        let response = cmd.execute(&state);

        // Expect an outer array with 2 entries
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array, got {response:?}");
        };
        assert_eq!(outer.len(), 2);
    }

    #[test]
    fn execute_entry_before_range_excluded() {
        let state = state_with_entries(
            "k",
            vec![
                make_entry(100, 0, &[("f", "v")]),
                make_entry(200, 0, &[("f", "v")]),
                make_entry(300, 0, &[("f", "v")]),
            ],
        );
        let cmd = XRange {
            key: StreamKey("k".to_string()),
            time_start: Some(StreamEntryId::new(200, 0)),
            time_end: Some(StreamEntryId::new(300, 0)),
        };
        let response = cmd.execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array, got {response:?}");
        };
        assert_eq!(outer.len(), 2);
    }

    #[test]
    fn execute_entry_after_range_excluded() {
        let state = state_with_entries(
            "k",
            vec![
                make_entry(100, 0, &[("f", "v")]),
                make_entry(200, 0, &[("f", "v")]),
                make_entry(300, 0, &[("f", "v")]),
            ],
        );
        let cmd = XRange {
            key: StreamKey("k".to_string()),
            time_start: Some(StreamEntryId::new(100, 0)),
            time_end: Some(StreamEntryId::new(200, 0)),
        };
        let response = cmd.execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array, got {response:?}");
        };
        assert_eq!(outer.len(), 2);
    }

    #[test]
    fn execute_no_entries_in_range_returns_empty_array() {
        let state = state_with_entries(
            "k",
            vec![
                make_entry(100, 0, &[("f", "v")]),
                make_entry(500, 0, &[("f", "v")]),
            ],
        );
        let cmd = XRange {
            key: StreamKey("k".to_string()),
            time_start: Some(StreamEntryId::new(200, 0)),
            time_end: Some(StreamEntryId::new(400, 0)),
        };
        let response = cmd.execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array, got {response:?}");
        };
        assert_eq!(outer.len(), 0);
    }

    #[test]
    fn execute_each_entry_is_id_then_fields_array() {
        // Each element in the outer array must be:
        //   [BulkString("<time>-<seq>"), Array([field, value, ...])]
        let state = state_with_entries(
            "k",
            vec![make_entry(
                1526985054069,
                0,
                &[("temperature", "36"), ("humidity", "95")],
            )],
        );
        let cmd = XRange {
            key: StreamKey("k".to_string()),
            time_start: Some(StreamEntryId::new(1526985054069, 0)),
            time_end: Some(StreamEntryId::new(1526985054069, 0)),
        };
        let response = cmd.execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array, got {response:?}");
        };
        assert_eq!(outer.len(), 1);

        let RedisResponse::Array(entry) = &outer[0] else {
            panic!("expected inner Array for entry");
        };
        assert_eq!(entry.len(), 2);

        // First element: the stream ID
        assert_eq!(entry[0], RedisResponse::Bulk("1526985054069-0".to_string()));

        // Second element: flat list of field/value pairs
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
}
