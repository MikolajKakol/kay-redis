use crate::response::RedisResponse;
use crate::server::{ServerState, StreamEntryId, StreamKey};
use anyhow::{Result, bail};

pub struct XRead {
    pub keys: Vec<(StreamKey, StreamEntryId)>,
}

impl XRead {
    pub fn parse(args: &[String]) -> Result<Self> {
        let streams_pos = args
            .iter()
            .position(|a| a.eq_ignore_ascii_case("STREAMS"))
            .ok_or_else(|| anyhow::anyhow!("XREAD requires STREAMS keyword"))?;

        let rest = &args[streams_pos + 1..];
        if rest.is_empty() || rest.len() % 2 != 0 {
            bail!("XREAD requires an equal number of keys and ids after STREAMS");
        }

        let half = rest.len() / 2;
        let key_strs = &rest[..half];
        let id_strs = &rest[half..];

        let keys = key_strs
            .iter()
            .zip(id_strs)
            .map(|(key, id_str)| Ok((StreamKey(key.clone()), StreamEntryId::from_str(id_str)?)))
            .collect::<Result<Vec<_>>>()?;

        Ok(XRead { keys })
    }

    pub fn execute(self, state: &ServerState) -> RedisResponse {
        let results = self
            .keys
            .into_iter()
            .map(|(key, id)| {
                let entries = state
                    .stream_values
                    .get(&key)
                    .map(|list| {
                        list.iter()
                            .skip_while(|e| e.id() <= &id)
                            .map(|e| {
                                RedisResponse::Array(vec![
                                    RedisResponse::Bulk(e.id_string()),
                                    RedisResponse::Array(
                                        e.values_ref()
                                            .iter()
                                            .flat_map(|f| {
                                                [
                                                    RedisResponse::Bulk(f.0.clone()),
                                                    RedisResponse::Bulk(f.1.clone()),
                                                ]
                                            })
                                            .collect(),
                                    ),
                                ])
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();

                RedisResponse::Array(vec![
                    RedisResponse::Bulk(key.0),
                    RedisResponse::Array(entries),
                ])
            })
            .collect();

        RedisResponse::Array(results)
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

    fn xread(key: &str, time: u64, seq: u64) -> XRead {
        XRead {
            keys: vec![(StreamKey(key.to_string()), StreamEntryId::new(time, seq))],
        }
    }

    // --- parse ---

    #[test]
    fn parse_single_key() {
        let cmd = XRead::parse(&args(&["XREAD", "STREAMS", "mykey", "1526985054069-0"])).unwrap();
        assert_eq!(cmd.keys.len(), 1);
        assert_eq!(cmd.keys[0].0, StreamKey("mykey".to_string()));
        assert_eq!(cmd.keys[0].1, StreamEntryId::new(1526985054069, 0));
    }

    #[test]
    fn parse_multiple_keys() {
        let cmd = XRead::parse(&args(&["XREAD", "STREAMS", "k1", "k2", "0-0", "5-1"])).unwrap();
        assert_eq!(cmd.keys.len(), 2);
        assert_eq!(cmd.keys[0], (StreamKey("k1".to_string()), StreamEntryId::new(0, 0)));
        assert_eq!(cmd.keys[1], (StreamKey("k2".to_string()), StreamEntryId::new(5, 1)));
    }

    #[test]
    fn parse_missing_streams_keyword_errors() {
        assert!(XRead::parse(&args(&["XREAD", "mykey", "0-0"])).is_err());
    }

    #[test]
    fn parse_odd_number_of_keys_and_ids_errors() {
        // 2 keys but only 1 id
        assert!(XRead::parse(&args(&["XREAD", "STREAMS", "k1", "k2", "0-0"])).is_err());
    }

    #[test]
    fn parse_no_keys_after_streams_errors() {
        assert!(XRead::parse(&args(&["XREAD", "STREAMS"])).is_err());
    }

    #[test]
    fn parse_invalid_id_format_errors() {
        assert!(XRead::parse(&args(&["XREAD", "STREAMS", "mykey", "abc"])).is_err());
    }

    // --- execute ---

    #[test]
    fn execute_wraps_result_in_outer_array() {
        let state = state_with_entries("k", vec![make_entry(200, 0, &[("f", "v")])]);
        let response = xread("k", 100, 0).execute(&state);
        assert!(matches!(response, RedisResponse::Array(_)));
    }

    #[test]
    fn execute_entry_at_id_is_excluded() {
        // XREAD is exclusive: entries with id == given id should NOT be returned
        let state = state_with_entries("k", vec![make_entry(100, 0, &[("f", "v")])]);
        let response = xread("k", 100, 0).execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array, got {response:?}");
        };
        let RedisResponse::Array(key_result) = &outer[0] else {
            panic!("expected inner Array");
        };
        let RedisResponse::Array(entries) = &key_result[1] else {
            panic!("expected entries Array");
        };
        assert!(entries.is_empty());
    }

    #[test]
    fn execute_returns_entries_strictly_after_id() {
        let state = state_with_entries(
            "k",
            vec![
                make_entry(100, 0, &[("f", "a")]),
                make_entry(200, 0, &[("f", "b")]),
                make_entry(300, 0, &[("f", "c")]),
            ],
        );
        let response = xread("k", 100, 0).execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array");
        };
        let RedisResponse::Array(key_result) = &outer[0] else {
            panic!("expected inner Array");
        };
        let RedisResponse::Array(entries) = &key_result[1] else {
            panic!("expected entries Array");
        };
        // 100-0 excluded, 200-0 and 300-0 included
        assert_eq!(entries.len(), 2);
    }

    #[test]
    fn execute_missing_key_returns_empty_entries() {
        let state = ServerState::default();
        let response = xread("missing", 0, 0).execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array");
        };
        let RedisResponse::Array(key_result) = &outer[0] else {
            panic!("expected inner Array");
        };
        assert_eq!(key_result[0], RedisResponse::Bulk("missing".to_string()));
        let RedisResponse::Array(entries) = &key_result[1] else {
            panic!("expected entries Array");
        };
        assert!(entries.is_empty());
    }

    #[test]
    fn execute_result_contains_key_name_and_entries() {
        let state = state_with_entries(
            "mystream",
            vec![make_entry(
                1526985054069,
                0,
                &[("temperature", "36"), ("humidity", "95")],
            )],
        );
        let response = xread("mystream", 0, 0).execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array");
        };
        let RedisResponse::Array(key_result) = &outer[0] else {
            panic!("expected inner Array");
        };

        // First element is the stream key name
        assert_eq!(key_result[0], RedisResponse::Bulk("mystream".to_string()));

        // Second element is an array of entries
        let RedisResponse::Array(entries) = &key_result[1] else {
            panic!("expected entries Array");
        };
        assert_eq!(entries.len(), 1);

        // Each entry: [id_string, [field, value, ...]]
        let RedisResponse::Array(entry) = &entries[0] else {
            panic!("expected entry Array");
        };
        assert_eq!(entry[0], RedisResponse::Bulk("1526985054069-0".to_string()));
        let RedisResponse::Array(fields) = &entry[1] else {
            panic!("expected fields Array");
        };
        assert_eq!(
            *fields,
            vec![
                RedisResponse::Bulk("temperature".to_string()),
                RedisResponse::Bulk("36".to_string()),
                RedisResponse::Bulk("humidity".to_string()),
                RedisResponse::Bulk("95".to_string()),
            ]
        );
    }

    #[test]
    fn execute_multiple_keys_each_has_own_result() {
        let mut state = ServerState::default();
        state
            .stream_values
            .entry(StreamKey("s1".to_string()))
            .or_default()
            .push(make_entry(100, 0, &[("f", "first")]));
        state
            .stream_values
            .entry(StreamKey("s2".to_string()))
            .or_default()
            .push(make_entry(200, 0, &[("f", "second")]));

        let cmd = XRead {
            keys: vec![
                (StreamKey("s1".to_string()), StreamEntryId::new(0, 0)),
                (StreamKey("s2".to_string()), StreamEntryId::new(0, 0)),
            ],
        };
        let response = cmd.execute(&state);
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array");
        };
        assert_eq!(outer.len(), 2);

        // First stream result
        let RedisResponse::Array(r1) = &outer[0] else {
            panic!("expected Array for s1");
        };
        assert_eq!(r1[0], RedisResponse::Bulk("s1".to_string()));

        // Second stream result
        let RedisResponse::Array(r2) = &outer[1] else {
            panic!("expected Array for s2");
        };
        assert_eq!(r2[0], RedisResponse::Bulk("s2".to_string()));
    }
}
