use crate::response::RedisResponse;
use crate::server::{Block, ServerState, StreamEntry, StreamEntryId, StreamKey};
use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use tokio::sync::Notify;
use futures::future::select_all;

pub struct XRead {
    pub keys: Vec<(StreamKey, Option<StreamEntryId>)>,
    pub block: Option<Block>,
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
            .map(|(key, id_str)| {
                let id = if id_str == "$" {
                    None
                } else {
                    Some(StreamEntryId::from_str(id_str)?)
                };
                Ok((StreamKey(key.clone()), id))
            })
            .collect::<Result<Vec<_>>>()?;

        let block = args
            .iter()
            .position(|a| a.eq_ignore_ascii_case("BLOCK"))
            .map(|i| -> Result<Block> {
                let ms = args[i + 1].parse::<f64>()?;
                if ms > 0.0 {
                    Ok(Block::Finite(Duration::from_millis(ms as u64)))
                } else {
                    Ok(Block::Infinite)
                }
            })
            .transpose()?;

        Ok(XRead { keys, block })
    }

    pub async fn execute(self, server: &Rc<RefCell<ServerState>>) -> Result<RedisResponse> {
        let block = self.block;
        let keys: Vec<(StreamKey, StreamEntryId)> = self
            .keys
            .into_iter()
            .map(|(key, maybe_id)| {
                let id = maybe_id.unwrap_or_else(|| {
                    server
                        .borrow()
                        .stream_values
                        .get(&key)
                        .and_then(|list| list.last())
                        .map(|e| e.id().clone())
                        .unwrap_or(StreamEntryId::new(0, 0))
                });
                (key, id)
            })
            .collect();

        loop {
            let results: Vec<RedisResponse> = keys
                .iter()
                .map(|(key, id)| {
                    let entries = server
                        .borrow()
                        .stream_values
                        .get(key)
                        .map(|list| {
                            list.iter()
                                .skip_while(|e| e.id() <= id)
                                .map(StreamEntry::to_redis_response)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();

                    RedisResponse::Array(vec![
                        RedisResponse::Bulk(key.0.clone()),
                        RedisResponse::Array(entries),
                    ])
                })
                .collect();

            let has_entries = results.iter().any(|r| {
                if let RedisResponse::Array(pair) = r {
                    if let Some(RedisResponse::Array(entries)) = pair.get(1) {
                        return !entries.is_empty();
                    }
                }
                false
            });

            if has_entries {
                return Ok(RedisResponse::Array(results));
            }
            match block {
                Some(ref block) => {
                    let notify_handles: Vec<Rc<Notify>> = keys
                        .iter()
                        .map(|(key, _)| {
                            server
                                .borrow_mut()
                                .stream_waiters
                                .entry(key.clone())
                                .or_insert_with(|| Rc::new(Notify::new()))
                                .clone()
                        })
                        .collect();
                    let mut waiters = Vec::new();
                    for notify in &notify_handles {
                        waiters.push(Box::pin(notify.notified()));
                    }

                    if block.wait(select_all(waiters)).await.is_none() {
                        return Ok(RedisResponse::NullArray);
                    }
                }
                None => return Ok(RedisResponse::Array(results)),
            }
        }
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

    fn state_with_entries(key: &str, entries: Vec<StreamEntry>) -> Rc<RefCell<ServerState>> {
        let server = Rc::new(RefCell::new(ServerState::default()));
        let mut state = server.borrow_mut();
        let list = state
            .stream_values
            .entry(StreamKey(key.to_string()))
            .or_default();
        for entry in entries {
            list.push(entry);
        }
        drop(state);
        server
    }

    fn xread(key: &str, time: u64, seq: u64) -> XRead {
        XRead {
            keys: vec![(StreamKey(key.to_string()), Some(StreamEntryId::new(time, seq)))],
            block: None,
        }
    }

    // --- parse ---

    #[test]
    fn parse_single_key() {
        let cmd = XRead::parse(&args(&["XREAD", "STREAMS", "mykey", "1526985054069-0"])).unwrap();
        assert_eq!(cmd.keys.len(), 1);
        assert_eq!(cmd.keys[0].0, StreamKey("mykey".to_string()));
        assert_eq!(cmd.keys[0].1, Some(StreamEntryId::new(1526985054069, 0)));
    }

    #[test]
    fn parse_multiple_keys() {
        let cmd = XRead::parse(&args(&["XREAD", "STREAMS", "k1", "k2", "0-0", "5-1"])).unwrap();
        assert_eq!(cmd.keys.len(), 2);
        assert_eq!(
            cmd.keys[0],
            (StreamKey("k1".to_string()), Some(StreamEntryId::new(0, 0)))
        );
        assert_eq!(
            cmd.keys[1],
            (StreamKey("k2".to_string()), Some(StreamEntryId::new(5, 1)))
        );
    }

    #[test]
    fn parse_dollar_id_produces_none() {
        let cmd = XRead::parse(&args(&["XREAD", "STREAMS", "mykey", "$"])).unwrap();
        assert_eq!(cmd.keys[0].1, None);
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

    // --- execute: $ ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_dollar_skips_existing_entries() {
        let server = state_with_entries("k", vec![make_entry(100, 0, &[("f", "old")])]);
        let cmd = XRead {
            keys: vec![(StreamKey("k".to_string()), None)],
            block: None,
        };
        let response = cmd.execute(&server).await.unwrap();
        let RedisResponse::Array(outer) = response else {
            panic!("expected Array");
        };
        let RedisResponse::Array(key_result) = &outer[0] else {
            panic!("expected inner Array");
        };
        let RedisResponse::Array(entries) = &key_result[1] else {
            panic!("expected entries Array");
        };
        assert!(entries.is_empty(), "$ must skip all entries present at call time");
    }

    // --- execute ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_wraps_result_in_outer_array() {
        let server = state_with_entries("k", vec![make_entry(200, 0, &[("f", "v")])]);
        let response = xread("k", 100, 0).execute(&server).await.unwrap();
        assert!(matches!(response, RedisResponse::Array(_)));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_entry_at_id_is_excluded() {
        // XREAD is exclusive: entries with id == given id should NOT be returned
        let server = state_with_entries("k", vec![make_entry(100, 0, &[("f", "v")])]);
        let response = xread("k", 100, 0).execute(&server).await.unwrap();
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

    #[tokio::test(flavor = "current_thread")]
    async fn execute_returns_entries_strictly_after_id() {
        let server = state_with_entries(
            "k",
            vec![
                make_entry(100, 0, &[("f", "a")]),
                make_entry(200, 0, &[("f", "b")]),
                make_entry(300, 0, &[("f", "c")]),
            ],
        );
        let response = xread("k", 100, 0).execute(&server).await.unwrap();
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

    #[tokio::test(flavor = "current_thread")]
    async fn execute_missing_key_returns_empty_entries() {
        let server = Rc::new(RefCell::new(ServerState::default()));
        let response = xread("missing", 0, 0).execute(&server).await.unwrap();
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

    #[tokio::test(flavor = "current_thread")]
    async fn execute_result_contains_key_name_and_entries() {
        let server = state_with_entries(
            "mystream",
            vec![make_entry(
                1526985054069,
                0,
                &[("temperature", "36"), ("humidity", "95")],
            )],
        );
        let response = xread("mystream", 0, 0).execute(&server).await.unwrap();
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

    #[tokio::test(flavor = "current_thread")]
    async fn execute_multiple_keys_each_has_own_result() {
        let server = Rc::new(RefCell::new(ServerState::default()));
        {
            let mut state = server.borrow_mut();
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
        }

        let cmd = XRead {
            keys: vec![
                (StreamKey("s1".to_string()), Some(StreamEntryId::new(0, 0))),
                (StreamKey("s2".to_string()), Some(StreamEntryId::new(0, 0))),
            ],
            block: None,
        };
        let response = cmd.execute(&server).await.unwrap();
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
