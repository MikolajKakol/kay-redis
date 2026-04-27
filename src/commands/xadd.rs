use crate::message::RedisMessage;
use crate::server::{ServerState, StreamEntry, StreamKey};
use crate::util::time::current_time_ms;
use anyhow::{Result, bail};
use itertools::Itertools;

#[derive(Clone)]
pub struct XAdd {
    pub key: StreamKey,
    pub time: Option<u64>,
    pub sequence: Option<u64>,
    pub values: Vec<(String, String)>,
}

impl XAdd {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 5 {
            println!("{:?}", args);
            bail!("XADD requires key, id, field and value");
        }
        let (time, sequence) = {
            if args[2] == "*" {
                (None, None)
            } else {
                let (time_str, seq_str) = args[2]
                    .split_once('-')
                    .ok_or_else(|| anyhow::anyhow!("Invalid id format, expected <ms>-<seq>"))?;
                let time = if time_str == "*" {
                    None
                } else {
                    Some(time_str.parse::<u64>()?)
                };
                let sequence = if seq_str == "*" {
                    None
                } else {
                    Some(seq_str.parse::<u64>()?)
                };
                (time, sequence)
            }
        };

        let values: Vec<_> = args
            .iter()
            .skip(3)
            .tuple_windows()
            .map(|(a, b)| (a.clone(), b.clone()))
            .collect();

        Ok(XAdd {
            key: StreamKey(args[1].clone()),
            time,
            sequence,
            values,
        })
    }

    pub fn execute(self, state: &mut ServerState) -> RedisMessage {
        if let (Some(0), Some(0)) = (self.time, self.sequence) {
            return RedisMessage::Error(
                "The ID specified in XADD must be greater than 0-0".to_string(),
            );
        }

        let list = state
            .stream_values
            .entry(self.key.clone())
            .or_default();
        let last_time = list.last().map(|e| e.time());
        let last_seq = list.last().map(|e| e.sequence());

        // New time must not be less than the last entry's time
        if let (Some(time), Some(last_time)) = (self.time, last_time)
            && last_time > time
        {
            return RedisMessage::Error(
                "The ID specified in XADD is equal or smaller than the target stream top item"
                    .to_string(),
            );
        }

        // When times are equal, sequence must be strictly greater
        if last_time != None
            && let (Some(sequence), Some(last_seq)) = (self.sequence, last_seq)
            && self.time == last_time
            && last_seq >= sequence
        {
            return RedisMessage::Error(
                "The ID specified in XADD is equal or smaller than the target stream top item"
                    .to_string(),
            );
        }

        let time = self.time.unwrap_or_else(current_time_ms);
        let next_seq = match (last_time, last_seq) {
            (Some(last_time), Some(last_seq)) if time == last_time => last_seq + 1,
            _ => {
                if time == 0 {
                    1
                } else {
                    0
                }
            }
        };
        let sequence = self.sequence.unwrap_or(next_seq);

        let entry = StreamEntry::new(time, sequence, self.values);
        let id_string = entry.id_string();
        if let Some(notify) = state.stream_waiters.get(&self.key) {
            notify.notify_one();
        }

        list.push(entry);
        RedisMessage::Bulk(id_string)
    }
}

// #[cfg(test)]
// mod tests {
//     use super::*;
//     use crate::response::RedisResponse;
//     use crate::server::{ServerState, StreamEntry};

//     fn args(s: &[&str]) -> Vec<String> {
//         s.iter().map(|s| s.to_string()).collect()
//     }

//     /// Build a ServerState whose stream at `key` has a single last entry.
//     fn state_with_last_entry(key: &str, time: u64, seq: u64) -> ServerState {
//         let mut state = ServerState::default();
//         state
//             .stream_values
//             .entry(StreamKey(key.to_string()))
//             .or_default()
//             .push(StreamEntry {
//                 time,
//                 sequence: seq,
//                 value: ("field".to_string(), "value".to_string()),
//             });
//         state
//     }

//     // ── parse ────────────────────────────────────────────────────────────────

//     #[test]
//     fn parse_valid() {
//         let cmd = XAdd::parse(&args(&["XADD", "mykey", "1-2", "f", "v"])).unwrap();
//         assert_eq!(cmd.key, "mykey");
//         assert_eq!(cmd.time, Some(1));
//         assert_eq!(cmd.sequence, Some(2));
//         assert_eq!(cmd.values, ("f".to_string(), "v".to_string()));
//     }

//     #[test]
//     fn parse_missing_value_returns_error() {
//         // 4 args — value is missing
//         assert!(XAdd::parse(&args(&["XADD", "key", "1-2", "field"])).is_err());
//     }

//     #[test]
//     fn parse_missing_field_and_value_returns_error() {
//         assert!(XAdd::parse(&args(&["XADD", "key", "1-2"])).is_err());
//     }

//     #[test]
//     fn parse_invalid_id_format_returns_error() {
//         assert!(XAdd::parse(&args(&["XADD", "key", "invalid", "f", "v"])).is_err());
//     }

//     #[test]
//     fn parse_non_numeric_time_returns_error() {
//         assert!(XAdd::parse(&args(&["XADD", "key", "abc-1", "f", "v"])).is_err());
//     }

//     #[test]
//     fn parse_non_numeric_sequence_returns_error() {
//         assert!(XAdd::parse(&args(&["XADD", "key", "1-abc", "f", "v"])).is_err());
//     }

//     // ── execute: 0-0 rule ────────────────────────────────────────────────────

//     #[test]
//     fn execute_rejects_0_0_on_empty_stream() {
//         let mut state = ServerState::default();
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(0),
//             sequence: Some(0),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Error("The ID specified in XADD must be greater than 0-0".to_string()),
//         );
//     }

//     #[test]
//     fn execute_rejects_0_0_on_non_empty_stream() {
//         let mut state = state_with_last_entry("k", 0, 0);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(0),
//             sequence: Some(0),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Error("The ID specified in XADD must be greater than 0-0".to_string()),
//         );
//     }

//     // ── execute: minimum valid IDs ───────────────────────────────────────────

//     #[test]
//     fn execute_accepts_0_1_on_empty_stream() {
//         let mut state = ServerState::default();
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(0),
//             sequence: Some(1),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Bulk("0-1".to_string())
//         );
//     }

//     #[test]
//     fn execute_accepts_1_0_on_empty_stream() {
//         let mut state = ServerState::default();
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(1),
//             sequence: Some(0),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Bulk("1-0".to_string())
//         );
//     }

//     // ── execute: valid greater IDs ───────────────────────────────────────────

//     #[test]
//     fn execute_accepts_greater_time_with_zero_seq() {
//         // Previously broken: last=1-5, new=2-0 was incorrectly rejected by the
//         // trailing !(sequence > last_seq) check even though time advanced.
//         let mut state = state_with_last_entry("k", 1, 5);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(2),
//             sequence: Some(0),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Bulk("2-0".to_string())
//         );
//     }

//     #[test]
//     fn execute_accepts_greater_time_with_smaller_seq() {
//         let mut state = state_with_last_entry("k", 1, 99);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(2),
//             sequence: Some(0),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Bulk("2-0".to_string())
//         );
//     }

//     #[test]
//     fn execute_accepts_equal_time_greater_seq() {
//         // Previously broken: last=1-1, new=1-2 was rejected by !(time > last_time)
//         let mut state = state_with_last_entry("k", 1, 1);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(1),
//             sequence: Some(2),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Bulk("1-2".to_string())
//         );
//     }

//     // ── execute: invalid smaller or equal IDs ───────────────────────────────

//     #[test]
//     fn execute_rejects_equal_id() {
//         let mut state = state_with_last_entry("k", 1, 1);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(1),
//             sequence: Some(1),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Error(
//                 "The ID specified in XADD is equal or smaller than the target stream top item"
//                     .to_string()
//             ),
//         );
//     }

//     #[test]
//     fn execute_rejects_smaller_time() {
//         let mut state = state_with_last_entry("k", 1, 1);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(0),
//             sequence: Some(2),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Error(
//                 "The ID specified in XADD is equal or smaller than the target stream top item"
//                     .to_string()
//             ),
//         );
//     }

//     #[test]
//     fn execute_rejects_equal_time_equal_seq() {
//         let mut state = state_with_last_entry("k", 2, 3);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(2),
//             sequence: Some(3),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Error(
//                 "The ID specified in XADD is equal or smaller than the target stream top item"
//                     .to_string()
//             ),
//         );
//     }

//     #[test]
//     fn execute_rejects_equal_time_smaller_seq() {
//         let mut state = state_with_last_entry("k", 1, 5);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(1),
//             sequence: Some(3),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Error(
//                 "The ID specified in XADD is equal or smaller than the target stream top item"
//                     .to_string()
//             ),
//         );
//     }

//     // Previously broken: sequence == 0 was treated as always invalid,
//     // so 1-0 on an empty stream was incorrectly rejected.
//     #[test]
//     fn execute_does_not_reject_nonzero_time_with_zero_seq() {
//         let mut state = ServerState::default();
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(5),
//             sequence: Some(0),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Bulk("5-0".to_string())
//         );
//     }

//     // ── execute: return value and side effects ───────────────────────────────

//     #[test]
//     fn execute_returns_id_as_bulk_string() {
//         let mut state = ServerState::default();
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(42),
//             sequence: Some(7),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         assert_eq!(
//             cmd.execute(&mut state),
//             RedisResponse::Bulk("42-7".to_string())
//         );
//     }

//     #[test]
//     fn execute_persists_entry_in_stream() {
//         let mut state = ServerState::default();
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(3),
//             sequence: Some(1),
//             values: ("field".to_string(), "val".to_string()),
//         };
//         cmd.execute(&mut state);

//         let stream = &state.stream_values[&StreamKey("k".to_string())];
//         assert_eq!(stream.len(), 1);
//         assert_eq!(stream[0].time, 3);
//         assert_eq!(stream[0].sequence, 1);
//         assert_eq!(stream[0].value, ("field".to_string(), "val".to_string()));
//     }

//     #[test]
//     fn execute_appends_to_existing_stream() {
//         let mut state = state_with_last_entry("k", 1, 0);
//         let cmd = XAdd {
//             key: "k".to_string(),
//             time: Some(1),
//             sequence: Some(1),
//             values: ("f".to_string(), "v".to_string()),
//         };
//         cmd.execute(&mut state);
//         assert_eq!(state.stream_values[&StreamKey("k".to_string())].len(), 2);
//     }
// }
