use std::fmt::format;

use crate::server::ServerState;
use crate::{response::RedisResponse, server::StreamEntry};
use anyhow::{Result, bail};

pub struct XAdd {
    pub key: String,
    pub time: Option<u64>,
    pub sequence: Option<u64>,
    pub values: (String, String),
}

impl XAdd {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 4 {
            bail!("XAdd requires key id and at least one value");
        }
        let (time, seqance) = args[2]
            .split_once("-")
            .ok_or_else(|| anyhow::anyhow!("Invalid id format"))?;
        let time = time.parse::<u64>()?;
        let sequence = seqance.parse::<u64>()?;

        Ok(XAdd {
            key: args[1].clone(),
            time: Some(time),
            sequence: Some(sequence),
            values: (args[3].clone(), args[4].clone()),
        })
    }

    pub fn execute(&self, state: &mut ServerState) -> RedisResponse {
        let list = state.stream_values.entry(self.key.clone()).or_default();
        
        if self.sequence.unwrap() == 0 {
            return RedisResponse::Error("The ID specified in XADD must be greater than 0-0".to_string());
        }
        
        let last_seq = list.last().map(|e| e.sequence).unwrap_or(0);
        if !(self.sequence.unwrap() > last_seq) {
            return RedisResponse::Error(format!(
                "The ID specified in XADD is equal or smaller than the target stream {} item",
                self.key
            ));
        }
        
        let time = self.time.unwrap();
        let sequence = self.sequence.unwrap();
        
        list.push(StreamEntry {
            time,
            sequence,
            value: (self.values.0.clone(), self.values.1.clone()),
        });
        RedisResponse::Bulk(format!("{}-{}", time, sequence))
    }
}

#[cfg(test)]
mod tests {
    use super::XAdd;
    use crate::response::RedisResponse;
    use crate::server::ServerState;
    use std::collections::VecDeque;
    use std::rc::Rc;
    use std::time::Duration;
    use tokio::sync::Notify;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    fn state_with_list(key: &str, items: &[&str]) -> ServerState {
        let mut state = ServerState::default();
        let list: VecDeque<String> = items.iter().map(|s| s.to_string()).collect();
        state.list_values.insert(key.to_string(), list);
        state
    }

    // --- parse ---

    #[test]
    fn parse_valid_single_value() {
        let a = args(&["RPUSH", "mylist", "a"]);
        let cmd = RPush::parse(&a).unwrap();
        assert_eq!(cmd.key, "mylist");
        assert_eq!(cmd.values, vec!["a"]);
    }

    #[test]
    fn parse_valid_multiple_values() {
        let a = args(&["RPUSH", "mylist", "a", "b", "c"]);
        let cmd = RPush::parse(&a).unwrap();
        assert_eq!(cmd.key, "mylist");
        assert_eq!(cmd.values, vec!["a", "b", "c"]);
    }

    #[test]
    fn parse_missing_key_returns_error() {
        let a = args(&["RPUSH"]);
        assert!(RPush::parse(&a).is_err());
    }

    #[test]
    fn parse_missing_values_returns_error() {
        let a = args(&["RPUSH", "key"]);
        assert!(RPush::parse(&a).is_err());
    }

    // --- execute ---

    #[test]
    fn execute_pushes_to_back() {
        let mut state = state_with_list("k", &["a"]);
        let cmd = RPush {
            key: "k".to_string(),
            values: vec!["b".to_string()],
        };
        cmd.execute(&mut state);
        let list: Vec<&str> = state.list_values["k"].iter().map(|s| s.as_str()).collect();
        assert_eq!(list, vec!["a", "b"]);
    }

    #[test]
    fn execute_returns_new_length() {
        let mut state = state_with_list("k", &["a"]);
        let cmd = RPush {
            key: "k".to_string(),
            values: vec!["b".to_string()],
        };
        let response = cmd.execute(&mut state);
        assert_eq!(response, RedisResponse::Integer(2));
    }

    #[test]
    fn execute_creates_list_if_missing() {
        let mut state = ServerState::default();
        let cmd = RPush {
            key: "k".to_string(),
            values: vec!["a".to_string()],
        };
        let response = cmd.execute(&mut state);
        assert_eq!(response, RedisResponse::Integer(1));
        assert!(state.list_values.contains_key("k"));
    }

    #[test]
    fn execute_pushes_multiple_values_in_order() {
        let mut state = state_with_list("k", &["a"]);
        let cmd = RPush {
            key: "k".to_string(),
            values: vec!["b".to_string(), "c".to_string()],
        };
        cmd.execute(&mut state);
        let list: Vec<&str> = state.list_values["k"].iter().map(|s| s.as_str()).collect();
        assert_eq!(list, vec!["a", "b", "c"]);
    }

    // --- waiter notification ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_notifies_waiter_when_present() {
        let mut state = ServerState::default();
        let notify = Rc::new(Notify::new());
        state.waiters.insert("k".to_string(), Rc::clone(&notify));
        let cmd = RPush {
            key: "k".to_string(),
            values: vec!["v".to_string()],
        };
        cmd.execute(&mut state);
        let result = tokio::time::timeout(Duration::from_millis(10), notify.notified()).await;
        assert!(result.is_ok(), "expected notification within 10 ms");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_does_not_panic_when_no_waiter() {
        let mut state = ServerState::default();
        let cmd = RPush {
            key: "k".to_string(),
            values: vec!["v".to_string()],
        };
        let response = cmd.execute(&mut state);
        assert_eq!(response, RedisResponse::Integer(1));
    }
}
