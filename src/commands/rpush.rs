use crate::message::RedisMessage;
use crate::server::{ListKey, ServerState};
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct RPush {
    pub key: ListKey,
    pub values: Vec<String>,
}

impl RPush {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("RPUSH requires key and at least one value");
        }
        Ok(RPush {
            key: ListKey(args[1].clone()),
            values: args[2..].to_vec(),
        })
    }
    pub fn execute(self, state: &mut ServerState) -> RedisMessage {
        let list = state
            .list_values
            .entry(self.key.clone())
            .or_default();
        for value in &self.values {
            list.push_back(value.clone());
        }
        let len = list.len();
        if let Some(notify) = state.list_waiters.get(&self.key) {
            notify.notify_one();
        }
        RedisMessage::Integer(len)
    }
}

#[cfg(test)]
mod tests {
    use super::RPush;
    use crate::message::RedisMessage;
    use crate::server::{ListKey, ServerState};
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
        state.list_values.insert(ListKey(key.to_string()), list);
        state
    }

    // --- parse ---

    #[test]
    fn parse_valid_single_value() {
        let a = args(&["RPUSH", "mylist", "a"]);
        let cmd = RPush::parse(&a).unwrap();
        assert_eq!(cmd.key, ListKey("mylist".to_string()));
        assert_eq!(cmd.values, vec!["a"]);
    }

    #[test]
    fn parse_valid_multiple_values() {
        let a = args(&["RPUSH", "mylist", "a", "b", "c"]);
        let cmd = RPush::parse(&a).unwrap();
        assert_eq!(cmd.key, ListKey("mylist".to_string()));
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
            key: ListKey("k".to_string()),
            values: vec!["b".to_string()],
        };
        cmd.execute(&mut state);
        let list: Vec<&str> = state.list_values[&ListKey("k".to_string())]
            .iter()
            .map(|s| s.as_str())
            .collect();
        assert_eq!(list, vec!["a", "b"]);
    }

    #[test]
    fn execute_returns_new_length() {
        let mut state = state_with_list("k", &["a"]);
        let cmd = RPush {
            key: ListKey("k".to_string()),
            values: vec!["b".to_string()],
        };
        let response = cmd.execute(&mut state);
        assert_eq!(response, RedisMessage::Integer(2));
    }

    #[test]
    fn execute_creates_list_if_missing() {
        let mut state = ServerState::default();
        let cmd = RPush {
            key: ListKey("k".to_string()),
            values: vec!["a".to_string()],
        };
        let response = cmd.execute(&mut state);
        assert_eq!(response, RedisMessage::Integer(1));
        assert!(state.list_values.contains_key(&ListKey("k".to_string())));
    }

    #[test]
    fn execute_pushes_multiple_values_in_order() {
        let mut state = state_with_list("k", &["a"]);
        let cmd = RPush {
            key: ListKey("k".to_string()),
            values: vec!["b".to_string(), "c".to_string()],
        };
        cmd.execute(&mut state);
        let list: Vec<&str> = state.list_values[&ListKey("k".to_string())]
            .iter()
            .map(|s| s.as_str())
            .collect();
        assert_eq!(list, vec!["a", "b", "c"]);
    }

    // --- waiter notification ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_notifies_waiter_when_present() {
        let mut state = ServerState::default();
        let notify = Rc::new(Notify::new());
        state
            .list_waiters
            .insert(ListKey("k".to_string()), Rc::clone(&notify));
        let cmd = RPush {
            key: ListKey("k".to_string()),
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
            key: ListKey("k".to_string()),
            values: vec!["v".to_string()],
        };
        let response = cmd.execute(&mut state);
        assert_eq!(response, RedisMessage::Integer(1));
    }
}
