use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct LPush {
    pub key: String,
    pub values: Vec<String>,
}

impl LPush {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("LPUSH requires key and at least one value");
        }
        Ok(LPush {
            key: args[1].clone(),
            values: args[2..].to_vec(),
        })
    }
    pub fn execute(&self, state: &mut ServerState) -> RedisResponse {
        let list = state.list_values.entry(self.key.clone()).or_default();
        for value in &self.values {
            list.push_front(value.clone());
        }
        RedisResponse::Integer(list.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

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
        let cmd = LPush::parse(&args(&["LPUSH", "mykey", "value1"])).unwrap();
        assert_eq!(cmd.key, "mykey");
        assert_eq!(cmd.values, vec!["value1"]);
    }

    #[test]
    fn parse_valid_multiple_values() {
        let cmd = LPush::parse(&args(&["LPUSH", "mykey", "a", "b", "c"])).unwrap();
        assert_eq!(cmd.key, "mykey");
        assert_eq!(cmd.values, vec!["a", "b", "c"]);
    }

    #[test]
    fn parse_missing_key_returns_error() {
        assert!(LPush::parse(&args(&["LPUSH"])).is_err());
    }

    #[test]
    fn parse_missing_values_returns_error() {
        assert!(LPush::parse(&args(&["LPUSH", "key"])).is_err());
    }

    // --- execute ---

    #[test]
    fn execute_pushes_to_front() {
        let mut state = state_with_list("mylist", &["b"]);
        let cmd = LPush {
            key: "mylist".to_string(),
            values: vec!["a".to_string()],
        };
        cmd.execute(&mut state);
        let got: Vec<String> = state.list_values["mylist"].iter().cloned().collect();
        assert_eq!(got, vec!["a", "b"]);
    }

    #[test]
    fn execute_returns_new_length() {
        let mut state = state_with_list("mylist", &["b"]);
        let cmd = LPush {
            key: "mylist".to_string(),
            values: vec!["a".to_string()],
        };
        assert_eq!(cmd.execute(&mut state), RedisResponse::Integer(2));
    }

    #[test]
    fn execute_creates_list_if_missing() {
        let mut state = ServerState::default();
        let cmd = LPush {
            key: "newlist".to_string(),
            values: vec!["x".to_string()],
        };
        assert_eq!(cmd.execute(&mut state), RedisResponse::Integer(1));
        assert!(state.list_values.contains_key("newlist"));
    }

    #[test]
    fn execute_multiple_values_each_pushed_to_front() {
        // "a" pushed first -> ["a"], then "b" pushed to front -> ["b", "a"]
        let mut state = ServerState::default();
        let cmd = LPush {
            key: "mylist".to_string(),
            values: vec!["a".to_string(), "b".to_string()],
        };
        cmd.execute(&mut state);
        let got: Vec<String> = state.list_values["mylist"].iter().cloned().collect();
        assert_eq!(got, vec!["b", "a"]);
    }
}
