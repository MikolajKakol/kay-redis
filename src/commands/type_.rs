use crate::message::RedisMessage;
use crate::server::{ListKey, ServerState, StreamKey};
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct Type {
    pub key: String,
}

impl Type {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("TYPE requires a key");
        }
        Ok(Type {
            key: args[1].clone(),
        })
    }
    pub fn execute(self, state: &ServerState) -> RedisMessage {
        if state.list_values.contains_key(&ListKey(self.key.clone())) {
            RedisMessage::String("list".to_string())
        } else if state.values.contains_key(&self.key) {
            RedisMessage::String("string".to_string())
        } else if state
            .stream_values
            .contains_key(&StreamKey(self.key.clone()))
        {
            RedisMessage::String("stream".to_string())
        } else {
            RedisMessage::String("none".to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::RedisMessage;
    use crate::server::{RdbEntry, ListKey, ServerState, StreamEntry, StreamKey};
    use std::collections::VecDeque;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    // ── parse ────────────────────────────────────────────────────────────────

    #[test]
    fn parse_valid() {
        let cmd = Type::parse(&args(&["TYPE", "mykey"])).unwrap();
        assert_eq!(cmd.key, "mykey");
    }

    #[test]
    fn parse_missing_key_returns_error() {
        assert!(Type::parse(&args(&["TYPE"])).is_err());
    }

    // ── execute ──────────────────────────────────────────────────────────────

    #[test]
    fn execute_returns_none_for_missing_key() {
        let state = ServerState::default();
        let cmd = Type { key: "missing".to_string() };
        assert_eq!(cmd.execute(&state), RedisMessage::String("none".to_string()));
    }

    #[test]
    fn execute_returns_string_for_string_key() {
        let mut state = ServerState::default();
        state.values.insert(
            "k".to_string(),
            RdbEntry { value: "hello".to_string(), expiry_ms: None },
        );
        let cmd = Type { key: "k".to_string() };
        assert_eq!(cmd.execute(&state), RedisMessage::String("string".to_string()));
    }

    #[test]
    fn execute_returns_list_for_list_key() {
        let mut state = ServerState::default();
        state
            .list_values
            .insert(ListKey("k".to_string()), VecDeque::from(["a".to_string()]));
        let cmd = Type { key: "k".to_string() };
        assert_eq!(cmd.execute(&state), RedisMessage::String("list".to_string()));
    }

    #[test]
    fn execute_returns_stream_for_stream_key() {
        let mut state = ServerState::default();
        state
            .stream_values
            .entry(StreamKey("k".to_string()))
            .or_default()
            .push(StreamEntry::new(1, 0, vec![("f".to_string(), "v".to_string())]));
        let cmd = Type { key: "k".to_string() };
        assert_eq!(cmd.execute(&state), RedisMessage::String("stream".to_string()));
    }
}
