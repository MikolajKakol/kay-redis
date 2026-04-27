use crate::message::RedisMessage;
use crate::server::{ListKey, ServerState};
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct LLen {
    pub key: ListKey,
}

impl LLen {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("LLEN requires a key");
        }
        Ok(LLen {
            key: ListKey(args[1].clone()),
        })
    }
    pub fn execute(self, state: &ServerState) -> RedisMessage {
        let len = state
            .list_values
            .get(&self.key)
            .map(|l| l.len())
            .unwrap_or(0);
        RedisMessage::Integer(len)
    }
}

#[cfg(test)]
mod tests {
    use super::LLen;
    use crate::message::RedisMessage;
    use crate::server::{ListKey, ServerState};
    use std::collections::VecDeque;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    fn state_with_list(key: &str, items: &[&str]) -> ServerState {
        let mut state = ServerState::default();
        let deque: VecDeque<String> = items.iter().map(|s| s.to_string()).collect();
        state.list_values.insert(ListKey(key.to_string()), deque);
        state
    }

    #[test]
    fn parse_valid() {
        let cmd = LLen::parse(&args(&["LLEN", "mylist"])).unwrap();
        assert_eq!(cmd.key, ListKey("mylist".to_string()));
    }

    #[test]
    fn parse_missing_key_returns_error() {
        assert!(LLen::parse(&args(&["LLEN"])).is_err());
    }

    #[test]
    fn parse_empty_args_returns_error() {
        assert!(LLen::parse(&args(&[])).is_err());
    }

    #[test]
    fn execute_returns_length_of_existing_list() {
        let state = state_with_list("mylist", &["a", "b", "c"]);
        let cmd = LLen {
            key: ListKey("mylist".to_string()),
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Integer(3));
    }

    #[test]
    fn execute_returns_zero_for_missing_key() {
        let state = ServerState::default();
        let cmd = LLen {
            key: ListKey("missing".to_string()),
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Integer(0));
    }

    #[test]
    fn execute_returns_zero_for_empty_list() {
        let state = state_with_list("emptylist", &[]);
        let cmd = LLen {
            key: ListKey("emptylist".to_string()),
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Integer(0));
    }
}
