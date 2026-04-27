use crate::message::RedisMessage;
use crate::server::{ListKey, ServerState};
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct LPop {
    pub key: ListKey,
    pub count: Option<usize>,
}

impl LPop {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("LPOP requires a key");
        }
        let count = args.get(2).map(|s| s.parse::<usize>()).transpose()?;
        Ok(LPop {
            key: ListKey(args[1].clone()),
            count,
        })
    }
    pub fn execute(self, state: &mut ServerState) -> RedisMessage {
        if let Some(count) = self.count {
            let items: Vec<RedisMessage> = state
                .list_values
                .get_mut(&self.key)
                .map(|list| {
                    (0..count)
                        .filter_map(|_| list.pop_front())
                        .map(RedisMessage::Bulk)
                        .collect()
                })
                .unwrap_or_default();
            RedisMessage::Array(items)
        } else {
            state
                .list_values
                .get_mut(&self.key)
                .and_then(|list| list.pop_front())
                .map(RedisMessage::Bulk)
                .unwrap_or(RedisMessage::Null)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    fn state_with_list(key: &str, items: &[&str]) -> ServerState {
        let mut state = ServerState::default();
        let list = state
            .list_values
            .entry(ListKey(key.to_string()))
            .or_default();
        for item in items {
            list.push_back(item.to_string());
        }
        state
    }

    // --- parse ---

    #[test]
    fn parse_valid_no_count() {
        let cmd = LPop::parse(&args(&["LPOP", "mykey"])).unwrap();
        assert_eq!(cmd.key, ListKey("mykey".to_string()));
        assert_eq!(cmd.count, None);
    }

    #[test]
    fn parse_valid_with_count() {
        let cmd = LPop::parse(&args(&["LPOP", "mykey", "3"])).unwrap();
        assert_eq!(cmd.key, ListKey("mykey".to_string()));
        assert_eq!(cmd.count, Some(3));
    }

    #[test]
    fn parse_missing_key_returns_error() {
        assert!(LPop::parse(&args(&["LPOP"])).is_err());
    }

    #[test]
    fn parse_empty_args_returns_error() {
        assert!(LPop::parse(&args(&[])).is_err());
    }

    #[test]
    fn parse_non_numeric_count_returns_error() {
        assert!(LPop::parse(&args(&["LPOP", "mykey", "abc"])).is_err());
    }

    #[test]
    fn parse_negative_count_returns_error() {
        // usize cannot represent -1, so parse should fail
        assert!(LPop::parse(&args(&["LPOP", "mykey", "-1"])).is_err());
    }

    // --- execute without count ---

    #[test]
    fn execute_no_count_pops_first_item() {
        let mut state = state_with_list("k", &["a", "b", "c"]);
        let cmd = LPop {
            key: ListKey("k".to_string()),
            count: None,
        };
        assert_eq!(
            cmd.execute(&mut state),
            RedisMessage::Bulk("a".to_string())
        );
        // remaining list should be ["b", "c"]
        assert_eq!(state.list_values[&ListKey("k".to_string())].len(), 2);
    }

    #[test]
    fn execute_no_count_empty_list_returns_null() {
        let mut state = state_with_list("k", &[]);
        let cmd = LPop {
            key: ListKey("k".to_string()),
            count: None,
        };
        assert_eq!(cmd.execute(&mut state), RedisMessage::Null);
    }

    #[test]
    fn execute_no_count_missing_key_returns_null() {
        let mut state = ServerState::default();
        let cmd = LPop {
            key: ListKey("missing".to_string()),
            count: None,
        };
        assert_eq!(cmd.execute(&mut state), RedisMessage::Null);
    }

    // --- execute with count ---

    #[test]
    fn execute_with_count_pops_n_items() {
        let mut state = state_with_list("k", &["a", "b", "c", "d"]);
        let cmd = LPop {
            key: ListKey("k".to_string()),
            count: Some(2),
        };
        assert_eq!(
            cmd.execute(&mut state),
            RedisMessage::Array(vec![
                RedisMessage::Bulk("a".to_string()),
                RedisMessage::Bulk("b".to_string()),
            ])
        );
        assert_eq!(state.list_values[&ListKey("k".to_string())].len(), 2);
    }

    #[test]
    fn execute_with_count_larger_than_list_pops_all() {
        let mut state = state_with_list("k", &["a", "b"]);
        let cmd = LPop {
            key: ListKey("k".to_string()),
            count: Some(10),
        };
        assert_eq!(
            cmd.execute(&mut state),
            RedisMessage::Array(vec![
                RedisMessage::Bulk("a".to_string()),
                RedisMessage::Bulk("b".to_string()),
            ])
        );
    }

    #[test]
    fn execute_with_count_zero_returns_empty_array() {
        let mut state = state_with_list("k", &["a", "b"]);
        let cmd = LPop {
            key: ListKey("k".to_string()),
            count: Some(0),
        };
        assert_eq!(cmd.execute(&mut state), RedisMessage::Array(vec![]));
    }

    #[test]
    fn execute_with_count_empty_list_returns_empty_array() {
        let mut state = state_with_list("k", &[]);
        let cmd = LPop {
            key: ListKey("k".to_string()),
            count: Some(3),
        };
        assert_eq!(cmd.execute(&mut state), RedisMessage::Array(vec![]));
    }

    #[test]
    fn execute_pops_in_fifo_order() {
        let mut state = state_with_list("k", &["first", "second", "third"]);
        let cmd = LPop {
            key: ListKey("k".to_string()),
            count: Some(3),
        };
        assert_eq!(
            cmd.execute(&mut state),
            RedisMessage::Array(vec![
                RedisMessage::Bulk("first".to_string()),
                RedisMessage::Bulk("second".to_string()),
                RedisMessage::Bulk("third".to_string()),
            ])
        );
    }
}
