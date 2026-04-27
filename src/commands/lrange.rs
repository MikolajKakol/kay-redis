use crate::message::RedisMessage;
use crate::server::{ListKey, ServerState};
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct LRange {
    pub key: ListKey,
    pub start: isize,
    pub end: isize,
}

impl LRange {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 4 {
            bail!("LRANGE requires key, start, and end");
        }
        Ok(LRange {
            key: ListKey(args[1].clone()),
            start: args[2].parse()?,
            end: args[3].parse()?,
        })
    }
    pub fn execute(self, state: &ServerState) -> RedisMessage {
        let Some(list) = state.list_values.get(&self.key) else {
            return RedisMessage::Array(vec![]);
        };
        let len = list.len() as isize;
        let start = if self.start < 0 {
            (len + self.start).max(0)
        } else {
            self.start
        };
        let end = if self.end < 0 {
            len + self.end
        } else {
            self.end.min(len - 1)
        };
        if end < 0 || start > end {
            return RedisMessage::Array(vec![]);
        }
        let start = start as usize;
        let count = (end - start as isize + 1) as usize;
        let items: Vec<RedisMessage> = list
            .iter()
            .skip(start)
            .take(count)
            .cloned()
            .map(|s| RedisMessage::Bulk(s))
            .collect();
        RedisMessage::Array(items)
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
        state.list_values.insert(ListKey(key.to_string()), list);
        state
    }

    // --- parse ---

    #[test]
    fn parse_valid() {
        let cmd = LRange::parse(&args(&["LRANGE", "mykey", "0", "10"])).unwrap();
        assert_eq!(cmd.key, ListKey("mykey".to_string()));
        assert_eq!(cmd.start, 0);
        assert_eq!(cmd.end, 10);
    }

    #[test]
    fn parse_negative_indices() {
        let cmd = LRange::parse(&args(&["LRANGE", "k", "-2", "-1"])).unwrap();
        assert_eq!(cmd.start, -2);
        assert_eq!(cmd.end, -1);
    }

    #[test]
    fn parse_missing_args_returns_error() {
        assert!(LRange::parse(&args(&["LRANGE", "k", "0"])).is_err());
    }

    #[test]
    fn parse_non_numeric_index_returns_error() {
        assert!(LRange::parse(&args(&["LRANGE", "k", "abc", "1"])).is_err());
    }

    // --- execute ---

    fn five_elem_state() -> ServerState {
        state_with_list("mylist", &["a", "b", "c", "d", "e"])
    }

    fn av(items: &[&str]) -> RedisMessage {
        RedisMessage::Array(
            items
                .iter()
                .map(|s| RedisMessage::Bulk(s.to_string()))
                .collect(),
        )
    }

    #[test]
    fn execute_full_range_0_to_minus1() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: 0,
            end: -1,
        };
        assert_eq!(cmd.execute(&state), av(&["a", "b", "c", "d", "e"]));
    }

    #[test]
    fn execute_partial_range() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: 1,
            end: 3,
        };
        assert_eq!(cmd.execute(&state), av(&["b", "c", "d"]));
    }

    #[test]
    fn execute_single_element() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: 2,
            end: 2,
        };
        assert_eq!(cmd.execute(&state), av(&["c"]));
    }

    #[test]
    fn execute_negative_start() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: -2,
            end: -1,
        };
        assert_eq!(cmd.execute(&state), av(&["d", "e"]));
    }

    #[test]
    fn execute_negative_end() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: 0,
            end: -2,
        };
        assert_eq!(cmd.execute(&state), av(&["a", "b", "c", "d"]));
    }

    #[test]
    fn execute_start_greater_than_end_returns_empty() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: 3,
            end: 1,
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Array(vec![]));
    }

    #[test]
    fn execute_start_out_of_bounds_returns_empty() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: 10,
            end: 20,
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Array(vec![]));
    }

    #[test]
    fn execute_end_clamped_to_list_end() {
        let state = five_elem_state();
        let cmd = LRange {
            key: ListKey("mylist".to_string()),
            start: 0,
            end: 100,
        };
        assert_eq!(cmd.execute(&state), av(&["a", "b", "c", "d", "e"]));
    }

    #[test]
    fn execute_missing_key_returns_empty() {
        let state = ServerState::default();
        let cmd = LRange {
            key: ListKey("nonexistent".to_string()),
            start: 0,
            end: -1,
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Array(vec![]));
    }

    #[test]
    fn execute_negative_index_on_empty_list_returns_empty() {
        let state = state_with_list("emptylist", &[]);
        let cmd = LRange {
            key: ListKey("emptylist".to_string()),
            start: 0,
            end: -1,
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Array(vec![]));
    }
}
