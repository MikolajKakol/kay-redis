use crate::message::RedisMessage;
use crate::server::ServerState;
use anyhow::{Result, bail};
use crate::util::time::current_time_ms;

#[derive(Clone)]
pub struct Get {
    pub key: String,
}

impl Get {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("GET requires a key");
        }
        Ok(Get {
            key: args[1].clone(),
        })
    }
    pub fn execute(self, state: &ServerState) -> RedisMessage {
        match state.values.get(&self.key) {
            Some(entry) => {
                if let Some(expiry) = entry.expiry_ms {
                    if expiry < current_time_ms() {
                        return RedisMessage::Null;
                    }
                }
                RedisMessage::Bulk(entry.value.clone())
            }
            None => RedisMessage::Null,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Get;
    use crate::message::RedisMessage;
    use crate::server::{RdbEntry, ServerState};

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    fn state_with_entry(key: &str, value: &str, expiry: Option<u64>) -> ServerState {
        let mut state = ServerState::default();
        state.values.insert(
            key.to_string(),
            RdbEntry {
                value: value.to_string(),
                expiry_ms: expiry,
            },
        );
        state
    }

    #[test]
    fn parse_valid() {
        let cmd = Get::parse(&args(&["GET", "mykey"])).unwrap();
        assert_eq!(cmd.key, "mykey");
    }

    #[test]
    fn parse_missing_key_returns_error() {
        assert!(Get::parse(&args(&["GET"])).is_err());
    }

    #[test]
    fn parse_empty_args_returns_error() {
        assert!(Get::parse(&args(&[])).is_err());
    }

    #[test]
    fn execute_returns_bulk_for_existing_key() {
        let state = state_with_entry("mykey", "hello", None);
        let cmd = Get {
            key: "mykey".to_string(),
        };
        assert_eq!(
            cmd.execute(&state),
            RedisMessage::Bulk("hello".to_string())
        );
    }

    #[test]
    fn execute_returns_null_for_missing_key() {
        let state = ServerState::default();
        let cmd = Get {
            key: "missing".to_string(),
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Null);
    }

    #[test]
    fn execute_returns_null_for_expired_key() {
        // expiry timestamp 0 is always in the past
        let state = state_with_entry("mykey", "hello", Some(0));
        let cmd = Get {
            key: "mykey".to_string(),
        };
        assert_eq!(cmd.execute(&state), RedisMessage::Null);
    }

    #[test]
    fn execute_returns_value_when_not_expired() {
        let state = state_with_entry("mykey", "hello", Some(u64::MAX));
        let cmd = Get {
            key: "mykey".to_string(),
        };
        assert_eq!(
            cmd.execute(&state),
            RedisMessage::Bulk("hello".to_string())
        );
    }

    #[test]
    fn execute_returns_value_when_no_expiry() {
        let state = state_with_entry("mykey", "hello", None);
        let cmd = Get {
            key: "mykey".to_string(),
        };
        assert_eq!(
            cmd.execute(&state),
            RedisMessage::Bulk("hello".to_string())
        );
    }
}
