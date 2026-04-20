use crate::response::RedisResponse;
use crate::server::EntryValue;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct Incr {
    pub key: String,
}

impl Incr {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("INCR requires a key");
        }
        Ok(Incr {
            key: args[1].clone(),
        })
    }

    pub fn execute(self, state: &mut ServerState) -> RedisResponse {
        let entry = state
            .values
            .entry(self.key.clone())
            .or_insert_with(|| EntryValue {
                value: "0".to_string(),
                expiry: None,
            });
        let n: usize = match entry.value.parse() {
            Ok(n) => n,
            Err(e) => {
                return RedisResponse::Error(format!(
                    "value is not an integer or out of range {}",
                    e
                ));
            }
        };
        let new_n = n + 1;
        entry.value = new_n.to_string();
        RedisResponse::Integer(new_n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::EntryValue;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    fn state_with_entry(key: &str, value: &str) -> ServerState {
        let mut state = ServerState::default();
        state.values.insert(
            key.to_string(),
            EntryValue {
                value: value.to_string(),
                expiry: None,
            },
        );
        state
    }

    #[test]
    fn parse_valid() {
        let cmd = Incr::parse(&args(&["INCR", "foo"])).unwrap();
        assert_eq!(cmd.key, "foo");
    }

    #[test]
    fn parse_missing_key_returns_error() {
        assert!(Incr::parse(&args(&["INCR"])).is_err());
    }

    #[test]
    fn execute_increments_numeric_value() {
        let mut state = state_with_entry("foo", "5");
        let cmd = Incr {
            key: "foo".to_string(),
        };
        assert_eq!(cmd.execute(&mut state), RedisResponse::Integer(6));
        assert_eq!(state.values["foo"].value, "6");
    }

    #[test]
    fn execute_twice_increments_twice() {
        let mut state = state_with_entry("foo", "5");
        Incr {
            key: "foo".to_string(),
        }
        .execute(&mut state);
        let cmd = Incr {
            key: "foo".to_string(),
        };
        assert_eq!(cmd.execute(&mut state), RedisResponse::Integer(7));
    }
}
