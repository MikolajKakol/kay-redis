use crate::current_time_ms;
use crate::response::RedisResponse;
use crate::server::{EntryValue, ServerState};
use anyhow::{Result, bail};

pub struct Set {
    pub key: String,
    pub value: String,
    pub expiry: Option<u64>,
}

impl Set {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("SET requires key and value");
        }
        let expiry = if args.len() >= 5 {
            let multiplier = if args[3].to_uppercase() == "PX" {
                1u64
            } else {
                1000u64
            };
            let duration: u64 = args[4].parse()?;
            Some(duration * multiplier + current_time_ms())
        } else {
            None
        };
        Ok(Set {
            key: args[1].clone(),
            value: args[2].clone(),
            expiry,
        })
    }
    pub fn execute(&self, state: &mut ServerState) -> RedisResponse {
        state.values.insert(
            self.key.clone(),
            EntryValue {
                value: self.value.clone(),
                expiry: self.expiry,
            },
        );
        RedisResponse::String("OK".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::Set;
    use crate::current_time_ms;
    use crate::response::RedisResponse;
    use crate::server::ServerState;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    // --- parse ---

    #[test]
    fn parse_valid_no_expiry() {
        let a = args(&["SET", "mykey", "myval"]);
        let cmd = Set::parse(&a).unwrap();
        assert_eq!(cmd.key, "mykey");
        assert_eq!(cmd.value, "myval");
        assert!(cmd.expiry.is_none());
    }

    #[test]
    fn parse_valid_with_px() {
        let before = current_time_ms();
        let a = args(&["SET", "key", "val", "PX", "1000"]);
        let cmd = Set::parse(&a).unwrap();
        let expiry = cmd.expiry.unwrap();
        assert!(
            expiry >= before + 500,
            "expiry too small: {expiry} < {before} + 500"
        );
        assert!(
            expiry <= before + 2000,
            "expiry too large: {expiry} > {before} + 2000"
        );
    }

    #[test]
    fn parse_valid_with_ex() {
        let before = current_time_ms();
        let a = args(&["SET", "key", "val", "EX", "2"]);
        let cmd = Set::parse(&a).unwrap();
        let expiry = cmd.expiry.unwrap();
        assert!(
            expiry >= before + 1500,
            "expiry too small: {expiry} < {before} + 1500"
        );
        assert!(
            expiry <= before + 3000,
            "expiry too large: {expiry} > {before} + 3000"
        );
    }

    #[test]
    fn parse_missing_key_returns_error() {
        let a = args(&["SET"]);
        assert!(Set::parse(&a).is_err());
    }

    #[test]
    fn parse_missing_value_returns_error() {
        let a = args(&["SET", "key"]);
        assert!(Set::parse(&a).is_err());
    }

    #[test]
    fn parse_invalid_duration_returns_error() {
        let a = args(&["SET", "key", "val", "PX", "abc"]);
        assert!(Set::parse(&a).is_err());
    }

    // --- execute ---

    #[test]
    fn execute_inserts_value() {
        let mut state = ServerState::default();
        let cmd = Set {
            key: "key".to_string(),
            value: "val".to_string(),
            expiry: None,
        };
        cmd.execute(&mut state);
        assert_eq!(state.values["key"].value, "val");
    }

    #[test]
    fn execute_returns_ok() {
        let mut state = ServerState::default();
        let cmd = Set {
            key: "key".to_string(),
            value: "val".to_string(),
            expiry: None,
        };
        let response = cmd.execute(&mut state);
        assert_eq!(response, RedisResponse::String("OK".to_string()));
    }

    #[test]
    fn execute_overwrites_existing_key() {
        let mut state = ServerState::default();
        let cmd1 = Set {
            key: "key".to_string(),
            value: "first".to_string(),
            expiry: None,
        };
        let cmd2 = Set {
            key: "key".to_string(),
            value: "second".to_string(),
            expiry: None,
        };
        cmd1.execute(&mut state);
        cmd2.execute(&mut state);
        assert_eq!(state.values["key"].value, "second");
    }

    #[test]
    fn execute_stores_expiry() {
        let mut state = ServerState::default();
        let cmd = Set {
            key: "key".to_string(),
            value: "val".to_string(),
            expiry: Some(12345),
        };
        cmd.execute(&mut state);
        assert_eq!(state.values["key"].expiry, Some(12345));
    }

    #[test]
    fn execute_stores_no_expiry() {
        let mut state = ServerState::default();
        let cmd = Set {
            key: "key".to_string(),
            value: "val".to_string(),
            expiry: None,
        };
        cmd.execute(&mut state);
        assert_eq!(state.values["key"].expiry, None);
    }
}
