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

// #[cfg(test)]
// mod tests {
//     use super::Type;
//     use crate::response::RedisResponse;
//     use crate::server::{EntryValue, ServerState};

//     fn args(s: &[&str]) -> Vec<String> {
//         s.iter().map(|s| s.to_string()).collect()
//     }

//     fn state_with_entry(key: &str, value: &str, expiry: Option<u64>) -> ServerState {
//         let mut state = ServerState::default();
//         state.values.insert(
//             key.to_string(),
//             EntryValue {
//                 value: value.to_string(),
//                 expiry,
//             },
//         );
//         state
//     }

//     #[test]
//     fn parse_valid() {
//         let cmd = Get::parse(&args(&["GET", "mykey"])).unwrap();
//         assert_eq!(cmd.key, "mykey");
//     }

//     #[test]
//     fn parse_missing_key_returns_error() {
//         assert!(Get::parse(&args(&["GET"])).is_err());
//     }

//     #[test]
//     fn parse_empty_args_returns_error() {
//         assert!(Get::parse(&args(&[])).is_err());
//     }

//     #[test]
//     fn execute_returns_bulk_for_existing_key() {
//         let state = state_with_entry("mykey", "hello", None);
//         let cmd = Get {
//             key: "mykey".to_string(),
//         };
//         assert_eq!(
//             cmd.execute(&state),
//             RedisResponse::Bulk("hello".to_string())
//         );
//     }

//     #[test]
//     fn execute_returns_null_for_missing_key() {
//         let state = ServerState::default();
//         let cmd = Get {
//             key: "missing".to_string(),
//         };
//         assert_eq!(cmd.execute(&state), RedisResponse::Null);
//     }

//     #[test]
//     fn execute_returns_null_for_expired_key() {
//         // expiry timestamp 0 is always in the past
//         let state = state_with_entry("mykey", "hello", Some(0));
//         let cmd = Get {
//             key: "mykey".to_string(),
//         };
//         assert_eq!(cmd.execute(&state), RedisResponse::Null);
//     }

//     #[test]
//     fn execute_returns_value_when_not_expired() {
//         let state = state_with_entry("mykey", "hello", Some(u64::MAX));
//         let cmd = Get {
//             key: "mykey".to_string(),
//         };
//         assert_eq!(
//             cmd.execute(&state),
//             RedisResponse::Bulk("hello".to_string())
//         );
//     }

//     #[test]
//     fn execute_returns_value_when_no_expiry() {
//         let state = state_with_entry("mykey", "hello", None);
//         let cmd = Get {
//             key: "mykey".to_string(),
//         };
//         assert_eq!(
//             cmd.execute(&state),
//             RedisResponse::Bulk("hello".to_string())
//         );
//     }
// }
