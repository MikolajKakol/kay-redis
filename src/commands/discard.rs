use crate::message::RedisMessage;
use crate::server::ClientState;
use anyhow::Result;

#[derive(Clone)]
pub struct Discard {}

impl Discard {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Discard {})
    }

    pub fn execute(self, state: &mut ClientState) -> RedisMessage {
        match state.transaction {
            Some(_) => {
                state.transaction = None;
                RedisMessage::String("OK".to_string())
            }
            None =>  RedisMessage::Error("DISCARD without MULTI".to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ClientState;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parse_valid() {
        assert!(Discard::parse(&args(&["DISCARD"])).is_ok());
    }

    #[test]
    fn execute_without_multi_returns_error() {
        let mut client_state = ClientState::default();
        let result = Discard {}.execute(&mut client_state);
        assert_eq!(result, RedisMessage::Error("DISCARD without MULTI".to_string()));
    }

    #[test]
    fn execute_clears_transaction() {
        let mut client_state = ClientState::default();
        client_state.transaction = Some(vec![]);
        Discard {}.execute(&mut client_state);
        assert!(client_state.transaction.is_none());
    }

    #[test]
    fn execute_returns_ok() {
        let mut client_state = ClientState::default();
        client_state.transaction = Some(vec![]);
        let result = Discard {}.execute(&mut client_state);
        assert_eq!(result, RedisMessage::String("OK".to_string()));
    }
}
