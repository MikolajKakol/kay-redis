use crate::message::RedisMessage;
use crate::server::ClientState;
use anyhow::Result;

#[derive(Clone)]
pub struct Multi {}

impl Multi {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Multi {})
    }

    pub fn execute(self, state: &mut ClientState) -> RedisMessage {
        state.transaction = Some(vec![]);
        RedisMessage::String("OK".to_string())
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
        assert!(Multi::parse(&args(&["MULTI"])).is_ok());
    }

    #[test]
    fn execute_returns_ok() {
        let mut client_state = ClientState::default();
        let result = Multi {}.execute(&mut client_state);
        assert_eq!(result, RedisMessage::String("OK".to_string()));
    }

    #[test]
    fn execute_sets_transaction_state() {
        let mut client_state = ClientState::default();
        Multi {}.execute(&mut client_state);
        assert!(client_state.transaction.is_some());
        assert_eq!(client_state.transaction.unwrap().len(), 0);
    }

    #[test]
    fn execute_when_already_in_multi_resets_queue() {
        let mut client_state = ClientState::default();
        Multi {}.execute(&mut client_state);
        Multi {}.execute(&mut client_state);
        assert_eq!(client_state.transaction.unwrap().len(), 0);
    }
}
