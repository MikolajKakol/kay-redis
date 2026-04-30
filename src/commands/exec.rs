use std::cell::RefCell;
use std::rc::Rc;

use crate::command::CommandSource;
use crate::message::RedisMessage;
use crate::server::{ClientState, ServerState};
use anyhow::Result;
use async_recursion::async_recursion;

#[derive(Clone)]
pub struct Exec {}

impl Exec {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Exec {})
    }

    #[async_recursion(?Send)]
    pub async fn execute(
        self,
        command_source: CommandSource,
        state: &Rc<RefCell<ServerState>>,
        client_state: &mut ClientState,
    ) -> RedisMessage {
        let transaction = client_state.transaction.take();
        match transaction {
            Some(transactions) => {
                let mut responses = Vec::new();
                for cmd in transactions {
                    let mut msgs = cmd.execute(command_source, state, client_state).await.unwrap();
                    responses.push(msgs.remove(0));
                }
                RedisMessage::Array(responses)
            }
            None => RedisMessage::Error("EXEC without MULTI".to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::CommandSource;
    use crate::server::ServerState;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parse_valid() {
        assert!(Exec::parse(&args(&["EXEC"])).is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_without_multi_returns_error() {
        let state = Rc::new(RefCell::new(ServerState::default()));
        let mut client_state = ClientState::default();
        let result = Exec {}.execute(CommandSource::Client, &state, &mut client_state).await;
        assert_eq!(result, RedisMessage::Error("EXEC without MULTI".to_string()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_empty_queue_returns_empty_array() {
        let state = Rc::new(RefCell::new(ServerState::default()));
        let mut client_state = ClientState::default();
        client_state.transaction = Some(vec![]);
        let result = Exec {}.execute(CommandSource::Client, &state, &mut client_state).await;
        assert_eq!(result, RedisMessage::Array(vec![]));
    }
}
