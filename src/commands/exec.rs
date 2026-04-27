use std::cell::RefCell;
use std::rc::Rc;

use crate::commands::CommandSource;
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
mod tests {}
