use std::cell::RefCell;
use std::rc::Rc;

use crate::response::RedisResponse;
use crate::server::{ClientState, ServerState};
use anyhow::Result;
use async_recursion::async_recursion;

pub struct Exec {}

impl Exec {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Exec {})
    }

    #[async_recursion(?Send)]
    pub async fn execute(
        self,
        state: &Rc<RefCell<ServerState>>,
        client_state: &mut ClientState,
    ) -> RedisResponse {
        let transaction = client_state.transaction.take();
        match transaction {
            Some(transactions) => {
                let mut responses = Vec::new();
                for cmd in transactions {
                    let response = cmd.execute(state, client_state).await;
                    // TODO handle errors
                    responses.push(response.unwrap());
                }
                RedisResponse::Array(responses)
            }
            None => RedisResponse::Error("EXEC without MULTI".to_string()),
        }
    }
}

#[cfg(test)]
mod tests {}
