use std::cell::RefCell;
use std::rc::Rc;

use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::Result;
use async_recursion::async_recursion;

pub struct Exec {}

impl Exec {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Exec {})
    }

    #[async_recursion(?Send)]
    pub async fn execute(self, state: &Rc<RefCell<ServerState>>) -> RedisResponse {
        let transaction = state.borrow_mut().transaction.take();
        match transaction {
            Some(transactions) => {
                let mut responses = Vec::new();
                for cmd in transactions {
                    let response = cmd.execute(state).await;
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
