use crate::response::RedisResponse;
use crate::server::ClientState;
use anyhow::Result;

pub struct Discard {}

impl Discard {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Discard {})
    }

    pub fn execute(self, state: &mut ClientState) -> RedisResponse {
        match state.transaction {
            Some(_) => {
                state.transaction = None;
                RedisResponse::String("OK".to_string())
            }
            None =>  RedisResponse::Error("DISCARD without MULTI".to_string())
        }
    }
}

#[cfg(test)]
mod tests {
}
