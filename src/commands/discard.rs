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
}
