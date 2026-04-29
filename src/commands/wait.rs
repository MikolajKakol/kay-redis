use crate::{message::RedisMessage, server::ServerState};
use anyhow::Result;

#[derive(Clone)]
pub struct Wait {
    key: String,
    value: String,
}

impl Wait {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            return Err(anyhow::anyhow!("WAIT requires exactly 2 arguments"));
        }

        Ok(Wait {
            key: args[1].clone(),
            value: args[2].clone(),
        })
    }

    pub fn execute(&self, state: &ServerState) -> RedisMessage {
        RedisMessage::String("OK".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
}
