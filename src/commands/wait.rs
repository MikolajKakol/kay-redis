use crate::{message::RedisMessage, server::ServerState};
use anyhow::Result;

#[derive(Clone)]
pub struct Wait {
    _key: String,
    _value: String,
}

impl Wait {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            return Err(anyhow::anyhow!("WAIT requires exactly 2 arguments"));
        }

        Ok(Wait {
            _key: args[1].clone(),
            _value: args[2].clone(),
        })
    }

    pub fn execute(&self, state: &ServerState) -> RedisMessage {
        RedisMessage::Integer(state.config.master_config.replica_channels.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
}
