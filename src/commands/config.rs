use crate::{message::RedisMessage, server::ServerState};
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct Config {
    pub action: String,
    pub param: String,
}

impl Config {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("ECHO requires a message");
        }
        Ok(Config {
            action: args[1].clone(),
            param: args[2].clone(),
        })
    }

    pub fn execute(self, state: &ServerState) -> RedisMessage {
        RedisMessage::Array(vec![
            RedisMessage::Bulk(self.action.clone()),
            RedisMessage::Bulk(state.config.dbfilename.as_path().to_string_lossy().to_string()),
        ])
    }
}

#[cfg(test)]
mod tests {}
