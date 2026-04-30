use crate::{message::RedisMessage, server::ServerState};
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct Config {
    pub _action: String,
    pub param: String,
}

impl Config {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("ECHO requires a message");
        }
        Ok(Config {
            _action: args[1].clone(),
            param: args[2].clone(),
        })
    }

    pub fn execute(self, state: &ServerState) -> RedisMessage {
        match self.param.as_str() {
            "dir" => RedisMessage::Array(vec![
                RedisMessage::Bulk(self.param.clone()),
                RedisMessage::Bulk(
                    state
                        .config
                        .dir
                        .as_path()
                        .to_string_lossy()
                        .to_string(),
                ),
            ]),
            _ => RedisMessage::Error("unknown command".to_string()),
        }
    }
}

#[cfg(test)]
mod tests {}
