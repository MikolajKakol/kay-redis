use crate::message::RedisMessage;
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
            action: args[0].clone(),
            param: args[1].clone(),
        })
    }
    pub fn execute(&self) -> RedisMessage {
        RedisMessage::Array(vec![
            RedisMessage::Bulk(self.action.clone()),
            RedisMessage::Bulk("/tmp/redis-data".to_string()),
        ])
    }
}

#[cfg(test)]
mod tests {}
