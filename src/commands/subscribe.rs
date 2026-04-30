use crate::{message::RedisMessage, server::ServerState};
use anyhow::Result;

#[derive(Clone)]
pub struct Subscribe {
    channel: String,
}

impl Subscribe {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            return Err(anyhow::anyhow!("SUBSCRIBE requires exactly 1 argument"));
        }

        Ok(Self {
            channel: args[1].clone(),
        })
    }

    pub async fn execute(self, _state: &mut ServerState) -> RedisMessage {
        RedisMessage::Array(vec![
            RedisMessage::Bulk("SUBSCRIBE".to_string()),
            RedisMessage::Bulk(self.channel),
            RedisMessage::Integer(1),
        ])
    }
}

#[cfg(test)]
mod tests {}
