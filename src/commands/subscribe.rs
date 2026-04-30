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

    pub fn to_message(self) -> RedisMessage {
        RedisMessage::Array(vec![
            RedisMessage::Bulk("SUBSCRIBE".to_string()),
            RedisMessage::Bulk(self.channel),
            RedisMessage::Integer(1),
        ])
    }

    pub fn is_getack(&self) -> bool {
        self.key.eq_ignore_ascii_case("GETACK")
    }

    pub fn execute(&self, state: &ServerState) -> RedisMessage {
        match self.key.as_str() {
            "GETACK" => RedisMessage::Array(vec![
                RedisMessage::Bulk("REPLCONF".to_string()),
                RedisMessage::Bulk("ACK".to_string()),
                RedisMessage::Bulk(format!("{}", state.config.master_config.master_repl_offset)),
            ]),
            _ => RedisMessage::String("OK".to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_size() {
        let msg = RedisMessage::Array(vec![
            RedisMessage::Bulk("REPLCONF".to_string()),
            RedisMessage::Bulk("GETACK".to_string()),
            RedisMessage::Bulk("*".to_string()),
        ]);
        assert_eq!(msg.to_bytes().len(), 37);
    }
}
