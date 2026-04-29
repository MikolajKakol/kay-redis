use crate::{message::RedisMessage, server::ServerState};
use anyhow::Result;

#[derive(Clone)]
pub struct ReplConf {
    key: String,
    value: String,
}

impl ReplConf {
    pub fn new(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            return Err(anyhow::anyhow!("REPLCONF requires exactly 2 arguments"));
        }

        Ok(ReplConf {
            key: args[1].clone(),
            value: args[2].clone(),
        })
    }

    pub fn to_message(self) -> RedisMessage {
        RedisMessage::Array(vec![
            RedisMessage::Bulk("REPLCONF".to_string()),
            RedisMessage::Bulk(self.key),
            RedisMessage::Bulk(self.value),
        ])
    }

    pub fn is_getack(&self) -> bool {
        self.key.eq_ignore_ascii_case("GETACK")
    }

    pub fn execute(&self, state: &ServerState) -> RedisMessage {
        match self.key.as_str() {
            "GETACK" => match state.config.replication_state.as_ref() {
                Some(cfg) => RedisMessage::Array(vec![
                    RedisMessage::Bulk("REPLCONF".to_string()),
                    RedisMessage::Bulk("ACK".to_string()),
                    RedisMessage::Bulk(format!("{}", cfg.offset)),
                ]),
                None => RedisMessage::Error("must have slave configuration".to_string()),
            },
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
