use crate::message::RedisMessage;
use anyhow::Result;

#[derive(Clone)]
pub struct ReplConf {
    key: String,
    value: String,
}

impl ReplConf {
    pub fn new(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self { key: key.into(), value: value.into() }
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

    pub fn execute(&self) -> RedisMessage {
        match self.key.as_str() {
            "GETACK" => {
                RedisMessage::Array(vec![
                    RedisMessage::Bulk("REPLCONF".to_string()),
                    RedisMessage::Bulk("ACK".to_string()),
                    RedisMessage::Bulk("0".to_string()),
                ])
            },
            _ => RedisMessage::String("OK".to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
}
