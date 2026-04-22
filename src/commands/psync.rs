use crate::{message::RedisMessage, server::ServerState};
use anyhow::Result;

pub struct PSync {
    replication_id: String,
    offset: i64,
}

impl PSync {
    pub fn new(replication_id: impl Into<String>, offset: i64) -> Self {
        Self { replication_id: replication_id.into(), offset }
    }
    
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            return Err(anyhow::anyhow!("PSYNC requires exactly 2 arguments"));
        }

        Ok(PSync {
            replication_id: args[1].clone(),
            offset: args[2].parse().unwrap(),
        })
    }

    pub fn to_message(self) -> RedisMessage {
        RedisMessage::Array(vec![
            RedisMessage::Bulk("PSYNC".to_string()),
            RedisMessage::Bulk(self.replication_id),
            RedisMessage::Bulk(self.offset.to_string()),
        ])
    }

    pub fn execute(&self, state: &ServerState) -> RedisMessage {
        RedisMessage::String(format!("FULLRESYNC {} {}", state.config.master_replid, 0))
    }
}

#[cfg(test)]
mod tests {
}
