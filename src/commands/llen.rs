use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct LLen {
    pub key: String,
}

impl LLen {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("LLEN requires a key");
        }
        Ok(LLen {
            key: args[1].clone(),
        })
    }
    pub fn execute(&self, state: &ServerState) -> RedisResponse {
        let len = state
            .list_values
            .get(&self.key)
            .map(|l| l.len())
            .unwrap_or(0);
        RedisResponse::Integer(len)
    }
}
