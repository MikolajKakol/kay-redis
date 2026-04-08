use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct LPush {
    pub key: String,
    pub values: Vec<String>,
}

impl LPush {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("LPUSH requires key and at least one value");
        }
        Ok(LPush {
            key: args[1].clone(),
            values: args[2..].to_vec(),
        })
    }
    pub fn execute(&self, state: &mut ServerState) -> RedisResponse {
        let list = state.list_values.entry(self.key.clone()).or_default();
        for value in &self.values {
            list.push_front(value.clone());
        }
        RedisResponse::Integer(list.len())
    }
}
