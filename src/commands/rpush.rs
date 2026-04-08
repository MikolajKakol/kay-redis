use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct RPush {
    pub key: String,
    pub values: Vec<String>,
}

impl RPush {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("RPUSH requires key and at least one value");
        }
        Ok(RPush {
            key: args[1].clone(),
            values: args[2..].to_vec(),
        })
    }
    pub fn execute(&self, state: &mut ServerState) -> RedisResponse {
        let list = state.list_values.entry(self.key.clone()).or_default();
        for value in &self.values {
            list.push_back(value.clone());
        }
        let len = list.len();
        if let Some(notify) = state.waiters.get(&self.key) {
            notify.notify_one();
        }
        RedisResponse::Integer(len)
    }
}
