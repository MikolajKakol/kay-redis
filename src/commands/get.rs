use crate::current_time_ms;
use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct Get {
    pub key: String,
}

impl Get {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("GET requires a key");
        }
        Ok(Get {
            key: args[1].clone(),
        })
    }
    pub fn execute(&self, state: &ServerState) -> RedisResponse {
        match state.values.get(&self.key) {
            Some(entry) => {
                if let Some(expiry) = entry.expiry {
                    if expiry < current_time_ms() {
                        return RedisResponse::Null;
                    }
                }
                RedisResponse::Bulk(entry.value.clone())
            }
            None => RedisResponse::Null,
        }
    }
}
