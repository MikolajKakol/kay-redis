use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct LPop {
    pub key: String,
    pub count: Option<usize>,
}

impl LPop {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("LPOP requires a key");
        }
        let count = args.get(2).map(|s| s.parse::<usize>()).transpose()?;
        Ok(LPop {
            key: args[1].clone(),
            count,
        })
    }
    pub fn execute(&self, state: &mut ServerState) -> RedisResponse {
        let list = state.list_values.entry(self.key.clone()).or_default();
        if let Some(count) = self.count {
            let items: Vec<String> = (0..count).filter_map(|_| list.pop_front()).collect();
            RedisResponse::Array(items)
        } else {
            match list.pop_front() {
                Some(value) => RedisResponse::Bulk(value),
                None => RedisResponse::Null,
            }
        }
    }
}
