use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};

pub struct LRange {
    pub key: String,
    pub start: isize,
    pub end: isize,
}

impl LRange {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 4 {
            bail!("LRANGE requires key, start, and end");
        }
        Ok(LRange {
            key: args[1].clone(),
            start: args[2].parse()?,
            end: args[3].parse()?,
        })
    }
    pub fn execute(&self, state: &ServerState) -> RedisResponse {
        let Some(list) = state.list_values.get(&self.key) else {
            return RedisResponse::Array(vec![]);
        };
        let len = list.len() as isize;
        let start = if self.start < 0 {
            (len + self.start).max(0)
        } else {
            self.start
        };
        let end = if self.end < 0 {
            len + self.end
        } else {
            self.end.min(len - 1)
        };
        if end < 0 || start > end {
            return RedisResponse::Array(vec![]);
        }
        let start = start as usize;
        let count = (end - start as isize + 1) as usize;
        let items: Vec<String> = list.iter().skip(start).take(count).cloned().collect();
        RedisResponse::Array(items)
    }
}
