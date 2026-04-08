use crate::response::RedisResponse;
use anyhow::{Result, bail};

pub struct Echo {
    pub message: String,
}

impl Echo {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("ECHO requires a message");
        }
        Ok(Echo {
            message: args[1].clone(),
        })
    }
    pub fn execute(&self) -> RedisResponse {
        RedisResponse::Bulk(self.message.clone())
    }
}
