use anyhow::Result;
use crate::response::RedisResponse;

pub struct Ping;

impl Ping {
    pub fn parse(_args: &[String]) -> Result<Self> {
        Ok(Ping)
    }
    pub fn execute(&self) -> RedisResponse {
        RedisResponse::Pong
    }
}
