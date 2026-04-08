use crate::current_time_ms;
use crate::response::RedisResponse;
use crate::server::{EntryValue, ServerState};
use anyhow::{Result, bail};

pub struct Set {
    pub key: String,
    pub value: String,
    pub expiry: Option<u64>,
}

impl Set {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("SET requires key and value");
        }
        let expiry = if args.len() >= 5 {
            let multiplier = if args[3].to_uppercase() == "PX" {
                1u64
            } else {
                1000u64
            };
            let duration: u64 = args[4].parse()?;
            Some(duration * multiplier + current_time_ms())
        } else {
            None
        };
        Ok(Set {
            key: args[1].clone(),
            value: args[2].clone(),
            expiry,
        })
    }
    pub fn execute(&self, state: &mut ServerState) -> RedisResponse {
        state.values.insert(
            self.key.clone(),
            EntryValue {
                value: self.value.clone(),
                expiry: self.expiry,
            },
        );
        RedisResponse::Ok
    }
}
