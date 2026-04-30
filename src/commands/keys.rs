use crate::message::RedisMessage;
use crate::server::{ServerState};
use anyhow::Result;

#[derive(Clone)]
pub struct Keys {
    _section: Option<String>,
}

impl Keys {
    pub fn parse(args: &[String]) -> Result<Self> {
        Ok(Self {
            _section: args.get(0).cloned(),
        })
    }

    pub fn execute(self, state: &ServerState) -> RedisMessage {
        RedisMessage::Array(state.values.keys().cloned().map(|k| RedisMessage::Bulk(k)).collect())
    }
}

#[cfg(test)]
mod tests {}
