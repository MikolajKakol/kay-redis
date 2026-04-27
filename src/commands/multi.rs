use crate::message::RedisMessage;
use crate::server::ClientState;
use anyhow::Result;

#[derive(Clone)]
pub struct Multi {}

impl Multi {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Multi {})
    }

    pub fn execute(self, state: &mut ClientState) -> RedisMessage {
        state.transaction = Some(vec![]);
        RedisMessage::String("OK".to_string())
    }
}

#[cfg(test)]
mod tests {
}
