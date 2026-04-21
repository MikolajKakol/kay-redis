use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::Result;

pub struct Multi {}

impl Multi {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Multi {})
    }

    pub fn execute(self, state: &mut ServerState) -> RedisResponse {
        state.transaction = Some(vec![]);
        RedisResponse::String("OK".to_string())
    }
}

#[cfg(test)]
mod tests {
}
