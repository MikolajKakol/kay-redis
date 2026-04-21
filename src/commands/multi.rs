use crate::response::RedisResponse;
use crate::server::ClientState;
use anyhow::Result;

pub struct Multi {}

impl Multi {
    pub fn parse(_: &[String]) -> Result<Self> {
        Ok(Multi {})
    }

    pub fn execute(self, state: &mut ClientState) -> RedisResponse {
        state.transaction = Some(vec![]);
        RedisResponse::String("OK".to_string())
    }
}

#[cfg(test)]
mod tests {
}
