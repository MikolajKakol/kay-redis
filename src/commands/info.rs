use crate::response::RedisResponse;
use crate::server::ClientState;
use anyhow::Result;

pub struct Info {
    section: Option<String>,
}

impl Info {
    pub fn parse(args: &[String]) -> Result<Self> {
        Ok(Info {
            section: args.get(0).cloned(),
        })
    }

    pub fn execute(self, _: &mut ClientState) -> RedisResponse {
        RedisResponse::Bulk("role:master\n".to_string())
    }
}

#[cfg(test)]
mod tests {
}
