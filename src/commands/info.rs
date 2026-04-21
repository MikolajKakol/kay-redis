use crate::response::RedisResponse;
use crate::server::ServerState;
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

    pub fn execute(self, state: &ServerState) -> RedisResponse {
        let role = if state.config.replicaof.is_some() { "slave" } else { "master" };
        RedisResponse::Bulk(format!("role:{}\n", role))
    }
}

#[cfg(test)]
mod tests {
}
