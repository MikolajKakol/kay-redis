use crate::response::RedisResponse;
use crate::server::{Role, ServerState};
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
        let role = if state.config.role == Role::Slave {
            "slave"
        } else {
            "master"
        };
        let master_replid = &state.config.master_replid;
        let master_repl_offset = state.config.master_repl_offset;
        RedisResponse::Bulk(format!(
            "role:{role}\n\
            master_replid:{master_replid}\n\
            master_repl_offset:{master_repl_offset}\n\
            "
        ))
    }
}

#[cfg(test)]
mod tests {}
