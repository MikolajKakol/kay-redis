use crate::message::RedisMessage;
use crate::server::{Role, ServerState};
use anyhow::Result;

pub struct Info {
    _section: Option<String>,
}

impl Info {
    pub fn parse(args: &[String]) -> Result<Self> {
        Ok(Info {
            _section: args.get(0).cloned(),
        })
    }

    pub fn execute(self, state: &ServerState) -> RedisMessage {
        let (role, master_replid) = match &state.config.role {
            Role::Master(master_config) => ("master", &master_config.master_replid),
            Role::Slave(_slave_config) => ("slave", &"".to_string()),
        };
        let master_repl_offset = state.config.master_repl_offset;
        RedisMessage::Bulk(format!(
            "role:{role}\n\
            master_replid:{master_replid}\n\
            master_repl_offset:{master_repl_offset}\n\
            "
        ))
    }
}

#[cfg(test)]
mod tests {}
