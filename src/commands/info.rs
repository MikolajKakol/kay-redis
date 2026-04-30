use crate::message::RedisMessage;
use crate::server::{ServerState};
use anyhow::Result;

#[derive(Clone)]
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
        let role = match &state.config.replication_state {
            Some(_) => "slave",
            None => "master",
        };
        let master_replid = &state.config.master_config.master_replid;
        let master_repl_offset = state.config.master_config.master_repl_offset;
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
