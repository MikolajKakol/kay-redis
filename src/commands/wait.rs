use crate::{commands::ReplConf, message::RedisMessage, server::ServerState};
use anyhow::Result;
use futures::stream::{FuturesUnordered, StreamExt};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone)]
pub struct Wait {
    replica_count: usize,
    timeout: Duration,
}

impl Wait {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            return Err(anyhow::anyhow!("WAIT requires exactly 2 arguments"));
        }

        Ok(Wait {
            replica_count: args[1].parse()?,
            timeout: Duration::from_millis(args[2].parse::<u64>()?),
        })
    }

    pub async fn execute(self, server: Rc<RefCell<ServerState>>) -> Result<RedisMessage> {
        let my_offset = server.borrow().config.master_config.master_repl_offset;
        if my_offset == 0 {
            let replica_count = server.borrow().config.master_config.replica_offset.len();
            return Ok(RedisMessage::Integer(replica_count));
        }

        server
            .borrow_mut()
            .config
            .master_config
            .replica_channels
            .retain(|ch| ch.send(ReplConf::new("GETACK", "*").to_message()).is_ok());

        let acked = Rc::new(Cell::new(0usize));

        tokio::select! {
            _ = Wait::count_from_replicas(&server, self.replica_count, acked.clone()) => {}
            _ = tokio::time::sleep(self.timeout) => {}
        };

        Ok(RedisMessage::Integer(acked.get()))
    }

    async fn count_from_replicas(
        server: &Rc<RefCell<ServerState>>,
        target: usize,
        acked: Rc<Cell<usize>>,
    ) {
        let my_offset = server.borrow().config.master_config.master_repl_offset;

        let mut receivers: Vec<watch::Receiver<usize>> = server
            .borrow()
            .config
            .master_config
            .replica_offset
            .iter()
            .cloned()
            .collect();

        let mut futs: FuturesUnordered<_> = receivers
            .iter_mut()
            .map(|rx| rx.wait_for(|offset| *offset >= my_offset))
            .collect();

        while let Some(Ok(_)) = futs.next().await {
            acked.set(acked.get() + 1);
            if acked.get() >= target {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
}
