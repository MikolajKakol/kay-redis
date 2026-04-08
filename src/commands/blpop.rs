use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;
use tokio::sync::Notify;

pub struct BLPop {
    pub key: String,
    pub timeout: f64,
}

impl BLPop {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("BLPOP requires key and timeout");
        }
        Ok(BLPop {
            key: args[1].clone(),
            timeout: args[2].parse()?,
        })
    }

    pub async fn execute(&self, server: &Rc<RefCell<ServerState>>) -> Result<RedisResponse> {
        let popped = {
            let mut state = server.borrow_mut();
            state
                .list_values
                .entry(self.key.clone())
                .or_default()
                .pop_front()
        };
        if let Some(value) = popped {
            return Ok(RedisResponse::Array(vec![self.key.clone(), value]));
        }

        let notify = {
            let state = server.borrow();
            if let Some(n) = state.waiters.get(&self.key) {
                n.clone()
            } else {
                drop(state);
                let n = Rc::new(Notify::default());
                server
                    .borrow_mut()
                    .waiters
                    .insert(self.key.clone(), n.clone());
                n
            }
        };

        notify.notified().await;

        let popped = {
            let mut state = server.borrow_mut();
            state
                .list_values
                .entry(self.key.clone())
                .or_default()
                .pop_front()
        };
        match popped {
            Some(value) => Ok(RedisResponse::Array(vec![self.key.clone(), value])),
            None => Ok(RedisResponse::Null),
        }
    }
}
