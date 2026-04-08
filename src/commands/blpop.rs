use crate::response::RedisResponse;
use crate::server::ServerState;
use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;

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
            server
                .borrow_mut()
                .list_values
                .entry(self.key.clone())
                .or_default()
                .pop_front()
        };
        if let Some(value) = popped {
            return Ok(RedisResponse::Array(vec![self.key.clone(), value]));
        }

        let notify = {
            if let Some(n) = server.borrow().waiters.get(&self.key) {
                n.clone()
            } else {
                let n = Rc::new(Notify::default());
                server
                    .borrow_mut()
                    .waiters
                    .insert(self.key.clone(), n.clone());
                n
            }
        };

        if self.timeout > 0.0 {
            let duration = Duration::from_millis((self.timeout * 1000.0) as u64);
            if let Err(_) = timeout(duration, notify.notified()).await {
                return Ok(RedisResponse::NullArray);
            }
        } else {
            notify.notified().await;
        }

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::response::RedisResponse;
    use crate::server::ServerState;
    use tokio::task::{LocalSet, spawn_local};

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    fn empty_server() -> Rc<RefCell<ServerState>> {
        Rc::new(RefCell::new(ServerState::default()))
    }

    fn server_with_list(key: &str, items: &[&str]) -> Rc<RefCell<ServerState>> {
        let server = empty_server();
        let mut state = server.borrow_mut();
        let list = state.list_values.entry(key.to_string()).or_default();
        for item in items {
            list.push_back(item.to_string());
        }
        drop(state);
        server
    }

    // --- parse ---

    #[test]
    fn parse_valid() {
        let cmd = BLPop::parse(&args(&["BLPOP", "mykey", "0"])).unwrap();
        assert_eq!(cmd.key, "mykey");
        assert_eq!(cmd.timeout, 0.0);
    }

    #[test]
    fn parse_with_nonzero_timeout() {
        let cmd = BLPop::parse(&args(&["BLPOP", "mykey", "5.5"])).unwrap();
        assert_eq!(cmd.timeout, 5.5);
    }

    #[test]
    fn parse_missing_key_returns_error() {
        assert!(BLPop::parse(&args(&["BLPOP"])).is_err());
    }

    #[test]
    fn parse_missing_timeout_returns_error() {
        assert!(BLPop::parse(&args(&["BLPOP", "mykey"])).is_err());
    }

    #[test]
    fn parse_invalid_timeout_returns_error() {
        assert!(BLPop::parse(&args(&["BLPOP", "mykey", "abc"])).is_err());
    }

    // --- execute: immediate pop ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_pops_immediately_if_item_exists() {
        let server = server_with_list("k", &["a", "b"]);
        let cmd = BLPop {
            key: "k".to_string(),
            timeout: 0.0,
        };
        let result = cmd.execute(&server).await.unwrap();
        assert_eq!(
            result,
            RedisResponse::Array(vec!["k".to_string(), "a".to_string()])
        );
        // "b" must still be in the list
        assert_eq!(server.borrow().list_values["k"].len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_immediate_pop_does_not_register_waiter() {
        let server = server_with_list("k", &["a"]);
        let cmd = BLPop {
            key: "k".to_string(),
            timeout: 0.0,
        };
        cmd.execute(&server).await.unwrap();
        assert!(!server.borrow().waiters.contains_key("k"));
    }

    // --- execute: blocking path ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_waits_and_pops_after_notify() {
        let local = LocalSet::new();
        local
            .run_until(async {
                let server = empty_server();
                let server_for_push = Rc::clone(&server);

                // spawn_local queues this task but does not run it yet — blpop will
                // execute first and register itself as a waiter before this runs
                spawn_local(async move {
                    tokio::task::yield_now().await; // surrender once for safety
                    server_for_push
                        .borrow_mut()
                        .list_values
                        .entry("k".to_string())
                        .or_default()
                        .push_back("item".to_string());
                    if let Some(notify) = server_for_push.borrow().waiters.get("k") {
                        notify.notify_one();
                    }
                });

                let cmd = BLPop {
                    key: "k".to_string(),
                    timeout: 0.0,
                };
                let result = cmd.execute(&server).await.unwrap();
                assert_eq!(
                    result,
                    RedisResponse::Array(vec!["k".to_string(), "item".to_string()])
                );
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_returns_null_when_notified_with_empty_list() {
        let local = LocalSet::new();
        local
            .run_until(async {
                let server = empty_server();
                let server_for_notify = Rc::clone(&server);

                spawn_local(async move {
                    tokio::task::yield_now().await;
                    // notify without pushing anything — blpop should return Null
                    if let Some(notify) = server_for_notify.borrow().waiters.get("k") {
                        notify.notify_one();
                    }
                });

                let cmd = BLPop {
                    key: "k".to_string(),
                    timeout: 0.0,
                };
                let result = cmd.execute(&server).await.unwrap();
                assert_eq!(result, RedisResponse::Null);
            })
            .await;
    }
}
