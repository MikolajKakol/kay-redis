use crate::message::RedisMessage;
use crate::server::{Block, ListKey, ServerState};
use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Clone)]
pub struct BLPop {
    pub key: ListKey,
    pub block: Block,
}

impl BLPop {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            bail!("BLPOP requires key and timeout");
        }
        let timeout_secs: f64 = args[2].parse()?;
        let block = if timeout_secs > 0.0 {
            Block::Finite(Duration::from_millis((timeout_secs * 1000.0) as u64))
        } else {
            Block::Infinite
        };
        Ok(BLPop {
            key: ListKey(args[1].clone()),
            block,
        })
    }

    pub async fn execute(self, server: Rc<RefCell<ServerState>>) -> Result<RedisMessage> {
        loop {
            let popped = server
                .borrow_mut()
                .list_values
                .get_mut(&self.key)
                .and_then(|list| list.pop_front());

            if let Some(value) = popped {
                return Ok(RedisMessage::Array(vec![
                    RedisMessage::Bulk(self.key.to_string()),
                    RedisMessage::Bulk(value),
                ]));
            }

            let notify = {
                if let Some(n) = server.borrow().list_waiters.get(&self.key) {
                    n.clone()
                } else {
                    let n = Rc::new(Notify::default());
                    server
                        .borrow_mut()
                        .list_waiters
                        .insert(self.key.clone(), n.clone());
                    n
                }
            };

            if self.block.wait(notify.notified()).await.is_none() {
                return Ok(RedisMessage::NullArray);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::RedisMessage;
    use crate::server::{Block, ListKey, ServerState};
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
        let list = state
            .list_values
            .entry(ListKey(key.to_string()))
            .or_default();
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
        assert_eq!(cmd.key, ListKey("mykey".to_string()));
        assert!(matches!(cmd.block, Block::Infinite));
    }

    #[test]
    fn parse_with_nonzero_timeout() {
        let cmd = BLPop::parse(&args(&["BLPOP", "mykey", "5.5"])).unwrap();
        assert!(matches!(cmd.block, Block::Finite(d) if d == Duration::from_millis(5500)));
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
            key: ListKey("k".to_string()),
            block: Block::Infinite,
        };
        let result = cmd.execute(server.clone()).await.unwrap();
        assert_eq!(
            result,
            RedisMessage::Array(vec![
                RedisMessage::Bulk("k".to_string()),
                RedisMessage::Bulk("a".to_string()),
            ])
        );
        // "b" must still be in the list
        assert_eq!(
            server.borrow().list_values[&ListKey("k".to_string())].len(),
            1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_immediate_pop_does_not_register_waiter() {
        let server = server_with_list("k", &["a"]);
        let cmd = BLPop {
            key: ListKey("k".to_string()),
            block: Block::Infinite,
        };
        cmd.execute(server.clone()).await.unwrap();
        assert!(
            !server
                .borrow()
                .list_waiters
                .contains_key(&ListKey("k".to_string()))
        );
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
                        .entry(ListKey("k".to_string()))
                        .or_default()
                        .push_back("item".to_string());
                    if let Some(notify) = server_for_push
                        .borrow()
                        .list_waiters
                        .get(&ListKey("k".to_string()))
                    {
                        notify.notify_one();
                    }
                });

                let cmd = BLPop {
                    key: ListKey("k".to_string()),
                    block: Block::Infinite,
                };
                let result = cmd.execute(server.clone()).await.unwrap();
                assert_eq!(
                    result,
                    RedisMessage::Array(vec![
                        RedisMessage::Bulk("k".to_string()),
                        RedisMessage::Bulk("item".to_string()),
                    ])
                );
            })
            .await;
    }

    // --- execute: timeout=0 (infinite wait) ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_timeout_zero_waits_indefinitely_not_null_array() {
        // timeout=0 means "block forever" in Redis — it must never return NullArray.
        //
        // time::pause() freezes the Tokio clock. The spawned task then calls
        // time::advance(1ms) to deterministically fire any pending zero-duration
        // timer BEFORE pushing the item. This creates a clear split:
        //
        //   • With the else branch commented out → timeout(Duration::ZERO, …) is
        //     registered as a timer; advance(1ms) fires it → NullArray →
        //     assert_ne! FAILS  ✓
        //   • With the else branch active → notify.notified().await registers no
        //     timer; advance(1ms) has nothing to fire; spawned task continues,
        //     pushes item and notifies → Array → both asserts PASS ✓
        tokio::time::pause();
        let local = LocalSet::new();
        local
            .run_until(async {
                let server = empty_server();
                let server_for_push = Rc::clone(&server);

                spawn_local(async move {
                    tokio::task::yield_now().await; // let blpop register as waiter first
                    // Advance the frozen clock — fires any pending zero-duration timer
                    // but has no effect on a plain notify.notified() wait.
                    tokio::time::advance(Duration::from_millis(1)).await;
                    // Push and notify (reached only when the else branch is active,
                    // since the commented-out path already returned NullArray above).
                    server_for_push
                        .borrow_mut()
                        .list_values
                        .entry(ListKey("k".to_string()))
                        .or_default()
                        .push_back("item".to_string());
                    if let Some(notify) = server_for_push
                        .borrow()
                        .list_waiters
                        .get(&ListKey("k".to_string()))
                    {
                        notify.notify_one();
                    }
                });

                let cmd = BLPop {
                    key: ListKey("k".to_string()),
                    block: Block::Infinite,
                };
                let result = cmd.execute(server.clone()).await.unwrap();
                assert_ne!(
                    result,
                    RedisMessage::NullArray,
                    "timeout=0 must wait indefinitely, not expire and return NullArray"
                );
                assert_eq!(
                    result,
                    RedisMessage::Array(vec![
                        RedisMessage::Bulk("k".to_string()),
                        RedisMessage::Bulk("item".to_string()),
                    ])
                );
            })
            .await;
    }

    // --- execute: timeout path ---

    #[tokio::test(flavor = "current_thread")]
    async fn execute_returns_null_array_when_timeout_expires() {
        // Empty list, no one will push — timeout must fire and return NullArray
        let server = empty_server();
        let cmd = BLPop {
            key: ListKey("k".to_string()),
            block: Block::Finite(Duration::from_millis(50)),
        };
        let result = cmd.execute(server.clone()).await.unwrap();
        assert_eq!(result, RedisMessage::NullArray);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_pops_item_that_arrives_before_timeout_expires() {
        let local = LocalSet::new();
        local
            .run_until(async {
                let server = empty_server();
                let server_for_push = Rc::clone(&server);

                spawn_local(async move {
                    tokio::task::yield_now().await; // let blpop register as waiter first
                    server_for_push
                        .borrow_mut()
                        .list_values
                        .entry(ListKey("k".to_string()))
                        .or_default()
                        .push_back("item".to_string());
                    if let Some(notify) = server_for_push
                        .borrow()
                        .list_waiters
                        .get(&ListKey("k".to_string()))
                    {
                        notify.notify_one();
                    }
                });

                let cmd = BLPop {
                    key: ListKey("k".to_string()),
                    block: Block::Finite(Duration::from_secs(5)),
                };
                let result = cmd.execute(server.clone()).await.unwrap();
                assert_eq!(
                    result,
                    RedisMessage::Array(vec![
                        RedisMessage::Bulk("k".to_string()),
                        RedisMessage::Bulk("item".to_string()),
                    ])
                );
            })
            .await;
    }
}
