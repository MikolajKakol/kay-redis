use std::future::Future;
use std::time::Duration;
use tokio::time::timeout;

#[derive(Clone)]
pub enum Block {
    Finite(Duration),
    Infinite,
}

impl Block {
    pub async fn wait<F: Future>(&self, fut: F) -> Option<F::Output> {
        match self {
            Block::Finite(d) => timeout(*d, fut).await.ok(),
            Block::Infinite => Some(fut.await),
        }
    }
}
