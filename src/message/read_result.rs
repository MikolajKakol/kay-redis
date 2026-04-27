use anyhow::Result;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

use crate::message::redis_message::RedisMessage;

pub enum ReadResult {
    Message(RedisMessage),
    Closed,
}

impl ReadResult {
    pub async fn read(stream: &mut TcpStream) -> Result<ReadResult> {
        let mut buf = vec![0u8; 4096];
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(ReadResult::Closed);
        }
        let (msg, _) = RedisMessage::parse(&buf[..n])?;
        Ok(ReadResult::Message(msg))
    }
    
    pub fn or_panic(self) -> RedisMessage {
        match self {
            ReadResult::Message(msg) => msg,
            ReadResult::Closed => panic!("closed"),
        }
    }
}


