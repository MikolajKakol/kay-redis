use anyhow::Result;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

use crate::message::redis_message::RedisMessage;

pub enum ReadResult {
    Message(RedisMessage, String),
    Closed,
}

impl ReadResult {
    pub async fn read(stream: &mut TcpStream) -> Result<ReadResult> {
        let mut buf = vec![0u8; 4096];
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(ReadResult::Closed);
        }
        let (msg, left) = RedisMessage::parse(&buf[..n])?;
        let owned = String::from_utf8_lossy(&buf[left..n]).into_owned();
        println!("left :{owned}");
        Ok(ReadResult::Message(msg, owned))
    }
    
    pub fn or_panic(self) -> RedisMessage {
        match self {
            ReadResult::Message(msg, _) => msg,
            ReadResult::Closed => panic!("closed"),
        }
    }
}


