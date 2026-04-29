use anyhow::Result;
use tokio::io::AsyncBufRead;

use crate::message::redis_message::RedisMessage;

pub enum ReadResult {
    Message(RedisMessage),
    Closed,
}

impl ReadResult {
    pub async fn read<R: AsyncBufRead + Unpin + Send>(stream: &mut R) -> Result<ReadResult> {
        match RedisMessage::read_from(stream).await {
            Ok(msg) => Ok(ReadResult::Message(msg)),
            Err(e) => {
                if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
                    if matches!(
                        io_err.kind(),
                        std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                    ) {
                        return Ok(ReadResult::Closed);
                    }
                }
                Err(e)
            }
        }
    }

    pub fn or_panic(self) -> RedisMessage {
        match self {
            ReadResult::Message(msg) => msg,
            ReadResult::Closed => panic!("closed"),
        }
    }
}
