use anyhow::Result;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[derive(Debug, PartialEq)]
pub enum RedisMessage {
    Null,
    NullArray,
    String(String),
    Bulk(String),
    Integer(usize),
    Array(Vec<RedisMessage>),
    Error(String),
}

impl RedisMessage {
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            RedisMessage::Null => b"$-1\r\n".to_vec(),
            RedisMessage::NullArray => b"*-1\r\n".to_vec(),
            RedisMessage::String(s) => format!("+{}\r\n", s).into_bytes(),
            RedisMessage::Bulk(s) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
            RedisMessage::Integer(n) => format!(":{}\r\n", n).into_bytes(),
            RedisMessage::Array(items) => {
                let mut result = format!("*{}\r\n", items.len()).into_bytes();
                for item in items {
                    result.extend(item.to_bytes());
                }
                result
            }
            RedisMessage::Error(msg) => format!("-ERR {}\r\n", msg).into_bytes(),
        }
    }


    pub async fn write(self, stream: &mut TcpStream) -> Result<()> {
        stream.write_all(&self.to_bytes()).await?;
        Ok(())
    }
}

impl FromIterator<RedisMessage> for RedisMessage {
    fn from_iter<I: IntoIterator<Item = RedisMessage>>(iter: I) -> Self {
        RedisMessage::Array(iter.into_iter().collect())
    }
}

