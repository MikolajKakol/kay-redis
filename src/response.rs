use anyhow::Result;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[derive(Debug, PartialEq)]
pub enum RedisResponse {
    Null,
    NullArray,
    String(String),
    Bulk(String),
    Integer(usize),
    Array(Vec<RedisResponse>),
    Error(String),
}

impl RedisResponse {
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            RedisResponse::Null => b"$-1\r\n".to_vec(),
            RedisResponse::NullArray => b"*-1\r\n".to_vec(),
            RedisResponse::String(s) => format!("+{}\r\n", s).into_bytes(),
            RedisResponse::Bulk(s) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
            RedisResponse::Integer(n) => format!(":{}\r\n", n).into_bytes(),
            RedisResponse::Array(items) => {
                let mut result = format!("*{}\r\n", items.len()).into_bytes();
                for item in items {
                    result.extend(item.to_bytes());
                }
                result
            }
            RedisResponse::Error(msg) => format!("-ERR {}\r\n", msg).into_bytes(),
        }
    }


    pub async fn write(self, stream: &mut TcpStream) -> Result<()> {
        stream.write_all(&self.to_bytes()).await?;
        Ok(())
    }
}

impl FromIterator<RedisResponse> for RedisResponse {
    fn from_iter<I: IntoIterator<Item = RedisResponse>>(iter: I) -> Self {
        RedisResponse::Array(iter.into_iter().collect())
    }
}

