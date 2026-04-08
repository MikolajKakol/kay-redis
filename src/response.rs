use anyhow::Result;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[derive(Debug, PartialEq)]
pub enum RedisResponse {
    Ok,
    Pong,
    Null,
    NullArray,
    Bulk(String),
    Integer(usize),
    Array(Vec<String>),
    Error(String),
}

impl RedisResponse {
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            RedisResponse::Ok => b"+OK\r\n".to_vec(),
            RedisResponse::Pong => b"+PONG\r\n".to_vec(),
            RedisResponse::Null => b"$-1\r\n".to_vec(),
            RedisResponse::NullArray => b"*-1\r\n".to_vec(),
            RedisResponse::Bulk(s) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
            RedisResponse::Integer(n) => format!(":{}\r\n", n).into_bytes(),
            RedisResponse::Array(items) => {
                let mut result = format!("*{}\r\n", items.len()).into_bytes();
                for item in items {
                    result.extend(format!("${}\r\n{}\r\n", item.len(), item).into_bytes());
                }
                result
            }
            RedisResponse::Error(msg) => format!("-ERR {}\r\n", msg).into_bytes(),
        }
    }
}

pub async fn write_response(stream: &mut TcpStream, response: RedisResponse) -> Result<()> {
    stream.write_all(&response.to_bytes()).await?;
    Ok(())
}
