use anyhow::{Result, bail};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, PartialEq, Clone)]
pub enum RedisMessage {
    Null,
    NullArray,
    String(String),
    Bulk(String),
    Integer(usize),
    Array(Vec<RedisMessage>),
    Error(String),
    RawBulk(Vec<u8>),
}

impl RedisMessage {
    pub fn read_from<R: AsyncBufRead + Unpin>(
        stream: &mut R,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RedisMessage>> + '_>> {
        Box::pin(async move {
            let mut type_buf = [0u8; 1];
            stream.read_exact(&mut type_buf).await?;
            match type_buf[0] {
                b'+' => Ok(RedisMessage::String(read_crlf_line(stream).await?)),
                b'-' => {
                    let line = read_crlf_line(stream).await?;
                    let msg = line.strip_prefix("ERR ").unwrap_or(&line).to_string();
                    Ok(RedisMessage::Error(msg))
                }
                b':' => {
                    let line = read_crlf_line(stream).await?;
                    let n: i64 = line.parse()?;
                    anyhow::ensure!(n >= 0, "negative integer not supported: {n}");
                    Ok(RedisMessage::Integer(n as usize))
                }
                b'$' => {
                    let line = read_crlf_line(stream).await?;
                    let len: i64 = line.parse()?;
                    if len == -1 {
                        return Ok(RedisMessage::Null);
                    }
                    anyhow::ensure!(len >= 0, "invalid bulk length: {len}");
                    let len = len as usize;
                    let mut data = vec![0u8; len];
                    stream.read_exact(&mut data).await?;
                    let mut crlf = [0u8; 2];
                    stream.read_exact(&mut crlf).await?;
                    Ok(RedisMessage::Bulk(String::from_utf8(data)?))
                }
                b'*' => {
                    let line = read_crlf_line(stream).await?;
                    let count: i64 = line.parse()?;
                    if count == -1 {
                        return Ok(RedisMessage::NullArray);
                    }
                    anyhow::ensure!(count >= 0, "invalid array length: {count}");
                    let mut items = Vec::with_capacity(count as usize);
                    for _ in 0..count {
                        items.push(RedisMessage::read_from(stream).await?);
                    }
                    Ok(RedisMessage::Array(items))
                }
                b => bail!("unknown RESP type byte: {b:#x}"),
            }
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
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
            RedisMessage::RawBulk(data) => {
                let mut buf = format!("${}\r\n", data.len()).into_bytes();
                buf.extend_from_slice(data);
                buf
            }
        }
    }

    pub async fn write(self, stream: &mut TcpStream) -> Result<()> {
        stream.write_all(&self.to_bytes()).await?;
        Ok(())
    }
}

impl TryFrom<RedisMessage> for Vec<String> {
    type Error = String;

    fn try_from(msg: RedisMessage) -> Result<Self, Self::Error> {
        match msg {
            RedisMessage::Array(items) => items
                .into_iter()
                .map(|item| match item {
                    RedisMessage::Bulk(s) | RedisMessage::String(s) => Ok(s),
                    other => Err(format!(
                        "expected bulk string in command array, got {:?}",
                        other
                    )),
                })
                .collect::<Result<Vec<String>, String>>(),

            other => Err(format!("expected array command, got {:?}", other)),
        }
    }
}

impl TryFrom<RedisMessage> for String {
    type Error = String;

    fn try_from(msg: RedisMessage) -> Result<Self, Self::Error> {
        match msg {
            RedisMessage::Bulk(str) => Ok(str),
            RedisMessage::String(str) => Ok(str),
            other => Err(format!("expected array command, got {:?}", other)),
        }
    }
}

impl std::fmt::Display for RedisMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RedisMessage::Null => write!(f, "(nil)"),
            RedisMessage::NullArray => write!(f, "(nil)"),
            RedisMessage::String(s) => write!(f, "{s}"),
            RedisMessage::Bulk(s) => write!(f, "{s}"),
            RedisMessage::Integer(n) => write!(f, "(integer) {n}"),
            RedisMessage::Error(msg) => write!(f, "(error) {msg}"),
            RedisMessage::Array(items) => {
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        writeln!(f)?;
                    }
                    write!(f, "{}) {item}", i + 1)?;
                }
                Ok(())
            }
            RedisMessage::RawBulk(data) => write!(f, "(binary {} bytes)", data.len()),
        }
    }
}

async fn read_crlf_line<R: AsyncBufRead + Unpin>(stream: &mut R) -> Result<String> {
    let mut buf = Vec::new();
    stream.read_until(b'\n', &mut buf).await?;
    if buf.ends_with(b"\r\n") {
        buf.truncate(buf.len() - 2);
    } else if buf.ends_with(b"\n") {
        buf.truncate(buf.len() - 1);
    }
    Ok(String::from_utf8(buf)?)
}

impl FromIterator<RedisMessage> for RedisMessage {
    fn from_iter<I: IntoIterator<Item = RedisMessage>>(iter: I) -> Self {
        RedisMessage::Array(iter.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::RedisMessage;

    async fn parse(input: &mut &[u8]) -> RedisMessage {
        RedisMessage::read_from(input).await.expect("parse failed")
    }

    #[tokio::test]
    async fn simple_string() {
        let msg = parse(&mut (b"+OK\r\n" as &[u8])).await;
        assert_eq!(msg, RedisMessage::String("OK".into()));
    }

    #[tokio::test]
    async fn error_strips_err_prefix() {
        let msg = parse(&mut (b"-ERR bad\r\n" as &[u8])).await;
        assert_eq!(msg, RedisMessage::Error("bad".into()));
    }

    #[tokio::test]
    async fn error_without_err_prefix() {
        let msg = parse(&mut (b"-WRONGTYPE oops\r\n" as &[u8])).await;
        assert_eq!(msg, RedisMessage::Error("WRONGTYPE oops".into()));
    }

    #[tokio::test]
    async fn integer() {
        let msg = parse(&mut (b":42\r\n" as &[u8])).await;
        assert_eq!(msg, RedisMessage::Integer(42));
    }

    #[tokio::test]
    async fn bulk_string() {
        let msg = parse(&mut (b"$6\r\nfoobar\r\n" as &[u8])).await;
        assert_eq!(msg, RedisMessage::Bulk("foobar".into()));
    }

    #[tokio::test]
    async fn null_bulk() {
        let msg = parse(&mut (b"$-1\r\n" as &[u8])).await;
        assert_eq!(msg, RedisMessage::Null);
    }

    #[tokio::test]
    async fn null_array() {
        let msg = parse(&mut (b"*-1\r\n" as &[u8])).await;
        assert_eq!(msg, RedisMessage::NullArray);
    }

    #[tokio::test]
    async fn array_of_bulk_strings() {
        let msg = parse(&mut (b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n" as &[u8])).await;
        assert_eq!(
            msg,
            RedisMessage::Array(vec![
                RedisMessage::Bulk("foo".into()),
                RedisMessage::Bulk("bar".into()),
            ])
        );
    }

    #[tokio::test]
    async fn truncated_input_errors() {
        assert!(RedisMessage::read_from(&mut (b"$6\r\nfoo" as &[u8])).await.is_err());
    }

    #[tokio::test]
    async fn empty_input_errors() {
        assert!(RedisMessage::read_from(&mut (b"" as &[u8])).await.is_err());
    }

    #[tokio::test]
    async fn bytes_consumed_allows_pipelining() {
        let mut input: &[u8] = b"+OK\r\n+PONG\r\n";
        let _ = RedisMessage::read_from(&mut input).await.unwrap();
        let msg2 = RedisMessage::read_from(&mut input).await.unwrap();
        assert_eq!(msg2, RedisMessage::String("PONG".into()));
    }
}
