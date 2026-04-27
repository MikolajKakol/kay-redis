use anyhow::{Result, bail};
use tokio::net::TcpStream;
use tokio::io::AsyncWriteExt;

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

fn read_line(bytes: &[u8]) -> Result<(&str, usize)> {
    let pos = bytes
        .windows(2)
        .position(|w| w == b"\r\n")
        .ok_or_else(|| anyhow::anyhow!("missing CRLF"))?;
    Ok((std::str::from_utf8(&bytes[..pos])?, pos + 2))
}
impl RedisMessage {

    pub(crate) fn parse(bytes: &[u8]) -> Result<(RedisMessage, usize)> {
        if bytes.is_empty() {
            bail!("empty input");
        }
        let first = bytes[0];
        let rest = &bytes[1..];
        match first {
            b'+' => {
                let (line, consumed) = read_line(rest)?;
                Ok((RedisMessage::String(line.to_string()), 1 + consumed))
            }
            b'-' => {
                let (line, consumed) = read_line(rest)?;
                let msg = line.strip_prefix("ERR ").unwrap_or(line);
                Ok((RedisMessage::Error(msg.to_string()), 1 + consumed))
            }
            b':' => {
                let (line, consumed) = read_line(rest)?;
                let n: i64 = line.parse()?;
                if n < 0 {
                    bail!("negative integer not supported: {n}");
                }
                Ok((RedisMessage::Integer(n as usize), 1 + consumed))
            }
            b'$' => {
                let (line, header_consumed) = read_line(rest)?;
                let len: i64 = line.parse()?;
                if len == -1 {
                    return Ok((RedisMessage::Null, 1 + header_consumed));
                }
                if len < 0 {
                    bail!("invalid bulk length: {len}");
                }
                let len = len as usize;
                let data_start = 1 + header_consumed;
                let data_end = data_start + len;
                if bytes.len() < data_end + 2 {
                    bail!("truncated bulk string");
                }
                let s = std::str::from_utf8(&bytes[data_start..data_end])?;
                Ok((RedisMessage::Bulk(s.to_string()), data_end + 2))
            }
            b'*' => {
                let (line, header_consumed) = read_line(rest)?;
                let count: i64 = line.parse()?;
                if count == -1 {
                    return Ok((RedisMessage::NullArray, 1 + header_consumed));
                }
                if count < 0 {
                    bail!("invalid array length: {count}");
                }
                let count = count as usize;
                let mut items = Vec::with_capacity(count);
                let mut offset = 1 + header_consumed;
                for _ in 0..count {
                    let (msg, consumed) = RedisMessage::parse(&bytes[offset..])?;
                    items.push(msg);
                    offset += consumed;
                }
                Ok((RedisMessage::Array(items), offset))
            }
            b => bail!("unknown RESP type byte: {b:#x}"),
        }
    }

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
                    other => Err(format!("expected bulk string in command array, got {:?}", other)),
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

impl FromIterator<RedisMessage> for RedisMessage {
    fn from_iter<I: IntoIterator<Item = RedisMessage>>(iter: I) -> Self {
        RedisMessage::Array(iter.into_iter().collect())
    }
}



#[cfg(test)]
mod tests {
    use super::RedisMessage;

    fn parse(input: &[u8]) -> (RedisMessage, usize) {
        RedisMessage::parse(input).expect("parse failed")
    }

    #[test]
    fn simple_string() {
        let (msg, n) = parse(b"+OK\r\n");
        assert_eq!(msg, RedisMessage::String("OK".into()));
        assert_eq!(n, 5);
    }

    #[test]
    fn error_strips_err_prefix() {
        let (msg, _) = parse(b"-ERR bad\r\n");
        assert_eq!(msg, RedisMessage::Error("bad".into()));
    }

    #[test]
    fn error_without_err_prefix() {
        let (msg, _) = parse(b"-WRONGTYPE oops\r\n");
        assert_eq!(msg, RedisMessage::Error("WRONGTYPE oops".into()));
    }

    #[test]
    fn integer() {
        let (msg, _) = parse(b":42\r\n");
        assert_eq!(msg, RedisMessage::Integer(42));
    }

    #[test]
    fn bulk_string() {
        let (msg, n) = parse(b"$6\r\nfoobar\r\n");
        assert_eq!(msg, RedisMessage::Bulk("foobar".into()));
        assert_eq!(n, 12);
    }

    #[test]
    fn null_bulk() {
        let (msg, n) = parse(b"$-1\r\n");
        assert_eq!(msg, RedisMessage::Null);
        assert_eq!(n, 5);
    }

    #[test]
    fn null_array() {
        let (msg, n) = parse(b"*-1\r\n");
        assert_eq!(msg, RedisMessage::NullArray);
        assert_eq!(n, 5);
    }

    #[test]
    fn array_of_bulk_strings() {
        let (msg, _) = parse(b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
        assert_eq!(
            msg,
            RedisMessage::Array(vec![
                RedisMessage::Bulk("foo".into()),
                RedisMessage::Bulk("bar".into()),
            ])
        );
    }

    #[test]
    fn truncated_input_errors() {
        assert!(RedisMessage::parse(b"$6\r\nfoo").is_err());
    }

    #[test]
    fn empty_input_errors() {
        assert!(RedisMessage::parse(b"").is_err());
    }

    #[test]
    fn bytes_consumed_allows_pipelining() {
        let input = b"+OK\r\n+PONG\r\n";
        let (_, n) = parse(input);
        let (msg2, _) = parse(&input[n..]);
        assert_eq!(msg2, RedisMessage::String("PONG".into()));
    }
}
