use crate::message::RedisMessage;
use anyhow::{Result, bail};

#[derive(Clone)]
pub struct Echo {
    pub message: String,
}

impl Echo {
    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 2 {
            bail!("ECHO requires a message");
        }
        Ok(Echo {
            message: args[1].clone(),
        })
    }
    pub fn execute(&self) -> RedisMessage {
        RedisMessage::Bulk(self.message.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parse_valid() {
        let echo = Echo::parse(&args(&["ECHO", "hello"])).unwrap();
        assert_eq!(echo.message, "hello");
    }

    #[test]
    fn parse_multi_word_message() {
        let echo = Echo::parse(&args(&["ECHO", "hello world"])).unwrap();
        assert_eq!(echo.message, "hello world");
    }

    #[test]
    fn parse_missing_message_returns_error() {
        let result = Echo::parse(&args(&["ECHO"]));
        assert!(result.is_err());
    }

    #[test]
    fn parse_empty_args_returns_error() {
        let result = Echo::parse(&args(&[]));
        assert!(result.is_err());
    }

    #[test]
    fn execute_returns_bulk_with_message() {
        let echo = Echo {
            message: "hello".to_string(),
        };
        assert_eq!(echo.execute(), RedisMessage::Bulk("hello".to_string()));
    }

    #[test]
    fn execute_preserves_empty_string() {
        let echo = Echo {
            message: String::new(),
        };
        assert_eq!(echo.execute(), RedisMessage::Bulk(String::new()));
    }
}
