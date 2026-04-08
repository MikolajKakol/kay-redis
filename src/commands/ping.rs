use crate::response::RedisResponse;
use anyhow::Result;

pub struct Ping;

impl Ping {
    pub fn parse(_args: &[String]) -> Result<Self> {
        Ok(Ping)
    }
    pub fn execute(&self) -> RedisResponse {
        RedisResponse::String("PONG".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::Ping;
    use crate::response::RedisResponse;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parse_always_succeeds() {
        assert!(Ping::parse(&args(&[])).is_ok());
    }

    #[test]
    fn parse_ignores_extra_args() {
        assert!(Ping::parse(&args(&["PING", "extra"])).is_ok());
    }

    #[test]
    fn execute_returns_pong() {
        let ping = Ping::parse(&args(&[])).unwrap();
        assert_eq!(ping.execute(), RedisResponse::String("PONG".to_string()));
    }
}
