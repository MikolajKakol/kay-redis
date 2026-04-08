mod blpop;
mod echo;
mod get;
mod llen;
mod lpop;
mod lpush;
mod lrange;
mod ping;
mod rpush;
mod set;

pub use blpop::BLPop;
pub use echo::Echo;
pub use get::Get;
pub use llen::LLen;
pub use lpop::LPop;
pub use lpush::LPush;
pub use lrange::LRange;
pub use ping::Ping;
pub use rpush::RPush;
pub use set::Set;

use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;

use crate::response::RedisResponse;
use crate::server::ServerState;

pub enum RedisCommand {
    Command(Ping),
    Ping(Ping),
    Echo(Echo),
    Set(Set),
    Get(Get),
    RPush(RPush),
    LPush(LPush),
    LRange(LRange),
    LLen(LLen),
    LPop(LPop),
    BLPop(BLPop),
}

impl RedisCommand {
    pub fn parse(text: &str) -> Result<Self> {
        let args = parse_resp_args(text);
        if args.is_empty() {
            bail!("Empty command");
        }
        match args[0].to_uppercase().as_str() {
            "COMMAND" => Ok(RedisCommand::Command(Ping::parse(&args)?)),
            "PING" => Ok(RedisCommand::Ping(Ping::parse(&args)?)),
            "ECHO" => Ok(RedisCommand::Echo(Echo::parse(&args)?)),
            "SET" => Ok(RedisCommand::Set(Set::parse(&args)?)),
            "GET" => Ok(RedisCommand::Get(Get::parse(&args)?)),
            "RPUSH" => Ok(RedisCommand::RPush(RPush::parse(&args)?)),
            "LPUSH" => Ok(RedisCommand::LPush(LPush::parse(&args)?)),
            "LRANGE" => Ok(RedisCommand::LRange(LRange::parse(&args)?)),
            "LLEN" => Ok(RedisCommand::LLen(LLen::parse(&args)?)),
            "LPOP" => Ok(RedisCommand::LPop(LPop::parse(&args)?)),
            "BLPOP" => Ok(RedisCommand::BLPop(BLPop::parse(&args)?)),
            cmd => bail!("Unknown command: {cmd}"),
        }
    }

    pub async fn execute(&self, server: &Rc<RefCell<ServerState>>) -> Result<RedisResponse> {
        match self {
            RedisCommand::Command(cmd) => Ok(cmd.execute()),
            RedisCommand::Ping(cmd) => Ok(cmd.execute()),
            RedisCommand::Echo(cmd) => Ok(cmd.execute()),
            RedisCommand::BLPop(cmd) => cmd.execute(server).await,
            RedisCommand::Get(cmd) => {
                let state = server.borrow();
                Ok(cmd.execute(&*state))
            }
            RedisCommand::LRange(cmd) => {
                let state = server.borrow();
                Ok(cmd.execute(&*state))
            }
            RedisCommand::LLen(cmd) => {
                let state = server.borrow();
                Ok(cmd.execute(&*state))
            }
            RedisCommand::Set(cmd) => {
                let mut state = server.borrow_mut();
                Ok(cmd.execute(&mut *state))
            }
            RedisCommand::RPush(cmd) => {
                let mut state = server.borrow_mut();
                Ok(cmd.execute(&mut *state))
            }
            RedisCommand::LPush(cmd) => {
                let mut state = server.borrow_mut();
                Ok(cmd.execute(&mut *state))
            }
            RedisCommand::LPop(cmd) => {
                let mut state = server.borrow_mut();
                Ok(cmd.execute(&mut *state))
            }
        }
    }
}

fn parse_resp_args(text: &str) -> Vec<String> {
    text.lines()
        .filter(|line| !line.starts_with('*') && !line.starts_with('$') && !line.is_empty())
        .map(|s| s.trim_end_matches('\r').to_string())
        .collect()
}
