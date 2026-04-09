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
mod type_;
mod xadd;

use blpop::BLPop;
use echo::Echo;
use get::Get;
use llen::LLen;
use lpop::LPop;
use lpush::LPush;
use lrange::LRange;
use ping::Ping;
use rpush::RPush;
use set::Set;
use type_::Type;
use xadd::XAdd;

use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;

use crate::response::RedisResponse;
use crate::server::ServerState;

pub enum RedisCommand {
    Ping(Ping),
    Echo(Echo),
    Type(Type),
    Set(Set),
    Get(Get),
    RPush(RPush),
    LPush(LPush),
    LRange(LRange),
    LLen(LLen),
    LPop(LPop),
    BLPop(BLPop),
    XAdd(XAdd),
}

impl RedisCommand {
    pub fn parse(text: &str) -> Result<Self> {
        let args = parse_resp_args(text);
        if args.is_empty() {
            bail!("Empty command");
        }
        match args[0].to_uppercase().as_str() {
            "PING" => Ok(RedisCommand::Ping(Ping::parse(&args)?)),
            "ECHO" => Ok(RedisCommand::Echo(Echo::parse(&args)?)),
            "TYPE" => Ok(RedisCommand::Type(Type::parse(&args)?)),
            "SET" => Ok(RedisCommand::Set(Set::parse(&args)?)),
            "GET" => Ok(RedisCommand::Get(Get::parse(&args)?)),
            "RPUSH" => Ok(RedisCommand::RPush(RPush::parse(&args)?)),
            "LPUSH" => Ok(RedisCommand::LPush(LPush::parse(&args)?)),
            "LRANGE" => Ok(RedisCommand::LRange(LRange::parse(&args)?)),
            "LLEN" => Ok(RedisCommand::LLen(LLen::parse(&args)?)),
            "LPOP" => Ok(RedisCommand::LPop(LPop::parse(&args)?)),
            "BLPOP" => Ok(RedisCommand::BLPop(BLPop::parse(&args)?)),
            "XADD" => Ok(RedisCommand::XAdd(XAdd::parse(&args)?)),
            cmd => bail!("Unknown command: {cmd}"),
        }
    }

    pub async fn execute(&self, server: &Rc<RefCell<ServerState>>) -> Result<RedisResponse> {
        match self {
            RedisCommand::Ping(cmd) => Ok(cmd.execute()),
            RedisCommand::Echo(cmd) => Ok(cmd.execute()),
            RedisCommand::Type(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::Set(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::Get(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::LRange(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::LLen(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::RPush(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::LPush(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::LPop(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::BLPop(cmd) => cmd.execute(server).await,
            RedisCommand::XAdd(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
        }
    }
}

fn parse_resp_args(text: &str) -> Vec<String> {
    text.lines()
        .filter(|line| !line.starts_with('*') && !line.starts_with('$') && !line.is_empty())
        .map(|s| s.trim_end_matches('\r').to_string())
        .collect()
}
