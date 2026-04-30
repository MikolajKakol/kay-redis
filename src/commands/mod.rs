mod blpop;
mod discard;
mod echo;
mod exec;
mod get;
mod incr;
mod info;
mod llen;
mod lpop;
mod lpush;
mod lrange;
mod multi;
mod ping;
mod psync;
mod replconf;
mod rpush;
mod set;
mod type_;
mod wait;
mod xadd;
mod xrange;
mod xread;

use blpop::BLPop;
use discard::Discard;
use echo::Echo;
use exec::Exec;
use get::Get;
use incr::Incr;
use info::Info;
use llen::LLen;
use lpop::LPop;
use lpush::LPush;
use lrange::LRange;
use multi::Multi;
pub use ping::Ping;
pub use psync::PSync;
pub use replconf::ReplConf;
pub use rpush::RPush;
pub use set::Set;
pub use wait::Wait;

use type_::Type;
use xadd::XAdd;
use xrange::XRange;
use xread::XRead;

use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;

use crate::message::RedisMessage;
use crate::server::{ClientState, ServerState};

#[derive(Clone)]
pub enum RedisCommand {
    Ping(Ping),
    Echo(Echo),
    Info(Info),
    ReplConf(ReplConf),
    PSync(PSync),
    Type(Type),
    Multi(Multi),
    Exec(Exec),
    Discard(Discard),
    Set(Set),
    Get(Get),
    Incr(Incr),
    RPush(RPush),
    LPush(LPush),
    LRange(LRange),
    LLen(LLen),
    LPop(LPop),
    BLPop(BLPop),
    Wait(Wait),
    XAdd(XAdd),
    XRange(XRange),
    XRead(XRead),
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum CommandSource {
    Client,
    Master,
}

impl RedisCommand {
    fn is_transactional(&self) -> bool {
        matches!(
            self,
            RedisCommand::Multi(_) | RedisCommand::Exec(_) | RedisCommand::Discard(_)
        )
    }
    pub(crate) fn is_write_command(&self) -> bool {
        match self {
            RedisCommand::Set(_)
            | RedisCommand::Incr(_)
            | RedisCommand::RPush(_)
            | RedisCommand::LPush(_)
            | RedisCommand::LPop(_)
            | RedisCommand::BLPop(_)
            | RedisCommand::XAdd(_) => true,

            RedisCommand::Ping(_)
            | RedisCommand::Echo(_)
            | RedisCommand::Info(_)
            | RedisCommand::ReplConf(_)
            | RedisCommand::PSync(_)
            | RedisCommand::Type(_)
            | RedisCommand::Multi(_)
            | RedisCommand::Exec(_)
            | RedisCommand::Discard(_)
            | RedisCommand::Get(_)
            | RedisCommand::LRange(_)
            | RedisCommand::LLen(_)
            | RedisCommand::Wait(_)
            | RedisCommand::XRange(_)
            | RedisCommand::XRead(_) => false,
        }
    }

    pub fn parse(msg: RedisMessage) -> Result<Self> {
        let args: Vec<String> = msg.try_into().map_err(anyhow::Error::msg)?;
        if args.is_empty() {
            bail!("Empty command");
        }
        match args[0].to_uppercase().as_str() {
            "PING" => Ok(RedisCommand::Ping(Ping::parse(&args)?)),
            "ECHO" => Ok(RedisCommand::Echo(Echo::parse(&args)?)),
            "TYPE" => Ok(RedisCommand::Type(Type::parse(&args)?)),
            "INFO" => Ok(RedisCommand::Info(Info::parse(&args)?)),
            "REPLCONF" => Ok(RedisCommand::ReplConf(ReplConf::parse(&args)?)),
            "PSYNC" => Ok(RedisCommand::PSync(PSync::parse(&args)?)),
            "WAIT" => Ok(RedisCommand::Wait(Wait::parse(&args)?)),
            "MULTI" => Ok(RedisCommand::Multi(Multi::parse(&args)?)),
            "EXEC" => Ok(RedisCommand::Exec(Exec::parse(&args)?)),
            "DISCARD" => Ok(RedisCommand::Discard(Discard::parse(&args)?)),
            "SET" => Ok(RedisCommand::Set(Set::parse(&args)?)),
            "GET" => Ok(RedisCommand::Get(Get::parse(&args)?)),
            "RPUSH" => Ok(RedisCommand::RPush(RPush::parse(&args)?)),
            "LPUSH" => Ok(RedisCommand::LPush(LPush::parse(&args)?)),
            "LRANGE" => Ok(RedisCommand::LRange(LRange::parse(&args)?)),
            "LLEN" => Ok(RedisCommand::LLen(LLen::parse(&args)?)),
            "LPOP" => Ok(RedisCommand::LPop(LPop::parse(&args)?)),
            "BLPOP" => Ok(RedisCommand::BLPop(BLPop::parse(&args)?)),
            "XADD" => Ok(RedisCommand::XAdd(XAdd::parse(&args)?)),
            "XRANGE" => Ok(RedisCommand::XRange(XRange::parse(&args)?)),
            "XREAD" => Ok(RedisCommand::XRead(XRead::parse(&args)?)),
            "INCR" => Ok(RedisCommand::Incr(Incr::parse(&args)?)),
            cmd => bail!("Unknown command: {cmd}"),
        }
    }

    pub async fn execute(
        self,
        command_source: CommandSource,
        server: &Rc<RefCell<ServerState>>,
        client_state: &mut ClientState,
    ) -> Result<Vec<RedisMessage>> {
        if !self.is_transactional()
            && let Some(transaction) = &mut client_state.transaction
        {
            transaction.push(self);
            return Ok(vec![RedisMessage::String("QUEUED".to_string())]);
        }
        match self {
            RedisCommand::Ping(cmd) => Ok(vec![cmd.execute()]),
            RedisCommand::Echo(cmd) => Ok(vec![cmd.execute()]),
            RedisCommand::Type(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::Info(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::ReplConf(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::PSync(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::Wait(cmd) => Ok(vec![cmd.execute(server.clone()).await?]),
            RedisCommand::Multi(multi) => Ok(vec![multi.execute(client_state)]),
            RedisCommand::Exec(cmd) => Ok(vec![
                cmd.execute(command_source, server, client_state).await,
            ]),
            RedisCommand::Discard(cmd) => Ok(vec![cmd.execute(client_state)]),
            RedisCommand::Set(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::Incr(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::Get(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::LRange(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::LLen(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::RPush(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::LPush(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::LPop(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::BLPop(cmd) => Ok(vec![cmd.execute(server.clone()).await?]),
            RedisCommand::XAdd(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::XRange(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::XRead(cmd) => Ok(vec![cmd.execute(server).await?]),
        }
    }
}
