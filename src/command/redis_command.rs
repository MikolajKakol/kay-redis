use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;

use crate::command::source::CommandSource;
use crate::commands::blpop::BLPop;
use crate::commands::config::Config;
use crate::commands::discard::Discard;
use crate::commands::echo::Echo;
use crate::commands::exec::Exec;
use crate::commands::get::Get;
use crate::commands::incr::Incr;
use crate::commands::info::Info;
use crate::commands::llen::LLen;
use crate::commands::lpop::LPop;
use crate::commands::lpush::LPush;
use crate::commands::lrange::LRange;
use crate::commands::multi::Multi;
use crate::commands::ping::Ping;
use crate::commands::psync::PSync;
use crate::commands::replconf::ReplConf;
use crate::commands::keys::Keys;
use crate::commands::rpush::RPush;
use crate::commands::set::Set;
use crate::commands::subscribe::Subscribe;
use crate::commands::type_::Type;
use crate::commands::wait::Wait;
use crate::commands::xadd::XAdd;
use crate::commands::xrange::XRange;
use crate::commands::xread::XRead;
use crate::message::RedisMessage;
use crate::server::{ClientState, ServerState};

#[derive(Clone)]
pub enum RedisCommand {
    Ping(Ping),
    Echo(Echo),
    Config(Config),
    Info(Info),
    ReplConf(ReplConf),
    PSync(PSync),
    Type(Type),
    Multi(Multi),
    Exec(Exec),
    Discard(Discard),
    Set(Set),
    Get(Get),
    Keys(Keys),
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
    Subscribe(Subscribe),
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
            | RedisCommand::Config(_)
            | RedisCommand::Info(_)
            | RedisCommand::ReplConf(_)
            | RedisCommand::PSync(_)
            | RedisCommand::Type(_)
            | RedisCommand::Multi(_)
            | RedisCommand::Exec(_)
            | RedisCommand::Discard(_)
            | RedisCommand::Get(_)
            | RedisCommand::Keys(_)
            | RedisCommand::LRange(_)
            | RedisCommand::LLen(_)
            | RedisCommand::Wait(_)
            | RedisCommand::XRange(_)
            | RedisCommand::XRead(_)
            | RedisCommand::Subscribe(_) => false,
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
            "CONFIG" => Ok(RedisCommand::Config(Config::parse(&args)?)),
            "INFO" => Ok(RedisCommand::Info(Info::parse(&args)?)),
            "REPLCONF" => Ok(RedisCommand::ReplConf(ReplConf::parse(&args)?)),
            "PSYNC" => Ok(RedisCommand::PSync(PSync::parse(&args)?)),
            "WAIT" => Ok(RedisCommand::Wait(Wait::parse(&args)?)),
            "MULTI" => Ok(RedisCommand::Multi(Multi::parse(&args)?)),
            "EXEC" => Ok(RedisCommand::Exec(Exec::parse(&args)?)),
            "DISCARD" => Ok(RedisCommand::Discard(Discard::parse(&args)?)),
            "SET" => Ok(RedisCommand::Set(Set::parse(&args)?)),
            "INCR" => Ok(RedisCommand::Incr(Incr::parse(&args)?)),
            "GET" => Ok(RedisCommand::Get(Get::parse(&args)?)),
            "KEYS" => Ok(RedisCommand::Keys(Keys::parse(&args)?)),            
            "RPUSH" => Ok(RedisCommand::RPush(RPush::parse(&args)?)),
            "LPUSH" => Ok(RedisCommand::LPush(LPush::parse(&args)?)),
            "LRANGE" => Ok(RedisCommand::LRange(LRange::parse(&args)?)),
            "LLEN" => Ok(RedisCommand::LLen(LLen::parse(&args)?)),
            "LPOP" => Ok(RedisCommand::LPop(LPop::parse(&args)?)),
            "BLPOP" => Ok(RedisCommand::BLPop(BLPop::parse(&args)?)),
            "XADD" => Ok(RedisCommand::XAdd(XAdd::parse(&args)?)),
            "XRANGE" => Ok(RedisCommand::XRange(XRange::parse(&args)?)),
            "XREAD" => Ok(RedisCommand::XRead(XRead::parse(&args)?)),
            "SUBSCRIBE" => Ok(RedisCommand::Subscribe(Subscribe::parse(&args)?)),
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
            RedisCommand::Config(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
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
            RedisCommand::Keys(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::LRange(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::LLen(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::RPush(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::LPush(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::LPop(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::BLPop(cmd) => Ok(vec![cmd.execute(server.clone()).await?]),
            RedisCommand::XAdd(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut())]),
            RedisCommand::XRange(cmd) => Ok(vec![cmd.execute(&*server.borrow())]),
            RedisCommand::XRead(cmd) => Ok(vec![cmd.execute(server).await?]),
            RedisCommand::Subscribe(cmd) => Ok(vec![cmd.execute(&mut *server.borrow_mut()).await]),
        }
    }
}
