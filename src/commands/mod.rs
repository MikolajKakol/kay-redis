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
mod rpush;
mod set;
mod type_;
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
use ping::Ping;
use rpush::RPush;
use set::Set;
use type_::Type;
use xadd::XAdd;
use xrange::XRange;
use xread::XRead;

use anyhow::{Result, bail};
use std::cell::RefCell;
use std::rc::Rc;

use crate::response::RedisResponse;
use crate::server::{ClientState, ServerState};

pub enum RedisCommand {
    Ping(Ping),
    Echo(Echo),
    Info(Info),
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
    XAdd(XAdd),
    XRange(XRange),
    XRead(XRead),
}

impl RedisCommand {
    fn is_transactional(&self) -> bool {
        matches!(self, RedisCommand::Multi(_) | RedisCommand::Exec(_) | RedisCommand::Discard(_))
    }

    // fn is_read_only(&self) -> bool {
    //     match self {
    //         RedisCommand::Ping(_)
    //         | RedisCommand::Echo(_)
    //         | RedisCommand::Type(_)
    //         | RedisCommand::Get(_)
    //         | RedisCommand::LLen(_)
    //         | RedisCommand::XRange(_)
    //         | RedisCommand::XRead(_)
    //         | RedisCommand::LRange(_) => true,
    //         RedisCommand::Multi(_)
    //         | RedisCommand::Exec(_)
    //         | RedisCommand::Set(_)
    //         | RedisCommand::Incr(_)
    //         | RedisCommand::RPush(_)
    //         | RedisCommand::LPush(_)
    //         | RedisCommand::LPop(_)
    //         | RedisCommand::BLPop(_)
    //         | RedisCommand::XAdd(_) => false,
    //     }
    // }

    pub fn parse(text: &str) -> Result<Self> {
        let args = parse_resp_args(text);
        if args.is_empty() {
            bail!("Empty command");
        }
        match args[0].to_uppercase().as_str() {
            "PING" => Ok(RedisCommand::Ping(Ping::parse(&args)?)),
            "ECHO" => Ok(RedisCommand::Echo(Echo::parse(&args)?)),
            "TYPE" => Ok(RedisCommand::Type(Type::parse(&args)?)),
            "INFO" => Ok(RedisCommand::Info(Info::parse(&args)?)),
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
        server: &Rc<RefCell<ServerState>>,
        client_state: &mut ClientState,
    ) -> Result<RedisResponse> {
        if !self.is_transactional()
            && let Some(transaction) = &mut client_state.transaction
        {
            transaction.push(self);
            return Ok(RedisResponse::String("QUEUED".to_string()));
        }
        match self {
            RedisCommand::Ping(cmd) => Ok(cmd.execute()),
            RedisCommand::Echo(cmd) => Ok(cmd.execute()),
            RedisCommand::Type(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::Info(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::Multi(multi) => Ok(multi.execute(client_state)),
            RedisCommand::Exec(cmd) => Ok(cmd.execute(server, client_state).await),
            RedisCommand::Discard(cmd) => Ok(cmd.execute(client_state)),
            RedisCommand::Set(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::Incr(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::Get(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::LRange(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::LLen(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::RPush(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::LPush(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::LPop(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::BLPop(cmd) => cmd.execute(server).await,
            RedisCommand::XAdd(cmd) => Ok(cmd.execute(&mut *server.borrow_mut())),
            RedisCommand::XRange(cmd) => Ok(cmd.execute(&*server.borrow())),
            RedisCommand::XRead(cmd) => cmd.execute(server).await,
        }
    }
}

fn is_resp_metadata(line: &str) -> bool {
    let mut chars = line.chars();
    matches!(chars.next(), Some('*') | Some('$'))
        && chars.next().map_or(false, |c| c.is_ascii_digit())
}

fn parse_resp_args(text: &str) -> Vec<String> {
    text.lines()
        .filter(|line| !line.is_empty() && !is_resp_metadata(line))
        .map(|s| s.trim_end_matches('\r').to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::parse_resp_args;

    #[test]
    fn empty_input_returns_empty_vec() {
        assert_eq!(parse_resp_args(""), Vec::<String>::new());
    }

    #[test]
    fn only_metadata_lines_returns_empty_vec() {
        // All lines are RESP array-count (*) or bulk-string-length ($) lines
        let input = "*1\r\n$4\r\n";
        assert_eq!(parse_resp_args(input), Vec::<String>::new());
    }

    #[test]
    fn parses_ping_command() {
        let input = "*1\r\n$4\r\nPING\r\n";
        assert_eq!(parse_resp_args(input), vec!["PING"]);
    }

    #[test]
    fn parses_set_command_with_multiple_args() {
        let input = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
        assert_eq!(parse_resp_args(input), vec!["SET", "key", "value"]);
    }

    #[test]
    fn strips_trailing_carriage_return_from_each_arg() {
        // Lines ending with \r\n: the \r must be removed from each extracted arg
        let input = "ECHO\r\nhello\r\n";
        assert_eq!(parse_resp_args(input), vec!["ECHO", "hello"]);
    }

    #[test]
    fn handles_lf_only_line_endings() {
        let input = "*2\n$4\nECHO\n$5\nhello\n";
        assert_eq!(parse_resp_args(input), vec!["ECHO", "hello"]);
    }

    #[test]
    fn filters_standalone_empty_lines() {
        let input = "\nPING\n\n";
        assert_eq!(parse_resp_args(input), vec!["PING"]);
    }

    #[test]
    fn filters_resp_array_count_lines() {
        // *N lines (N is a digit) are RESP metadata and must be dropped
        let input = "*3\nSET\nfoo\nbar\n";
        assert_eq!(parse_resp_args(input), vec!["SET", "foo", "bar"]);
    }

    #[test]
    fn filters_resp_bulk_string_length_lines() {
        // $N lines (N is a digit) are RESP metadata and must be dropped
        let input = "$3\nSET\n$3\nfoo\n$3\nbar\n";
        assert_eq!(parse_resp_args(input), vec!["SET", "foo", "bar"]);
    }

    #[test]
    fn bare_asterisk_arg_is_preserved() {
        // XADD uses a bare `*` to request an auto-generated entry ID; it must NOT be filtered
        let input =
            "*5\r\n$4\r\nXADD\r\n$10\r\nstream_key\r\n$1\r\n*\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        assert_eq!(
            parse_resp_args(input),
            vec!["XADD", "stream_key", "*", "foo", "bar"]
        );
    }

    #[test]
    fn preserves_values_starting_with_other_special_chars() {
        // Values that do NOT start with * or $ must pass through unchanged
        let input = "*2\r\n$4\r\nECHO\r\n$3\r\n+OK\r\n";
        assert_eq!(parse_resp_args(input), vec!["ECHO", "+OK"]);
    }

    #[test]
    fn parses_blpop_with_timeout() {
        let input = "*3\r\n$5\r\nBLPOP\r\n$6\r\nmylist\r\n$1\r\n0\r\n";
        assert_eq!(parse_resp_args(input), vec!["BLPOP", "mylist", "0"]);
    }

    #[test]
    fn command_name_is_case_preserved() {
        // parse_resp_args must not alter case; uppercasing happens in RedisCommand::parse
        let input = "*1\r\n$4\r\nping\r\n";
        assert_eq!(parse_resp_args(input), vec!["ping"]);
    }
}
