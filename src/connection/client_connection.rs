use anyhow::Result;
use std::{cell::RefCell, rc::Rc};
use tokio::io::BufReader;
use tokio::net::TcpStream;

use crate::connection::replication_propagate::{await_for_master_commands, propagate_to_replicas};
use crate::{
    command::{CommandSource, RedisCommand},
    message::{ReadResult, RedisMessage},
    server::{ClientState, ServerState},
};

pub async fn handle_read_connection(
    command_source: CommandSource,
    mut stream: BufReader<TcpStream>,
    server: Rc<RefCell<ServerState>>,
) -> Result<()> {
    let mut client_state = ClientState::default();
    loop {
        match ReadResult::read(&mut stream).await? {
            ReadResult::Message(msg) => {
                match RedisCommand::parse(msg.clone()) {
                    Ok(command) => {
                        let responses = command
                            .clone()
                            .execute(command_source, &server, &mut client_state)
                            .await?;

                        if should_respond(command_source, &command) {
                            for response in responses {
                                response.write(stream.get_mut()).await?;
                            }
                        }

                        if matches!(command, RedisCommand::PSync(_)) {
                            await_for_master_commands(stream, server).await;
                            break;
                        }

                        if command_source == CommandSource::Master || command.is_write_command() {
                            server.borrow_mut().config.master_config.master_repl_offset +=
                                msg.to_bytes().len();
                        }

                        propagate_to_replicas(&server, &msg, &command);
                    }
                    Err(e) => {
                        RedisMessage::Error(e.to_string())
                            .write(stream.get_mut())
                            .await?
                    }
                };
            }
            ReadResult::Closed => break,
        }
    }
    Ok(())
}

fn should_respond(command_source: CommandSource, command: &RedisCommand) -> bool {
    command_source == CommandSource::Client
        || matches!(&command, RedisCommand::ReplConf(rc) if rc.is_getack())
}
