use anyhow::{Context, Result};
use std::{cell::RefCell, rc::Rc};
use tokio::io::BufReader;
use tokio::{net::TcpStream, sync::mpsc};

use crate::{
    commands::{CommandSource, RedisCommand},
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

                        propagate_to_replicas(&server, &msg, &command);
                    }
                    Err(e) => {
                        RedisMessage::Error(e.to_string())
                            .write(stream.get_mut())
                            .await?
                    }
                };
                if matches!(command_source, CommandSource::Master) {
                    let mut borrow_mut = server.borrow_mut();
                    let config = borrow_mut
                        .config
                        .replication_state
                        .as_mut()
                        .context("must have a slave config")?;
                    config.offset += msg.to_bytes().len();
                }
            }
            ReadResult::Closed => break,
        }
    }
    Ok(())
}

fn propagate_to_replicas(
    server: &Rc<RefCell<ServerState>>,
    msg: &RedisMessage,
    command: &RedisCommand,
) {
    if command.is_write_command() {
        server
            .borrow_mut()
            .config
            .master_config
            .replica_channels
            .retain(|tx| tx.send(msg.clone()).is_ok());
    }
}

fn should_respond(command_source: CommandSource, command: &RedisCommand) -> bool {
    command_source == CommandSource::Client
        || matches!(&command, RedisCommand::ReplConf(rc) if rc.is_getack())
}

async fn await_for_master_commands(stream: BufReader<TcpStream>, server: Rc<RefCell<ServerState>>) {
    let (tx, mut rx) = mpsc::unbounded_channel::<RedisMessage>();

    server
        .borrow_mut()
        .config
        .master_config
        .replica_channels
        .push(tx);

    let mut inner = stream.into_inner();
    while let Some(cmd_bytes) = rx.recv().await {
        if let Err(_) = cmd_bytes.write(&mut inner).await {
            break;
        }
    }
}
