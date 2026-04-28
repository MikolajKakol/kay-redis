use anyhow::Result;
use std::{cell::RefCell, rc::Rc};
use tokio::{net::TcpStream, sync::mpsc};

use crate::{
    commands::{CommandSource, RedisCommand},
    message::{ReadResult, RedisMessage},
    server::{ClientState, ServerState},
};

pub async fn handle_read_connection(
    command_source: CommandSource,
    mut stream: TcpStream,
    server: Rc<RefCell<ServerState>>,
) -> Result<()> {
    let mut client_state = ClientState::default();
    loop {
        match ReadResult::read(&mut stream).await? {
            ReadResult::Message(msg, _) => {
                if matches!(command_source, CommandSource::Master) {
                    eprintln!("[master->replica] received: {:?}", msg);
                }
                match RedisCommand::parse(msg.clone()) {
                    Ok(command) => {
                        let responses = command
                            .clone()
                            .execute(command_source, &server, &mut client_state)
                            .await?;
                        for response in responses {
                            response.write(&mut stream).await?;
                        }

                        if matches!(command, RedisCommand::PSync(_)) {
                            handle_slave_connection(stream, server).await;
                            break;
                        }

                        if command.is_write_command() {
                            server
                                .borrow_mut()
                                .config
                                .master_config
                                .replica_channels
                                .retain(|tx| tx.send(msg.clone()).is_ok());
                        }
                    }
                    Err(e) => {
                        RedisMessage::Error(e.to_string())
                            .write(&mut stream)
                            .await?
                    }
                };
            }
            ReadResult::Closed => break,
        }
    }
    Ok(())
}

async fn handle_slave_connection(mut stream: TcpStream, server: Rc<RefCell<ServerState>>) {
    let (tx, mut rx) = mpsc::unbounded_channel::<RedisMessage>();

    server
        .borrow_mut()
        .config
        .master_config
        .replica_channels
        .push(tx);

    // This loop just waits for the Master to drop something in the mailbox
    while let Some(cmd_bytes) = rx.recv().await {
        if let Err(_) = cmd_bytes.write(&mut stream).await {
            break; // Slave disconnected
        }
    }
}
