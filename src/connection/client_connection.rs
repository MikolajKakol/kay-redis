use anyhow::Result;
use std::{cell::RefCell, rc::Rc};
use tokio::net::TcpStream;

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
            ReadResult::Message(msg) => {
                let responses = match RedisCommand::parse(msg) {
                    Ok(command) => {
                        command
                            .execute(command_source, &server, &mut client_state)
                            .await?
                    }
                    Err(e) => vec![RedisMessage::Error(e.to_string())],
                };
                for response in responses {
                    response.write(&mut stream).await?;
                }
            }
            ReadResult::Closed => break,
        }
    }
    Ok(())
}
