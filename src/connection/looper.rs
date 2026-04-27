use anyhow::Result;
use std::cell::RefCell;
use std::rc::Rc;
use tokio::net::TcpListener;
use tokio::task::spawn_local;

use crate::connection::slave;
use crate::commands::CommandSource;
use crate::connection::client_connection::handle_read_connection;
use crate::server::{Role, ServerConfig, ServerState};

pub async fn looper(config: ServerConfig) -> Result<()> {
    let server = Rc::new(RefCell::new(ServerState {
        config,
        ..Default::default()
    }));
    let listener = TcpListener::bind(server.borrow().config.addr).await?;

    match &server.borrow().config.role {
        Role::Master(_master_config) => {}
        Role::Slave(slave_config) => {
            slave::connect_to_master(&server, slave_config).await?;
        }
    }

    loop {
        let (stream, _) = listener.accept().await?;
        let state = Rc::clone(&server);
        spawn_local(async move {
            println!(
                "Connection established with client: {}",
                stream.peer_addr().unwrap(), // fixme someday
            );
            match handle_read_connection(CommandSource::Client, stream, state).await {
                Ok(()) => println!("Client closed"),
                Err(e) => eprintln!("Client connection ended: {e}"),
            }
        });
    }
}