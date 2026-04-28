use anyhow::Result;
use std::cell::RefCell;
use std::rc::Rc;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::task::spawn_local;

use crate::commands::CommandSource;
use crate::connection::client_connection::handle_read_connection;
use crate::connection::slave;
use crate::server::{ServerConfig, ServerState};

pub async fn looper(config: ServerConfig) -> Result<()> {
    let server = Rc::new(RefCell::new(ServerState {
        config,
        ..Default::default()
    }));
    let listener = TcpListener::bind(server.borrow().config.addr).await?;

    if let Some(slave_config) = &server.borrow().config.slave_config {
        slave::connect_to_master(&server, slave_config).await?;
    }

    loop {
        let (stream, _) = listener.accept().await?;
        let state = Rc::clone(&server);
        spawn_local(async move {
            println!(
                "Connection established with client: {}",
                stream.peer_addr().unwrap(), // fixme someday
            );
            match handle_read_connection(CommandSource::Client, BufReader::new(stream), state).await {
                Ok(()) => println!("Client closed"),
                Err(e) => eprintln!("Client connection ended: {e}"),
            }
        });
    }
}
