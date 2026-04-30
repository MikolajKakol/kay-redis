use anyhow::Result;
use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::task::spawn_local;

use crate::command::CommandSource;
use crate::connection::client_connection::handle_read_connection;
use crate::connection::replication_attach;
use crate::rdb;
use crate::server::{ServerConfig, ServerState};

pub async fn looper(config: ServerConfig) -> Result<()> {
    let server = Rc::new(RefCell::new(create_state(config).await));
    let listener = TcpListener::bind(server.borrow().config.addr).await?;

    if let Some(config) = &server.borrow().config.replication_state {
        replication_attach::connect_to_master(&server, config).await?;
    }

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        let state = Rc::clone(&server);
        spawn_local(async move {
            println!("Connection established with client: {}", peer_addr,);
            match handle_read_connection(CommandSource::Client, BufReader::new(stream), state).await
            {
                Ok(()) => println!("Client closed"),
                Err(e) => eprintln!("Client connection ended: {e}"),
            }
        });
    }
}

async fn create_state(config: ServerConfig) -> ServerState {
    let mut rdb = read_rdb(&config.dbfilename)
        .await
        .map_err(|e| println!("failed to parse {e}"))
        .unwrap_or_default();
    let values = rdb.consume_entries();
    ServerState::new(config, values)
}

async fn read_rdb(path: &PathBuf) -> Result<rdb::RdbFile> {
    let file = File::open(path).await?;
    let mut buf = String::new();
    BufReader::new(file).read_to_string(&mut buf).await?;
    Ok(rdb::parse(buf.as_bytes())?)
}
