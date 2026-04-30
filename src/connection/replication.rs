use anyhow::{Context, Result};
use std::cell::RefCell;
use std::rc::Rc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::spawn_local;

use crate::command::CommandSource;
use crate::commands::psync::PSync;
use crate::commands::ping::Ping;
use crate::commands::replconf::ReplConf;
use crate::connection::client_connection::handle_read_connection;
use crate::message::ReadResult;
use crate::server::ReplicationState;
use crate::server::ServerState;

pub async fn connect_to_master(
    server: &Rc<RefCell<ServerState>>,
    slave_config: &ReplicationState,
) -> Result<(), anyhow::Error> {
    let stream = TcpStream::connect(slave_config.master_addr).await?;
    let state = Rc::clone(server);
    spawn_local(async move {
        let result: anyhow::Result<()> = async {
            println!(
                "Connection established with master: {}",
                stream
                    .peer_addr()
                    .expect("Connected stream should have peer address")
            );

            let mut stream = BufReader::new(stream);
            start_handshake(&mut stream, &state)
                .await
                .context("Failed during handshake with master")?;

            handle_read_connection(CommandSource::Master, stream, state)
                .await
                .context("Master connection dropped during command processing")?;

            println!("Finished connection with master");
            Ok(())
        }
        .await;

        if let Err(e) = result {
            eprintln!("Connection to master ended with error: {:?}", e);
        }
    });
    Ok(())
}

async fn start_handshake(
    stream: &mut BufReader<TcpStream>,
    server: &Rc<RefCell<ServerState>>,
) -> Result<()> {
    let mut stream = stream;
    println!("sending ping");
    Ping.to_message().write(stream.get_mut()).await?;
    println!(
        "received: {}",
        ReadResult::read(&mut stream).await?.or_panic()
    );

    println!("sending replconf listening-port");
    let port = server.borrow().config.addr.port().to_string();
    ReplConf::new("listening-port", port)
        .to_message()
        .write(stream.get_mut())
        .await?;
    println!(
        "received: {}",
        ReadResult::read(&mut stream).await?.or_panic()
    );

    println!("sending replconf capa");
    ReplConf::new("capa", "psync2")
        .to_message()
        .write(stream.get_mut())
        .await?;
    println!(
        "received: {}",
        ReadResult::read(&mut stream).await?.or_panic()
    );

    println!("sending psync");
    PSync::new("?", -1)
        .to_message()
        .write(stream.get_mut())
        .await?;
    let sync_response: String = ReadResult::read(&mut stream)
        .await?
        .or_panic()
        .try_into()
        .map_err(anyhow::Error::msg)?;
    println!("received: {}", sync_response);
    let _sync_response: Vec<&str> = sync_response.split(" ").collect();
    // fixme set replicaId
    read_rdb(&mut stream).await?;

    // handle_read_connection(CommandSource::Master, stream, server).await
    Ok(())
}

// RDB is sent as "$<len>\r\n<binary>" with NO trailing \r\n (unlike normal bulk strings).
async fn read_rdb(stream: &mut BufReader<TcpStream>) -> Result<()> {
    let mut header = Vec::new();
    stream.read_until(b'\n', &mut header).await?;
    let header = String::from_utf8_lossy(&header);
    let len: usize = header.trim().trim_start_matches('$').parse()?;
    // eprintln!("[rdb] reading {} bytes", len);
    let mut data = vec![0u8; len];
    stream.read_exact(&mut data).await?;
    eprintln!("[rdb] done");
    Ok(())
}
