use anyhow::Result;
use std::cell::RefCell;
use std::rc::Rc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::spawn_local;

use crate::commands::CommandSource;
use crate::commands::PSync;
use crate::commands::Ping;
use crate::commands::ReplConf;
use crate::connection::client_connection::handle_read_connection;
use crate::message::ReadResult;
use crate::server::ServerState;
use crate::server::SlaveConfig;

pub async fn connect_to_master(
    server: &Rc<RefCell<ServerState>>,
    slave_config: &SlaveConfig,
) -> Result<(), anyhow::Error> {
    let stream = TcpStream::connect(slave_config.master_addr).await?;
    let state = Rc::clone(server);
    spawn_local(async move {
        println!(
            "Connection established with master: {}",
            stream.peer_addr().unwrap() // fixme someday
        );
        match handle_master(stream, state).await {
            Ok(()) => println!("Finished connection with master"),
            Err(e) => eprintln!("Connection to master ended: {e}"),
        }
    });
    Ok(())
}

async fn handle_master(stream: TcpStream, server: Rc<RefCell<ServerState>>) -> Result<()> {
    let mut stream = BufReader::new(stream);

    println!("sending ping");
    Ping.to_message().write(stream.get_mut()).await?;
    println!("received: {}", ReadResult::read(&mut stream).await?.or_panic());

    println!("sending replconf listening-port");
    let port = server.borrow().config.addr.port().to_string();
    ReplConf::new("listening-port", port)
        .to_message()
        .write(stream.get_mut())
        .await?;
    println!("received: {}", ReadResult::read(&mut stream).await?.or_panic());

    println!("sending replconf capa");
    ReplConf::new("capa", "psync2")
        .to_message()
        .write(stream.get_mut())
        .await?;
    println!("received: {}", ReadResult::read(&mut stream).await?.or_panic());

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

    handle_read_connection(CommandSource::Master, stream, server).await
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
