use anyhow::Result;
use std::cell::RefCell;
use std::rc::Rc;
use tokio::io::AsyncReadExt;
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

async fn handle_master(mut stream: TcpStream, server: Rc<RefCell<ServerState>>) -> Result<()> {
    Ping.to_message().write(&mut stream).await?;
    println!("{}", ReadResult::read(&mut stream).await?.or_panic());

    let port = server.borrow().config.addr.port().to_string();
    ReplConf::new("listening-port", port)
        .to_message()
        .write(&mut stream)
        .await?;
    println!("{}", ReadResult::read(&mut stream).await?.or_panic());

    ReplConf::new("capa", "psync2")
        .to_message()
        .write(&mut stream)
        .await?;
    println!("{}", ReadResult::read(&mut stream).await?.or_panic());

    PSync::new("?", -1).to_message().write(&mut stream).await?;
    let sync_response: String = ReadResult::read(&mut stream)
        .await?
        .or_panic()
        .try_into()
        .map_err(anyhow::Error::msg)?;
    let sync_response: Vec<&str> = sync_response.split(" ").collect();
    // fixme set replicaId
    println!("{:?}", sync_response);
    println!("{}", read_response(&mut stream).await?);

    handle_read_connection(CommandSource::Master, stream, server).await
}

async fn read_response(stream: &mut TcpStream) -> Result<String> {
    let mut buf = vec![0u8; 4096];
    let n = stream.read(&mut buf).await?;
    if n == 0 {
        anyhow::bail!("Connection closed");
    }
    eprintln!("[rdb] read {} bytes: {:?}", n, &buf[..n].escape_ascii().to_string());
    let text = String::from_utf8_lossy(&buf[..n]);
    Ok(text.into_owned())
}
