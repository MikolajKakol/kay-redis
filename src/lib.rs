mod commands;
mod message;
mod server;

use anyhow::Result;
use clap::Parser;
use tokio::io::AsyncReadExt;
use std::cell::RefCell;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::rc::Rc;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::task::spawn_local;

use commands::RedisCommand;
use server::ClientState;
use server::ServerConfig;
use server::ServerState;

use crate::commands::PSync;
use crate::commands::Ping;
use crate::commands::ReplConf;
use crate::message::{ReadResult, RedisMessage};
use crate::server::Role;

pub(crate) fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

pub async fn run(args: PassedArgs) -> Result<()> {
    let local = tokio::task::LocalSet::new();
    let config = ServerConfig {
        role: if args.replicaof.is_some() {
            Role::Slave
        } else {
            Role::Master
        },
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), args.port),
        master_addr: if let Some(addr) = &args.replicaof {
            let addr = addr.replace("localhost", "127.0.0.1").replace(" ", ":");
            Some(SocketAddr::from(addr.parse::<SocketAddr>()?))
        } else {
            None
        },
        master_replid: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".to_string(),
        master_repl_offset: 0,
    };
    local.run_until(looper(config)).await
}

async fn looper(config: ServerConfig) -> Result<()> {
    let addr = config.addr;
    let master_addr = config.master_addr;
    let value = ServerState {
        config,
        ..Default::default()
    };
    let server = Rc::new(RefCell::new(value));
    let listener = TcpListener::bind(addr).await?;

    if let Some(addr) = master_addr {
        let stream = TcpStream::connect(addr).await?;
        let state = Rc::clone(&server);
        spawn_local(async move {
            match handle_master(stream, state).await {
                Ok(()) => println!("Finished connection with master"),
                Err(e) => eprintln!("Connection to master ended: {e}"),
            }
        });
    }

    loop {
        let (stream, _) = listener.accept().await?;
        let state = Rc::clone(&server);
        spawn_local(async move {
            match handle_client(stream, state).await {
                Ok(()) => println!("Client closed"),
                Err(e) => eprintln!("Client connection ended: {e}"),
            }
        });
    }
}

async fn handle_client(mut stream: TcpStream, server: Rc<RefCell<ServerState>>) -> Result<()> {
    println!(
        "Connection established with client: {}",
        stream.peer_addr()?
    );
    let mut client_state = ClientState::default();
    loop {
        match RedisMessage::read(&mut stream).await? {
            ReadResult::Message(msg) => {
                let responses = match RedisCommand::parse(msg) {
                    Ok(command) => command.execute(&server, &mut client_state).await?,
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

async fn handle_master(mut stream: TcpStream, server: Rc<RefCell<ServerState>>) -> Result<()> {
    println!(
        "Connection established with master: {}",
        stream.peer_addr()?
    );
    Ping.to_message().write(&mut stream).await?;
    println!("{}", RedisMessage::read(&mut stream).await?.or_panic());

    let port = server.borrow().config.addr.port().to_string();
    ReplConf::new("listening-port", port)
        .to_message()
        .write(&mut stream)
        .await?;
    println!("{}", RedisMessage::read(&mut stream).await?.or_panic());

    ReplConf::new("capa", "psync2")
        .to_message()
        .write(&mut stream)
        .await?;
    println!("{}", RedisMessage::read(&mut stream).await?.or_panic());
    
    PSync::new("?", -1)
        .to_message()
        .write(&mut stream)
        .await?;
    println!("{}", RedisMessage::read(&mut stream).await?.or_panic());
    println!("{}", read_response(&mut stream).await?);

    Ok(())
}

async fn read_response(stream: &mut TcpStream) -> Result<String> {
    let mut buf = vec![0u8; 4096];
    let n = stream.read(&mut buf).await?;
    if n == 0 {
        anyhow::bail!("Connection closed");
    }
    let text = String::from_utf8_lossy(&buf[..n]);
    Ok(text.into_owned())
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
pub struct PassedArgs {
    /// port to listen on
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,
    /// for replica usage an address of master
    #[arg(long)]
    pub replicaof: Option<String>,
}
