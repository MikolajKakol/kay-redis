mod commands;
mod response;
mod server;

use anyhow::Result;
use std::cell::RefCell;
use std::rc::Rc;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::task::spawn_local;

use commands::RedisCommand;
use response::write_response;
use server::ServerState;
use server::ClientState;

pub(crate) fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

pub async fn run(port: u16) -> Result<()> {
    let local = tokio::task::LocalSet::new();
    local.run_until(looper(port)).await
}

async fn looper(port: u16) -> Result<()> {
    let server: Rc<RefCell<ServerState>> = Rc::new(RefCell::new(ServerState::default()));
    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let state = Rc::clone(&server);
        spawn_local(async move {
            match handle_client(stream, state).await {
                Ok(_) => println!("Client done"),
                Err(e) => eprintln!("Client failed: {e}"),
            }
        });
    }
}

async fn handle_client(mut stream: TcpStream, server: Rc<RefCell<ServerState>>) -> Result<()> {
    println!("Connection established: {}", stream.peer_addr()?);
    let mut client_state = ClientState::default();
    loop {
        let mut buf = vec![0u8; 4096];
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            println!("Connection closed");
            break;
        }
        let text = String::from_utf8_lossy(&buf[..n]);
        let response = match RedisCommand::parse(&text) {
            Ok(command) => command.execute(&server, &mut client_state).await?,
            Err(err) => response::RedisResponse::Error(err.to_string()),
        };
        write_response(&mut stream, response).await?;
    }
    Ok(())
}
