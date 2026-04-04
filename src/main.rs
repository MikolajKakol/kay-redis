#![allow(unused_imports)]
use std::io::BufRead;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;

use anyhow::Result;
use std::io::BufReader;
use std::thread;

fn main() -> Result<()> {
    println!("Listening on 127.0.0.1:6379");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                println!("accepted new connection {}", &stream.peer_addr()?);
                thread::spawn(move || handle_connection(&mut stream).unwrap());
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }

    Ok(())
}

fn handle_connection(stream: &mut std::net::TcpStream) -> Result<()> {
    loop {
        let mut buf: [u8; 1024] = [0u8; 1024];
        let read = stream.read(&mut buf).unwrap();
        let text = String::from_utf8_lossy(&buf[..read]);
        println!("got {text}");
        if text.contains("PING") {
            stream.write(b"+PONG\r\n")?;
        } else if text.contains("ECHO") {
            let echo = text.lines().into_iter().collect::<Vec<_>>()[4];
            stream.write(format!("${}\r\n{}\r\n", echo.len(), echo).as_bytes())?;
        } else if text.contains("SET") {
            stream.write(b"+OK\r\n")?;
        } else {
            stream.write(b"+\r\n")?;
        }
    }
}
