#![allow(unused_imports)]
use std::collections::HashMap;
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
    let mut values: HashMap<String, String> = HashMap::new();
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
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4].to_string();
            let value = command[6].to_string();
            values.insert(key, value);
            stream.write(b"+OK\r\n")?;
        } else if text.contains("GET") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            match values.get(key) {
                Some(value) => {
                    stream.write(format!("${}\r\n{}\r\n", value.len(), value).as_bytes())?;
                }
                None => {
                    stream.write(b"$-1\r\n")?;
                }
            }
        } else {
            stream.write(b"+\r\n")?;
        }
    }
}
