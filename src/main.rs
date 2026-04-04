#![allow(unused_imports)]
use std::io::BufRead;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;

use std::io::BufReader;
use std::thread;

fn main() -> Result<(), std::io::Error> {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                println!("accepted new connection {}", &stream.peer_addr()?);
                thread::spawn(move || {
                    loop {
                        let mut buf = BufReader::new(&stream);
                        let mut line = String::new();
                        buf.read_line(&mut line).unwrap();
                        println!("got {line}");
                        stream.write(b"+PONG\r\n").unwrap();
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }

    Ok(())
}
