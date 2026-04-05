#![allow(unused_imports)]
use std::collections::HashMap;
use std::collections::VecDeque;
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

struct EntryValue {
    value: String,
    expiry: Option<u64>,
}

fn handle_connection(stream: &mut std::net::TcpStream) -> Result<()> {
    let mut values: HashMap<String, EntryValue> = HashMap::new();
    let mut list_values: HashMap<String, VecDeque<String>> = HashMap::new();
    loop {
        let mut buf: [u8; 1024] = [0u8; 1024];
        let read = stream.read(&mut buf).unwrap();
        let text = String::from_utf8_lossy(&buf[..read]);
        println!("got:\n{text}");
        if text.contains("PING") {
            stream.write(b"+PONG\r\n")?;
        } else if text.contains("ECHO") {
            let echo = text.lines().into_iter().collect::<Vec<_>>()[4];
            stream.write(format!("${}\r\n{}\r\n", echo.len(), echo).as_bytes())?;
        } else if text.contains("SET") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4].to_string();
            let value = command[6].to_string();
            let time = command.get(8); // PX/EX
            let expiry = if let Some(&time) = time {
                let multiplier = if time == "PX" { 1 } else { 1000 };
                command
                    .get(10)
                    .map(|s| s.parse::<u64>())
                    .transpose()?
                    .map(|s| s * multiplier + current_time_ms())
            } else {
                None
            };
            values.insert(key, EntryValue { value, expiry });
            stream.write(b"+OK\r\n")?;
        } else if text.contains("GET") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            match values.get(key) {
                Some(value) => {
                    if let Some(expiry) = value.expiry {
                        if expiry < current_time_ms() {
                            stream.write(b"$-1\r\n")?;
                        } else {
                            stream.write(
                                format!("${}\r\n{}\r\n", value.value.len(), value.value).as_bytes(),
                            )?;
                        }
                    } else {
                        stream.write(
                            format!("${}\r\n{}\r\n", value.value.len(), value.value).as_bytes(),
                        )?;
                    }
                }
                None => {
                    stream.write(b"$-1\r\n")?;
                }
            }
        } else if text.contains("RPUSH") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let list = list_values.entry(key.to_string()).or_default();
            command
                .into_iter()
                .skip(5)
                .enumerate()
                .filter(|(i, _)| i % 2 == 1)
                .map(|(_, s)| s)
                .for_each(|i| list.push_back(i.to_string()));
            stream.write(format!(":{}\r\n", list.len()).as_bytes())?;
        } else if text.contains("LPUSH") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let list = list_values.entry(key.to_string()).or_default();
            command
                .into_iter()
                .skip(5)
                .enumerate()
                .filter(|(i, _)| i % 2 == 1)
                .map(|(_, s)| s)
                .for_each(|i| list.push_front(i.to_string()));
            stream.write(format!(":{}\r\n", list.len()).as_bytes())?;
        } else if text.contains("LRANGE") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let list = list_values
                .get(key)
                .map(|f| f.to_owned())
                .unwrap_or_default();

            let start: isize = command[6].parse().unwrap();
            let start: usize = (if start < 0 {
                list.len() as isize + start
            } else {
                start
            })
            .max(0) as usize;
            let end: isize = command[8].parse().unwrap();
            let end: usize = (if end < 0 {
                list.len() as isize + end
            } else {
                end
            })
            .max(0) as usize;
            let range = list.iter().skip(start).take((end - start + 1).max(0));
            stream.write(format!("*{}\r\n", range.len()).as_bytes())?;
            for item in range {
                stream.write(format!("${}\r\n{}\r\n", item.len(), item).as_bytes())?;
            }
        } else if text.contains("LLEN") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let list = list_values
                .get(key)
                .map(|f| f.to_owned())
                .unwrap_or_default();
            stream.write(format!(":{}\r\n", list.len()).as_bytes())?;
        } else if text.contains("LPOP") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let list = list_values
                .entry(key.to_string())
                .or_insert(VecDeque::new());
            let count = command.get(6);
            if let Some(count) = count {
                let mut items: Vec<String> = Vec::new();
                
                for _ in 0..count.parse::<usize>().unwrap_or(0) {
                    if let Some(value) = list.pop_front() {
                        items.push(value);
                    }
                }
                
                stream.write(format!("*{}\r\n", items.len()).as_bytes())?;
                for item in items {
                    stream.write(format!("${}\r\n{}\r\n", item.len(), item).as_bytes())?;
                }
            } else {
                let popped = list.pop_front();
                if let Some(value) = popped {
                    write!(stream, "${}\r\n{}\r\n", value.len(), value)?;
                } else {
                    stream.write(b"$-1\r\n")?;
                }
            }
        } else {
            stream.write(b"+\r\n")?;
        }
    }
}

fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
