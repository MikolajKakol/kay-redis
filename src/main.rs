use anyhow::Result;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::rc::Rc;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::task::spawn_local;

#[derive(Default)]
struct ServerState {
    values: HashMap<String, EntryValue>,
    list_values: HashMap<String, VecDeque<String>>,
    waiters: HashMap<String, Rc<Notify>>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async move {
            if let Err(e) = looper().await {
                eprintln!("Server failed: {}", e);
            }
        })
        .await
}

async fn looper() -> Result<()> {
    let server: Rc<RefCell<ServerState>> = Rc::new(RefCell::new(ServerState::default()));
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let state = Rc::clone(&server);

        spawn_local(async move {
            match handle_client(stream, state).await {
                Ok(_) => println!("Client done"),
                Err(e) => {
                    dbg!(&e);
                    eprintln!("Client failed {}", e)
                }
            }
        });
    }
}

async fn handle_client(mut stream: TcpStream, server: Rc<RefCell<ServerState>>) -> Result<()> {
    println!("Connection established: {}", &stream.peer_addr()?);
    handle_connection(&mut stream, server).await?;
    Ok(())
}

struct EntryValue {
    value: String,
    expiry: Option<u64>,
}

async fn handle_connection(stream: &mut TcpStream, server: Rc<RefCell<ServerState>>) -> Result<()> {
    loop {
        let mut buf: [u8; 1024] = [0u8; 1024];
        let read = stream.read(&mut buf).await?;
        let text = String::from_utf8_lossy(&buf[..read]);
        println!("received:\n{text}");
        if text.contains("PING") {
            stream.write(b"+PONG\r\n").await?;
        } else if text.contains("ECHO") {
            let echo = text.lines().into_iter().collect::<Vec<_>>()[4];
            stream
                .write(format!("${}\r\n{}\r\n", echo.len(), echo).as_bytes())
                .await?;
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
            server
                .borrow_mut()
                .values
                .insert(key, EntryValue { value, expiry });
            stream.write(b"+OK\r\n").await?;
        } else if text.contains("GET") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            match server.borrow_mut().values.get(key) {
                Some(value) => {
                    if let Some(expiry) = value.expiry {
                        if expiry < current_time_ms() {
                            stream.write(b"$-1\r\n").await?;
                        } else {
                            stream
                                .write(
                                    format!("${}\r\n{}\r\n", value.value.len(), value.value)
                                        .as_bytes(),
                                )
                                .await?;
                        }
                    } else {
                        stream
                            .write(
                                format!("${}\r\n{}\r\n", value.value.len(), value.value).as_bytes(),
                            )
                            .await?;
                    }
                }
                None => {
                    stream.write(b"$-1\r\n").await?;
                }
            }
        } else if text.contains("RPUSH") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            {
                let mut server_ref = server.borrow_mut();
                let list = server_ref.list_values.entry(key.to_string()).or_default();
                command
                    .into_iter()
                    .skip(5)
                    .enumerate()
                    .filter(|(i, _)| i % 2 == 1)
                    .map(|(_, s)| s)
                    .for_each(|i| list.push_back(i.to_string()));
                stream
                    .write(format!(":{}\r\n", list.len()).as_bytes())
                    .await?;
            }
            server
                .borrow_mut()
                .waiters
                .get(key)
                .map(|notify| notify.notify_one());
        } else if text.contains("LPUSH") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let mut server_ref = server.borrow_mut();
            let list = server_ref.list_values.entry(key.to_string()).or_default();
            command
                .into_iter()
                .skip(5)
                .enumerate()
                .filter(|(i, _)| i % 2 == 1)
                .map(|(_, s)| s)
                .for_each(|i| list.push_front(i.to_string()));
            stream
                .write(format!(":{}\r\n", list.len()).as_bytes())
                .await?;
        } else if text.contains("LRANGE") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let list = server
                .borrow()
                .list_values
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
            stream
                .write(format!("*{}\r\n", range.len()).as_bytes())
                .await?;
            for item in range {
                stream
                    .write(format!("${}\r\n{}\r\n", item.len(), item).as_bytes())
                    .await?;
            }
        } else if text.contains("LLEN") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let list = server
                .borrow_mut()
                .list_values
                .get(key)
                .map(|f| f.to_owned())
                .unwrap_or_default();
            stream
                .write(format!(":{}\r\n", list.len()).as_bytes())
                .await?;
        } else if text.contains("BLPOP") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let popped = {
                let mut server_ref = server.borrow_mut();
                let list = server_ref.list_values.entry(key.to_string()).or_default();
                list.pop_front()
            };
            if let Some(value) = popped {
                stream
                    .write(format!("${}\r\n{}\r\n", value.len(), value).as_bytes())
                    .await?;
            } else {
                println!("not found, waiting for notify");
                let notfiy = {
                    if let Some(notify) = server.borrow().waiters.get(key) {
                        notify.clone()
                    } else {
                        let notify = Rc::new(Notify::default());
                        server
                            .borrow_mut()
                            .waiters
                            .insert(key.to_string(), notify.clone());
                        notify
                    }
                };
                notfiy.notified().await;
                println!("notify received");
                let popped = {
                    let mut server_ref = server.borrow_mut();
                    let list = server_ref.list_values.entry(key.to_string()).or_default();
                    list.pop_front()
                };
                if let Some(value) = popped {
                    // *<number-of-elements>\r\n<element-1>...<element-n>
                    stream
                        .write(format!("*{}\r\n", 2).as_bytes())
                        .await?;
                    stream
                        .write(format!("${}\r\n{}\r\n", key.len(), key).as_bytes())
                        .await?;
                    stream
                        .write(format!("${}\r\n{}\r\n", value.len(), value).as_bytes())
                        .await?;
                } else {
                    println!("not found, waiting for notify");
                    let notfiy = {
                        if let Some(notify) = server.borrow().waiters.get(key) {
                            notify.clone()
                        } else {
                            let notify = Rc::new(Notify::default());
                            server
                                .borrow_mut()
                                .waiters
                                .insert(key.to_string(), notify.clone());
                            notify
                        }
                    };
                    notfiy.notified().await;
                    println!("notify received");
                    stream.write(b"$-1\r\n").await?;
                }
            }
        } else if text.contains("LPOP") {
            let command = text.lines().into_iter().collect::<Vec<_>>();
            let key = command[4];
            let mut server_ref = server.borrow_mut();
            let list = server_ref.list_values.entry(key.to_string()).or_default();
            let count = command.get(6);
            if let Some(count) = count {
                let mut items: Vec<String> = Vec::new();

                for _ in 0..count.parse::<usize>().unwrap_or(0) {
                    if let Some(value) = list.pop_front() {
                        items.push(value);
                    }
                }

                stream
                    .write(format!("*{}\r\n", items.len()).as_bytes())
                    .await?;
                for item in items {
                    stream
                        .write(format!("${}\r\n{}\r\n", item.len(), item).as_bytes())
                        .await?;
                }
            } else {
                let popped = list.pop_front();
                if let Some(value) = popped {
                    stream
                        .write(format!("${}\r\n{}\r\n", value.len(), value).as_bytes())
                        .await?;
                } else {
                    stream.write(b"$-1\r\n").await?;
                }
            }
        } else {
            stream.write(b"+\r\n").await?;
        }
    }
}

fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
