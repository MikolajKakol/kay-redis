use std::{cell::RefCell, rc::Rc};
use tokio::io::BufReader;
use tokio::task::spawn_local;
use tokio::{net::TcpStream, sync::mpsc, sync::watch};

use crate::{
    command::RedisCommand,
    message::{ReadResult, RedisMessage},
    server::ServerState,
};

pub async fn await_for_master_commands(
    stream: BufReader<TcpStream>,
    server: Rc<RefCell<ServerState>>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<RedisMessage>();
    server
        .borrow_mut()
        .config
        .master_config
        .replica_channels
        .push(tx);

    let (offset_tx, offset_rx) = watch::channel(0);
    server
        .borrow_mut()
        .config
        .master_config
        .replica_offset
        .push(offset_rx);

    let (master_rx, mut master_tx) = stream.into_inner().into_split();
    let mut buf_reader = BufReader::new(master_rx);
    spawn_local(async move {
        loop {
            match ReadResult::read(&mut buf_reader).await {
                Ok(ReadResult::Message(msg)) => {
                    println!("[master][propagation-result] {msg}");
                    match msg {
                        RedisMessage::Array(a) => {
                            if let Some(msg) = a.get(1)
                                && let RedisMessage::Bulk(msg) = msg
                                && msg == "ACK"
                                && let Some(offset) = a.get(2)
                                && let RedisMessage::Bulk(offset) = offset
                            {
                                println!("got offset: {offset}");
                                offset_tx.send(offset.parse().unwrap()).ok();
                            }
                        }
                        _ => {}
                    }
                }
                _ => break,
            }
        }
    });
    while let Some(msg) = rx.recv().await {
        println!("[master][propagation] {msg}");
        if let Err(_) = msg.write(&mut master_tx).await {
            break;
        }
    }
}

pub fn propagate_to_replicas(
    server: &Rc<RefCell<ServerState>>,
    msg: &RedisMessage,
    command: &RedisCommand,
) {
    if command.is_write_command() {
        server
            .borrow_mut()
            .config
            .master_config
            .replica_channels
            .retain(|tx| tx.send(msg.clone()).is_ok());
    }
}
