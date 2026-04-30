mod command;
mod commands;
mod connection;
mod message;
mod passed_args;
mod server;
mod util;

use anyhow::Result;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::SocketAddr;

use connection::looper;
use server::ServerConfig;

pub use crate::passed_args::PassedArgs;
use crate::server::MasterConfig;
use crate::server::ReplicationState;

fn generate_replid() -> String {
    use rand::Rng;
    let mut rng = rand::rng();
    (0..20).map(|_| format!("{:02x}", rng.random::<u8>())).collect()
}

pub async fn run(args: PassedArgs) -> Result<()> {
    let local = tokio::task::LocalSet::new();
    let config = ServerConfig {
        master_config: MasterConfig {
            master_replid: generate_replid(),
            master_repl_offset: 0,
            replica_channels: Vec::new(),
            replica_offset: Vec::new(),
        },
        replication_state: if let Some(addr) = args.replicaof {
            Some(ReplicationState {
                master_addr: {
                    let addr = addr.replace("localhost", "127.0.0.1").replace(" ", ":");
                    SocketAddr::from(addr.parse::<SocketAddr>()?)
                },
            })
        } else {
            None
        },
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), args.port),
    };
    local.run_until(looper(config)).await
}
