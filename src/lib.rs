mod commands;
mod connection;
mod message;
mod server;
mod passed_args;
mod util;

use anyhow::Result;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::SocketAddr;

use connection::looper;
use server::ServerConfig;

pub use crate::passed_args::PassedArgs;
use crate::server::MasterConfig;
use crate::server::Role;
use crate::server::SlaveConfig;

pub async fn run(args: PassedArgs) -> Result<()> {
    let local = tokio::task::LocalSet::new();
    let config = ServerConfig {
        role: if let Some(addr) = args.replicaof {
            Role::Slave(SlaveConfig {
                master_addr: {
                    let addr = addr.replace("localhost", "127.0.0.1").replace(" ", ":");
                    SocketAddr::from(addr.parse::<SocketAddr>()?)
                },
            })
        } else {
            Role::Master(MasterConfig {
                master_replid: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".to_string(),
            })
        },
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), args.port),
        master_repl_offset: 0,
    };
    local.run_until(looper(config)).await
}
