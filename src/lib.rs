mod command;
mod commands;
mod connection;
mod message;
mod passed_args;
pub mod rdb;
mod server;
mod util;

use anyhow::Result;
use std::env;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use tokio::fs::create_dir_all;

use connection::looper;
use server::ServerConfig;

pub use crate::passed_args::PassedArgs;
use crate::server::MasterConfig;
use crate::server::ReplicationState;
use crate::util::time;

fn generate_replid() -> String {
    use rand::Rng;
    let mut rng = rand::rng();
    (0..20)
        .map(|_| format!("{:02x}", rng.random::<u8>()))
        .collect()
}

pub async fn run(args: PassedArgs) -> Result<()> {
    let local = tokio::task::LocalSet::new();
    let working_dir: PathBuf = if let Some(dir) = &args.dir {
        let dir = Path::new(&dir);
        create_dir_all(dir).await?;
        dir.to_path_buf()
    } else {
        let mut dir = env::temp_dir();
        dir.push(format!("redis-{}", time::current_time_ms()));
        create_dir_all(&dir).await?;
        dir
    };
    let dbfilename = if let Some(dbfilename) = &args.dbfilename {
        let mut file = working_dir.clone();
        file.push(dbfilename);
        file
    } else {
        let mut file = working_dir.clone();
        file.push("dump.rdb");
        file
    };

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
        dir: working_dir,
        dbfilename,
    };
    local.run_until(looper(config)).await
}
