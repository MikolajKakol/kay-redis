use clap::Parser;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = Args::parse();
    if let Err(e) = codecrafters_redis::run(args.port, args.replicaof).await {
        eprintln!("Server failed: {e}");
    }
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// port to listen on
    #[arg(short, long, default_value_t = 6379)]
    port: u16,
    /// for replica usage an address of master
    #[arg(long)]
    replicaof: Option<String>,
}