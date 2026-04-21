use clap::Parser;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = codecrafters_redis::PassedArgs::parse();
    if let Err(e) = codecrafters_redis::run(args).await {
        eprintln!("Server failed: {e}");
    }
}
