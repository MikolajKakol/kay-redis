use clap::Parser;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = kay_redis::PassedArgs::parse();
    if let Err(e) = kay_redis::run(args).await {
        eprintln!("Server failed: {e}");
    }
}
