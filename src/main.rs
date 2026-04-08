#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(e) = codecrafters_redis::run().await {
        eprintln!("Server failed: {e}");
    }
}
