#[tokio::main]
async fn main() -> anyhow::Result<()> {
    koral::cli::main(Vec::new()).await
}
