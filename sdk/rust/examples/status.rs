//! Usage: status 127.0.0.1:PORT /path/to/test-home/local-credential
use paseo_client::{Client, Config};
use serde_json::json;
use std::{env, error::Error, fs, net::SocketAddr, time::Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let address: SocketAddr = args.next().ok_or("expected loopback IP:port")?.parse()?;
    let path = args.next().ok_or("expected local-credential file path")?;
    let credential = fs::read_to_string(path)?;
    let client =
        Client::connect(Config::new(address).with_local_credential(credential.trim())).await?;
    let result = client
        .rpc(
            json!({"type":"daemon.get_status.request", "includeProviders":false}),
            Duration::from_secs(5),
        )
        .await;
    client.close().await;
    let status = result?;
    println!(
        "{}",
        json!({"running":status["pid"].is_number(),"version":status["version"]})
    );
    Ok(())
}
