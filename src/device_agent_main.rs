#[path = "device_agent.rs"]
mod device_agent;
#[path = "static_route.rs"]
mod static_route;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let config = device_agent::DeviceAgentConfig::from_env()?;
    match std::env::args().nth(1).as_deref().unwrap_or("run") {
        "provision" => {
            device_agent::DeviceAgent::provision(config).await?;
            tracing::info!("Device Agent state store provisioned; enrollment epoch is now durable");
        }
        "run" => {
            let agent = device_agent::DeviceAgent::open(config).await?;
            agent.serve().await?;
        }
        _ => {
            return Err("usage: marron-device-agent [provision|run]".into());
        }
    }
    Ok(())
}
