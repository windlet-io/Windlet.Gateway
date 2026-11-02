use std::sync::Arc;

use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use windlet_gateway::platform::PlatformApi;
use windlet_gateway::relay::Gateway;
use windlet_gateway::settings::Settings;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();
    if let Err(refused) = run().await {
        eprintln!("windlet-gateway did not start: {refused}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let settings = Settings::from_env(|name| std::env::var(name).ok())?;
    let credential = std::env::var("WINDLET_PLATFORM_KEY")
        .ok()
        .filter(|k| !k.is_empty())
        .ok_or("WINDLET_PLATFORM_KEY is not set: give it the platform's own credential")?;
    let platform = PlatformApi::new(&settings.platform_url, credential)?;
    let listener = TcpListener::bind(settings.listen)
        .await
        .map_err(|_| format!("nothing could listen on {}", settings.listen))?;
    tracing::info!(listen = %settings.listen, domain = %settings.domain, "windlet-gateway is carrying orders");
    let gateway = Arc::new(Gateway::new(settings, Arc::new(platform)));
    tokio::select! {
        () = gateway.clone().serve(listener) => {}
        () = stopped() => {}
    }
    gateway.tell_carried();
    Ok(())
}

#[cfg(unix)]
async fn stopped() {
    use tokio::signal::unix::{signal, SignalKind};
    match signal(SignalKind::terminate()) {
        Ok(mut terminate) => {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        }
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

#[cfg(not(unix))]
async fn stopped() {
    let _ = tokio::signal::ctrl_c().await;
}
