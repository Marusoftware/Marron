use std::{env, net::SocketAddr};

pub struct Config {
    pub listen_addr: SocketAddr,
    pub database_url: String,
    pub log_level: String,
}

impl Config {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let listen_addr = env::var("MARRON_LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
        let database_url = env::var("MARRON_DATABASE_URL")?;
        let log_level = env::var("MARRON_LOG_LEVEL").unwrap_or_else(|_| "info".into());

        Ok(Self {
            listen_addr: listen_addr.parse()?,
            database_url,
            log_level,
        })
    }
}
