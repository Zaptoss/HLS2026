use anyhow::Result;
use config::{Config, File, FileFormat::Toml};
use serde::Deserialize;

#[derive(Deserialize)]
pub struct ServerConfig {
    host: String,
    port: u16,
}

#[derive(Deserialize)]
pub struct AppConfig {
    server: ServerConfig,
}

impl AppConfig {
    pub fn from_file(path: &str) -> Result<Self> {
        let settings = Config::builder()
            .add_source(File::with_name(path).format(Toml))
            .build()?;

        Ok(settings.try_deserialize()?)
    }

    pub fn server_address(&self) -> String {
        format!("{}:{}", self.server.host, self.server.port)
    }
}
