use anyhow::Result;
use axum::{
    Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use clap::Parser;
use lab1::{
    config::AppConfig,
    counter::{Counter, File, InMemory},
};
use std::sync::Arc;
use tracing::info;

#[derive(Parser)]
struct Args {
    #[arg(value_parser = ["memory", "file"])]
    backend: Option<String>,
}

#[derive(Clone)]
struct AppState {
    counter: Arc<dyn Counter>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env().add_directive("info".parse()?),
        )
        .init();

    info!("Starting HTTP server...");
    let config = AppConfig::from_file("config")?;
    let counter: Arc<dyn Counter> = match Args::parse().backend.as_deref() {
        Some("file") => Arc::new(File::from_environment()),
        Some("memory") | None => Arc::new(InMemory::default()),
        Some(backend) => anyhow::bail!(
            "unsupported counter backend {backend:?}; expected \"memory\" or \"file\""
        ),
    };

    let app = Router::new()
        .route("/inc", post(increment_counter))
        .route("/count", get(get_count))
        .with_state(AppState { counter });

    let server_address = config.server_address();
    let listener = tokio::net::TcpListener::bind(&server_address).await?;
    info!("Server listening on http://{}", server_address);

    axum::serve(listener, app).await?;

    Ok(())
}

async fn increment_counter(State(state): State<AppState>) -> Result<String, (StatusCode, String)> {
    state
        .counter
        .increment()
        .map(|count| count.to_string())
        .map_err(internal_error)
}

async fn get_count(State(state): State<AppState>) -> Result<String, (StatusCode, String)> {
    state
        .counter
        .count()
        .map(|count| count.to_string())
        .map_err(internal_error)
}

fn internal_error(error: anyhow::Error) -> (StatusCode, String) {
    tracing::error!(%error, "Counter operation failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "counter operation failed".into(),
    )
}
