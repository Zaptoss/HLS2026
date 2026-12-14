use anyhow::Result;
use axum::{
    Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use clap::Parser;
use lab5::{
    cassandra::{CassandraCounter, WriteConsistency},
    config::AppConfig,
};
use std::{env, sync::Arc};
use tracing::info;

#[derive(Parser)]
struct Args {
    #[arg(long, value_enum, default_value = "quorum")]
    consistency: WriteConsistency,
}

struct AppState {
    counter: CassandraCounter,
    counter_id: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env().add_directive("info".parse()?),
        )
        .init();

    let args = Args::parse();
    let config = AppConfig::from_file("config")?;
    let state = Arc::new(AppState {
        counter: CassandraCounter::connect(args.consistency).await?,
        counter_id: env::var("CASSANDRA_COUNTER_ID").unwrap_or_else(|_| "web-counter".into()),
    });

    let app = Router::new()
        .route("/inc", post(increment_counter))
        .route("/count", get(get_count))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(config.server_address()).await?;
    info!(address = %listener.local_addr()?, consistency = ?args.consistency.as_cql(), "HTTP server listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn increment_counter(
    State(state): State<Arc<AppState>>,
) -> Result<String, (StatusCode, String)> {
    state
        .counter
        .increment(&state.counter_id)
        .await
        .map_err(internal_error)?;
    response_count(&state).await
}

async fn get_count(State(state): State<Arc<AppState>>) -> Result<String, (StatusCode, String)> {
    response_count(&state).await
}

async fn response_count(state: &AppState) -> Result<String, (StatusCode, String)> {
    state
        .counter
        .count(&state.counter_id)
        .await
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
