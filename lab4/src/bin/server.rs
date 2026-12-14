use anyhow::Result;
use axum::{
    Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use clap::{Parser, ValueEnum};
use lab4::{
    config::AppConfig,
    counter::{Counter, File, InMemory},
    hazelcast::HazelcastCounter,
    mongo::MongoCounter,
    postgres::PostgresCounter,
};
use std::sync::Arc;
use tracing::info;

#[derive(Parser)]
struct Args {
    #[arg(value_enum, default_value = "memory")]
    backend: Backend,
}

#[derive(Clone, ValueEnum)]
enum Backend {
    Memory,
    File,
    Postgres,
    Hazelcast,
    Mongodb,
}

#[derive(Clone)]
enum AppState {
    Local(Arc<dyn Counter>),
    Postgres(PostgresCounter),
    Hazelcast(Arc<HazelcastCounter>),
    Mongodb(MongoCounter),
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
    let state = match Args::parse().backend {
        Backend::Memory => AppState::Local(Arc::new(InMemory::default())),
        Backend::File => AppState::Local(Arc::new(File::from_environment())),
        Backend::Postgres => AppState::Postgres(PostgresCounter::from_environment().await?),
        Backend::Hazelcast => {
            let counter = tokio::task::spawn_blocking(HazelcastCounter::from_environment).await??;
            AppState::Hazelcast(Arc::new(counter))
        }
        Backend::Mongodb => AppState::Mongodb(MongoCounter::from_environment().await?),
    };

    let app = Router::new()
        .route("/inc", post(increment_counter))
        .route("/count", get(get_count))
        .with_state(state);

    let server_address = config.server_address();
    let listener = tokio::net::TcpListener::bind(&server_address).await?;
    info!("Server listening on http://{}", server_address);

    axum::serve(listener, app).await?;

    Ok(())
}

async fn increment_counter(State(state): State<AppState>) -> Result<String, (StatusCode, String)> {
    let result = match state {
        AppState::Local(counter) => counter.increment().map(i64::from),
        AppState::Postgres(counter) => counter.increment().await.map(i64::from),
        AppState::Hazelcast(counter) => counter.increment().await,
        AppState::Mongodb(counter) => counter.increment().await,
    };
    result
        .map(|count| count.to_string())
        .map_err(internal_error)
}

async fn get_count(State(state): State<AppState>) -> Result<String, (StatusCode, String)> {
    let result = match state {
        AppState::Local(counter) => counter.count().map(i64::from),
        AppState::Postgres(counter) => counter.count().await.map(i64::from),
        AppState::Hazelcast(counter) => counter.count().await,
        AppState::Mongodb(counter) => counter.count().await,
    };
    result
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
