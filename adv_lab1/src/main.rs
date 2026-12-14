mod hazelcast;

use anyhow::{Context, Result, bail};
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Query, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::StatusCode,
    routing::{get, post},
    serve::ListenerExt,
};
use deadpool_postgres::Pool;
use hazelcast::HazelcastCounter;
use serde::Deserialize;
use std::{env, sync::Arc};

const NEXT_COUNT: &str = "INSERT INTO user_counter (user_id, counter) VALUES ($1, 1)
    ON CONFLICT (user_id) DO UPDATE SET counter = user_counter.counter + 1
    RETURNING counter";
const READ_COUNT: &str = "SELECT counter FROM user_counter WHERE user_id = $1";
const CONNECTIONS: usize = 10;

#[derive(Clone)]
enum Counter {
    Postgres(Pool),
    Hazelcast(Arc<HazelcastCounter>),
}

impl Counter {
    async fn postgres_query(pool: &Pool, user_id: i64, sql: &str) -> Result<i64> {
        let client = pool.get().await?;
        let statement = client.prepare_cached(sql).await?;
        let row = client.query_opt(&statement, &[&user_id]).await?;
        Ok(row.map(|row| row.try_get(0)).transpose()?.unwrap_or(0))
    }
}

#[derive(Deserialize)]
struct User {
    user_id: i64,
}

type HttpResult = Result<String, (StatusCode, &'static str)>;

#[tokio::main]
async fn main() -> Result<()> {
    let backend = env::var("COUNTER_BACKEND").unwrap_or_else(|_| "postgres".into());
    let counter = match backend.as_str() {
        "postgres" => {
            let pool = lab3::postgres::pool_from_environment("DATABASE_URL", CONNECTIONS)?;
            drop(pool.get().await.context("connect to PostgreSQL")?);
            Counter::Postgres(pool)
        }
        "hazelcast" => {
            let counter = tokio::task::spawn_blocking(HazelcastCounter::from_environment).await??;
            Counter::Hazelcast(Arc::new(counter))
        }
        _ => bail!("unknown COUNTER_BACKEND {backend:?}"),
    };

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/inc", post(increment))
        .route("/count", get(count))
        .layer(DefaultBodyLimit::max(1024))
        .with_state(counter);
    let host = env::var("WEB_COUNTER_BIND_IP").unwrap_or_else(|_| "0.0.0.0".into());
    let port = env::var("WEB_COUNTER_PORT")
        .unwrap_or_else(|_| "3000".into())
        .parse::<u16>()
        .context("invalid WEB_COUNTER_PORT")?;
    let listener = tokio::net::TcpListener::bind((host.as_str(), port))
        .await
        .with_context(|| format!("bind the Web-counter to {host} on port {port}"))?;
    println!(
        "Rust Web-counter listening on {}, backend={backend}",
        listener.local_addr()?
    );
    let listener = listener.tap_io(|stream| {
        if let Err(error) = stream.set_nodelay(true) {
            eprintln!("Could not enable TCP_NODELAY: {error}");
        }
    });
    axum::serve(listener, app).await?;
    Ok(())
}

async fn increment(
    State(counter): State<Counter>,
    body: Result<Json<User>, JsonRejection>,
) -> HttpResult {
    let user_id = valid_user_id(body.map(|Json(user)| user))?;
    let result = match counter {
        Counter::Postgres(pool) => Counter::postgres_query(&pool, user_id, NEXT_COUNT).await,
        Counter::Hazelcast(counter) => counter.increment(user_id).await,
    };
    result
        .map(|count| count.to_string())
        .map_err(operation_failed)
}

async fn count(
    State(counter): State<Counter>,
    query: Result<Query<User>, QueryRejection>,
) -> HttpResult {
    let user_id = valid_user_id(query.map(|Query(user)| user))?;
    let result = match counter {
        Counter::Postgres(pool) => Counter::postgres_query(&pool, user_id, READ_COUNT).await,
        Counter::Hazelcast(counter) => counter.count(user_id).await,
    };
    result
        .map(|count| count.to_string())
        .map_err(operation_failed)
}

fn valid_user_id(
    user: Result<User, impl std::error::Error>,
) -> Result<i64, (StatusCode, &'static str)> {
    match user {
        Ok(user) if user.user_id > 0 => Ok(user.user_id),
        _ => Err((
            StatusCode::BAD_REQUEST,
            "user_id must be a positive 64-bit integer",
        )),
    }
}

fn operation_failed(error: anyhow::Error) -> (StatusCode, &'static str) {
    eprintln!("Counter operation failed: {error:#}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "counter operation failed",
    )
}
