use anyhow::{Context, Result, ensure};
use clap::Parser;
use lab5::cassandra::{CassandraCounter, WriteConsistency};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Barrier, task::JoinSet, time::Instant};

const CLIENTS: usize = 10;
const INCREMENTS: usize = 10_000;

#[derive(Parser)]
struct Args {
    #[arg(value_enum)]
    consistency: Option<WriteConsistency>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let scenarios = match Args::parse().consistency {
        Some(level) => vec![level],
        None => vec![WriteConsistency::One, WriteConsistency::Quorum],
    };

    println!("Clients: {CLIENTS}, increments per client: {INCREMENTS}, final read: ALL");
    println!("Level   | Time (s) | Ack/s    | Ack    | Errors | Expected | Actual");
    let mut all_valid = true;
    for level in scenarios {
        all_valid &= run(level).await?;
    }
    ensure!(all_valid, "counter verification failed");
    Ok(())
}

async fn run(level: WriteConsistency) -> Result<bool> {
    let counter_id = format!(
        "bench-{}-{}-{:?}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
        level.as_cql()
    );

    let mut clients = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        clients.push(Arc::new(CassandraCounter::connect(level).await?));
    }
    let verifier = Arc::clone(&clients[0]);
    ensure!(
        verifier.count(&counter_id).await? == 0,
        "counter already exists"
    );

    let start = Arc::new(Barrier::new(CLIENTS + 1));
    let mut workers = JoinSet::new();
    for (index, client) in clients.into_iter().enumerate() {
        let start = Arc::clone(&start);
        let counter_id = counter_id.clone();
        workers.spawn(async move {
            start.wait().await;
            let mut acknowledged = 0;
            let mut first_error = None;
            for _ in 0..INCREMENTS {
                match client.increment(&counter_id).await {
                    Ok(()) => acknowledged += 1,
                    Err(error) => {
                        first_error.get_or_insert(error);
                    }
                }
            }
            if let Some(error) = first_error {
                eprintln!("Client {}: {error:#}", index + 1);
            }
            acknowledged
        });
    }

    let began = Instant::now();
    start.wait().await;
    let mut acknowledged = 0;
    while let Some(worker) = workers.join_next().await {
        acknowledged += worker.context("benchmark worker failed")?;
    }
    let seconds = began.elapsed().as_secs_f64();
    let actual = verifier.count(&counter_id).await?;
    let expected = CLIENTS * INCREMENTS;
    let errors = expected - acknowledged;
    println!(
        "{:<7} | {:>8.3} | {:>8.2} | {:>6} | {:>6} | {:>8} | {:>6}",
        format!("{:?}", level.as_cql()),
        seconds,
        acknowledged as f64 / seconds,
        acknowledged,
        errors,
        expected,
        actual
    );
    Ok(errors == 0 && actual == expected as i64)
}
