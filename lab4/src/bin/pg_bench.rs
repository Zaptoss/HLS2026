use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use deadpool_postgres::{Client, Manager, Pool, Transaction};
use std::{
    env,
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::sleep};
use tokio_postgres::{Error, IsolationLevel, NoTls, Statement, error::SqlState};

const WORKERS: usize = 10;
const INCREMENTS_PER_WORKER: usize = 10_000;
const TOTAL: usize = WORKERS * INCREMENTS_PER_WORKER;
const USER_ID: i32 = 1;

const READ_COUNTER: &str = "SELECT counter FROM user_counter WHERE user_id = $1";
const INCREMENT: &str =
    "UPDATE user_counter SET counter = counter + 1 WHERE user_id = $1 RETURNING counter";
const READ_LOCKED_COUNTER: &str = "SELECT counter FROM user_counter WHERE user_id = $1 FOR UPDATE";
const WRITE_COUNTER: &str =
    "UPDATE user_counter SET counter = $2 WHERE user_id = $1 RETURNING counter";
const READ_VERSIONED_COUNTER: &str = "SELECT counter, version FROM user_counter WHERE user_id = $1";
const WRITE_VERSIONED_COUNTER: &str = "UPDATE user_counter
    SET counter = $2, version = version + 1 WHERE user_id = $1 AND version = $3";

#[derive(Parser)]
struct Args {
    /// Run one scenario. By default, run all scenarios.
    #[arg(value_enum)]
    scenario: Option<Scenario>,

    /// Maximum random pause before each increment in milliseconds. Set to 0 to disable.
    #[arg(long, default_value_t = 5)]
    jitter_ms: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Scenario {
    LostUpdate,
    SerializableNoRetry,
    Serializable,
    InPlace,
    RowLock,
    Optimistic,
}

impl Scenario {
    fn isolation(self) -> IsolationLevel {
        match self {
            Self::Serializable | Self::SerializableNoRetry => IsolationLevel::Serializable,
            _ => IsolationLevel::ReadCommitted,
        }
    }
}

enum PreparedUpdate {
    InPlace(Statement),
    ReadWrite { read: Statement, write: Statement },
    Optimistic { read: Statement, write: Statement },
}

impl PreparedUpdate {
    async fn prepare(client: &Client, scenario: Scenario) -> Result<Self, Error> {
        let update = match scenario {
            Scenario::InPlace => Self::InPlace(client.prepare_cached(INCREMENT).await?),
            Scenario::Optimistic => Self::Optimistic {
                read: client.prepare_cached(READ_VERSIONED_COUNTER).await?,
                write: client.prepare_cached(WRITE_VERSIONED_COUNTER).await?,
            },

            _ => {
                let read_sql = if scenario == Scenario::RowLock {
                    READ_LOCKED_COUNTER
                } else {
                    READ_COUNTER
                };
                Self::ReadWrite {
                    read: client.prepare_cached(read_sql).await?,
                    write: client.prepare_cached(WRITE_COUNTER).await?,
                }
            }
        };
        Ok(update)
    }

    async fn execute(&self, transaction: &Transaction<'_>) -> Result<bool, Error> {
        match self {
            Self::InPlace(statement) => {
                transaction.query_one(statement, &[&USER_ID]).await?;
                Ok(true)
            }
            Self::ReadWrite { read, write } => {
                let row = transaction.query_one(read, &[&USER_ID]).await?;
                let counter = row.try_get::<_, i32>("counter")? + 1;
                transaction.query_one(write, &[&USER_ID, &counter]).await?;
                Ok(true)
            }
            Self::Optimistic { read, write } => {
                let row = transaction.query_one(read, &[&USER_ID]).await?;
                let counter = row.try_get::<_, i32>("counter")? + 1;
                let version: i32 = row.try_get("version")?;
                let rows = transaction
                    .execute(write, &[&USER_ID, &counter, &version])
                    .await?;
                Ok(rows == 1)
            }
        }
    }
}

#[derive(Default)]
struct Stats {
    commits: usize,
    conflicts: usize,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let config = env::var("BENCH_DATABASE_URL")
        .context("BENCH_DATABASE_URL must point to the benchmark database")?
        .parse()
        .context("invalid BENCH_DATABASE_URL")?;
    let pool = Pool::builder(Manager::new(config, NoTls))
        .max_size(WORKERS + 1)
        .build()?;
    let coordinator = pool
        .get()
        .await
        .context("cannot connect to the benchmark database")?;
    let lock = coordinator
        .query_one("SELECT pg_try_advisory_lock(28192, 2)", &[])
        .await?;
    ensure!(
        lock.try_get::<_, bool>(0)?,
        "another benchmark is already running"
    );
    let scenarios = match args.scenario.as_ref() {
        Some(scenario) => std::slice::from_ref(scenario),
        None => Scenario::value_variants(),
    };
    println!("{WORKERS} clients x {INCREMENTS_PER_WORKER} increments per scenario");
    println!("Maximum pause before each increment: {} ms", args.jitter_ms);
    println!(
        "{:<24} {:>11} {:>11} {:>10} {:>11} {:>10} {:>10}",
        "Scenario", "Time (s)", "Commit/s", "Commits", "Conflicts", "Counter", "Version",
    );
    for &scenario in scenarios {
        run_scenario(&pool, &coordinator, scenario, args.jitter_ms).await?;
    }
    Ok(())
}

async fn run_scenario(
    pool: &Pool,
    coordinator: &Client,
    scenario: Scenario,
    jitter_ms: u32,
) -> Result<()> {
    let reset_rows = coordinator
        .execute(
            "UPDATE user_counter SET counter = 0, version = 0 WHERE user_id = $1",
            &[&USER_ID],
        )
        .await
        .context("cannot reset the benchmark counter. See lab4/README.md for database setup")?;
    ensure!(
        reset_rows == 1,
        "benchmark counter row is missing. See lab4/README.md for database setup"
    );

    let mut clients = Vec::with_capacity(WORKERS);
    for _ in 0..WORKERS {
        let client = pool.get().await?;
        let update = PreparedUpdate::prepare(&client, scenario).await?;
        clients.push((client, update));
    }

    let mut workers = JoinSet::new();
    let started = Instant::now();
    for (mut client, update) in clients {
        workers.spawn(async move { run_worker(&mut client, &update, scenario, jitter_ms).await });
    }

    let mut total = Stats::default();
    while let Some(result) = workers.join_next().await {
        let stats = result?.with_context(|| format!("{scenario:?} worker failed"))?;
        total.commits += stats.commits;
        total.conflicts += stats.conflicts;
    }
    let seconds = started.elapsed().as_secs_f64();

    let row = coordinator
        .query_one(READ_VERSIONED_COUNTER, &[&USER_ID])
        .await?;
    let counter = usize::try_from(row.try_get::<_, i32>("counter")?)?;
    let version = usize::try_from(row.try_get::<_, i32>("version")?)?;
    let throughput = total.commits as f64 / seconds;
    let name = scenario
        .to_possible_value()
        .context("missing scenario name")?;
    println!(
        "{:<24} {:>11.3} {:>11.2} {:>10} {:>11} {:>10} {:>10}",
        name.get_name(),
        seconds,
        throughput,
        total.commits,
        total.conflicts,
        counter,
        version,
    );

    if scenario == Scenario::SerializableNoRetry {
        ensure!(
            total.commits + total.conflicts == TOTAL,
            "unexpected attempt count"
        );
    } else {
        ensure!(total.commits == TOTAL, "expected {TOTAL} committed updates");
    }
    if scenario == Scenario::LostUpdate {
        ensure!(
            (1..=total.commits).contains(&counter),
            "unexpected lost-update counter"
        );
    } else {
        ensure!(
            counter == total.commits,
            "counter must match committed updates"
        );
    }
    let expected_version = if scenario == Scenario::Optimistic {
        TOTAL
    } else {
        0
    };
    ensure!(
        version == expected_version,
        "expected version {expected_version}"
    );
    Ok(())
}

async fn run_worker(
    client: &mut Client,
    update: &PreparedUpdate,
    scenario: Scenario,
    jitter_ms: u32,
) -> Result<Stats> {
    let mut stats = Stats::default();
    for _ in 0..INCREMENTS_PER_WORKER {
        if jitter_ms > 0 {
            let delay_ms = rand::random_range(1..=jitter_ms);
            sleep(Duration::from_millis(u64::from(delay_ms))).await;
        }
        loop {
            match attempt_increment(client, update, scenario.isolation()).await {
                Ok(true) => {
                    stats.commits += 1;
                    break;
                }
                Ok(false) => stats.conflicts += 1,
                Err(error) if error.code() == Some(&SqlState::T_R_SERIALIZATION_FAILURE) => {
                    stats.conflicts += 1;
                    if scenario == Scenario::SerializableNoRetry {
                        break;
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(stats)
}

async fn attempt_increment(
    client: &mut Client,
    update: &PreparedUpdate,
    isolation: IsolationLevel,
) -> Result<bool, Error> {
    let transaction = client
        .build_transaction()
        .isolation_level(isolation)
        .start()
        .await?;
    match update.execute(&transaction).await {
        Ok(true) => {
            transaction.commit().await?;
            Ok(true)
        }
        Ok(false) => {
            transaction.rollback().await?;
            Ok(false)
        }
        Err(error) => {
            transaction.rollback().await?;
            Err(error)
        }
    }
}
