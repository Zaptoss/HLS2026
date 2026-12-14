use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use lab4::mongo::{MongoCounter, connect};
use mongodb::{
    Client,
    bson::{doc, oid::ObjectId},
    options::Acknowledgment,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    process::Command,
    sync::{Barrier, Notify},
    task::JoinSet,
    time::{sleep, timeout},
};

const CLIENTS: usize = 10;
const INCREMENTS: usize = 10_000;
const TOTAL: usize = CLIENTS * INCREMENTS;
const KILL_AFTER: usize = 1_000;
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Parser)]
struct Args {
    /// Run one scenario. By default, run all four.
    #[arg(value_enum)]
    scenario: Option<Scenario>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Scenario {
    W1,
    Majority,
    W1Failover,
    MajorityFailover,
}

impl Scenario {
    fn write_concern(self) -> Acknowledgment {
        match self {
            Self::W1 | Self::W1Failover => Acknowledgment::Nodes(1),
            Self::Majority | Self::MajorityFailover => Acknowledgment::Majority,
        }
    }
}

#[derive(Default)]
struct Progress {
    completed: AtomicUsize,
    kill_ready: Notify,
}

#[derive(Default)]
struct Stats {
    acknowledged: usize,
    errors: usize,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let coordinator = connect().await?;
    let scenarios = match &args.scenario {
        Some(scenario) => std::slice::from_ref(scenario),
        None => Scenario::value_variants(),
    };
    for &scenario in scenarios {
        run_scenario(&coordinator, scenario)
            .await
            .with_context(|| format!("{scenario:?} benchmark failed"))?;
    }
    Ok(())
}

async fn run_scenario(coordinator: &Client, scenario: Scenario) -> Result<()> {
    wait_for_replica_set(coordinator).await?;
    let id = format!("bench-{}", ObjectId::new());
    let counter = MongoCounter::new(coordinator, id.clone(), scenario.write_concern());
    counter.initialize().await?;

    let mut counters = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        let client = connect().await?;
        client
            .database("admin")
            .run_command(doc! {"ping": 1})
            .await?;
        counters.push(MongoCounter::new(
            &client,
            id.clone(),
            scenario.write_concern(),
        ));
    }

    let progress = Arc::new(Progress::default());
    println!("\n{scenario:?} | {CLIENTS} clients x {INCREMENTS} increments | counter={id}");
    let (stats, elapsed, actual) =
        if matches!(scenario, Scenario::W1Failover | Scenario::MajorityFailover) {
            run_failover(coordinator, &counter, counters, progress).await?
        } else {
            let (stats, elapsed) = run_clients(counters, progress).await?;
            counter.commit_checkpoint().await?;
            (stats, elapsed, counter.count().await?)
        };
    let seconds = elapsed.as_secs_f64();
    println!(
        "{scenario:?} | {seconds:.3} s | {:.2} acknowledged/s | expected={TOTAL} | acknowledged={} | errors={} | majority count={actual} | acknowledged minus count={}",
        stats.acknowledged as f64 / seconds,
        stats.acknowledged,
        stats.errors,
        stats.acknowledged as i64 - actual,
    );
    ensure!(
        stats.errors == 0,
        "{} increments finished with a driver error",
        stats.errors
    );
    match scenario {
        Scenario::W1Failover => ensure!(
            (0..=TOTAL as i64).contains(&actual),
            "unexpected counter value"
        ),
        _ => ensure!(
            actual == TOTAL as i64,
            "expected {TOTAL} increments, found {actual}"
        ),
    }
    Ok(())
}

async fn run_clients(
    counters: Vec<MongoCounter>,
    progress: Arc<Progress>,
) -> Result<(Stats, Duration)> {
    let barrier = Arc::new(Barrier::new(CLIENTS + 1));
    let mut clients = JoinSet::new();
    for (index, counter) in counters.into_iter().enumerate() {
        let barrier = Arc::clone(&barrier);
        let progress = Arc::clone(&progress);
        clients.spawn(async move {
            barrier.wait().await;
            let mut stats = Stats::default();
            for _ in 0..INCREMENTS {
                match counter.increment().await {
                    Ok(_) => stats.acknowledged += 1,
                    Err(error) => {
                        if stats.errors == 0 {
                            eprintln!("Client {} first error: {error:#}", index + 1);
                        }
                        stats.errors += 1;
                    }
                }
                if progress.completed.fetch_add(1, Ordering::Relaxed) + 1 == KILL_AFTER {
                    progress.kill_ready.notify_one();
                }
            }
            stats
        });
    }
    let started = Instant::now();
    barrier.wait().await;

    let mut total = Stats::default();
    while let Some(stats) = clients.join_next().await {
        let stats = stats.context("benchmark client task failed")?;
        total.acknowledged += stats.acknowledged;
        total.errors += stats.errors;
    }
    Ok((total, started.elapsed()))
}

async fn run_failover(
    coordinator: &Client,
    counter: &MongoCounter,
    counters: Vec<MongoCounter>,
    progress: Arc<Progress>,
) -> Result<(Stats, Duration, i64)> {
    let old_primary = primary(coordinator).await?;
    let service = match old_primary.as_str() {
        "localhost:27017" => "mongo-1",
        "localhost:27018" => "mongo-2",
        "localhost:27019" => "mongo-3",
        _ => anyhow::bail!("unexpected Compose replica member {old_primary}"),
    };
    println!("Initial PRIMARY {old_primary} ({service})");

    let observe_failover = async {
        timeout(RECOVERY_TIMEOUT, progress.kill_ready.notified())
            .await
            .context("workload did not reach the fault trigger")?;
        let fault = Instant::now();
        println!("Stopping {service} with SIGKILL after at least {KILL_AFTER} completed requests");
        compose(&["kill", "-s", "SIGKILL", service]).await?;
        let completed = progress.completed.load(Ordering::Relaxed);
        ensure!(
            completed < TOTAL,
            "workload completed before the primary stopped"
        );

        let new_primary = timeout(RECOVERY_TIMEOUT, async {
            loop {
                if let Ok(address) = primary(coordinator).await
                    && address != old_primary
                {
                    break address;
                }
                sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .context("no replacement PRIMARY was detected")?;
        println!(
            "New PRIMARY {new_primary} after {:.3} s",
            fault.elapsed().as_secs_f64()
        );
        Ok(())
    };
    let run = async {
        let ((stats, elapsed), ()) = tokio::try_join!(
            run_clients(counters, Arc::clone(&progress)),
            observe_failover
        )?;
        counter.commit_checkpoint().await?;
        let actual = counter.count().await?;
        println!("Majority count with {service} still offline: {actual}");
        Ok((stats, elapsed, actual))
    }
    .await;
    let restored = async {
        compose(&["start", service]).await?;
        wait_for_replica_set(coordinator).await?;
        println!("Restored {service}; all three members are online");
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let result = match run {
        Ok(benchmark) => benchmark,
        Err(error) => {
            if let Err(restore_error) = restored {
                eprintln!("Could not restore {service}: {restore_error:#}");
            }
            return Err(error);
        }
    };
    restored?;
    Ok(result)
}

async fn compose(args: &[&str]) -> Result<()> {
    let status = Command::new("docker")
        .arg("compose")
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .await
        .context("cannot run Docker Compose")?;
    ensure!(
        status.success(),
        "docker compose {} exited with {status}",
        args.join(" ")
    );
    Ok(())
}

async fn primary(client: &Client) -> Result<String> {
    let hello = client
        .database("admin")
        .run_command(doc! {"hello": 1})
        .await?;
    ensure!(hello.get_bool("isWritablePrimary")?, "no writable PRIMARY");
    Ok(hello.get_str("me")?.to_owned())
}

async fn wait_for_replica_set(client: &Client) -> Result<()> {
    timeout(RECOVERY_TIMEOUT, async {
        loop {
            let status = client
                .database("admin")
                .run_command(doc! {"replSetGetStatus": 1})
                .await?;
            let states: Vec<_> = status
                .get_array("members")?
                .iter()
                .filter_map(|member| member.as_document()?.get_str("stateStr").ok())
                .collect();
            if states.len() == 3
                && states.iter().filter(|&&state| state == "PRIMARY").count() == 1
                && states.iter().filter(|&&state| state == "SECONDARY").count() == 2
            {
                return Ok(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .context("expected one PRIMARY and two SECONDARY members")?
}
