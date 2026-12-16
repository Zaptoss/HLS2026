use adv_lab2::{
    RUN_ENV, Reconciliation, Run, Variant, pg_pool, progress, reconcile, target::Target,
};
use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use deadpool_postgres::Pool;
use http_body_util::{BodyExt, Empty};
use hyper::{Method, Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use mongodb::bson::oid::ObjectId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    env,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::UnixStream,
    time::{sleep, timeout},
};

const WORKERS: [i32; 7] = [1, 2, 4, 8, 16, 32, 64];
const POLL: Duration = Duration::from_millis(5);

#[derive(Parser)]
struct Args {
    #[arg(long, default_value_t = 1_000_000, value_parser = clap::value_parser!(i64).range(2..i64::MAX))]
    units: i64,
    #[arg(long, default_value_t = 3600)]
    timeout_seconds: u64,
    #[arg(long, default_value = "/results/separate-accounts/runs.jsonl")]
    output: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Find the fastest tested worker counts and run the six fault experiments.
    Matrix,
    /// Run one experiment and print the reconciled result.
    Single {
        #[arg(value_enum)]
        variant: Variant,
        #[arg(value_enum)]
        scenario: Scenario,
        #[arg(value_parser = clap::value_parser!(i32).range(1..=64))]
        workers: i32,
    },
    /// Check balances, outbox and receipts for the current run without modifying data.
    Reconcile {
        #[command(flatten)]
        run: Run,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum Scenario {
    Baseline,
    KillService,
    KillSource,
    KillTarget,
}

impl Scenario {
    fn victim(self, variant: Variant) -> &'static str {
        match self {
            Self::KillService => "coordinator",
            Self::KillSource => "source",
            Self::KillTarget => match variant {
                Variant::Pp => "target-pp",
                Variant::Pm => "target-pm",
            },
            Self::Baseline => unreachable!("baseline has no victim"),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Checkpoint {
    a: i64,
    b: i64,
    sum: i64,
    outbox_pending: i64,
}

#[derive(Deserialize, Serialize)]
struct Fault {
    victim: String,
    signal: String,
    exit_code: i64,
    kill_at_seconds: f64,
    recovery_seconds: f64,
    coordinator_restarted: bool,
    before_kill: Checkpoint,
    while_service_down: Option<Checkpoint>,
    #[serde(default)]
    balance_while_database_down: Option<i64>,
}

#[derive(Deserialize, Serialize)]
struct Record {
    run_id: String,
    started_unix_ms: u128,
    variant: Variant,
    scenario: Scenario,
    workers: i32,
    units: i64,
    units_per_operation: u8,
    #[serde(default)]
    separate_accounts: bool,
    elapsed_seconds: f64,
    units_per_second: f64,
    fault: Option<Fault>,
    reconciliation: Reconciliation,
}

struct Docker {
    project: String,
}

impl Docker {
    fn new() -> Self {
        Self {
            project: env::var("LAB_PROJECT").unwrap_or_else(|_| "adv-lab2-unit".into()),
        }
    }

    async fn call(&self, method: Method, service: &str, operation: &str) -> Result<Bytes> {
        let stream = UnixStream::connect("/var/run/docker.sock")
            .await
            .context("connect to Docker socket")?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        let request = Request::builder()
            .method(method)
            .uri(format!(
                "/containers/{}-{service}-1/{operation}",
                self.project
            ))
            .header("Host", "localhost")
            .body(Empty::<Bytes>::new())?;
        let response = sender.send_request(request).await?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        ensure!(
            status.is_success(),
            "Docker {service}/{operation}: {status} {}",
            String::from_utf8_lossy(&body)
        );
        Ok(body)
    }

    async fn running(&self, service: &str) -> Result<bool> {
        let body = self.call(Method::GET, service, "json").await?;
        let state: Value = serde_json::from_slice(&body)?;
        state["State"]["Running"]
            .as_bool()
            .context("missing Docker container state")
    }

    async fn start(&self, service: &str) -> Result<()> {
        self.call(Method::POST, service, "start").await?;
        Ok(())
    }

    async fn wait(&self, service: &str) -> Result<i64> {
        let result: Value =
            serde_json::from_slice(&self.call(Method::POST, service, "wait").await?)?;
        result["StatusCode"]
            .as_i64()
            .context("missing Docker exit code")
    }

    async fn sigkill(&self, service: &str) -> Result<i64> {
        self.call(Method::POST, service, "kill?signal=SIGKILL")
            .await?;
        let code = self.wait(service).await?;
        ensure!(
            code == 137,
            "{service}: expected exit 137 after SIGKILL, got {code}"
        );
        Ok(code)
    }
}

struct Benchmark {
    docker: Docker,
    source: Pool,
    units: i64,
    deadline: Duration,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let bench = Benchmark {
        docker: Docker::new(),
        source: pg_pool("SOURCE_URL", 2)?,
        units: args.units,
        deadline: Duration::from_secs(args.timeout_seconds),
    };
    match args.command {
        Command::Matrix => matrix(&bench, &args.output).await,
        Command::Single {
            variant,
            scenario,
            workers,
        } => {
            let record = bench.run(variant, scenario, workers).await?;
            println!("{}", serde_json::to_string_pretty(&record)?);
            Ok(())
        }
        Command::Reconcile { run } => {
            let target = Target::connect(run.variant, 1).await?;
            let result = reconcile(&bench.source, &target, &run).await?;
            println!("{}", serde_json::to_string_pretty(&result)?);
            Ok(())
        }
    }
}

async fn matrix(bench: &Benchmark, output: &Path) -> Result<()> {
    let existing = match fs::read_to_string(output) {
        Ok(contents) => contents
            .lines()
            .map(serde_json::from_str)
            .collect::<serde_json::Result<Vec<Record>>>()?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    ensure!(
        existing.iter().all(|record| record.units == bench.units
            && record.units_per_operation == 1
            && record.separate_accounts),
        "existing results use different transfer parameters or an older schema; choose another --output"
    );
    if let Some(parent) = output.parent().filter(|path| !path.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let mut records = existing;
    let mut file = OpenOptions::new().create(true).append(true).open(output)?;
    let variants = [Variant::Pp, Variant::Pm];
    let mut previous_times = [None; 2];
    let mut stopped = [false; 2];
    for count in WORKERS {
        for (index, variant) in variants.into_iter().enumerate() {
            if stopped[index] {
                continue;
            }
            let elapsed = record_once(
                bench,
                &mut records,
                &mut file,
                variant,
                Scenario::Baseline,
                count,
            )
            .await?;
            if previous_times[index].is_some_and(|previous| elapsed >= previous) {
                stopped[index] = true;
                eprintln!(
                    "{}: no speedup at {count} workers; ending worker search",
                    variant.name()
                );
            }
            previous_times[index] = Some(elapsed);
        }
    }
    for variant in variants {
        let optimal = records
            .iter()
            .filter(|record| record.variant == variant && record.scenario == Scenario::Baseline)
            .min_by(|first, second| first.elapsed_seconds.total_cmp(&second.elapsed_seconds))
            .context("missing baseline")?
            .workers;
        for scenario in [
            Scenario::KillService,
            Scenario::KillSource,
            Scenario::KillTarget,
        ] {
            record_once(bench, &mut records, &mut file, variant, scenario, optimal).await?;
        }
    }
    Ok(())
}

async fn record_once(
    bench: &Benchmark,
    records: &mut Vec<Record>,
    file: &mut fs::File,
    variant: Variant,
    scenario: Scenario,
    workers: i32,
) -> Result<f64> {
    if let Some(record) = records.iter().find(|record| {
        record.variant == variant && record.scenario == scenario && record.workers == workers
    }) {
        return Ok(record.elapsed_seconds);
    }
    let record = bench.run(variant, scenario, workers).await?;
    writeln!(file, "{}", serde_json::to_string(&record)?)?;
    file.sync_data()?;
    let elapsed = record.elapsed_seconds;
    records.push(record);
    Ok(elapsed)
}

impl Benchmark {
    async fn run(&self, variant: Variant, scenario: Scenario, workers: i32) -> Result<Record> {
        let label = format!("{} {scenario:?} {workers} worker(s)", variant.name());
        eprintln!("Starting {label}");
        let record = timeout(self.deadline, self.execute(variant, scenario, workers))
            .await
            .with_context(|| format!("{label}: timed out"))?
            .with_context(|| label.clone())?;
        eprintln!(
            "{label}: {:.3} s, {:.0} units/s, A={}, B={}",
            record.elapsed_seconds,
            record.units_per_second,
            record.reconciliation.a,
            record.reconciliation.b
        );
        Ok(record)
    }

    async fn execute(&self, variant: Variant, scenario: Scenario, workers: i32) -> Result<Record> {
        ensure!(
            !self.docker.running("coordinator").await?,
            "stop the previous coordinator before resetting data"
        );
        let target = Target::connect(variant, 2).await?;
        let run = Run {
            id: ObjectId::new().to_hex(),
            source_user_id: uuid::Uuid::now_v7(),
            target_user_id: uuid::Uuid::now_v7(),
            variant,
            units: self.units,
            workers,
        };
        target.create_account(&run.target_user_id, workers).await?;
        let mut client = self.source.get().await?;
        let tx = client.transaction().await?;
        tx.execute("DELETE FROM outbox", &[]).await?;
        tx.execute(
            "INSERT INTO accounts (user_id, balance) VALUES ($1, $2)",
            &[&run.source_user_id, &run.units],
        )
        .await?;
        tx.execute(
            "INSERT INTO outbox (worker_id) SELECT generate_series(0, $1 - 1)",
            &[&workers],
        )
        .await?;
        tx.commit().await?;
        drop(client);

        let config = format!(
            "RUN_ID={}\nSOURCE_USER_ID={}\nTARGET_USER_ID={}\nVARIANT={}\nUNITS={}\nWORKERS={}\n",
            run.id,
            run.source_user_id,
            run.target_user_id,
            run.variant.name(),
            run.units,
            run.workers,
        );
        let temporary = Path::new(RUN_ENV).with_extension("tmp");
        fs::write(&temporary, config)?;
        fs::rename(&temporary, RUN_ENV)?;

        let started_unix_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
        let started = Instant::now();
        self.docker.start("coordinator").await?;
        let fault = if scenario == Scenario::Baseline {
            None
        } else {
            Some(self.inject(&run, &target, scenario, started).await?)
        };
        let code = self.docker.wait("coordinator").await?;
        ensure!(
            code == 0,
            "coordinator exited with {code}; see docker compose logs coordinator"
        );
        let elapsed_seconds = started.elapsed().as_secs_f64();
        Ok(Record {
            run_id: run.id.clone(),
            started_unix_ms,
            variant,
            scenario,
            workers,
            units: run.units,
            units_per_operation: 1,
            separate_accounts: true,
            elapsed_seconds,
            units_per_second: run.units as f64 / elapsed_seconds,
            fault,
            reconciliation: reconcile(&self.source, &target, &run).await?,
        })
    }

    async fn inject(
        &self,
        run: &Run,
        target: &Target,
        scenario: Scenario,
        started: Instant,
    ) -> Result<Fault> {
        let before_kill = loop {
            let (a, outbox_pending) = progress(&self.source, &run.source_user_id).await?;
            if a <= run.units / 2 {
                let (b, _) = target.state(&run.target_user_id).await?;
                ensure!(
                    a > 0 || b < run.units,
                    "transfer already finished before SIGKILL"
                );
                break Checkpoint {
                    a,
                    b,
                    sum: a + b,
                    outbox_pending,
                };
            }
            sleep(POLL).await;
        };
        ensure!(
            self.docker.running("coordinator").await?,
            "coordinator already exited before SIGKILL",
        );
        let victim = scenario.victim(run.variant);
        let killed = Instant::now();
        let exit_code = self.docker.sigkill(victim).await?;

        let observed: Result<(Option<Checkpoint>, Option<i64>)> = async {
            Ok(match scenario {
                Scenario::KillService => {
                    let (a, outbox_pending) = progress(&self.source, &run.source_user_id).await?;
                    let (b, _) = target.state(&run.target_user_id).await?;
                    (
                        Some(Checkpoint {
                            a,
                            b,
                            sum: a + b,
                            outbox_pending,
                        }),
                        None,
                    )
                }
                Scenario::KillSource => (None, Some(target.state(&run.target_user_id).await?.0)),
                Scenario::KillTarget => (
                    None,
                    Some(progress(&self.source, &run.source_user_id).await?.0),
                ),
                Scenario::Baseline => unreachable!("baseline has no fault"),
            })
        }
        .await;

        self.docker.start(victim).await?;
        let (while_service_down, balance_while_database_down) = observed?;
        // A only decreases and B only increases. The surviving balance can
        // prove the transfer was still unfinished when the signal was sent.
        let unfinished = match scenario {
            Scenario::KillService => while_service_down
                .as_ref()
                .is_some_and(|state| state.a > 0 || state.b < run.units),
            Scenario::KillSource => balance_while_database_down.is_some_and(|b| b < run.units),
            Scenario::KillTarget => balance_while_database_down.is_some_and(|a| a > 0),
            Scenario::Baseline => unreachable!("baseline has no fault"),
        };
        ensure!(
            unfinished,
            "could not verify that the transfer was unfinished at SIGKILL"
        );
        match scenario {
            Scenario::KillSource => loop {
                if progress(&self.source, &run.source_user_id).await.is_ok() {
                    break;
                }
                sleep(POLL).await;
            },
            Scenario::KillTarget => loop {
                if target.state(&run.target_user_id).await.is_ok() {
                    break;
                }
                sleep(POLL).await;
            },
            _ => (),
        }
        Ok(Fault {
            victim: victim.into(),
            signal: "SIGKILL".into(),
            exit_code,
            kill_at_seconds: (killed - started).as_secs_f64(),
            recovery_seconds: killed.elapsed().as_secs_f64(),
            coordinator_restarted: scenario == Scenario::KillService,
            before_kill,
            while_service_down,
            balance_while_database_down,
        })
    }
}
