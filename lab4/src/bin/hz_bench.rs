use anyhow::{Context, Result, anyhow, ensure};
use clap::{Parser, ValueEnum};
use lab4::hazelcast::{AtomicLong, Client, ClientConfig};
use std::{thread, time::Instant};

const WORKERS: usize = 10;
const INCREMENTS: usize = 10_000;
const TOTAL: i64 = (WORKERS * INCREMENTS) as i64;
const MAP: &str = "lab3-counters";

#[derive(Parser)]
struct Args {
    /// Run one scenario. The default runs all scenarios.
    #[arg(value_enum)]
    scenario: Option<Scenario>,

    /// Run the three IMap scenarios.
    #[arg(long, conflicts_with = "scenario")]
    maps_only: bool,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Scenario {
    Unlocked,
    Pessimistic,
    Optimistic,
    AtomicLong,
}

enum Workload {
    Unlocked(i64),
    Pessimistic(i64),
    Optimistic(i64),
    AtomicLong(AtomicLong),
}

impl Workload {
    fn prepare(client: &mut Client, scenario: Scenario) -> Result<Self> {
        let mut bytes = [0; 8];
        getrandom::fill(&mut bytes)
            .map_err(|error| anyhow!("cannot generate benchmark ID: {error}"))?;
        let key = i64::from_be_bytes(bytes);
        let workload = match scenario {
            Scenario::Unlocked => Self::Unlocked(key),
            Scenario::Pessimistic => Self::Pessimistic(key),
            Scenario::Optimistic => Self::Optimistic(key),
            Scenario::AtomicLong => {
                let counter = client.atomic_long(&format!("bench-{:016x}", key as u64))?;
                ensure!(
                    client.atomic_get(&counter)? == 0,
                    "benchmark counter already exists"
                );
                return Ok(Self::AtomicLong(counter));
            }
        };
        client.map_put(MAP, key, 0)?;
        Ok(workload)
    }

    fn count(&self, client: &mut Client) -> Result<i64> {
        match self {
            Self::Unlocked(key) | Self::Pessimistic(key) | Self::Optimistic(key) => {
                read_map(client, *key)
            }
            Self::AtomicLong(counter) => client.atomic_get(counter),
        }
    }

    fn run(&self, mut client: Client) -> Result<usize> {
        let mut conflicts = 0;
        for _ in 0..INCREMENTS {
            match self {
                Self::Unlocked(key) => put_increment(&mut client, *key)?,
                Self::Pessimistic(key) => {
                    client.with_map_lock(MAP, *key, |client| put_increment(client, *key))?;
                }
                Self::Optimistic(key) => loop {
                    let previous = read_map(&mut client, *key)?;
                    if client.map_replace(MAP, *key, previous, previous + 1)? {
                        break;
                    }
                    conflicts += 1;
                },
                Self::AtomicLong(counter) => {
                    client.atomic_increment(counter)?;
                }
            }
        }
        Ok(conflicts)
    }
}

fn read_map(client: &mut Client, key: i64) -> Result<i64> {
    client
        .map_get(MAP, key)?
        .context("missing benchmark map entry")
}

fn put_increment(client: &mut Client, key: i64) -> Result<()> {
    let previous = read_map(client, key)?;
    client.map_put(MAP, key, previous + 1)
}

fn main() -> Result<()> {
    let args = Args::parse();
    let config = ClientConfig::from_environment()?;
    let scenarios = match args.scenario.as_ref() {
        Some(scenario) => std::slice::from_ref(scenario),
        None if args.maps_only => &[
            Scenario::Unlocked,
            Scenario::Pessimistic,
            Scenario::Optimistic,
        ],
        None => Scenario::value_variants(),
    };

    println!("{WORKERS} threads x {INCREMENTS} increments per scenario");
    println!(
        "{:<15} {:>10} {:>14} {:>10} {:>10} {:>10}",
        "Scenario", "Time (s)", "Increments/s", "Counter", "Lost", "CAS retries",
    );
    for &scenario in scenarios {
        run_scenario(&config, scenario)
            .with_context(|| format!("{scenario:?} benchmark failed"))?;
    }
    Ok(())
}

fn run_scenario(config: &ClientConfig, scenario: Scenario) -> Result<()> {
    let workload = {
        let mut setup = config.connect()?;
        Workload::prepare(&mut setup, scenario)?
    };
    let clients = (0..WORKERS)
        .map(|_| config.connect())
        .collect::<Result<Vec<_>>>()?;
    let (seconds, conflicts) = thread::scope(|scope| -> Result<_> {
        let mut threads = Vec::with_capacity(WORKERS);
        let started = Instant::now();
        for client in clients {
            let workload = &workload;
            threads.push(scope.spawn(move || workload.run(client)));
        }

        let mut conflicts = 0;
        for worker in threads {
            conflicts += worker
                .join()
                .map_err(|_| anyhow!("benchmark worker panicked"))??;
        }
        Ok((started.elapsed().as_secs_f64(), conflicts))
    })?;

    let final_count = workload.count(&mut config.connect()?)?;
    let throughput = TOTAL as f64 / seconds;
    let lost = TOTAL - final_count;
    let name = scenario
        .to_possible_value()
        .context("missing scenario name")?;
    println!(
        "{:<15} {:>10.3} {:>14.2} {final_count:>10} {lost:>10} {conflicts:>10}",
        name.get_name(),
        seconds,
        throughput,
    );
    match scenario {
        Scenario::Unlocked => ensure!((1..=TOTAL).contains(&final_count), "unexpected IMap count"),
        _ => ensure!(
            final_count == TOTAL,
            "expected {TOTAL} increments, got {final_count}"
        ),
    }
    Ok(())
}
