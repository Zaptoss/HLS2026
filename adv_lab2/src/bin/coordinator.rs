use adv_lab2::{Run, pg_pool, target::Target};
use anyhow::Result;
use clap::Parser;
use deadpool_postgres::Pool;
use std::{sync::Arc, time::Duration};
use tokio::{task::JoinSet, time::sleep};

#[derive(Parser)]
struct Args {
    #[command(flatten)]
    run: Run,
}

#[tokio::main]
async fn main() -> Result<()> {
    let Args { run } = Args::parse();
    let workers = usize::try_from(run.workers)?;
    let source = pg_pool("SOURCE_URL", workers)?;
    let target = Arc::new(Target::connect(run.variant, workers).await?);
    let run = Arc::new(run);
    println!("{} {} with {workers} workers", run.variant.name(), run.id);
    let mut tasks = JoinSet::new();
    for worker_id in 0..run.workers {
        tasks.spawn(worker(
            worker_id,
            source.clone(),
            target.clone(),
            run.clone(),
        ));
    }
    while let Some(result) = tasks.join_next().await {
        result?;
    }
    Ok(())
}

async fn worker(worker_id: i32, source: Pool, target: Arc<Target>, run: Arc<Run>) {
    let mut acknowledged = None;
    let mut failures = 0_u32;
    loop {
        match step(worker_id, acknowledged, &source, &target, &run).await {
            Ok(step) => {
                if failures > 0 {
                    println!("worker {worker_id} recovered after {failures} errors");
                    failures = 0;
                }
                if let Some(sequence) = step {
                    acknowledged = Some(sequence);
                } else {
                    return;
                }
            }
            Err(error) => {
                failures = failures.saturating_add(1);
                if failures == 1 || failures.is_multiple_of(20) {
                    eprintln!("worker {worker_id} attempt {failures}: {error:#}");
                }
                sleep(Duration::from_millis(25 << failures.min(5))).await;
            }
        }
    }
}

async fn step(
    worker_id: i32,
    acknowledged: Option<i64>,
    source: &Pool,
    target: &Target,
    run: &Run,
) -> Result<Option<i64>> {
    let client = source.get().await?;
    let next = client
        .prepare_cached("SELECT sequence FROM next_unit($1, $2, $3)")
        .await?;
    let row = client
        .query_one(&next, &[&worker_id, &acknowledged, &run.source_user_id])
        .await?;
    let sequence: Option<i64> = row.get("sequence");
    if let Some(sequence) = sequence {
        target
            .credit(&run.target_user_id, worker_id, sequence)
            .await?;
    }
    Ok(sequence)
}
