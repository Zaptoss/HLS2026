use anyhow::{Context, Result, ensure};
use clap::{Args, ValueEnum};
use deadpool_postgres::{Manager, Pool};
use serde::{Deserialize, Serialize};
use std::{env, time::Duration};
use tokio_postgres::NoTls;

pub mod target;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Variant {
    Pp,
    Pm,
}

impl Variant {
    pub fn name(self) -> &'static str {
        match self {
            Self::Pp => "pp",
            Self::Pm => "pm",
        }
    }
}

pub const RUN_ENV: &str = "/run/adv-lab2/run.env";

#[derive(Args)]
pub struct Run {
    #[arg(long = "run-id", env = "RUN_ID")]
    pub id: String,
    #[arg(long, env)]
    pub source_user_id: uuid::Uuid,
    #[arg(long, env)]
    pub target_user_id: uuid::Uuid,
    #[arg(long, env, value_enum)]
    pub variant: Variant,
    #[arg(long, env, value_parser = clap::value_parser!(i64).range(2..i64::MAX))]
    pub units: i64,
    #[arg(long, env, value_parser = clap::value_parser!(i32).range(1..=64))]
    pub workers: i32,
}

pub fn pg_pool(variable: &str, size: usize) -> Result<Pool> {
    let mut config: tokio_postgres::Config = env::var(variable)
        .with_context(|| format!("set {variable}"))?
        .parse()
        .with_context(|| format!("invalid {variable}"))?;
    config.connect_timeout(Duration::from_secs(2));
    Ok(Pool::builder(Manager::new(config, NoTls))
        .max_size(size)
        .build()?)
}

pub async fn progress(source: &Pool, source_user_id: &uuid::Uuid) -> Result<(i64, i64)> {
    let row = source
        .get()
        .await?
        .query_one(
            "SELECT a.balance, (SELECT count(*) FROM outbox WHERE pending) AS pending
         FROM accounts AS a WHERE a.user_id = $1",
            &[source_user_id],
        )
        .await?;
    Ok((row.get("balance"), row.get("pending")))
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Reconciliation {
    pub a: i64,
    pub b: i64,
    pub sum: i64,
    pub outbox_pending: i64,
    pub receipt_units: i64,
}

pub async fn reconcile(
    source: &Pool,
    target: &target::Target,
    run: &Run,
) -> Result<Reconciliation> {
    let (a, outbox_pending) = progress(source, &run.source_user_id).await?;
    let (b, credited) = target.state(&run.target_user_id).await?;
    let last_sequences: Vec<i64> = source
        .get()
        .await?
        .query("SELECT last_sequence FROM outbox ORDER BY worker_id", &[])
        .await?
        .iter()
        .map(|row| row.get("last_sequence"))
        .collect();
    ensure!(
        last_sequences == credited && last_sequences.len() == usize::try_from(run.workers)?,
        "source issuance does not match target receipts by worker"
    );
    let receipt_units = credited.iter().sum();
    let result = Reconciliation {
        a,
        b,
        sum: a + b,
        outbox_pending,
        receipt_units,
    };
    ensure!(
        a == 0
            && b == run.units
            && result.sum == run.units
            && outbox_pending == 0
            && receipt_units == run.units,
        "reconciliation failed for {}: {result:?}",
        run.id
    );
    Ok(result)
}
