use anyhow::{Context, Result};
use clap::ValueEnum;
use scylla::{
    client::{session::Session, session_builder::SessionBuilder},
    policies::retry::FallthroughRetryPolicy,
    statement::{Consistency, prepared::PreparedStatement},
    value::Counter,
};
use std::{env, sync::Arc};

#[derive(Clone, Copy, ValueEnum)]
pub enum WriteConsistency {
    One,
    Quorum,
}

impl WriteConsistency {
    pub fn as_cql(self) -> Consistency {
        match self {
            Self::One => Consistency::One,
            Self::Quorum => Consistency::Quorum,
        }
    }
}

pub struct CassandraCounter {
    session: Session,
    increment: PreparedStatement,
    read: PreparedStatement,
}

impl CassandraCounter {
    pub async fn connect(consistency: WriteConsistency) -> Result<Self> {
        let nodes = env::var("CASSANDRA_NODES")
            .unwrap_or_else(|_| "172.30.50.11:9042,172.30.50.12:9042,172.30.50.13:9042".into());
        let session = SessionBuilder::new()
            .known_nodes(nodes.split(',').map(str::trim))
            .build()
            .await
            .context("connecting to Cassandra")?;

        let mut increment = session
            .prepare("UPDATE lab5_rf3.likes SET likes = likes + 1 WHERE counter_id = ?")
            .await
            .context("preparing counter increment")?;
        increment.set_consistency(consistency.as_cql());
        increment.set_is_idempotent(false);
        increment.set_retry_policy(Some(Arc::new(FallthroughRetryPolicy)));

        let mut read = session
            .prepare("SELECT likes FROM lab5_rf3.likes WHERE counter_id = ?")
            .await
            .context("preparing counter read")?;
        read.set_consistency(Consistency::All);
        read.set_is_idempotent(true);

        Ok(Self {
            session,
            increment,
            read,
        })
    }

    pub async fn increment(&self, counter_id: &str) -> Result<()> {
        self.session
            .execute_unpaged(&self.increment, (counter_id,))
            .await
            .context("incrementing Cassandra counter")?;
        Ok(())
    }

    pub async fn count(&self, counter_id: &str) -> Result<i64> {
        let result = self
            .session
            .execute_unpaged(&self.read, (counter_id,))
            .await
            .context("reading Cassandra counter")?
            .into_rows_result()?;
        Ok(result
            .maybe_first_row::<(Option<Counter>,)>()?
            .and_then(|(value,)| value)
            .map(|Counter(value)| value)
            .unwrap_or_default())
    }
}
