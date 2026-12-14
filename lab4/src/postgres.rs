use anyhow::{Context, Result};
use deadpool_postgres::{Manager, Pool};
use std::env;
use tokio_postgres::{Config, IsolationLevel, NoTls};

pub const USER_ID: i32 = 1;
pub const READ_COUNTER: &str = "SELECT counter FROM user_counter WHERE user_id = $1";
pub const INCREMENT: &str =
    "UPDATE user_counter SET counter = counter + 1 WHERE user_id = $1 RETURNING counter";

pub fn pool_from_environment(url_variable: &str, max_size: usize) -> Result<Pool> {
    let config = env::var(url_variable)
        .with_context(|| format!("{url_variable} must point to the PostgreSQL database"))?
        .parse::<Config>()
        .with_context(|| format!("invalid {url_variable}"))?;
    Ok(Pool::builder(Manager::new(config, NoTls))
        .max_size(max_size)
        .build()?)
}

#[derive(Clone)]
pub struct PostgresCounter {
    pool: Pool,
}

impl PostgresCounter {
    pub async fn from_environment() -> Result<Self> {
        let counter = Self {
            pool: pool_from_environment("DATABASE_URL", 10)?,
        };
        counter
            .count()
            .await
            .context("cannot read the counter at startup. See lab4/README.md for database setup")?;
        Ok(counter)
    }

    pub async fn increment(&self) -> Result<u32> {
        let mut client = self.pool.get().await?;
        let statement = client.prepare_cached(INCREMENT).await?;
        let transaction = client
            .build_transaction()
            .isolation_level(IsolationLevel::ReadCommitted)
            .start()
            .await?;
        let row = transaction.query_one(&statement, &[&USER_ID]).await?;
        let counter = u32::try_from(row.try_get::<_, i32>(0)?)?;
        transaction.commit().await?;
        Ok(counter)
    }

    pub async fn count(&self) -> Result<u32> {
        let client = self.pool.get().await?;
        let statement = client.prepare_cached(READ_COUNTER).await?;
        let row = client.query_one(&statement, &[&USER_ID]).await?;
        Ok(u32::try_from(row.try_get::<_, i32>(0)?)?)
    }
}
