use crate::CONNECTIONS;
use anyhow::{Context, Result, anyhow};
use lab3::hazelcast::{Client, ClientConfig};
use std::{
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};
use tokio::{sync::Semaphore, task::spawn_blocking};

const MAP: &str = "user-counters";

pub struct HazelcastCounter {
    config: ClientConfig,
    idle: Mutex<Vec<Client>>,
    permits: Arc<Semaphore>,
}

impl HazelcastCounter {
    pub fn from_environment() -> Result<Self> {
        let config = ClientConfig::from_environment()?;
        let client = config.connect()?;
        Ok(Self {
            config,
            idle: Mutex::new(vec![client]),
            permits: Arc::new(Semaphore::new(CONNECTIONS)),
        })
    }

    pub async fn increment(self: Arc<Self>, user_id: i64) -> Result<i64> {
        self.with_client(move |client| {
            let mut current = client.map_get(MAP, user_id)?;
            loop {
                if let Some(value) = current {
                    let next = value.checked_add(1).context("counter overflow")?;
                    if client.map_replace(MAP, user_id, value, next)? {
                        return Ok(next);
                    }
                    thread::sleep(Duration::from_micros(rand::random_range(100..=600)));
                    current = client.map_get(MAP, user_id)?;
                } else {
                    current = client.map_put_if_absent(MAP, user_id, 1)?;
                    if current.is_none() {
                        return Ok(1);
                    }
                }
            }
        })
        .await
    }

    pub async fn count(self: Arc<Self>, user_id: i64) -> Result<i64> {
        self.with_client(move |client| Ok(client.map_get(MAP, user_id)?.unwrap_or(0)))
            .await
    }

    async fn with_client(
        self: Arc<Self>,
        action: impl FnOnce(&mut Client) -> Result<i64> + Send + 'static,
    ) -> Result<i64> {
        let permit = Arc::clone(&self.permits).acquire_owned().await?;
        spawn_blocking(move || {
            let _permit = permit;
            let idle = self
                .idle
                .lock()
                .map_err(|_| anyhow!("Hazelcast pool mutex poisoned"))?
                .pop();
            let mut client = match idle {
                Some(client) => client,
                None => self.config.connect()?,
            };
            // A failed write may have reached the member. Retry only CAS conflicts.
            let value = action(&mut client)?;
            self.idle
                .lock()
                .map_err(|_| anyhow!("Hazelcast pool mutex poisoned"))?
                .push(client);
            Ok(value)
        })
        .await?
    }
}
