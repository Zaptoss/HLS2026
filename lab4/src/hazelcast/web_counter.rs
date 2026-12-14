use super::{AtomicLong, Client, ClientConfig};
use anyhow::{Context, Result, anyhow};
use std::{
    env,
    io,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{sync::Semaphore, task::spawn_blocking};

const MAX_CONNECTIONS: usize = 10;
const MAX_IDLE_TIME: Duration = Duration::from_secs(20);

pub struct HazelcastCounter {
    config: ClientConfig,
    counter: AtomicLong,
    idle: Mutex<Vec<(Instant, Client)>>,
    permits: Arc<Semaphore>,
}

impl HazelcastCounter {
    pub fn from_environment() -> Result<Self> {
        let config = ClientConfig::from_environment()?;
        let name = env::var("HAZELCAST_COUNTER_NAME").unwrap_or_else(|_| "web-counter".into());
        let mut client = config.connect()?;
        let counter = client.atomic_long(&name)?;
        client
            .atomic_get(&counter)
            .context("cannot read the Hazelcast counter at startup")?;
        Ok(Self {
            config,
            counter,
            idle: Mutex::new(vec![(Instant::now(), client)]),
            permits: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        })
    }

    pub async fn increment(self: Arc<Self>) -> Result<i64> {
        self.run(Client::atomic_increment, false).await
    }

    pub async fn count(self: Arc<Self>) -> Result<i64> {
        self.run(Client::atomic_get, true).await
    }

    async fn run(
        self: Arc<Self>,
        operation: fn(&mut Client, &AtomicLong) -> Result<i64>,
        retry_read_on_disconnect: bool,
    ) -> Result<i64> {
        let permit = Arc::clone(&self.permits).acquire_owned().await?;
        spawn_blocking(move || {
            // Retain the permit if the HTTP caller disconnects while the operation is in flight.
            let _permit = permit;
            let idle = {
                let mut idle = self
                    .idle
                    .lock()
                    .map_err(|_| anyhow!("Hazelcast pool mutex poisoned"))?;
                idle.retain(|(since, _)| since.elapsed() < MAX_IDLE_TIME);
                idle.pop()
            };
            let mut client = match idle {
                Some((_, client)) => client,
                None => self.config.connect()?,
            };
            let mut result = operation(&mut client, &self.counter);
            if retry_read_on_disconnect
                && result
                    .as_ref()
                    .is_err_and(|error| error.downcast_ref::<io::Error>().is_some())
            {
                // Other idle connections may still point to the failed member.
                drop(client);
                client = self.config.connect()?;
                result = operation(&mut client, &self.counter);
            }
            let value = result?;
            self.idle
                .lock()
                .map_err(|_| anyhow!("Hazelcast pool mutex poisoned"))?
                .push((Instant::now(), client));
            Ok(value)
        })
        .await?
    }
}
