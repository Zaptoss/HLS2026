use anyhow::{Context, Result};
use mongodb::{
    Client, Collection,
    bson::doc,
    options::{Acknowledgment, ReadConcern, ReturnDocument, WriteConcern},
};
use serde::Deserialize;
use std::{env, time::Duration};

pub const DEFAULT_URI: &str =
    "mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=lab4&retryWrites=true";

#[derive(Deserialize)]
struct CounterDocument {
    likes: i64,
}

#[derive(Clone)]
pub struct MongoCounter {
    collection: Collection<CounterDocument>,
    id: String,
    write_concern: WriteConcern,
}

pub async fn connect() -> Result<Client> {
    let uri = env::var("MONGODB_URI").unwrap_or_else(|_| DEFAULT_URI.into());
    Ok(Client::with_uri_str(uri).await?)
}

impl MongoCounter {
    pub async fn from_environment() -> Result<Self> {
        let id = env::var("MONGODB_COUNTER_ID").unwrap_or_else(|_| "web-counter".into());
        let counter = Self::new(&connect().await?, id, Acknowledgment::Majority);
        counter.initialize().await?;
        Ok(counter)
    }

    pub fn new(client: &Client, id: String, w: Acknowledgment) -> Self {
        let database = env::var("MONGODB_DATABASE").unwrap_or_else(|_| "lab4".into());
        Self {
            collection: client.database(&database).collection("counters"),
            id,
            write_concern: WriteConcern::builder().w(w).build(),
        }
    }

    pub async fn initialize(&self) -> Result<()> {
        self.collection
            .update_one(
                doc! {"_id": &self.id},
                doc! {"$setOnInsert": {"likes": 0_i64}},
            )
            .upsert(true)
            .write_concern(WriteConcern::majority())
            .await?;
        Ok(())
    }

    pub async fn increment(&self) -> Result<i64> {
        let document = self
            .collection
            .find_one_and_update(doc! {"_id": &self.id}, doc! {"$inc": {"likes": 1_i64}})
            .return_document(ReturnDocument::After)
            .write_concern(self.write_concern.clone())
            .await?
            .context("MongoDB counter document is missing")?;
        Ok(document.likes)
    }

    pub async fn count(&self) -> Result<i64> {
        let document = self
            .collection
            .find_one(doc! {"_id": &self.id})
            .read_concern(ReadConcern::majority())
            .await?
            .context("MongoDB counter document is missing")?;
        Ok(document.likes)
    }

    pub async fn commit_checkpoint(&self) -> Result<()> {
        // A majority-committed write advances the snapshot past the surviving increments.
        self.collection
            .update_one(doc! {"_id": &self.id}, doc! {"$inc": {"checkpoints": 1}})
            .write_concern(
                WriteConcern::builder()
                    .w(Acknowledgment::Majority)
                    .w_timeout(Duration::from_secs(30))
                    .build(),
            )
            .await?;
        Ok(())
    }
}
