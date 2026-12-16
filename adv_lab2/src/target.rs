use crate::{Variant, pg_pool};
use anyhow::{Context, Result, ensure};
use deadpool_postgres::Pool;
use mongodb::{
    Client, Collection,
    bson::{Binary, Document, doc, spec::BinarySubtype},
    options::{Acknowledgment, ClientOptions, ReadConcern, WriteConcern},
};
use std::{env, time::Duration};

pub enum Target {
    Postgres(Pool),
    Mongo(Collection<Document>),
}

impl Target {
    pub async fn connect(variant: Variant, size: usize) -> Result<Self> {
        match variant {
            Variant::Pp => Ok(Self::Postgres(pg_pool("TARGET_POSTGRES_URL", size)?)),
            Variant::Pm => {
                let mut options = ClientOptions::parse(env::var("TARGET_MONGO_URL")?).await?;
                options.server_selection_timeout = Some(Duration::from_secs(2));
                options.connect_timeout = Some(Duration::from_secs(2));
                options.read_concern = Some(ReadConcern::majority());
                options.write_concern = Some(journaled_majority());
                let accounts = Client::with_options(options)?
                    .database("transfer")
                    .collection("accounts");
                Ok(Self::Mongo(accounts))
            }
        }
    }

    pub async fn create_account(&self, user_id: &uuid::Uuid, workers: i32) -> Result<()> {
        match self {
            Self::Postgres(pool) => {
                let mut client = pool.get().await?;
                let tx = client.transaction().await?;
                tx.execute(
                    "INSERT INTO accounts (user_id, balance) VALUES ($1, 0)",
                    &[&user_id],
                )
                .await?;
                tx.execute(
                    "INSERT INTO transfer_receipts (user_id, worker_id, sequence)
                     SELECT $1, worker_id, 0 FROM generate_series(0, $2 - 1) AS worker_id",
                    &[&user_id, &workers],
                )
                .await?;
                tx.commit().await?;
            }
            Self::Mongo(accounts) => {
                let credited = vec![0_i64; usize::try_from(workers)?];
                accounts
                    .insert_one(doc! {
                        "_id": mongo_user_id(user_id), "balance": 0_i64, "credited": credited,
                    })
                    .await?;
            }
        }
        Ok(())
    }

    pub async fn credit(&self, user_id: &uuid::Uuid, worker: i32, sequence: i64) -> Result<()> {
        ensure!(
            worker >= 0 && sequence > 0,
            "invalid worker ID or transfer sequence"
        );
        let previous = sequence - 1;
        let applied = match self {
            Self::Postgres(pool) => {
                let client = pool.get().await?;
                let statement = client
                    .prepare_cached(
                        "WITH advanced AS (
                        UPDATE transfer_receipts SET sequence = $3
                        WHERE user_id = $1 AND worker_id = $2 AND sequence = $4
                        RETURNING user_id
                    )
                    UPDATE accounts AS a SET balance = a.balance + 1
                    FROM advanced WHERE a.user_id = advanced.user_id",
                    )
                    .await?;
                client
                    .execute(&statement, &[&user_id, &worker, &sequence, &previous])
                    .await?
                    == 1
            }
            Self::Mongo(accounts) => {
                let field = format!("credited.{worker}");
                accounts
                    .update_one(
                        doc! {"_id": mongo_user_id(user_id), &field: previous},
                        doc! {"$set": {field: sequence}, "$inc": {"balance": 1_i64}},
                    )
                    .await?
                    .modified_count
                    == 1
            }
        };
        if !applied {
            let (_, credited) = self.state(user_id).await?;
            ensure!(
                credited
                    .get(usize::try_from(worker)?)
                    .is_some_and(|watermark| *watermark >= sequence),
                "receipt sequence gap for worker {worker} at transfer {sequence}"
            );
        }
        Ok(())
    }

    pub async fn state(&self, user_id: &uuid::Uuid) -> Result<(i64, Vec<i64>)> {
        match self {
            Self::Postgres(pool) => {
                let client = pool.get().await?;
                let statement = client
                    .prepare_cached(
                        "SELECT balance, ARRAY(
                        SELECT sequence FROM transfer_receipts
                        WHERE user_id = a.user_id ORDER BY worker_id
                    ) AS credited
                    FROM accounts AS a WHERE a.user_id = $1",
                    )
                    .await?;
                let row = client.query_one(&statement, &[&user_id]).await?;
                Ok((row.get("balance"), row.get("credited")))
            }
            Self::Mongo(accounts) => {
                let account = accounts
                    .find_one(doc! {"_id": mongo_user_id(user_id)})
                    .await?
                    .context("MongoDB recipient account is missing")?;
                let credited = account
                    .get_array("credited")?
                    .iter()
                    .map(|value| value.as_i64().context("invalid MongoDB receipt sequence"))
                    .collect::<Result<Vec<_>>>()?;
                Ok((account.get_i64("balance")?, credited))
            }
        }
    }
}

fn journaled_majority() -> WriteConcern {
    WriteConcern::builder()
        .w(Acknowledgment::Majority)
        .journal(true)
        .build()
}

fn mongo_user_id(id: &uuid::Uuid) -> Binary {
    Binary {
        subtype: BinarySubtype::Uuid,
        bytes: id.as_bytes().to_vec(),
    }
}
