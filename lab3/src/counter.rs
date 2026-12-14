use anyhow::{Context, Result, anyhow};
use fs2::FileExt;
use std::{
    env,
    fs::{File as FsFile, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

const DEFAULT_COUNTER_PATH: &str = "counter.dat";

pub trait Counter: Send + Sync {
    fn increment(&self) -> Result<u32>;
    fn count(&self) -> Result<u32>;
}

#[derive(Debug, Default)]
pub struct InMemory {
    value: Mutex<u32>,
}

impl Counter for InMemory {
    fn increment(&self) -> Result<u32> {
        let mut value = self
            .value
            .lock()
            .map_err(|_| anyhow!("in-memory counter mutex poisoned"))?;
        *value = value
            .checked_add(1)
            .ok_or_else(|| anyhow!("counter overflow"))?;
        Ok(*value)
    }

    fn count(&self) -> Result<u32> {
        Ok(*self
            .value
            .lock()
            .map_err(|_| anyhow!("in-memory counter mutex poisoned"))?)
    }
}

#[derive(Debug)]
pub struct File {
    path: PathBuf,
}

impl File {
    pub fn from_environment() -> Self {
        Self::new(env::var_os("COUNTER_FILE").unwrap_or_else(|| DEFAULT_COUNTER_PATH.into()))
    }

    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
        }
    }

    fn open(&self) -> Result<FsFile> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&self.path)
            .with_context(|| format!("cannot open counter file {}", self.path.display()))
    }
}

impl Counter for File {
    fn increment(&self) -> Result<u32> {
        let mut file = self.open()?;
        file.lock_exclusive()
            .context("cannot acquire exclusive counter lock")?;
        let current = read_value(&mut file)?;
        let next = current
            .checked_add(1)
            .ok_or_else(|| anyhow!("counter overflow"))?;

        file.set_len(0).context("cannot truncate counter file")?;
        file.seek(SeekFrom::Start(0))
            .context("cannot seek to counter start")?;
        write!(file, "{next}\n").context("cannot write counter file")?;
        file.sync_all()
            .context("cannot synchronously persist counter file")?;
        file.unlock().context("cannot release counter lock")?;

        Ok(next)
    }

    fn count(&self) -> Result<u32> {
        let mut file = self.open()?;
        file.lock_shared()
            .context("cannot acquire shared counter lock")?;
        let result = read_value(&mut file);
        let unlock_result = file.unlock().context("cannot release counter lock");
        match (result, unlock_result) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }
}

fn read_value(file: &mut FsFile) -> Result<u32> {
    let mut contents = String::new();
    file.seek(SeekFrom::Start(0))
        .context("cannot seek to counter start")?;
    file.read_to_string(&mut contents)
        .context("cannot read counter file")?;

    if contents.trim().is_empty() {
        return Ok(0);
    }

    contents
        .trim()
        .parse()
        .context("counter file does not contain a valid unsigned integer")
}
