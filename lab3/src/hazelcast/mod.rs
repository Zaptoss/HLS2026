mod protocol;
mod web_counter;

pub use web_counter::HazelcastCounter;

use anyhow::{Context, Result, anyhow, ensure};
use protocol::{BEGIN, Connection, END, NULL, Response};
use std::{
    env,
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

const DEFAULT_MEMBERS: &str = "127.0.0.1:5701,127.0.0.1:5702,127.0.0.1:5703";
const DEFAULT_CLUSTER: &str = "lab3";
const CP_GROUP: &str = "lab3";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
// Allow Hazelcast's default invocation window, including Raft leader election.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const NO_PARTITION: i32 = -1;
const SERIALIZATION_VERSION: u8 = 1;

const CLIENT_AUTHENTICATION: i32 = 0x00_01_00;
const MAP_PUT: i32 = 0x01_01_00;
const MAP_GET: i32 = 0x01_02_00;
const MAP_REPLACE_IF_SAME: i32 = 0x01_05_00;
const MAP_PUT_IF_ABSENT: i32 = 0x01_0e_00;
const MAP_LOCK: i32 = 0x01_10_00;
const MAP_UNLOCK: i32 = 0x01_13_00;
const ATOMIC_LONG_ADD_AND_GET: i32 = 0x09_03_00;
const ATOMIC_LONG_GET: i32 = 0x09_05_00;
const CREATE_CP_GROUP: i32 = 0x1e_01_00;
const GET_CP_GROUP_IDS: i32 = 0x22_05_00;

// A connection is a single Hazelcast client and issues one request at a time.
const THREAD_ID: [u8; 8] = 1_i64.to_le_bytes();

pub struct ClientConfig {
    members: Vec<SocketAddr>,
    cluster: String,
    next_member: AtomicUsize,
}

impl ClientConfig {
    pub fn from_environment() -> Result<Self> {
        let members = env::var("HAZELCAST_MEMBERS").unwrap_or_else(|_| DEFAULT_MEMBERS.into());
        let cluster = env::var("HAZELCAST_CLUSTER").unwrap_or_else(|_| DEFAULT_CLUSTER.into());
        let mut addresses = Vec::new();
        for member in members.split(',').map(str::trim) {
            addresses.extend(member.to_socket_addrs().with_context(|| {
                format!("invalid Hazelcast member address {member:?} in HAZELCAST_MEMBERS")
            })?);
        }
        ensure!(!addresses.is_empty(), "configure at least one Hazelcast member");
        Ok(Self {
            members: addresses,
            cluster,
            next_member: AtomicUsize::new(0),
        })
    }

    pub fn connect(&self) -> Result<Client> {
        let start = self.next_member.fetch_add(1, Ordering::Relaxed) % self.members.len();
        let mut errors = Vec::new();
        for address in self.members.iter().cycle().skip(start).take(self.members.len()) {
            match Client::connect(address, &self.cluster) {
                Ok(client) => return Ok(client),
                Err(error) => errors.push(format!("{address}: {error:#}")),
            }
        }
        Err(anyhow!(
            "could not connect to Hazelcast cluster {:?}: {}",
            self.cluster,
            errors.join(" | ")
        ))
    }
}

pub struct Client {
    connection: Connection,
    partition_count: i32,
}

impl Client {
    fn connect(address: &SocketAddr, cluster: &str) -> Result<Self> {
        let stream = TcpStream::connect_timeout(address, CONNECT_TIMEOUT)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
        stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
        let mut connection = Connection::new(stream)?;

        // UUID null marker, 128-bit client UUID, and serialization version.
        let mut auth = [0; 18];
        getrandom::fill(&mut auth[1..17])
            .map_err(|error| anyhow!("cannot generate client UUID: {error}"))?;
        auth[17] = SERIALIZATION_VERSION;
        let response = connection.call(
            CLIENT_AUTHENTICATION,
            NO_PARTITION,
            &auth,
            &[
                (0, cluster.as_bytes()),
                (NULL, b""),
                (NULL, b""),
                (0, b"RUST"),
                (0, b"5.4.0"),
                (0, b"lab3"),
                (BEGIN, b""),
                (END, b""),
            ],
        )?;
        let [status] = response.field(0)?;
        ensure!(status == 0, "Hazelcast rejected authentication with status {status}");
        let partition_count = i32::from_le_bytes(response.field(19)?);
        ensure!(partition_count > 0, "invalid Hazelcast partition count {partition_count}");
        Ok(Self {
            connection,
            partition_count,
        })
    }

    pub fn map_get(&mut self, map: &str, key: i64) -> Result<Option<i64>> {
        let response = self.map_call(MAP_GET, map, key, &THREAD_ID, &[])?;
        decode_map_value(&response)
    }

    pub fn map_put(&mut self, map: &str, key: i64, value: i64) -> Result<()> {
        self.map_put_call(MAP_PUT, map, key, value)?;
        Ok(())
    }

    pub fn map_put_if_absent(&mut self, map: &str, key: i64, value: i64) -> Result<Option<i64>> {
        let response = self.map_put_call(MAP_PUT_IF_ABSENT, map, key, value)?;
        decode_map_value(&response)
    }

    fn map_put_call(&mut self, operation: i32, map: &str, key: i64, value: i64) -> Result<Response> {
        let mut fields = [0; 16];
        fields[..8].copy_from_slice(&THREAD_ID);
        fields[8..].copy_from_slice(&(-1_i64).to_le_bytes()); // Use the map's configured TTL.
        self.map_call(operation, map, key, &fields, &[(0, &long_data(value))])
    }

    pub fn map_replace(&mut self, map: &str, key: i64, expected: i64, value: i64) -> Result<bool> {
        let response = self.map_call(
            MAP_REPLACE_IF_SAME,
            map,
            key,
            &THREAD_ID,
            &[(0, &long_data(expected)), (0, &long_data(value))],
        )?;
        Ok(response.field::<1>(0)?[0] != 0)
    }

    pub fn with_map_lock<T>(
        &mut self,
        map: &str,
        key: i64,
        action: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let mut lock = [0; 24];
        lock[..8].copy_from_slice(&THREAD_ID);
        lock[8..16].copy_from_slice(&(-1_i64).to_le_bytes());
        lock[16..].copy_from_slice(&self.connection.next_id.to_le_bytes());
        self.map_call(MAP_LOCK, map, key, &lock, &[])
            .inspect_err(|_| self.connection.close())?;

        // Release the distributed lock even if the callback unwinds.
        let result = catch_unwind(AssertUnwindSafe(|| action(self)));
        let mut unlock = [0; 16];
        unlock[..8].copy_from_slice(&THREAD_ID);
        unlock[8..].copy_from_slice(&self.connection.next_id.to_le_bytes());
        let released = self
            .map_call(MAP_UNLOCK, map, key, &unlock, &[])
            .inspect_err(|_| self.connection.close());
        match result {
            Ok(result) => {
                let value = result?;
                released?;
                Ok(value)
            }
            Err(panic) => resume_unwind(panic),
        }
    }

    fn map_call(
        &mut self,
        operation: i32,
        map: &str,
        key: i64,
        fields: &[u8],
        values: &[(u16, &[u8])],
    ) -> Result<Response> {
        let key_data = long_data(key);
        let mut frames: Vec<(u16, &[u8])> = vec![(0, map.as_bytes()), (0, &key_data)];
        frames.extend_from_slice(values);
        self.connection.call(
            operation,
            partition_id(key, self.partition_count),
            fields,
            &frames,
        )
    }

    pub fn atomic_long(&mut self, name: &str) -> Result<AtomicLong> {
        ensure!(
            !name.is_empty() && name.trim() == name && !name.contains('@'),
            "expected a non-empty atomic long name without a group suffix or surrounding whitespace"
        );
        let proxy = format!("{name}@{CP_GROUP}");
        let response = self
            .connection
            .call(CREATE_CP_GROUP, NO_PARTITION, &[], &[(0, proxy.as_bytes())])
            .context("cannot create CP group. Check CP Subsystem initialization")?;
        let [begin, fields, group, end] = response.frames() else {
            return Err(anyhow!("unexpected CP group ID response"));
        };
        ensure!(
            begin.flags & BEGIN != 0
                && end.flags & END != 0
                && group.body.as_slice() == CP_GROUP.as_bytes(),
            "invalid CP group ID response"
        );
        let group_id: [u8; 16] = fields
            .body
            .as_slice()
            .try_into()
            .context("invalid CP group ID fields")?;

        // A proxy may have a synthetic group ID in unsafe mode. Confirm it with the CP subsystem.
        let groups = self
            .connection
            .call(GET_CP_GROUP_IDS, NO_PARTITION, &[], &[])
            .context("cannot list active Raft groups. Check CP Subsystem initialization")?;
        ensure!(
            groups.frames().windows(2).any(|pair| {
                pair[0].body.as_slice() == group_id.as_slice()
                    && pair[1].body.as_slice() == CP_GROUP.as_bytes()
            }),
            "Hazelcast CP group {CP_GROUP} is not active"
        );
        Ok(AtomicLong {
            group_id,
            name: name.to_owned(),
        })
    }

    pub fn atomic_get(&mut self, counter: &AtomicLong) -> Result<i64> {
        self.atomic_call(ATOMIC_LONG_GET, counter, &[])
    }

    pub fn atomic_increment(&mut self, counter: &AtomicLong) -> Result<i64> {
        self.atomic_call(ATOMIC_LONG_ADD_AND_GET, counter, &1_i64.to_le_bytes())
    }

    fn atomic_call(&mut self, operation: i32, counter: &AtomicLong, fields: &[u8]) -> Result<i64> {
        let frames: [(u16, &[u8]); 5] = [
            (BEGIN, b""),
            (0, &counter.group_id),
            (0, CP_GROUP.as_bytes()),
            (END, b""),
            (0, counter.name.as_bytes()),
        ];
        let response = self.connection.call(operation, NO_PARTITION, fields, &frames)?;
        Ok(i64::from_le_bytes(response.field(0)?))
    }
}

pub struct AtomicLong {
    group_id: [u8; 16],
    name: String,
}

fn decode_map_value(response: &Response) -> Result<Option<i64>> {
    let value = response.frames().first().context("missing IMap value response")?;
    if value.flags & NULL != 0 {
        return Ok(None);
    }
    ensure!(
        value.body.len() == 16 && value.body[4..8] == (-8_i32).to_be_bytes(),
        "IMap value is not a Hazelcast long"
    );
    Ok(Some(i64::from_be_bytes(value.body[8..].try_into()?)))
}

fn long_data(value: i64) -> [u8; 16] {
    let mut data = [0; 16];
    // HeapData: optional partition hash, serializer ID for Java long, big-endian payload.
    data[4..8].copy_from_slice(&(-8_i32).to_be_bytes());
    data[8..].copy_from_slice(&value.to_be_bytes());
    data
}

fn partition_id(key: i64, partitions: i32) -> i32 {
    // Without an explicit partition hash, Hazelcast uses MurmurHash3 x86_32 over the Data payload.
    let payload = key.to_be_bytes();
    let mut hash = 0x0100_0193_u32;
    for chunk in payload.chunks_exact(4) {
        let word = u32::from_le_bytes(chunk.try_into().expect("a MurmurHash block is four bytes"));
        let word = word.wrapping_mul(0xcc9e_2d51).rotate_left(15).wrapping_mul(0x1b87_3593);
        hash ^= word;
        hash = hash.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }
    hash ^= payload.len() as u32;
    hash = (hash ^ (hash >> 16)).wrapping_mul(0x85eb_ca6b);
    hash = (hash ^ (hash >> 13)).wrapping_mul(0xc2b2_ae35);
    hash ^= hash >> 16;
    (hash as i32).checked_abs().unwrap_or(0) % partitions
}
