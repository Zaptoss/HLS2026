use anyhow::{Context, Result, bail, ensure};
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpStream},
};

// Hazelcast 5.4 Open Binary Client Protocol. Frame headers and fixed fields are little-endian.
const FRAME_HEADER_SIZE: usize = 6;
const MAX_MESSAGE_SIZE: usize = 1024 * 1024;
const UNFRAGMENTED: u16 = (1 << 15) | (1 << 14);
const FINAL: u16 = 1 << 13;
pub(super) const BEGIN: u16 = 1 << 12;
pub(super) const END: u16 = 1 << 11;
pub(super) const NULL: u16 = 1 << 10;
const RESPONSE_FIELD: usize = 13; // type, correlation ID, backup-ack count

pub(super) struct Frame {
    pub(super) flags: u16,
    pub(super) body: Vec<u8>,
}

pub(super) struct Response(Vec<Frame>);

impl Response {
    pub(super) fn field<const N: usize>(&self, offset: usize) -> Result<[u8; N]> {
        self.0[0]
            .body
            .get(RESPONSE_FIELD + offset..RESPONSE_FIELD + offset + N)
            .context("truncated Hazelcast response field")?
            .try_into()
            .context("invalid Hazelcast response field size")
    }

    pub(super) fn frames(&self) -> &[Frame] {
        &self.0[1..]
    }

    fn remote_error(&self) -> String {
        let frames = self.frames();
        // A list of errors, each containing a code, class name, message and stack trace.
        let class = frames.get(3).and_then(|frame| std::str::from_utf8(&frame.body).ok());
        let message = frames.get(4).and_then(|frame| std::str::from_utf8(&frame.body).ok());
        match (class, message) {
            (Some(class), Some(message)) if !message.is_empty() => format!("{class}: {message}"),
            (Some(class), _) => class.to_owned(),
            _ => "unknown Hazelcast error".to_owned(),
        }
    }
}

pub(super) struct Connection {
    stream: TcpStream,
    pub(super) next_id: i64,
}

impl Connection {
    pub(super) fn new(mut stream: TcpStream) -> Result<Self> {
        stream.write_all(b"CP2").context("cannot send Hazelcast protocol prefix")?;
        Ok(Self { stream, next_id: 1 })
    }

    pub(super) fn close(&self) {
        let _ = self.stream.shutdown(Shutdown::Both);
    }

    pub(super) fn call(
        &mut self,
        operation: i32,
        partition: i32,
        fields: &[u8],
        frames: &[(u16, &[u8])],
    ) -> Result<Response> {
        let id = self.next_id;
        self.next_id += 1;
        let mut initial = Vec::with_capacity(16 + fields.len());
        initial.extend_from_slice(&operation.to_le_bytes());
        initial.extend_from_slice(&id.to_le_bytes());
        initial.extend_from_slice(&partition.to_le_bytes());
        initial.extend_from_slice(fields);

        let mut bytes = Vec::new();
        let initial_flags = if frames.is_empty() { UNFRAGMENTED | FINAL } else { UNFRAGMENTED };
        encode_frame(&mut bytes, initial_flags, &initial);
        for (index, &(flags, body)) in frames.iter().enumerate() {
            let last = if index + 1 == frames.len() { FINAL } else { 0 };
            encode_frame(&mut bytes, flags | last, body);
        }

        let result = self.exchange(&bytes, operation, id);
        // Any incomplete or unexpected wire response makes this socket unusable.
        let (message_type, response) = result.inspect_err(|_| self.close())?;
        if message_type == 0 {
            bail!("Hazelcast operation {operation:#08x} failed: {}", response.remote_error());
        }
        Ok(response)
    }

    fn exchange(&mut self, bytes: &[u8], operation: i32, id: i64) -> Result<(i32, Response)> {
        self.stream.write_all(bytes).context("cannot send Hazelcast request")?;
        let response = self.read_response().context("cannot receive Hazelcast response")?;
        let initial = &response.0[0];
        ensure!(
            initial.flags & UNFRAGMENTED == UNFRAGMENTED && initial.body.len() >= RESPONSE_FIELD,
            "unsupported Hazelcast response header"
        );
        let message_type = i32::from_le_bytes(initial.body[..4].try_into()?);
        let response_id = i64::from_le_bytes(initial.body[4..12].try_into()?);
        ensure!(response_id == id, "unexpected Hazelcast correlation ID {response_id}");
        ensure!(
            message_type == operation + 1 || message_type == 0,
            "unexpected Hazelcast response type {message_type:#08x}"
        );
        Ok((message_type, response))
    }

    fn read_response(&mut self) -> Result<Response> {
        let mut frames = Vec::new();
        let mut remaining = MAX_MESSAGE_SIZE;
        loop {
            let mut header = [0; FRAME_HEADER_SIZE];
            self.stream.read_exact(&mut header)?;
            let len = u32::from_le_bytes(header[..4].try_into()?) as usize;
            ensure!((FRAME_HEADER_SIZE..=remaining).contains(&len), "invalid Hazelcast frame length");
            remaining -= len;
            let flags = u16::from_le_bytes(header[4..].try_into()?);
            let mut body = vec![0; len - FRAME_HEADER_SIZE];
            self.stream.read_exact(&mut body)?;
            frames.push(Frame { flags, body });
            if flags & FINAL != 0 {
                return Ok(Response(frames));
            }
        }
    }
}

fn encode_frame(bytes: &mut Vec<u8>, flags: u16, body: &[u8]) {
    let length = (FRAME_HEADER_SIZE + body.len()) as u32;
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(&flags.to_le_bytes());
    bytes.extend_from_slice(body);
}
