//! Frames of the sandbox socket: a little-endian `u32` length, then that many
//! bytes of JSON (`funrun_proto::ipc`). Shared by the sandbox and by test
//! orchestrators.
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::Mutex;

use funrun_proto::ipc::FromSandbox;
use serde::Serialize;
use serde::de::DeserializeOwned;

/// Largest frame accepted in either direction. A bundle is at most 1 MiB
/// (`AccountLimits::bundle_bytes`) and a state value 1 MiB; JSON escaping can
/// double that.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

pub fn write_frame<T: Serialize>(out: &mut impl Write, message: &T) -> io::Result<()> {
    let body = serde_json::to_vec(message).map_err(io::Error::other)?;
    if body.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame too large",
        ));
    }
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&body);
    out.write_all(&frame)?;
    out.flush()
}

/// `Ok(None)` on a clean end of stream (between frames).
pub fn read_frame<T: DeserializeOwned>(input: &mut impl Read) -> io::Result<Option<T>> {
    let mut length = [0u8; 4];
    match input.read_exact(&mut length) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let length = u32::from_le_bytes(length) as usize;
    if length > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut body = vec![0u8; length];
    input.read_exact(&mut body)?;
    serde_json::from_slice(&body)
        .map(Some)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Write half of the socket, shared by the dispatcher and every worker.
pub struct Outbox {
    stream: Mutex<UnixStream>,
}

impl Outbox {
    pub fn new(stream: UnixStream) -> Self {
        Self {
            stream: Mutex::new(stream),
        }
    }

    /// A lost orchestrator is noticed by the reader (end of stream); writers
    /// only drop their message.
    pub fn send(&self, message: &FromSandbox) {
        let mut stream = self.stream.lock().unwrap_or_else(|e| e.into_inner());
        let _ = write_frame(&mut *stream, message);
    }
}
