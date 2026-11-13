//! Frames of the sandbox socket: a little-endian `u32` length, then that many
//! bytes of JSON (`funrun_proto::ipc`). Shared by the sandbox and by test
//! orchestrators.
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::Mutex;

use funrun_proto::ipc::{FromSandbox, Outcome, frame_header, frame_length};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::codes;

pub use funrun_proto::ipc::MAX_FRAME_BYTES;

pub fn write_frame<T: Serialize>(out: &mut impl Write, message: &T) -> io::Result<()> {
    let body = serde_json::to_vec(message).map_err(io::Error::other)?;
    let Some(header) = frame_header(body.len()) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame too large",
        ));
    };
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&header);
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
    let Some(length) = frame_length(length) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    };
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
    /// only drop their message. A message over [`MAX_FRAME_BYTES`] is
    /// replaced by a small failure (see [`oversized`]), so that the
    /// orchestrator never waits for an answer that was dropped.
    pub fn send(&self, message: &FromSandbox) {
        let mut stream = self.stream.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(e) = write_frame(&mut *stream, message)
            && e.kind() == io::ErrorKind::InvalidInput
            && let Some(replacement) = oversized(message)
        {
            let _ = write_frame(&mut *stream, &replacement);
        }
    }
}

/// The answer sent instead of a frame too large to send: the same
/// `Loaded`/`Done` with a failure. `Op`s are bounded by
/// `natives::MAX_OP_BYTES` and `Ready` is small: `None`.
pub fn oversized(message: &FromSandbox) -> Option<FromSandbox> {
    let too_large =
        |what: &str| format!("{what} is larger than the {MAX_FRAME_BYTES}-byte frame limit");
    match message {
        FromSandbox::Loaded { code_hash, result } => Some(FromSandbox::Loaded {
            code_hash: code_hash.clone(),
            result: Err(match result {
                Ok(_) => codes::user(codes::INVALID_PROGRAM, too_large("The program declaration")),
                Err(f) => codes::failure(f.kind, &f.code, f.message.clone()),
            }),
        }),
        FromSandbox::Done {
            exec,
            outcome,
            usage,
        } => Some(FromSandbox::Done {
            exec: exec.clone(),
            outcome: Outcome::Failed(match outcome {
                Outcome::Ok(_) => codes::limit(codes::OUTPUT_LIMIT, too_large("The result")),
                Outcome::Failed(f) => codes::failure(f.kind, &f.code, f.message.clone()),
            }),
            usage: usage.clone(),
        }),
        FromSandbox::Ready { .. }
        | FromSandbox::Op { .. }
        | FromSandbox::Progress { .. }
        | FromSandbox::ReadWait { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use funrun_proto::ipc::{Failure, FailureKind, Manifest, Usage};

    use super::*;

    fn roundtrip(message: FromSandbox) -> FromSandbox {
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        // The replacement is small: no reader thread needed.
        Outbox::new(ours).send(&message);
        read_frame(&mut theirs).unwrap().expect("a frame is sent")
    }

    #[test]
    fn oversized_frames_are_replaced_by_a_failure() {
        let huge = "x".repeat(MAX_FRAME_BYTES + 1);
        let loaded = roundtrip(FromSandbox::Loaded {
            code_hash: "h".into(),
            result: Ok(Manifest {
                sdk: "0.2".into(),
                functions: vec![huge.clone()],
                state_version: 0,
                migration: None,
                subscriptions: Default::default(),
            }),
        });
        match loaded {
            FromSandbox::Loaded {
                code_hash,
                result: Err(f),
            } => {
                assert_eq!(code_hash, "h");
                assert_eq!(
                    (f.kind, f.code.as_str()),
                    (FailureKind::User, codes::INVALID_PROGRAM)
                );
            }
            other => panic!("{other:?}"),
        }
        let done = roundtrip(FromSandbox::Done {
            exec: "e".into(),
            outcome: Outcome::Ok(serde_json::Value::String(huge.clone())),
            usage: Usage::default(),
        });
        match done {
            FromSandbox::Done {
                exec,
                outcome: Outcome::Failed(f),
                ..
            } => {
                assert_eq!(exec, "e");
                assert_eq!(
                    (f.kind, f.code.as_str()),
                    (FailureKind::Limit, codes::OUTPUT_LIMIT)
                );
            }
            other => panic!("{other:?}"),
        }
        let failed = roundtrip(FromSandbox::Done {
            exec: "e".into(),
            outcome: Outcome::Failed(Failure {
                kind: FailureKind::Infrastructure,
                code: codes::SANDBOX_ERROR.into(),
                message: huge,
            }),
            usage: Usage::default(),
        });
        match failed {
            FromSandbox::Done {
                outcome: Outcome::Failed(f),
                ..
            } => {
                assert_eq!(f.code, codes::SANDBOX_ERROR);
                assert!(f.message.len() <= codes::MAX_MESSAGE_BYTES);
            }
            other => panic!("{other:?}"),
        }
    }
}
