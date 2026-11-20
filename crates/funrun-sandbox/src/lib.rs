//! Account sandbox of funrun v2 (see `docs/FUNRUN_V2.md` and `README.md`).
//!
//! One process per account. Each worker thread owns one V8 isolate; every
//! execution runs in a fresh context. History is read in-process through a
//! [`funrun_proto::columns::HistoryReader`]; durable effects go to the
//! orchestrator as [`funrun_proto::ipc::HostOp`]s over the socket.
pub mod codes;
pub mod engine;
pub mod frame;
pub mod headroom;
pub mod isolation;
pub mod memory;
mod natives;
pub mod server;
pub mod tiering;
pub mod watchdog;
pub mod worker;

pub use memory::MemoryHistory;
pub use server::{SandboxConfig, Workers, serve};
