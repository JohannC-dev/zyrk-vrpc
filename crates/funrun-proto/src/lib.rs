//! Shared contract of the funrun v2 runtime (see `docs/FUNRUN_V2.md`).
//!
//! - [`columns`]: what a history read returns, one sealed or live hour at a time.
//! - [`compute`]: `ctx.compute` plans, run natively by the history reader.
//! - [`ipc`]: messages between the orchestrator (`funrun`) and an account sandbox.
//! - [`limits`]: the limits every component enforces.
//! - [`many`]: `ctx.data.tokenTradesMany`, token reads of many mints hour by hour.
//! - [`snapshots`]: `ctx.data.tokenSnapshots` / `creatorHistory` queries.
//! - [`b64`]: base64 of binary storage values in IPC frames.
//!
//! Changing a type here changes the contract of every thread: do it in the
//! integration branch, not in a feature branch.
pub mod b64;
pub mod columns;
pub mod compute;
pub mod ipc;
pub mod limits;
pub mod many;
pub mod snapshots;
