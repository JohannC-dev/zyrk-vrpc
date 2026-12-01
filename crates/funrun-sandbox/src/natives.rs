//! Native functions handed to the bootstrap (`N` in `bootstrap.js`). They are
//! never reachable from the global object.
use funrun_proto::columns::{BatchSource, HourBatch, ReadRequest, Scope, SideFilter};
use funrun_proto::ipc::{FailureKind, FromSandbox, HostOp};
use funrun_proto::many::ManyStep;

use std::sync::Arc;

use crate::codes;
use crate::engine::BufferBudget;
use crate::worker::{ExecSlot, Mode, PendingOp};

/// Largest JSON payload of one host operation (state values are 1 MiB).
/// A `ctx.storage` chunk (4 MiB) is about 5.6 MiB of base64.
pub const MAX_OP_BYTES: usize = 6 * 1024 * 1024 + 4096;
/// `crypto.getRandomValues` quota, as in browsers.
const RANDOM_QUOTA: usize = 65_536;
/// Private (guest-invisible) fields of an SDK error: its kind, code and
/// message. The public `code`/`message` are copies the guest may change.
const SDK_TAG: &str = "funrun.sdk_error";
const SDK_CODE: &str = "funrun.sdk_code";
const SDK_MESSAGE: &str = "funrun.sdk_message";

type Rv<'a> = v8::ReturnValue<'a, v8::Value>;

fn state(scope: &mut v8::PinScope<'_, '_>) -> ExecSlot {
    scope
        .get_slot::<ExecSlot>()
        .expect("execution state is set while guest code runs")
        .clone()
}

/// The natives object passed to the bootstrap.
pub fn install<'s>(scope: &mut v8::PinScope<'s, '_>, max_depth: u32) -> v8::Local<'s, v8::Object> {
    let natives = v8::Object::new(scope);
    let functions: [(&str, v8::FunctionCallback); 20] = [
        ("fail", fail.map_fn_to()),
        ("op", op.map_fn_to()),
        ("read", read.map_fn_to()),
        ("hint", hint.map_fn_to()),
        ("readMany", read_many.map_fn_to()),
        ("readManyNext", read_many_next.map_fn_to()),
        ("readManyDrop", read_many_drop.map_fn_to()),
        ("totals", totals.map_fn_to()),
        ("info", info.map_fn_to()),
        ("volume", volume.map_fn_to()),
        ("snapshots", snapshots.map_fn_to()),
        ("compute", compute.map_fn_to()),
        ("computeAsk", compute_ask.map_fn_to()),
        ("computeChunk", compute_chunk.map_fn_to()),
        ("computeDrop", compute_drop.map_fn_to()),
        ("encode", encode.map_fn_to()),
        ("decode", decode.map_fn_to()),
        ("random", random.map_fn_to()),
        ("b64encode", b64encode.map_fn_to()),
        ("b64decodeInto", b64decode_into.map_fn_to()),
    ];
    for (name, callback) in functions {
        let function = v8::Function::builder_raw(callback).build(scope).unwrap();
        let key = v8::String::new(scope, name).unwrap();
        natives.set(scope, key.into(), function.into());
    }
    let key = v8::String::new(scope, "maxDepth").unwrap();
    let depth = v8::Integer::new_from_unsigned(scope, max_depth);
    natives.set(scope, key.into(), depth.into());
    // Read once per context, before guest code: the bootstrap keeps it.
    let batch = scope
        .get_slot::<ExecSlot>()
        .is_some_and(|s| s.borrow().batch_reads);
    let key = v8::String::new(scope, "batchReads").unwrap();
    let value = v8::Boolean::new(scope, batch);
    natives.set(scope, key.into(), value.into());
    natives
}

use v8::MapFnTo;

/// An `Error` with `code` (and `retryAfterMs`), tagged so that the sandbox
/// can tell it from errors made by guest code. Private fields hold its
/// [`FailureKind`] (by default the kind of `code`, see
/// [`codes::kind_of_sdk_code`]), code and message: uncaught, the execution
/// fails with them, whatever the guest wrote to `e.code` or `e.message`.
pub fn sdk_error<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    code: &str,
    message: &str,
    retry_after_ms: Option<u64>,
) -> v8::Local<'s, v8::Value> {
    sdk_error_of_kind(
        scope,
        codes::kind_of_sdk_code(code),
        code,
        message,
        retry_after_ms,
    )
}

pub fn sdk_error_of_kind<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    kind: FailureKind,
    code: &str,
    message: &str,
    retry_after_ms: Option<u64>,
) -> v8::Local<'s, v8::Value> {
    let text = v8::String::new(scope, message).unwrap_or_else(|| v8::String::empty(scope));
    let error = v8::Exception::error(scope, text);
    if let Some(object) = error.to_object(scope) {
        let key = v8::String::new(scope, "code").unwrap();
        let value = v8::String::new(scope, code).unwrap();
        object.set(scope, key.into(), value.into());
        if let Some(ms) = retry_after_ms {
            let key = v8::String::new(scope, "retryAfterMs").unwrap();
            let value = v8::Number::new(scope, ms as f64);
            object.set(scope, key.into(), value.into());
        }
        let tag = private(scope, SDK_TAG);
        let kind = v8::Integer::new(scope, kind_index(kind));
        object.set_private(scope, tag, kind.into());
        let tag = private(scope, SDK_CODE);
        object.set_private(scope, tag, value.into());
        let tag = private(scope, SDK_MESSAGE);
        object.set_private(scope, tag, text.into());
    }
    error
}

fn private<'s>(scope: &mut v8::PinScope<'s, '_>, name: &str) -> v8::Local<'s, v8::Private> {
    let name = v8::String::new(scope, name).unwrap();
    v8::Private::for_api(scope, Some(name))
}

const KINDS: [FailureKind; 4] = [
    FailureKind::User,
    FailureKind::Limit,
    FailureKind::Infrastructure,
    FailureKind::Cancelled,
];

fn kind_index(kind: FailureKind) -> i32 {
    KINDS.iter().position(|k| *k == kind).unwrap_or(0) as i32
}

/// `(kind, code, message)` of an error made by [`sdk_error`], read from its
/// private fields only (runs no guest code).
pub fn sdk_error_parts(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> Option<(FailureKind, String, String)> {
    let object = v8::Local::<v8::Object>::try_from(value).ok()?;
    let tag = private(scope, SDK_TAG);
    if !object.has_private(scope, tag).unwrap_or(false) {
        return None;
    }
    let kind = object
        .get_private(scope, tag)
        .and_then(|v| v8::Local::<v8::Int32>::try_from(v).ok())
        .and_then(|i| KINDS.get(i.value() as usize).copied())
        .unwrap_or(FailureKind::User);
    let mut read = |name: &str| -> Option<String> {
        let tag = private(scope, name);
        let v = object.get_private(scope, tag)?;
        let s = v8::Local::<v8::String>::try_from(v).ok()?;
        Some(s.to_rust_string_lossy(scope))
    };
    let code = read(SDK_CODE)?;
    let message = read(SDK_MESSAGE).unwrap_or_default();
    Some((kind, code, message))
}

/// A string argument, without coercion: `toString`/`valueOf` of guest
/// objects never run inside a native (they could re-enter one while it
/// holds the execution state).
fn string_arg(scope: &mut v8::PinScope<'_, '_>, value: v8::Local<'_, v8::Value>) -> Option<String> {
    let s = v8::Local::<v8::String>::try_from(value).ok()?;
    Some(s.to_rust_string_lossy(scope))
}

/// A number argument, without coercion (see [`string_arg`]).
fn number_arg(value: v8::Local<'_, v8::Value>) -> Option<f64> {
    v8::Local::<v8::Number>::try_from(value)
        .ok()
        .map(|n| n.value())
}

/// Milliseconds since the epoch: a finite number within ±9e15.
fn ms_arg(value: v8::Local<'_, v8::Value>) -> Option<i64> {
    let n = number_arg(value)?;
    (n.is_finite() && n.abs() < 9.0e15).then_some(n.trunc() as i64)
}

fn throw(scope: &mut v8::PinScope<'_, '_>, code: &str, message: &str, retry: Option<u64>) {
    let error = sdk_error(scope, code, message, retry);
    scope.throw_exception(error);
}

fn rejected<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    code: &str,
    message: &str,
) -> v8::Local<'s, v8::Value> {
    // `None` only while the isolate is terminating: no promise to settle.
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        return v8::undefined(scope).into();
    };
    let error = sdk_error(scope, code, message, None);
    resolver.reject(scope, error);
    resolver.get_promise(scope).into()
}

/// `N.fail(code, message)`: a tagged error for the bootstrap to throw.
fn fail(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let code = string_arg(scope, args.get(0)).unwrap_or_else(|| codes::SANDBOX_ERROR.into());
    let message = string_arg(scope, args.get(1)).unwrap_or_default();
    let error = sdk_error(scope, &code, &message, None);
    rv.set(error);
}

/// `N.op(json, awaited)`: sends a host operation. Awaited operations return a
/// promise settled by `OpResult`; `console` calls are fire and forget.
///
/// Every argument is read before the execution state is borrowed, and no
/// guest code runs while it is.
fn op(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let awaited = args.get(1).is_true();
    // `None`: not a string, or too large to copy.
    let text = v8::Local::<v8::String>::try_from(args.get(0))
        .ok()
        .filter(|s| s.length() <= MAX_OP_BYTES)
        .map(|s| s.to_rust_string_lossy(scope));
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    if s.mode == Mode::Load {
        // Top-level code of a bundle runs without an execution.
        drop(s);
        if awaited {
            let p = rejected(
                scope,
                codes::INVALID_PROGRAM,
                "Context operations are not available at load",
            );
            rv.set(p);
        }
        return;
    }
    if s.host_ops >= s.limits.host_ops {
        let limit = s.limits.host_ops;
        drop(s);
        if awaited {
            let message = format!("More than {limit} context operations");
            let p = rejected(scope, codes::OP_LIMIT, &message);
            rv.set(p);
        }
        return;
    }
    let Some(text) = text.filter(|t| t.len() <= MAX_OP_BYTES) else {
        drop(s);
        if awaited {
            let p = rejected(
                scope,
                codes::INVALID_ARGUMENT,
                "Context operation payload is too large",
            );
            rv.set(p);
        }
        return;
    };
    let host_op: HostOp = match serde_json::from_str(&text) {
        Ok(op) => op,
        Err(e) => {
            drop(s);
            if awaited {
                let p = rejected(
                    scope,
                    codes::INVALID_ARGUMENT,
                    &format!("Invalid context operation: {e}"),
                );
                rv.set(p);
            }
            return;
        }
    };
    // Made first: without a promise (the isolate is terminating) the op is
    // not sent, so no answer can arrive for a call nobody waits for.
    let resolver = if awaited {
        let Some(resolver) = v8::PromiseResolver::new(scope) else {
            return;
        };
        Some(resolver)
    } else {
        None
    };
    s.host_ops += 1;
    let call = s.next_call;
    s.next_call += 1;
    if let Some(resolver) = resolver {
        s.pending.insert(
            call,
            PendingOp {
                resolver: v8::Global::new(scope, resolver),
                allowance: false,
            },
        );
        rv.set(resolver.get_promise(scope).into());
    }
    s.out.send(&FromSandbox::Op {
        exec: s.exec.clone(),
        call,
        op: host_op,
    });
}

/// The request of `N.read` (and `N.hint`), from primitives only (see [`string_arg`]).
fn read_request(
    scope: &mut v8::PinScope<'_, '_>,
    args: &v8::FunctionCallbackArguments,
) -> Result<ReadRequest, (&'static str, &'static str)> {
    let invalid = |message| (codes::INVALID_ARGUMENT, message);
    let key = string_arg(scope, args.get(1)).ok_or(invalid("Expected an address string"))?;
    let scope_kind = match string_arg(scope, args.get(0)).as_deref() {
        Some("wallet") => Scope::Wallet(key),
        Some("token") => Scope::Token(key),
        _ => return Err(invalid("Unknown history scope")),
    };
    let (Some(since_ms), Some(until_ms)) = (ms_arg(args.get(2)), ms_arg(args.get(3))) else {
        return Err((
            codes::INVALID_WINDOW,
            "sinceMs and untilMs must be finite numbers",
        ));
    };
    let side = match string_arg(scope, args.get(4)).as_deref() {
        Some("any") => SideFilter::Any,
        Some("buy") => SideFilter::Buy,
        Some("sell") => SideFilter::Sell,
        _ => return Err(invalid(r#"side must be "buy" or "sell""#)),
    };
    let after = args.get(7);
    let after_hour = if after.is_null_or_undefined() {
        None
    } else {
        Some(ms_arg(after).ok_or(invalid("Invalid read cursor"))?)
    };
    let names = args.get(12);
    let columns = if names.is_null_or_undefined() {
        None
    } else {
        let text =
            string_arg(scope, names).ok_or(invalid("columns must be an array of column names"))?;
        Some(column_mask(&text).ok_or(invalid(
            "Unknown column in columns (names of HourBatch columns, e.g. \"timeMs\", \"market.flags\")",
        ))?)
    };
    Ok(ReadRequest {
        scope: scope_kind,
        since_ms,
        until_ms,
        side,
        with_signatures: args.get(6).is_true(),
        allow_partial: args.get(5).is_true(),
        after_hour,
        with_market: args.get(8).is_true() || args.get(9).is_true(),
        with_events: args.get(9).is_true(),
        with_order: args.get(10).is_true(),
        with_tx: args.get(11).is_true(),
        columns,
        market_columns_listed: args.get(13).is_true(),
    })
}

/// The column set of `columns` names joined by `,` (`""`: none).
fn column_mask(text: &str) -> Option<u64> {
    if text.is_empty() {
        return Some(0);
    }
    text.split(',').try_fold(0u64, |m, name| {
        Some(m | funrun_proto::columns::column::of(name)?)
    })
}

/// `N.read(kind, key, since, until, side, allowPartial, withSignatures, after, withMarket, withEvents, withOrder, withTx, columns)`:
/// one hour of history, or `null` after the last one.
fn read(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let request = match read_request(scope, &args) {
        Ok(request) => request,
        Err((code, message)) => {
            throw(scope, code, message, None);
            return;
        }
    };
    if !read_allowed(scope) {
        return;
    }
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    let reader = s.reader.clone();
    let reads = s.reads.clone();
    s.read_calls += 1;
    let result = reads.measure(|| reader.read_hour(&request));
    let batch = match result {
        Ok(None) => {
            rv.set_null();
            return;
        }
        Ok(Some(batch)) => batch,
        Err(e) => {
            drop(s);
            throw(scope, &e.code, &e.message, e.retry_after_ms);
            return;
        }
    };
    drop(s);
    if let Some(object) = batch_value(scope, batch) {
        rv.set(object.into());
    }
}

/// A batch read for the guest: checked, counted against the read limit,
/// moved into V8 (`None`: an error was thrown).
fn batch_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    batch: HourBatch,
) -> Option<v8::Local<'s, v8::Object>> {
    if !batch.consistent() {
        throw(
            scope,
            codes::HISTORY_UNAVAILABLE,
            "The history reader returned an inconsistent batch",
            None,
        );
        return None;
    }
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    s.read_bytes += batch_bytes(&batch);
    if s.read_bytes > s.limits.read_bytes {
        s.read_over = true;
        let message = format!("History reads went over {} bytes", s.limits.read_bytes);
        drop(s);
        throw(scope, codes::READ_LIMIT, &message, None);
        return None;
    }
    let budget = s.budget.clone();
    drop(s);
    let object = batch_object(scope, &budget, batch);
    if object.is_none() {
        throw(
            scope,
            codes::MEMORY_LIMIT,
            "History columns went over the array buffer budget (heap_bytes)",
            None,
        );
    }
    object
}

/// `tokenTradesMany` reads open at once per execution at most (each holds
/// an index connection: two descriptors).
pub const MAX_MANY_OPEN: usize = 8;

/// `N.readMany(mints, windows, side, allowPartial, withSignatures,
/// withMarket, withEvents, withOrder, withTx, columns)`: opens a
/// `tokenTradesMany` read (`mints`: the mints joined by `"\n"`, `windows`:
/// a `Float64Array` of `since, until` per mint, both made by the
/// bootstrap); its handle. Reads nothing yet.
fn read_many(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let request = match many_request(scope, &args) {
        Ok(r) => r,
        Err((code, message)) => {
            throw(scope, code, &message, None);
            return;
        }
    };
    if !read_allowed(scope) {
        return;
    }
    let mut cursor = match funrun_proto::many::ManyCursor::new(request) {
        Ok(c) => c,
        Err(e) => {
            throw(scope, &e.code, &e.message, e.retry_after_ms);
            return;
        }
    };
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    // Looked at between the reader's token reads: the execution stopped
    // (cancelled, a limit) or its read time used up.
    let (running, reads) = (s.running.clone(), s.reads.clone());
    let read_ns = s.limits.read_ms.saturating_mul(1_000_000);
    cursor.stop = Some(Arc::new(move || {
        running.as_ref().is_some_and(|r| r.reason().is_some()) || reads.ns() > read_ns
    }));
    if s.many.len() >= MAX_MANY_OPEN {
        drop(s);
        let message = format!(
            "At most {MAX_MANY_OPEN} tokenTradesMany reads are open at once: finish one (or break out of its loop) first"
        );
        throw(scope, codes::INVALID_ARGUMENT, &message, None);
        return;
    }
    let handle = s.next_many;
    s.next_many += 1;
    s.many.insert(handle, cursor);
    drop(s);
    rv.set(v8::Integer::new_from_unsigned(scope, handle).into());
}

fn many_request(
    scope: &mut v8::PinScope<'_, '_>,
    args: &v8::FunctionCallbackArguments,
) -> Result<funrun_proto::many::ManyRequest, (&'static str, String)> {
    let invalid = |m: &str| (codes::INVALID_ARGUMENT, m.to_owned());
    let mints = string_arg(scope, args.get(0))
        .ok_or_else(|| invalid("tokens must be an array of mint addresses"))?;
    let windows = v8::Local::<v8::Float64Array>::try_from(args.get(1))
        .map_err(|_| invalid("Invalid token windows"))?;
    let n = windows.length() / 2;
    if n > funrun_proto::many::MAX_TOKENS {
        return Err(invalid(&format!(
            "tokenTradesMany reads 1 to {} tokens",
            funrun_proto::many::MAX_TOKENS
        )));
    }
    let mut ms = vec![0f64; 2 * n];
    if windows.length() != 2 * n || windows.copy_contents(bytemuck_f64(&mut ms)) != 16 * n {
        return Err(invalid("Invalid token windows"));
    }
    // One string, the mints joined by "\n" (none holds one).
    let names: Vec<&str> = if n == 0 {
        Vec::new()
    } else {
        mints.split('\n').collect()
    };
    if names.len() != n {
        return Err(invalid("Invalid token windows"));
    }
    let mut tokens = Vec::with_capacity(n);
    for (i, mint) in names.into_iter().enumerate() {
        let ms_of = |x: f64| (x.is_finite() && x.abs() < 9.0e15).then_some(x.trunc() as i64);
        let (Some(since_ms), Some(until_ms)) = (ms_of(ms[2 * i]), ms_of(ms[2 * i + 1])) else {
            return Err((
                codes::INVALID_WINDOW,
                "sinceMs and untilMs must be finite numbers".into(),
            ));
        };
        tokens.push(funrun_proto::many::ManyToken {
            mint: mint.to_owned(),
            since_ms,
            until_ms,
        });
    }
    let side = match string_arg(scope, args.get(2)).as_deref() {
        Some("any") => SideFilter::Any,
        Some("buy") => SideFilter::Buy,
        Some("sell") => SideFilter::Sell,
        _ => return Err(invalid(r#"side must be "buy" or "sell""#)),
    };
    let names = args.get(9);
    let columns = if names.is_null_or_undefined() {
        None
    } else {
        let text = string_arg(scope, names)
            .ok_or_else(|| invalid("columns must be an array of column names"))?;
        Some(column_mask(&text).ok_or_else(|| {
            invalid(
                "Unknown column in columns (names of HourBatch columns, e.g. \"timeMs\", \"market.flags\")",
            )
        })?)
    };
    Ok(funrun_proto::many::ManyRequest {
        tokens,
        side,
        allow_partial: args.get(3).is_true(),
        with_signatures: args.get(4).is_true(),
        with_market: args.get(5).is_true() || args.get(6).is_true(),
        with_events: args.get(6).is_true(),
        with_order: args.get(7).is_true(),
        with_tx: args.get(8).is_true(),
        columns,
    })
}

/// The bytes of `v` (for `copy_contents`).
fn bytemuck_f64(v: &mut [f64]) -> &mut [u8] {
    // SAFETY: any byte pattern is a valid f64; same memory, same length in bytes.
    unsafe { std::slice::from_raw_parts_mut(v.as_mut_ptr().cast::<u8>(), std::mem::size_of_val(v)) }
}

/// `N.readManyNext(handle)`: the next batch of a `tokenTradesMany` read,
/// with `token` (its mint) and `tokenIndex` (its place in the tokens asked
/// for); `null` after the last (the read is then closed), `undefined` when
/// the reader gave a turn back before its next batch (call again). An error
/// closes the read too.
fn read_many_next(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let Some(handle) = number_arg(args.get(0)).filter(|n| n.fract() == 0.0 && *n >= 0.0) else {
        throw(scope, codes::INVALID_ARGUMENT, "Invalid read handle", None);
        return;
    };
    if !read_allowed(scope) {
        return;
    }
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    let Some(mut cursor) = s.many.remove(&(handle as u32)) else {
        rv.set_null();
        return;
    };
    let reader = s.reader.clone();
    let reads = s.reads.clone();
    s.read_calls += 1;
    let result = reads.measure(|| reader.read_many(&mut cursor));
    let many = match result {
        Ok(ManyStep::Done) => {
            rv.set_null();
            return;
        }
        // Its share of work done: `undefined`, the bootstrap calls again
        // (the execution can be stopped in between).
        Ok(ManyStep::Yield) => {
            s.many.insert(handle as u32, cursor);
            return;
        }
        Ok(ManyStep::Batch(many)) => many,
        Err(e) if e.code == funrun_proto::many::CANCELLED => {
            let failure = match s.running.as_ref().and_then(|r| r.reason()) {
                Some(reason) => crate::worker::stop_failure(reason, &s.limits),
                None => crate::worker::read_time_failure(&s.limits),
            };
            drop(s);
            throw(scope, &failure.code, &failure.message, None);
            return;
        }
        Err(e) => {
            drop(s);
            throw(scope, &e.code, &e.message, e.retry_after_ms);
            return;
        }
    };
    let mint = cursor
        .request
        .tokens
        .get(many.token)
        .map(|t| t.mint.clone())
        .unwrap_or_default();
    s.many.insert(handle as u32, cursor);
    drop(s);
    let Some(object) = batch_value(scope, many.batch) else {
        return;
    };
    let key = v8::String::new_from_utf8(scope, b"token", v8::NewStringType::Internalized).unwrap();
    let value = v8::String::new(scope, &mint).unwrap_or_else(|| v8::String::empty(scope));
    object.set(scope, key.into(), value.into());
    let key =
        v8::String::new_from_utf8(scope, b"tokenIndex", v8::NewStringType::Internalized).unwrap();
    let value = v8::Number::new(scope, many.token as f64);
    object.set(scope, key.into(), value.into());
    rv.set(object.into());
}

/// `N.readManyDrop(handle)`: closes a `tokenTradesMany` read (`return()`
/// of its iterator); nothing when already closed.
fn read_many_drop(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: Rv) {
    if let Some(handle) = number_arg(args.get(0)).filter(|n| n.fract() == 0.0 && *n >= 0.0) {
        state(scope).borrow_mut().many.remove(&(handle as u32));
    }
}

/// Requests of one batch handed to the reader at most (the bootstrap cuts
/// its batches there too).
pub const MAX_HINTED: usize = 64;

/// `N.hint(kind, key, since, until, side, allowPartial, withSignatures,
/// after, withMarket, withEvents, withOrder, withTx, columns)`: adds a read of the
/// batch about to be read (`FUNRUN_BATCH_READS`); `N.hint()` (no argument)
/// hands the batch to [`HistoryReader::hint_reads`] (two reads or more). A hint only: never
/// throws, reads nothing for the guest, not a read call; its CPU time is
/// read time (`read_ms`), as the reads'. Invalid requests are left out
/// (their read throws at its turn), and so is everything once the reads
/// are over their limits (they throw too).
fn hint(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: Rv) {
    let last = args.length() == 0;
    let request = if last {
        None
    } else {
        read_request(scope, &args).ok()
    };
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    if s.mode == Mode::Load {
        return;
    }
    if let Some(r) = request
        && s.hints.len() < MAX_HINTED
    {
        s.hints.push(r);
    }
    if !last {
        return;
    }
    let requests = std::mem::take(&mut s.hints);
    let over = s.read_over
        || s.read_bytes >= s.limits.read_bytes
        || s.reads.ns() > s.limits.read_ms.saturating_mul(1_000_000);
    if requests.len() < 2 || over {
        return;
    }
    let (reader, reads) = (s.reader.clone(), s.reads.clone());
    // No guest code runs while the state is borrowed.
    reads.measure(|| reader.hint_reads(&requests));
}

/// Bytes a batch costs against `ExecLimits::read_bytes`.
pub fn batch_bytes(b: &HourBatch) -> u64 {
    // Without `columns`: u32 line, u16 op, 14 × 8-byte columns, 4 × u8,
    // 4 × 4-byte addresses (unchanged); with: the columns it holds.
    let per_row = match b.columns {
        None => 4 + 2 + 14 * 8 + 4 + 4 * 4,
        Some(mask) => {
            // `signalFlags` (1 byte) only when named.
            funrun_proto::columns::column::row_bytes(
                mask & (funrun_proto::columns::column::BASE
                    | funrun_proto::columns::column::SIGNAL_FLAGS
                    | funrun_proto::columns::column::QUOTE_PRICE_SOL
                    | funrun_proto::columns::column::TOKEN_OWNER),
            )
        }
    };
    let strings: usize = b.addresses.iter().map(|a| a.len() + 16).sum::<usize>()
        + b.signatures.as_ref().map_or(0, |s| {
            s.iter()
                .map(|x| x.as_ref().map_or(0, String::len) + 16)
                .sum()
        });
    let market = match (&b.market, b.columns) {
        (None, _) => 0,
        (Some(_), None) => funrun_proto::columns::MarketColumns::ROW_BYTES,
        // The signed reserves count only in reads that name them.
        (Some(_), Some(mask)) => funrun_proto::columns::column::row_bytes(
            mask & (funrun_proto::columns::column::MARKET
                | funrun_proto::columns::column::MARKET_SIGNED),
        ),
    };
    let order = b
        .order
        .as_ref()
        .map_or(0, |_| funrun_proto::columns::OrderColumns::ROW_BYTES);
    let tx =
        b.tx.as_ref()
            .map_or(0, |_| funrun_proto::columns::TxColumns::ROW_BYTES);
    (b.len * (per_row + market + order + tx) + strings) as u64
}

/// Moves a Rust `Vec` into an `ArrayBuffer` without copying its contents,
/// charged to the array buffer budget. `None` when over budget.
macro_rules! column {
    ($scope:expr, $budget:expr, $vec:expr, $array:ident) => {{
        let data = $vec;
        let len = data.len();
        let buffer = if len == 0 {
            Some(v8::ArrayBuffer::new($scope, 0))
        } else {
            crate::engine::charged_backing_store($budget, data)
                .map(|store| v8::ArrayBuffer::with_backing_store($scope, &store))
        };
        buffer.and_then(|buffer| v8::$array::new($scope, buffer, 0, len))
    }};
}

fn batch_object<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    budget: &Arc<BufferBudget>,
    b: HourBatch,
) -> Option<v8::Local<'s, v8::Object>> {
    let object = v8::Object::new(scope);
    // A read with `columns` gets those columns only.
    let mask = b.columns;
    let has = |name: &str| {
        mask.is_none_or(|m| funrun_proto::columns::column::of(name).is_some_and(|bit| m & bit != 0))
    };
    let put = |scope: &mut v8::PinScope<'s, '_>, name: &str, value: v8::Local<'s, v8::Value>| {
        let key =
            v8::String::new_from_utf8(scope, name.as_bytes(), v8::NewStringType::Internalized)
                .unwrap();
        object.set(scope, key.into(), value);
    };
    let hour = v8::Number::new(scope, b.hour as f64);
    put(scope, "hour", hour.into());
    let source: v8::Local<v8::Value> = match b.source {
        BatchSource::Sealed => v8::String::new(scope, "sealed").unwrap().into(),
        BatchSource::Live => v8::String::new(scope, "live").unwrap().into(),
    };
    put(scope, "source", source);
    let complete = v8::Boolean::new(scope, b.complete);
    put(scope, "complete", complete.into());
    let skipped = v8::Integer::new_from_unsigned(scope, b.skipped);
    put(scope, "skipped", skipped.into());
    let length = v8::Number::new(scope, b.len as f64);
    put(scope, "length", length.into());
    let addresses = strings(scope, b.addresses.iter().map(|a| Some(a.as_str())));
    put(scope, "addresses", addresses.into());
    if has("line") {
        let v = column!(scope, budget, b.line, Uint32Array)?;
        put(scope, "line", v.into());
    }
    if has("op") {
        let v = column!(scope, budget, b.op, Uint16Array)?;
        put(scope, "op", v.into());
    }
    if has("slot") {
        let v = column!(scope, budget, b.slot, Float64Array)?;
        put(scope, "slot", v.into());
    }
    if has("timeMs") {
        let v = column!(scope, budget, b.time_ms, Float64Array)?;
        put(scope, "timeMs", v.into());
    }
    if has("receivedMs") {
        let v = column!(scope, budget, b.received_ms, Float64Array)?;
        put(scope, "receivedMs", v.into());
    }
    if has("side") {
        let v = column!(scope, budget, b.side, Uint8Array)?;
        put(scope, "side", v.into());
    }
    if has("protocol") {
        let v = column!(scope, budget, b.protocol, Uint8Array)?;
        put(scope, "protocol", v.into());
    }
    if has("mint") {
        let v = column!(scope, budget, b.mint, Uint32Array)?;
        put(scope, "mint", v.into());
    }
    if has("pool") {
        let v = column!(scope, budget, b.pool, Int32Array)?;
        put(scope, "pool", v.into());
    }
    if has("trader") {
        let v = column!(scope, budget, b.trader, Int32Array)?;
        put(scope, "trader", v.into());
    }
    if has("quoteMint") {
        let v = column!(scope, budget, b.quote_mint, Uint32Array)?;
        put(scope, "quoteMint", v.into());
    }
    if has("tokenRaw") {
        let v = column!(scope, budget, b.token_raw, BigUint64Array)?;
        put(scope, "tokenRaw", v.into());
    }
    if has("tokenDecimals") {
        let v = column!(scope, budget, b.token_decimals, Uint8Array)?;
        put(scope, "tokenDecimals", v.into());
    }
    if has("quoteRaw") {
        let v = column!(scope, budget, b.quote_raw, BigUint64Array)?;
        put(scope, "quoteRaw", v.into());
    }
    if has("quoteDecimals") {
        let v = column!(scope, budget, b.quote_decimals, Uint8Array)?;
        put(scope, "quoteDecimals", v.into());
    }
    if has("tokenAmount") {
        let v = column!(scope, budget, b.token_amount, Float64Array)?;
        put(scope, "tokenAmount", v.into());
    }
    if has("quoteAmount") {
        let v = column!(scope, budget, b.quote_amount, Float64Array)?;
        put(scope, "quoteAmount", v.into());
    }
    if has("price") {
        let v = column!(scope, budget, b.price, Float64Array)?;
        put(scope, "price", v.into());
    }
    if has("priceSol") {
        let v = column!(scope, budget, b.price_sol, Float64Array)?;
        put(scope, "priceSol", v.into());
    }
    if has("priceUsd") {
        let v = column!(scope, budget, b.price_usd, Float64Array)?;
        put(scope, "priceUsd", v.into());
    }
    if has("quotePriceUsd") {
        let v = column!(scope, budget, b.quote_price_usd, Float64Array)?;
        put(scope, "quotePriceUsd", v.into());
    }
    if has("usdValue") {
        let v = column!(scope, budget, b.usd_value, Float64Array)?;
        put(scope, "usdValue", v.into());
    }
    // Only when named in `columns` (no read without `columns` has it).
    if mask.is_some_and(|m| m & funrun_proto::columns::column::SIGNAL_FLAGS != 0) {
        let v = column!(scope, budget, b.signal_flags, Uint8Array)?;
        put(scope, "signalFlags", v.into());
    }
    if mask.is_some_and(|m| m & funrun_proto::columns::column::QUOTE_PRICE_SOL != 0) {
        let v = column!(scope, budget, b.quote_price_sol, Float64Array)?;
        put(scope, "quotePriceSol", v.into());
    }
    if mask.is_some_and(|m| m & funrun_proto::columns::column::TOKEN_OWNER != 0) {
        let v = column!(scope, budget, b.token_owner, Int32Array)?;
        put(scope, "tokenOwner", v.into());
    }
    if let Some(signatures) = &b.signatures {
        let v = strings(scope, signatures.iter().map(Option::as_deref));
        put(scope, "signatures", v.into());
    }
    if let Some(m) = b.market {
        let market = v8::Object::new(scope);
        let mput = |scope: &mut v8::PinScope<'s, '_>,
                    name: &str,
                    value: v8::Local<'s, v8::Value>| {
            let key =
                v8::String::new_from_utf8(scope, name.as_bytes(), v8::NewStringType::Internalized)
                    .unwrap();
            market.set(scope, key.into(), value);
        };
        if has("market.tokenReserve") {
            let v = column!(scope, budget, m.token_reserve, BigUint64Array)?;
            mput(scope, "tokenReserve", v.into());
        }
        if has("market.quoteReserve") {
            let v = column!(scope, budget, m.quote_reserve, BigUint64Array)?;
            mput(scope, "quoteReserve", v.into());
        }
        if has("market.virtualTokenReserve") {
            let v = column!(scope, budget, m.virtual_token_reserve, BigUint64Array)?;
            mput(scope, "virtualTokenReserve", v.into());
        }
        if has("market.virtualQuoteReserve") {
            let v = column!(scope, budget, m.virtual_quote_reserve, BigUint64Array)?;
            mput(scope, "virtualQuoteReserve", v.into());
        }
        if has("market.poolFeeBps") {
            let v = column!(scope, budget, m.pool_fee_bps, Float64Array)?;
            mput(scope, "poolFeeBps", v.into());
        }
        if has("market.routeFeeBps") {
            let v = column!(scope, budget, m.route_fee_bps, Float64Array)?;
            mput(scope, "routeFeeBps", v.into());
        }
        if has("market.holderRewardsBps") {
            let v = column!(scope, budget, m.holder_rewards_bps, Float64Array)?;
            mput(scope, "holderRewardsBps", v.into());
        }
        if has("market.creatorFeeRecipient") {
            let v = column!(scope, budget, m.creator_fee_recipient, Int32Array)?;
            mput(scope, "creatorFeeRecipient", v.into());
        }
        if has("market.signer") {
            let v = column!(scope, budget, m.signer, Int32Array)?;
            mput(scope, "signer", v.into());
        }
        if has("market.priorityFeeRaw") {
            let v = column!(scope, budget, m.priority_fee_raw, BigUint64Array)?;
            mput(scope, "priorityFeeRaw", v.into());
        }
        if has("market.flags") {
            let v = column!(scope, budget, m.flags, Uint16Array)?;
            mput(scope, "flags", v.into());
        }
        if has("market.event") {
            let v = column!(scope, budget, m.event, Uint8Array)?;
            mput(scope, "event", v.into());
        }
        // Only when named in `columns` (not part of `withMarket`).
        let named = |name: &str| {
            mask.is_some_and(|m| {
                funrun_proto::columns::column::of(name).is_some_and(|bit| m & bit != 0)
            })
        };
        if named("market.virtualTokenReserveSigned") {
            let v = column!(scope, budget, m.virtual_token_reserve_signed, BigInt64Array)?;
            mput(scope, "virtualTokenReserveSigned", v.into());
        }
        if named("market.virtualQuoteReserveSigned") {
            let v = column!(scope, budget, m.virtual_quote_reserve_signed, BigInt64Array)?;
            mput(scope, "virtualQuoteReserveSigned", v.into());
        }
        put(scope, "market", market.into());
    }
    if let Some(o) = b.order {
        let order = v8::Object::new(scope);
        let oput = |scope: &mut v8::PinScope<'s, '_>,
                    name: &str,
                    value: v8::Local<'s, v8::Value>| {
            let key =
                v8::String::new_from_utf8(scope, name.as_bytes(), v8::NewStringType::Internalized)
                    .unwrap();
            order.set(scope, key.into(), value);
        };
        let v = column!(scope, budget, o.tx_index, Uint32Array)?;
        oput(scope, "txIndex", v.into());
        let v = column!(scope, budget, o.event_index, Uint16Array)?;
        oput(scope, "eventIndex", v.into());
        let v = column!(scope, budget, o.block_time_ms, Float64Array)?;
        oput(scope, "blockTimeMs", v.into());
        let v = column!(scope, budget, o.flags, Uint8Array)?;
        oput(scope, "flags", v.into());
        put(scope, "order", order.into());
    }
    if let Some(t) = b.tx {
        let tx = v8::Object::new(scope);
        let tput = |scope: &mut v8::PinScope<'s, '_>,
                    name: &str,
                    value: v8::Local<'s, v8::Value>| {
            let key =
                v8::String::new_from_utf8(scope, name.as_bytes(), v8::NewStringType::Internalized)
                    .unwrap();
            tx.set(scope, key.into(), value);
        };
        let v = column!(scope, budget, t.id, Uint32Array)?;
        tput(scope, "id", v.into());
        let v = column!(scope, budget, t.index, Uint16Array)?;
        tput(scope, "index", v.into());
        let v = column!(scope, budget, t.flags, Uint8Array)?;
        tput(scope, "flags", v.into());
        put(scope, "tx", tx.into());
    }
    Some(object)
}

/// An array of strings; `None` becomes `null`.
fn strings<'s, 'a>(
    scope: &mut v8::PinScope<'s, '_>,
    list: impl Iterator<Item = Option<&'a str>>,
) -> v8::Local<'s, v8::Array> {
    let elements: Vec<v8::Local<v8::Value>> = list
        .map(|s| match s {
            Some(s) => v8::String::new(scope, s)
                .unwrap_or_else(|| v8::String::empty(scope))
                .into(),
            None => v8::null(scope).into(),
        })
        .collect();
    v8::Array::new_with_elements(scope, &elements)
}

fn json_result<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    result: Result<serde_json::Value, funrun_proto::columns::ReadError>,
) -> Option<v8::Local<'s, v8::Value>> {
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    s.read_calls += 1;
    let value = match result {
        Ok(value) => value,
        Err(e) => {
            drop(s);
            throw(scope, &e.code, &e.message, e.retry_after_ms);
            return None;
        }
    };
    let text = value.to_string();
    s.read_bytes += text.len() as u64;
    if s.read_bytes > s.limits.read_bytes {
        s.read_over = true;
        let message = format!("History reads went over {} bytes", s.limits.read_bytes);
        drop(s);
        throw(scope, codes::READ_LIMIT, &message, None);
        return None;
    }
    drop(s);
    let text = v8::String::new(scope, &text)?;
    v8::json::parse(scope, text)
}

/// Checked before every `HistoryReader` call: not at load, and under the
/// read limits (bytes and read time). A read in progress always finishes:
/// one call is bounded (one hour, one page).
fn read_allowed(scope: &mut v8::PinScope<'_, '_>) -> bool {
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    if s.mode == Mode::Load {
        drop(s);
        throw(
            scope,
            codes::INVALID_PROGRAM,
            "History reads are not available at load",
            None,
        );
        return false;
    }
    if s.read_over || s.read_bytes >= s.limits.read_bytes {
        s.read_over = true;
        let message = format!("History reads went over {} bytes", s.limits.read_bytes);
        drop(s);
        throw(scope, codes::READ_LIMIT, &message, None);
        return false;
    }
    if s.reads.ns() > s.limits.read_ms.saturating_mul(1_000_000) {
        // The watchdog stops the execution at its next tick.
        let failure = crate::worker::read_time_failure(&s.limits);
        drop(s);
        throw(scope, &failure.code, &failure.message, None);
        return false;
    }
    true
}

/// `N.totals(mint, quote)`.
fn totals(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    if !read_allowed(scope) {
        return;
    }
    let quote = args.get(1);
    let (Some(mint), Some(quote)) = (
        string_arg(scope, args.get(0)),
        if quote.is_null_or_undefined() {
            Some(None)
        } else {
            string_arg(scope, quote).map(Some)
        },
    ) else {
        throw(
            scope,
            codes::INVALID_ARGUMENT,
            "Expected a mint address",
            None,
        );
        return;
    };
    let (reader, reads) = {
        let slot = state(scope);
        let s = slot.borrow();
        (s.reader.clone(), s.reads.clone())
    };
    let result = reads.measure(|| reader.token_totals(&mint, quote.as_deref()));
    if let Some(v) = json_result(scope, result) {
        rv.set(v);
    }
}

/// `N.info(mint)`: `/v1/tokens/{mint}/info`.
fn info(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    if !read_allowed(scope) {
        return;
    }
    let Some(mint) = string_arg(scope, args.get(0)) else {
        throw(
            scope,
            codes::INVALID_ARGUMENT,
            "Expected a mint address",
            None,
        );
        return;
    };
    let (reader, reads) = {
        let slot = state(scope);
        let s = slot.borrow();
        (s.reader.clone(), s.reads.clone())
    };
    let result = reads.measure(|| reader.token_info(&mint));
    if let Some(v) = json_result(scope, result) {
        rv.set(v);
    }
}

/// `N.snapshots(queryJson)`: `ctx.data.tokenSnapshots` /
/// `creatorHistory`, an object shaped as a `ctx.compute` result. Counts in
/// the read calls and read bytes as a read.
fn snapshots(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    if !read_allowed(scope) {
        return;
    }
    let text = string_arg(scope, args.get(0)).unwrap_or_default();
    let query = serde_json::from_str::<serde_json::Value>(&text)
        .map_err(|_| "The query is not JSON".to_string())
        .and_then(|v| funrun_proto::snapshots::parse(&v, now_ms()).map_err(|e| e.message));
    let query = match query {
        Ok(q) => q,
        Err(m) => {
            throw(scope, codes::INVALID_ARGUMENT, &m, None);
            return;
        }
    };
    let (reader, reads, running, left) = {
        let slot = state(scope);
        let s = slot.borrow();
        let left = s.limits.read_bytes.saturating_sub(s.read_bytes);
        (s.reader.clone(), s.reads.clone(), s.running.clone(), left)
    };
    // A creator's wallet read counts as a wallet read would (its batches).
    let wallet_bytes = std::sync::atomic::AtomicU64::new(0);
    let control = funrun_proto::snapshots::Control {
        cancelled: &|| running.as_ref().is_some_and(|r| r.reason().is_some()),
        read: &|b| {
            let n = batch_bytes(b);
            wallet_bytes.fetch_add(n, std::sync::atomic::Ordering::Relaxed) + n <= left
        },
    };
    let result = reads.measure(|| reader.token_snapshots(&query, &control));
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    s.read_calls += 1;
    s.read_bytes += wallet_bytes.into_inner();
    let r = match result {
        Ok(r) => r,
        Err(e) => {
            if e.code == funrun_proto::snapshots::codes::READ_LIMIT {
                s.read_over = true;
                let message = format!("History reads went over {} bytes", s.limits.read_bytes);
                drop(s);
                throw(scope, codes::READ_LIMIT, &message, None);
                return;
            }
            drop(s);
            throw(scope, &e.code, &e.message, e.retry_after_ms);
            return;
        }
    };
    s.read_bytes += r.bytes();
    if s.read_bytes > s.limits.read_bytes {
        s.read_over = true;
        let message = format!("History reads went over {} bytes", s.limits.read_bytes);
        drop(s);
        throw(scope, codes::READ_LIMIT, &message, None);
        return;
    }
    let budget = s.budget.clone();
    drop(s);
    match compute_object(scope, &budget, r) {
        Some(o) => rv.set(o.into()),
        None => throw(
            scope,
            codes::MEMORY_LIMIT,
            "The snapshots went over the array buffer budget (heap_bytes)",
            None,
        ),
    }
}

/// `N.volume(paramsJson)`: one page of `/v1/volume/search`.
fn volume(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    if !read_allowed(scope) {
        return;
    }
    let text = string_arg(scope, args.get(0)).unwrap_or_default();
    let Ok(params) = serde_json::from_str::<Vec<(String, String)>>(&text) else {
        throw(
            scope,
            codes::INVALID_ARGUMENT,
            "Invalid search parameters",
            None,
        );
        return;
    };
    let (reader, reads) = {
        let slot = state(scope);
        let s = slot.borrow();
        (s.reader.clone(), s.reads.clone())
    };
    let result = reads.measure(|| reader.volume_search(&params));
    if let Some(v) = json_result(scope, result) {
        rv.set(v);
    }
}

// ---- ctx.compute -----------------------------------------------------------------

/// A result to write to storage, streamed by the bootstrap in chunks.
pub struct Output {
    result: funrun_proto::compute::ComputeResult,
    row: usize,
}

/// One compute call at a time per sandbox process (an account): its worker
/// threads are the account's share of the cores. Others wait their turn
/// (wall time given back as a read wait), checking every few milliseconds whether
/// their execution was stopped (cancelled, out of time): a waiting
/// execution then ends at once instead of holding its isolate until the
/// orchestrator kills the whole process.
static COMPUTE_TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Why a wait for the compute turn ended without it.
#[derive(Debug, PartialEq)]
enum NoTurn {
    /// The execution was stopped.
    Stopped,
    /// The execution has no wait left to give back to its wall limit.
    Busy,
}

/// The compute turn, unless `stopped` or `no_wait_left` says so first.
fn compute_turn(
    stopped: &dyn Fn() -> bool,
    no_wait_left: &dyn Fn() -> bool,
) -> Result<std::sync::MutexGuard<'static, ()>, NoTurn> {
    use std::sync::TryLockError;
    loop {
        match COMPUTE_TURN.try_lock() {
            Ok(g) => return Ok(g),
            Err(TryLockError::Poisoned(p)) => return Ok(p.into_inner()),
            Err(TryLockError::WouldBlock) => {}
        }
        if stopped() {
            return Err(NoTurn::Stopped);
        }
        if no_wait_left() {
            return Err(NoTurn::Busy);
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// How often a running compute call reports its usage (`FromSandbox::Progress`).
const COMPUTE_PROGRESS: std::time::Duration = std::time::Duration::from_secs(1);

/// Worker threads of a compute call (`FUNRUN_COMPUTE_THREADS`, default 2).
pub fn compute_threads() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("FUNRUN_COMPUTE_THREADS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map_or(2, |n| n.clamp(1, 16))
    })
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// `N.computeAsk()`: before a `ctx.compute` call, a promise settled once
/// the execution has its share of the account's daily budget (at once when
/// granted already). The orchestrator reserves it only now
/// (`HostOp::ComputeAllowance`), so executions that never compute hold
/// none. The first ask is not counted as a context operation; after a
/// refusal, calls before its `retryAfterMs` are refused here and later asks
/// count.
fn compute_ask(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    // The plan is checked before any share is asked: an invalid plan
    // reserves nothing (and says `invalid_plan`, not `compute_limit`).
    if let Some(text) = string_arg(scope, args.get(0)) {
        let checked = serde_json::from_str::<serde_json::Value>(&text)
            .map_err(|e| (codes::INVALID_PLAN, format!("The plan is not JSON: {e}")))
            .and_then(|value| {
                funrun_proto::compute::parse(&value, now_ms())
                    .map(|_| ())
                    .map_err(|e| (e.code, e.message))
            });
        if let Err((code, message)) = checked {
            let p = rejected(scope, code, &message);
            rv.set(p);
            return;
        }
    }
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    if s.mode == Mode::Load {
        drop(s);
        let p = rejected(
            scope,
            codes::INVALID_PROGRAM,
            "ctx.compute is not available at load",
        );
        rv.set(p);
        return;
    }
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        return;
    };
    rv.set(resolver.get_promise(scope).into());
    if s.compute_granted {
        drop(s);
        let undefined = v8::undefined(scope);
        resolver.resolve(scope, undefined.into());
        return;
    }
    // Refused a moment ago: the same answer until its `retryAfterMs`,
    // without asking the orchestrator again.
    if let Some((until, r)) = &s.compute_refused {
        let left = until.saturating_duration_since(std::time::Instant::now());
        if !left.is_zero() {
            let (code, message) = (r.code.clone(), r.message.clone());
            let retry = (left.as_millis() as u64).max(1);
            drop(s);
            let error = sdk_error(scope, &code, &message, Some(retry));
            resolver.reject(scope, error);
            return;
        }
        s.compute_refused = None;
    }
    // Asking again after a refusal is a context operation, under the same
    // limit (asks sent together before any answer are free).
    if s.compute_was_refused {
        if s.host_ops >= s.limits.host_ops {
            let message = format!("More than {} context operations", s.limits.host_ops);
            drop(s);
            let error = sdk_error(scope, codes::OP_LIMIT, &message, None);
            resolver.reject(scope, error);
            return;
        }
        s.host_ops += 1;
    }
    s.compute_asks += 1;
    let call = s.next_call;
    s.next_call += 1;
    s.pending.insert(
        call,
        PendingOp {
            resolver: v8::Global::new(scope, resolver),
            allowance: true,
        },
    );
    s.out.send(&FromSandbox::Op {
        exec: s.exec.clone(),
        call,
        op: HostOp::ComputeAllowance,
    });
}

/// `N.compute(planJson, toStorage)`: runs the plan (or plans) natively over
/// the history; answers the result(s), or with `toStorage` a handle and a
/// summary for `N.computeChunk`.
fn compute(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    use funrun_proto::compute::{self as pc, Budget, Control};
    use std::sync::atomic::{AtomicU64, Ordering};
    let Some(text) = string_arg(scope, args.get(0)) else {
        throw(scope, codes::INVALID_ARGUMENT, "Expected a plan", None);
        return;
    };
    let to_storage = args.get(1).is_true();
    if !read_allowed(scope) {
        return;
    }
    let value: serde_json::Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            throw(
                scope,
                codes::INVALID_PLAN,
                &format!("The plan is not JSON: {e}"),
                None,
            );
            return;
        }
    };
    let many = value.is_array();
    let plans = match pc::parse(&value, now_ms()) {
        Ok(p) => p,
        Err(e) => {
            throw(scope, e.code, &e.message, None);
            return;
        }
    };
    if to_storage && plans.len() != 1 {
        throw(
            scope,
            codes::INVALID_PLAN,
            "output writes the result of one plan",
            None,
        );
        return;
    }
    let (
        granted,
        reader,
        reads,
        running,
        cpu_left,
        trades_left,
        out,
        exec,
        ns_before,
        trades_before,
    ) = {
        let slot = state(scope);
        let s = slot.borrow();
        (
            s.compute_granted,
            s.reader.clone(),
            s.reads.clone(),
            s.running.clone(),
            s.limits
                .compute_ms
                .saturating_mul(1_000_000)
                .saturating_sub(s.compute_ns),
            s.limits.compute_trades.saturating_sub(s.compute_trades),
            s.out.clone(),
            s.exec.clone(),
            s.compute_ns,
            s.compute_trades,
        )
    };
    if to_storage && !state(scope).borrow().outputs.is_empty() {
        // The bootstrap writes one output at a time: its result waits here,
        // outside the heap budget, until written.
        throw(
            scope,
            codes::INVALID_ARGUMENT,
            "One ctx.compute output at a time per execution: await the one being written first",
            None,
        );
        return;
    }
    if !granted {
        // The bootstrap always asks first (`N.computeAsk`).
        throw(
            scope,
            codes::SANDBOX_ERROR,
            "ctx.compute ran before its allowance",
            None,
        );
        return;
    }
    if cpu_left == 0 || trades_left == 0 {
        throw(
            scope,
            codes::COMPUTE_LIMIT,
            "This execution used its ctx.compute budget (server time or trades): continue in another execution (ctx.jobs.continue)",
            None,
        );
        return;
    }
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let cancelled = || running.as_ref().is_some_and(|r| r.reason().is_some());
    let control = Control {
        budget: Budget {
            cpu_ns: cpu_left,
            trades: trades_left,
            memory_bytes: pc::COMPUTE_MEMORY_BYTES,
            result_rows: if to_storage {
                pc::MAX_OUTPUT_ROWS
            } else {
                pc::MAX_RESULT_ROWS
            },
            threads: compute_threads(),
        },
        cancelled: &cancelled,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: now_ms(),
    };
    // No guest code runs while the state is not borrowed either: the call
    // blocks this isolate's thread, its workers do the work. The wait for
    // the turn (time spent serving another execution of the account) and
    // the call itself are service time, not the program's: given back to
    // the wall limit whole (not up to `read_call_wait_ms`), within the
    // execution's `read_wait_ms`, reported to the orchestrator by the same
    // `ReadWait` frames so that both deadlines move together. A wait that
    // would use up the rest of `read_wait_ms` ends with a clear error
    // instead of a `wall_limit`.
    let no_wait_left = || running.as_ref().is_some_and(|r| r.read_wait_left_ns() == 0);
    let turn = match reads.measure_whole(|| compute_turn(&cancelled, &no_wait_left)) {
        Ok(turn) => turn,
        Err(NoTurn::Stopped) => {
            throw(
                scope,
                codes::CANCELLED,
                "The execution was stopped while its ctx.compute call waited for its turn",
                None,
            );
            return;
        }
        Err(NoTurn::Busy) => {
            throw(
                scope,
                codes::COMPUTE_LIMIT,
                "This ctx.compute call waited for its turn as long as an execution may wait: an account runs one ctx.compute call at a time and its other executions held it. Run fewer compute calls at once (e.g. one call for many wallets, or one execution after another) and retry",
                Some(5_000),
            );
            return;
        }
    };
    let done = std::sync::atomic::AtomicBool::new(false);
    let result = std::thread::scope(|threads| {
        // The usage so far, about every second: charged even if the process
        // dies in the call.
        threads.spawn(|| {
            let mut sent = 0u64;
            let tick = std::time::Duration::from_millis(20);
            let mut waited = std::time::Duration::ZERO;
            while !done.load(Ordering::Relaxed) {
                std::thread::sleep(tick);
                waited += tick;
                if waited < COMPUTE_PROGRESS {
                    continue;
                }
                waited = std::time::Duration::ZERO;
                let ns = cpu.load(Ordering::Relaxed);
                if ns != sent {
                    sent = ns;
                    out.send(&funrun_proto::ipc::FromSandbox::Progress {
                        exec: exec.clone(),
                        compute_ms: ns_before.saturating_add(ns) as f64 / 1e6,
                        compute_trades: trades_before
                            .saturating_add(trades.load(Ordering::Relaxed)),
                    });
                }
            }
        });
        let r = reads.measure_whole(|| reader.compute(&plans, &control));
        done.store(true, Ordering::Relaxed);
        r
    });
    drop(turn);
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    s.compute_ns += cpu.load(Ordering::Relaxed);
    s.compute_trades += trades.load(Ordering::Relaxed);
    s.compute_calls += 1;
    s.read_calls += 1;
    let mut results = match result {
        Ok(r) => r,
        Err(e) => {
            drop(s);
            let code = if e.code == "cancelled"
                && running.as_ref().is_some_and(|r| r.reason().is_some())
            {
                // The watchdog stops the execution with its own reason.
                codes::CANCELLED.to_string()
            } else {
                e.code
            };
            throw(scope, &code, &e.message, e.retry_after_ms);
            return;
        }
    };
    if to_storage {
        let r = results.pop().expect("one plan");
        // One storage object holds it all: refused before anything is written.
        let bytes = r.jsonl_bytes();
        if bytes > pc::MAX_OUTPUT_BYTES {
            drop(s);
            throw(
                scope,
                pc::codes::RESULT_LIMIT,
                &format!(
                    "the result is {} MiB of JSON lines ({} rows), more than the {} MiB of one storage object: add a limit, a top or a having, group less finely, or split the range into several calls",
                    bytes.div_ceil(1 << 20),
                    r.length,
                    pc::MAX_OUTPUT_BYTES >> 20
                ),
                None,
            );
            return;
        }
        let handle = s.next_output;
        s.next_output += 1;
        let summary = summary_json(&r);
        s.outputs.insert(handle, Output { result: r, row: 0 });
        drop(s);
        let text = serde_json::json!({"handle": handle, "summary": summary}).to_string();
        if let Some(t) = v8::String::new(scope, &text)
            && let Some(v) = v8::json::parse(scope, t)
        {
            rv.set(v);
        }
        return;
    }
    let bytes: u64 = results.iter().map(|r| r.bytes()).sum();
    s.read_bytes += bytes;
    if s.read_bytes > s.limits.read_bytes {
        s.read_over = true;
        let message = format!(
            "History reads went over {} bytes (write a large compute result to storage with {{ output }})",
            s.limits.read_bytes
        );
        drop(s);
        throw(scope, codes::READ_LIMIT, &message, None);
        return;
    }
    let budget = s.budget.clone();
    drop(s);
    let mut objects = Vec::with_capacity(results.len());
    for r in results {
        match compute_object(scope, &budget, r) {
            Some(o) => objects.push(v8::Local::<v8::Value>::from(o)),
            None => {
                throw(
                    scope,
                    codes::MEMORY_LIMIT,
                    "The compute result went over the array buffer budget (heap_bytes)",
                    None,
                );
                return;
            }
        }
    }
    if many {
        let a = v8::Array::new_with_elements(scope, &objects);
        rv.set(a.into());
    } else {
        rv.set(objects[0]);
    }
}

/// What a call answers besides its columns.
fn summary_json(r: &funrun_proto::compute::ComputeResult) -> serde_json::Value {
    serde_json::json!({
        "length": r.length,
        "keys": r.keys,
        "measures": r.measures,
        "coverage": r.coverage,
        "complete": r.complete,
        "skipped": r.skipped,
        "stats": r.stats,
    })
}

fn compute_object<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    budget: &Arc<BufferBudget>,
    r: funrun_proto::compute::ComputeResult,
) -> Option<v8::Local<'s, v8::Object>> {
    use funrun_proto::compute::Column;
    let text = summary_json(&r).to_string();
    let t = v8::String::new(scope, &text)?;
    let object = v8::Local::<v8::Object>::try_from(v8::json::parse(scope, t)?).ok()?;
    let columns = v8::Object::new(scope);
    for (name, col) in r.columns {
        let value: v8::Local<v8::Value> = match col {
            Column::Text(v) => strings(scope, v.iter().map(Option::as_deref)).into(),
            Column::F64(v) => column!(scope, budget, v, Float64Array)?.into(),
            Column::Int(v) => {
                let elements: Vec<v8::Local<v8::Value>> = v
                    .iter()
                    .map(|x| match x {
                        Some(n) => v8::BigInt::new_from_u64(scope, *n).into(),
                        None => v8::null(scope).into(),
                    })
                    .collect();
                v8::Array::new_with_elements(scope, &elements).into()
            }
        };
        let key = v8::String::new(scope, &name)?;
        columns.set(scope, key.into(), value);
    }
    let key = v8::String::new(scope, "columns")?;
    object.set(scope, key.into(), columns.into());
    Some(object)
}

/// `N.computeChunk(handle)`: the next JSON lines of a result written to
/// storage (about one storage chunk), or `null` after the last row.
fn compute_chunk(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let handle = number_arg(args.get(0)).map(|n| n as u32);
    let slot = state(scope);
    let mut s = slot.borrow_mut();
    let Some(o) = handle.and_then(|h| s.outputs.get_mut(&h)) else {
        drop(s);
        throw(
            scope,
            codes::INVALID_ARGUMENT,
            "Unknown compute output",
            None,
        );
        return;
    };
    if o.row >= o.result.length {
        rv.set_null();
        return;
    }
    let mut bytes = Vec::with_capacity(B64_MAX_BYTES);
    // Stops once past the chunk size, never in a row: a little over it.
    o.row = o.result.jsonl(o.row, B64_MAX_BYTES - 64 * 1024, &mut bytes);
    let budget = s.budget.clone();
    drop(s);
    bytes.shrink_to_fit();
    match column!(scope, &budget, bytes, Uint8Array) {
        Some(a) => rv.set(a.into()),
        None => throw(
            scope,
            codes::MEMORY_LIMIT,
            "The compute output went over the array buffer budget (heap_bytes)",
            None,
        ),
    }
}

/// `N.computeDrop(handle)`: frees a result written to storage.
fn compute_drop(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: Rv) {
    if let Some(h) = number_arg(args.get(0)) {
        let slot = state(scope);
        slot.borrow_mut().outputs.remove(&(h as u32));
    }
}

/// `N.encode(string)`: UTF-8 bytes (lone surrogates become U+FFFD).
/// The bytes are charged to the array buffer budget, like `new Uint8Array`.
fn encode(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let Some(text) = string_arg(scope, args.get(0)) else {
        let message = v8::String::new(scope, "encode expects a string").unwrap();
        let e = v8::Exception::type_error(scope, message);
        scope.throw_exception(e);
        return;
    };
    let budget = state(scope).borrow().budget.clone();
    match column!(scope, &budget, text.into_bytes(), Uint8Array) {
        Some(array) => rv.set(array.into()),
        None => {
            let message = v8::String::new(scope, "Array buffer allocation failed").unwrap();
            let e = v8::Exception::range_error(scope, message);
            scope.throw_exception(e);
        }
    }
}

/// `N.decode(uint8array, fatal, ignoreBOM)`.
fn decode(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(args.get(0)) else {
        let message = v8::String::new(scope, "decode expects a Uint8Array").unwrap();
        let e = v8::Exception::type_error(scope, message);
        scope.throw_exception(e);
        return;
    };
    let mut bytes = vec![0u8; view.byte_length()];
    view.copy_contents(&mut bytes);
    let fatal = args.get(1).is_true();
    let ignore_bom = args.get(2).is_true();
    let body = if !ignore_bom && bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        &bytes[3..]
    } else {
        &bytes[..]
    };
    let text = match std::str::from_utf8(body) {
        Ok(text) => std::borrow::Cow::Borrowed(text),
        Err(_) if fatal => {
            let message = v8::String::new(scope, "The encoded data was not valid utf-8").unwrap();
            let e = v8::Exception::type_error(scope, message);
            scope.throw_exception(e);
            return;
        }
        Err(_) => String::from_utf8_lossy(body),
    };
    match v8::String::new(scope, &text) {
        Some(s) => rv.set(s.into()),
        None => {
            let message = v8::String::new(scope, "String too long").unwrap();
            let e = v8::Exception::range_error(scope, message);
            scope.throw_exception(e);
        }
    }
}

/// Largest view `N.b64encode` accepts: one storage chunk.
const B64_MAX_BYTES: usize = funrun_proto::ipc::STORAGE_CHUNK_BYTES as usize;

/// `N.b64encode(view)`: base64 of the bytes of an `ArrayBufferView` (at most
/// one storage chunk), for `ctx.storage` writes.
fn b64encode(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(args.get(0)) else {
        let message = v8::String::new(scope, "b64encode expects a Uint8Array").unwrap();
        let e = v8::Exception::type_error(scope, message);
        scope.throw_exception(e);
        return;
    };
    if view.byte_length() > B64_MAX_BYTES {
        let message = v8::String::new(scope, "b64encode is limited to 4 MiB").unwrap();
        let e = v8::Exception::range_error(scope, message);
        scope.throw_exception(e);
        return;
    }
    let mut bytes = vec![0u8; view.byte_length()];
    view.copy_contents(&mut bytes);
    let text = funrun_proto::b64::encode(&bytes);
    match v8::String::new_from_one_byte(scope, text.as_bytes(), v8::NewStringType::Normal) {
        Some(s) => rv.set(s.into()),
        None => throw(
            scope,
            codes::SANDBOX_ERROR,
            "String allocation failed",
            None,
        ),
    }
}

/// `N.b64decodeInto(string, uint8array, offset)`: decodes a chunk straight
/// into `uint8array` at `offset` (no intermediate buffer: a large value read
/// in chunks costs its own size once). Answers the bytes written, or -1 when
/// the string is not canonical base64 or does not fit.
fn b64decode_into(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let text = v8::Local::<v8::String>::try_from(args.get(0))
        .ok()
        .filter(|s| s.length() <= funrun_proto::b64::encoded_len(B64_MAX_BYTES))
        .map(|s| s.to_rust_string_lossy(scope));
    let view = v8::Local::<v8::Uint8Array>::try_from(args.get(1)).ok();
    let offset = number_arg(args.get(2)).filter(|n| n.is_finite() && *n >= 0.0 && n.fract() == 0.0);
    let (Some(text), Some(view), Some(offset)) = (text, view, offset) else {
        let message =
            v8::String::new(scope, "b64decodeInto expects (string, Uint8Array, offset)").unwrap();
        let e = v8::Exception::type_error(scope, message);
        scope.throw_exception(e);
        return;
    };
    let offset = offset as usize;
    let fail = |rv: &mut Rv| rv.set_int32(-1);
    let Some(bytes) = funrun_proto::b64::decode(&text) else {
        return fail(&mut rv);
    };
    if offset
        .checked_add(bytes.len())
        .is_none_or(|end| end > view.byte_length())
    {
        return fail(&mut rv);
    }
    let Some(buffer) = view.buffer(scope) else {
        return fail(&mut rv);
    };
    let Some(data) = buffer.data() else {
        return fail(&mut rv);
    };
    // SAFETY: `byte_offset + offset + len` is inside the buffer of this live
    // view (checked above); no JavaScript runs (and detaches it) during the copy.
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            (data.as_ptr() as *mut u8).add(view.byte_offset() + offset),
            bytes.len(),
        );
    }
    rv.set_uint32(bytes.len() as u32);
}

/// `N.random(integerTypedArray)`: fills it from the kernel CSPRNG.
fn random(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: Rv) {
    let value = args.get(0);
    let integer = value.is_typed_array()
        && !value.is_float32_array()
        && !value.is_float64_array()
        && !value.is_float16_array();
    let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(value)
        .map_err(|_| ())
        .and_then(|v| if integer { Ok(v) } else { Err(()) })
    else {
        let message =
            v8::String::new(scope, "getRandomValues expects an integer typed array").unwrap();
        let e = v8::Exception::type_error(scope, message);
        scope.throw_exception(e);
        return;
    };
    let length = view.byte_length();
    if length > RANDOM_QUOTA {
        let message = v8::String::new(scope, "getRandomValues is limited to 65536 bytes").unwrap();
        let e = v8::Exception::error(scope, message);
        scope.throw_exception(e);
        return;
    }
    let mut bytes = vec![0u8; length];
    if !fill_random(&mut bytes) {
        throw(scope, codes::SANDBOX_ERROR, "No randomness available", None);
        return;
    }
    let Some(buffer) = view.buffer(scope) else {
        return;
    };
    let Some(data) = buffer.data() else { return };
    // SAFETY: `byte_offset + length` is inside the buffer of this live view;
    // JavaScript cannot run (and detach it) during this copy.
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            (data.as_ptr() as *mut u8).add(view.byte_offset()),
            length,
        );
    }
}

fn fill_random(mut out: &mut [u8]) -> bool {
    while !out.is_empty() {
        // SAFETY: valid buffer and length.
        let n = unsafe { libc::getrandom(out.as_mut_ptr().cast(), out.len(), 0) };
        if n < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return false;
        }
        out = &mut out[n as usize..];
    }
    true
}

#[cfg(test)]
mod tests {
    #[test]
    fn columns_are_moved_into_v8_without_copy_and_charged() {
        crate::engine::init_v8();
        let (_allocator, budget) = crate::engine::buffer_allocator(64 * 1024);
        let isolate = &mut v8::Isolate::new(Default::default());
        v8::scope!(let scope, isolate);
        let context = v8::Context::new(scope, Default::default());
        let scope = &mut v8::ContextScope::new(scope, context);
        let data: Vec<f64> = (0..4096).map(|i| i as f64).collect();
        let ptr = data.as_ptr() as usize;
        let array = column!(scope, &budget, data, Float64Array).unwrap();
        let buffer = array.buffer(scope).unwrap();
        assert_eq!(buffer.data().unwrap().as_ptr() as usize, ptr);
        assert_eq!(array.length(), 4096);
        assert_eq!(budget.used(), 4096 * 8);
        let raw: Vec<u64> = vec![u64::MAX; 8];
        let ptr = raw.as_ptr() as usize;
        let array = column!(scope, &budget, raw, BigUint64Array).unwrap();
        assert_eq!(
            array.buffer(scope).unwrap().data().unwrap().as_ptr() as usize,
            ptr
        );
        assert_eq!(budget.used(), 4096 * 8 + 64);
        // Over budget: nothing is created and nothing is charged.
        let big = vec![0u8; 64 * 1024];
        assert!(column!(scope, &budget, big, Uint8Array).is_none());
        assert_eq!(budget.used(), 4096 * 8 + 64);
    }

    #[test]
    fn charged_buffers_are_released_when_freed() {
        crate::engine::init_v8();
        let (_allocator, budget) = crate::engine::buffer_allocator(1 << 20);
        let store = crate::engine::charged_backing_store(&budget, vec![1u32; 1000]).unwrap();
        assert_eq!(budget.used(), 4000);
        drop(store);
        assert_eq!(budget.used(), 0);
    }

    /// An execution waiting for the compute turn behind a long call ends
    /// as soon as it is stopped (it used to wait the whole call, past its
    /// wall time, until the orchestrator killed the process), and the turn
    /// goes to the next one once free.
    #[test]
    fn a_stopped_execution_stops_waiting_for_the_compute_turn() {
        use super::{COMPUTE_TURN, compute_turn};
        use std::sync::atomic::{AtomicBool, Ordering};
        let held = COMPUTE_TURN.lock().unwrap();
        let stop = AtomicBool::new(false);
        let t = std::time::Instant::now();
        std::thread::scope(|s| {
            let waiter =
                s.spawn(|| compute_turn(&|| stop.load(Ordering::Relaxed), &|| false).err());
            std::thread::sleep(std::time::Duration::from_millis(50));
            stop.store(true, Ordering::Relaxed);
            assert_eq!(waiter.join().unwrap(), Some(super::NoTurn::Stopped));
        });
        assert!(t.elapsed() < std::time::Duration::from_millis(500));
        // No wait left: busy, at once.
        assert_eq!(
            compute_turn(&|| false, &|| true).err(),
            Some(super::NoTurn::Busy)
        );
        drop(held);
        assert!(compute_turn(&|| false, &|| true).is_ok());
    }
}
