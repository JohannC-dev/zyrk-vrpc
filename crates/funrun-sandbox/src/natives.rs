//! Native functions handed to the bootstrap (`N` in `bootstrap.js`). They are
//! never reachable from the global object.
use funrun_proto::columns::{BatchSource, HourBatch, ReadRequest, Scope, SideFilter};
use funrun_proto::ipc::{FailureKind, FromSandbox, HostOp};

use crate::codes;
use crate::worker::{ExecSlot, Mode, PendingOp};

/// Largest JSON payload of one host operation (state values are 1 MiB).
pub const MAX_OP_BYTES: usize = 2 * 1024 * 1024 + 4096;
/// `crypto.getRandomValues` quota, as in browsers.
const RANDOM_QUOTA: usize = 65_536;
const SDK_TAG: &str = "funrun.sdk_error";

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
    let functions: [(&str, v8::FunctionCallback); 8] = [
        ("fail", fail.map_fn_to()),
        ("op", op.map_fn_to()),
        ("read", read.map_fn_to()),
        ("totals", totals.map_fn_to()),
        ("volume", volume.map_fn_to()),
        ("encode", encode.map_fn_to()),
        ("decode", decode.map_fn_to()),
        ("random", random.map_fn_to()),
    ];
    for (name, callback) in functions {
        let function = v8::Function::builder_raw(callback).build(scope).unwrap();
        let key = v8::String::new(scope, name).unwrap();
        natives.set(scope, key.into(), function.into());
    }
    let key = v8::String::new(scope, "maxDepth").unwrap();
    let depth = v8::Integer::new_from_unsigned(scope, max_depth);
    natives.set(scope, key.into(), depth.into());
    natives
}

use v8::MapFnTo;

/// An `Error` with `code` (and `retryAfterMs`), tagged so that the sandbox
/// can tell it from errors made by guest code. The private tag holds its
/// [`FailureKind`] (by default the kind of `code`, see
/// [`codes::kind_of_sdk_code`]): uncaught, the execution fails with it.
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
        let tag = sdk_tag(scope);
        let kind = v8::Integer::new(scope, kind_index(kind));
        object.set_private(scope, tag, kind.into());
    }
    error
}

fn sdk_tag<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Private> {
    let name = v8::String::new(scope, SDK_TAG).unwrap();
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

/// `(kind, code, message)` of an error made by [`sdk_error`].
pub fn sdk_error_parts(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> Option<(FailureKind, String, String)> {
    if !value.is_object() {
        return None;
    }
    let object = value.to_object(scope)?;
    let tag = sdk_tag(scope);
    if !object.has_private(scope, tag).unwrap_or(false) {
        return None;
    }
    let kind = object
        .get_private(scope, tag)
        .and_then(|v| v.int32_value(scope))
        .and_then(|i| KINDS.get(i as usize).copied())
        .unwrap_or(FailureKind::User);
    v8::tc_scope!(let tc, scope);
    let read = |tc: &mut v8::PinScope<'_, '_>, name: &str| -> Option<String> {
        let key = v8::String::new(tc, name)?;
        let v = object.get(tc, key.into())?;
        v.is_string().then(|| v.to_rust_string_lossy(tc))
    };
    let code = read(tc, "code")?;
    let message = read(tc, "message").unwrap_or_default();
    Some((kind, code, message))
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
    let resolver = v8::PromiseResolver::new(scope).unwrap();
    let error = sdk_error(scope, code, message, None);
    resolver.reject(scope, error);
    resolver.get_promise(scope).into()
}

/// `N.fail(code, message)`: a tagged error for the bootstrap to throw.
fn fail(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let code = args.get(0).to_rust_string_lossy(scope);
    let message = args.get(1).to_rust_string_lossy(scope);
    let error = sdk_error(scope, &code, &message, None);
    rv.set(error);
}

/// `N.op(json, awaited)`: sends a host operation. Awaited operations return a
/// promise settled by `OpResult`; `console` calls are fire and forget.
fn op(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let awaited = args.get(1).is_true();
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
    let text = args.get(0).to_rust_string_lossy(scope);
    if text.len() > MAX_OP_BYTES {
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
    }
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
    s.host_ops += 1;
    let call = s.next_call;
    s.next_call += 1;
    if awaited {
        let resolver = v8::PromiseResolver::new(scope).unwrap();
        s.pending.insert(
            call,
            PendingOp {
                resolver: v8::Global::new(scope, resolver),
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

/// `N.read(kind, key, since, until, side, allowPartial, withSignatures, after)`:
/// one hour of history, or `null` after the last one.
fn read(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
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
        return;
    }
    if s.read_over || s.read_bytes >= s.limits.read_bytes {
        s.read_over = true;
        let message = format!("History reads went over {} bytes", s.limits.read_bytes);
        drop(s);
        throw(scope, codes::READ_LIMIT, &message, None);
        return;
    }
    let key = args.get(1).to_rust_string_lossy(scope);
    let scope_kind = match args.get(0).to_rust_string_lossy(scope).as_str() {
        "wallet" => Scope::Wallet(key),
        _ => Scope::Token(key),
    };
    let ms = |v: v8::Local<v8::Value>| -> Option<i64> {
        let n = v.number_value(scope)?;
        (n.is_finite() && n.abs() < 9.0e15).then_some(n.trunc() as i64)
    };
    let (Some(since_ms), Some(until_ms)) = (ms(args.get(2)), ms(args.get(3))) else {
        drop(s);
        throw(
            scope,
            codes::INVALID_WINDOW,
            "sinceMs and untilMs must be finite numbers",
            None,
        );
        return;
    };
    let side = match args.get(4).to_rust_string_lossy(scope).as_str() {
        "buy" => SideFilter::Buy,
        "sell" => SideFilter::Sell,
        _ => SideFilter::Any,
    };
    let after = args.get(7);
    let after_hour = if after.is_null_or_undefined() {
        None
    } else {
        ms(after)
    };
    let request = ReadRequest {
        scope: scope_kind,
        since_ms,
        until_ms,
        side,
        with_signatures: args.get(6).is_true(),
        allow_partial: args.get(5).is_true(),
        after_hour,
    };
    let reader = s.reader.clone();
    s.read_calls += 1;
    let result = reader.read_hour(&request);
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
    if !batch.consistent() {
        drop(s);
        throw(
            scope,
            codes::HISTORY_UNAVAILABLE,
            "The history reader returned an inconsistent batch",
            None,
        );
        return;
    }
    s.read_bytes += batch_bytes(&batch);
    if s.read_bytes > s.limits.read_bytes {
        s.read_over = true;
        let message = format!("History reads went over {} bytes", s.limits.read_bytes);
        drop(s);
        throw(scope, codes::READ_LIMIT, &message, None);
        return;
    }
    drop(s);
    let object = batch_object(scope, batch);
    rv.set(object.into());
}

/// Bytes a batch costs against `ExecLimits::read_bytes`.
pub fn batch_bytes(b: &HourBatch) -> u64 {
    // u32 line, u16 op, 14 × 8-byte columns, 4 × u8, 4 × 4-byte addresses.
    let per_row = 4 + 2 + 14 * 8 + 4 + 4 * 4;
    let strings: usize = b.addresses.iter().map(|a| a.len() + 16).sum::<usize>()
        + b.signatures.as_ref().map_or(0, |s| {
            s.iter()
                .map(|x| x.as_ref().map_or(0, String::len) + 16)
                .sum()
        });
    (b.len * per_row + strings) as u64
}

/// Moves a Rust `Vec` into an `ArrayBuffer` without copying its contents.
macro_rules! column {
    ($scope:expr, $vec:expr, $array:ident) => {{
        let data = $vec;
        let len = data.len();
        let buffer = if len == 0 {
            v8::ArrayBuffer::new($scope, 0)
        } else {
            let store = v8::ArrayBuffer::new_backing_store_from_bytes(data).make_shared();
            v8::ArrayBuffer::with_backing_store($scope, &store)
        };
        v8::$array::new($scope, buffer, 0, len).unwrap()
    }};
}

fn batch_object<'s>(scope: &mut v8::PinScope<'s, '_>, b: HourBatch) -> v8::Local<'s, v8::Object> {
    let object = v8::Object::new(scope);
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
    let v = column!(scope, b.line, Uint32Array);
    put(scope, "line", v.into());
    let v = column!(scope, b.op, Uint16Array);
    put(scope, "op", v.into());
    let v = column!(scope, b.slot, Float64Array);
    put(scope, "slot", v.into());
    let v = column!(scope, b.time_ms, Float64Array);
    put(scope, "timeMs", v.into());
    let v = column!(scope, b.received_ms, Float64Array);
    put(scope, "receivedMs", v.into());
    let v = column!(scope, b.side, Uint8Array);
    put(scope, "side", v.into());
    let v = column!(scope, b.protocol, Uint8Array);
    put(scope, "protocol", v.into());
    let v = column!(scope, b.mint, Uint32Array);
    put(scope, "mint", v.into());
    let v = column!(scope, b.pool, Int32Array);
    put(scope, "pool", v.into());
    let v = column!(scope, b.trader, Int32Array);
    put(scope, "trader", v.into());
    let v = column!(scope, b.quote_mint, Uint32Array);
    put(scope, "quoteMint", v.into());
    let v = column!(scope, b.token_raw, BigUint64Array);
    put(scope, "tokenRaw", v.into());
    let v = column!(scope, b.token_decimals, Uint8Array);
    put(scope, "tokenDecimals", v.into());
    let v = column!(scope, b.quote_raw, BigUint64Array);
    put(scope, "quoteRaw", v.into());
    let v = column!(scope, b.quote_decimals, Uint8Array);
    put(scope, "quoteDecimals", v.into());
    let v = column!(scope, b.token_amount, Float64Array);
    put(scope, "tokenAmount", v.into());
    let v = column!(scope, b.quote_amount, Float64Array);
    put(scope, "quoteAmount", v.into());
    let v = column!(scope, b.price, Float64Array);
    put(scope, "price", v.into());
    let v = column!(scope, b.price_sol, Float64Array);
    put(scope, "priceSol", v.into());
    let v = column!(scope, b.price_usd, Float64Array);
    put(scope, "priceUsd", v.into());
    let v = column!(scope, b.quote_price_usd, Float64Array);
    put(scope, "quotePriceUsd", v.into());
    let v = column!(scope, b.usd_value, Float64Array);
    put(scope, "usdValue", v.into());
    if let Some(signatures) = &b.signatures {
        let v = strings(scope, signatures.iter().map(Option::as_deref));
        put(scope, "signatures", v.into());
    }
    object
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
    if s.mode == Mode::Load {
        drop(s);
        throw(
            scope,
            codes::INVALID_PROGRAM,
            "History reads are not available at load",
            None,
        );
        return None;
    }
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

fn read_allowed(scope: &mut v8::PinScope<'_, '_>) -> bool {
    let slot = state(scope);
    let s = slot.borrow();
    if s.read_over || s.read_bytes >= s.limits.read_bytes {
        let message = format!("History reads went over {} bytes", s.limits.read_bytes);
        drop(s);
        slot.borrow_mut().read_over = true;
        throw(scope, codes::READ_LIMIT, &message, None);
        return false;
    }
    true
}

/// `N.totals(mint, quote)`.
fn totals(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    if !read_allowed(scope) {
        return;
    }
    let mint = args.get(0).to_rust_string_lossy(scope);
    let quote = args.get(1);
    let quote = (!quote.is_null_or_undefined()).then(|| quote.to_rust_string_lossy(scope));
    let reader = state(scope).borrow().reader.clone();
    let result = reader.token_totals(&mint, quote.as_deref());
    if let Some(v) = json_result(scope, result) {
        rv.set(v);
    }
}

/// `N.volume(paramsJson)`: one page of `/v1/volume/search`.
fn volume(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    if !read_allowed(scope) {
        return;
    }
    let text = args.get(0).to_rust_string_lossy(scope);
    let Ok(params) = serde_json::from_str::<Vec<(String, String)>>(&text) else {
        throw(
            scope,
            codes::INVALID_ARGUMENT,
            "Invalid search parameters",
            None,
        );
        return;
    };
    let reader = state(scope).borrow().reader.clone();
    let result = reader.volume_search(&params);
    if let Some(v) = json_result(scope, result) {
        rv.set(v);
    }
}

/// `N.encode(string)`: UTF-8 bytes (lone surrogates become U+FFFD).
fn encode(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: Rv) {
    let text = args.get(0).to_rust_string_lossy(scope);
    let bytes = text.into_bytes();
    let array = column!(scope, bytes, Uint8Array);
    rv.set(array.into());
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
    fn columns_are_moved_into_v8_without_copy() {
        crate::engine::init_v8(1);
        let isolate = &mut v8::Isolate::new(Default::default());
        v8::scope!(let scope, isolate);
        let context = v8::Context::new(scope, Default::default());
        let scope = &mut v8::ContextScope::new(scope, context);
        let data: Vec<f64> = (0..4096).map(|i| i as f64).collect();
        let ptr = data.as_ptr() as usize;
        let array = column!(scope, data, Float64Array);
        let buffer = array.buffer(scope).unwrap();
        assert_eq!(buffer.data().unwrap().as_ptr() as usize, ptr);
        assert_eq!(array.length(), 4096);
        let raw: Vec<u64> = vec![u64::MAX; 8];
        let ptr = raw.as_ptr() as usize;
        let array = column!(scope, raw, BigUint64Array);
        assert_eq!(
            array.buffer(scope).unwrap().data().unwrap().as_ptr() as usize,
            ptr
        );
    }
}
