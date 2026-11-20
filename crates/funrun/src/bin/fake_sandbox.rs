//! Test double of `funrun-sandbox`. It speaks `funrun_proto::ipc` exactly but
//! interprets a tiny JSON step language instead of JavaScript. See the
//! integration tests of the `funrun` crate for examples.
use std::collections::HashMap;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use funrun_proto::ipc::{
    CallId, ExecId, Failure, FailureKind, FromSandbox, HostOp, IsolationReport, Manifest, OpError,
    Outcome, RunRequest, SDK_VERSION, ToSandbox, Usage,
};
use funrun_proto::limits::ExecLimits;
use serde_json::{Map, Value, json};

// ---- interpreter ---------------------------------------------------------

/// What the interpreter needs from its environment.
trait Host {
    fn op(&mut self, op: HostOp) -> Result<Value, Stop>;
    fn cancelled(&self) -> bool;
    /// `FromSandbox::Progress` (a `ctx.compute` call running).
    fn progress(&mut self, _compute_ms: f64, _compute_trades: u64) {}
    /// Reports the time waited for history reads so far
    /// (`FromSandbox::ReadWait`).
    fn read_wait(&mut self, _total_ms: u64) {}
    /// Sends an op without waiting for its answer (an unawaited ctx call).
    fn fire(&mut self, op: HostOp) {
        let _ = self.op(op);
    }
}

/// Why a block stopped early.
#[derive(Debug, PartialEq)]
enum Stop {
    /// A catchable guest error; uncaught, it fails the run with `kind`.
    Thrown {
        kind: FailureKind,
        code: String,
        message: String,
    },
    /// Uncatchable: limits, cancellation, infrastructure.
    Fail(Failure),
    Return(Value),
}

fn thrown(code: &str, message: impl Into<String>) -> Stop {
    Stop::Thrown {
        kind: FailureKind::User,
        code: code.into(),
        message: message.into(),
    }
}

/// A failed op as the guest sees it: catchable, keeping its kind.
fn op_error(e: OpError) -> Stop {
    Stop::Thrown {
        kind: e.kind,
        code: e.code,
        message: e.message,
    }
}

fn fail(kind: FailureKind, code: &str) -> Stop {
    Stop::Fail(Failure {
        kind,
        code: code.into(),
        message: code.into(),
    })
}

fn json_bytes(value: &Value) -> u64 {
    serde_json::to_string(value)
        .map(|s| s.len() as u64)
        .unwrap_or(u64::MAX)
}

fn num(f: f64) -> Value {
    if f.fract() == 0.0 && f.abs() < 9.0e15 {
        Value::from(f as i64)
    } else {
        Value::from(f)
    }
}

fn as_f64(v: &Value) -> Result<f64, Stop> {
    v.as_f64()
        .ok_or_else(|| thrown("type_error", format!("expected a number, got {v}")))
}

fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn path<'v>(mut value: &'v Value, path: &str) -> Option<&'v Value> {
    if path.is_empty() {
        return Some(value);
    }
    for part in path.split('.') {
        value = match value {
            Value::Object(m) => m.get(part)?,
            Value::Array(a) => a.get(part.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(value)
}

struct Interp<'a, H: Host> {
    host: &'a mut H,
    functions: &'a Map<String, Value>,
    args: Value,
    exec: &'a funrun_proto::ipc::ExecutionMeta,
    limits: &'a ExecLimits,
    vars: HashMap<String, Value>,
    usage: Usage,
    started: Instant,
    /// `readWait` steps so far, reported.
    read_wait_ms: u64,
}

impl<'a, H: Host> Interp<'a, H> {
    fn pair(&mut self, v: &Value) -> Result<(Value, Value), Stop> {
        match v.as_array().map(|a| a.as_slice()) {
            Some([a, b]) => Ok((self.eval(a)?, self.eval(b)?)),
            _ => Err(thrown("type_error", "expected two operands")),
        }
    }

    fn eval(&mut self, expr: &Value) -> Result<Value, Stop> {
        match expr {
            Value::Array(items) => items
                .iter()
                .map(|i| self.eval(i))
                .collect::<Result<_, _>>()
                .map(Value::Array),
            Value::Object(map) => {
                if map.len() == 1 {
                    let (key, arg) = map.iter().next().unwrap();
                    if key.starts_with('$') {
                        return self.operator(key, arg);
                    }
                }
                let mut out = Map::new();
                for (k, v) in map {
                    out.insert(k.clone(), self.eval(v)?);
                }
                Ok(Value::Object(out))
            }
            other => Ok(other.clone()),
        }
    }

    fn operator(&mut self, key: &str, arg: &Value) -> Result<Value, Stop> {
        Ok(match key {
            "$lit" => arg.clone(),
            "$arg" => {
                let p = text(&self.eval(arg)?);
                path(&self.args, &p).cloned().unwrap_or(Value::Null)
            }
            "$var" => {
                let p = text(&self.eval(arg)?);
                let (name, rest) = p.split_once('.').unwrap_or((&p, ""));
                let var = self
                    .vars
                    .get(name)
                    .ok_or_else(|| thrown("reference_error", format!("{name} is not defined")))?;
                path(var, rest).cloned().unwrap_or(Value::Null)
            }
            "$exec" => match text(&self.eval(arg)?).as_str() {
                "id" => json!(self.exec.id),
                "workflow" => json!(self.exec.workflow),
                "program" => json!(self.exec.program),
                "version" => json!(self.exec.version),
                "attempt" => json!(self.exec.attempt),
                other => {
                    return Err(thrown(
                        "reference_error",
                        format!("unknown exec field {other}"),
                    ));
                }
            },
            // One field of the execution's limits (`{"$limits": "input_bytes"}`).
            "$limits" => {
                let field = text(&self.eval(arg)?);
                serde_json::to_value(self.limits).unwrap_or(Value::Null)[field.as_str()].clone()
            }
            "$add" | "$sub" | "$mul" | "$lt" => {
                let (a, b) = self.pair(arg)?;
                let (a, b) = (as_f64(&a)?, as_f64(&b)?);
                match key {
                    "$add" => num(a + b),
                    "$sub" => num(a - b),
                    "$mul" => num(a * b),
                    _ => Value::Bool(a < b),
                }
            }
            "$eq" => {
                let (a, b) = self.pair(arg)?;
                let same = match (a.as_f64(), b.as_f64()) {
                    (Some(x), Some(y)) => x == y,
                    _ => a == b,
                };
                Value::Bool(same)
            }
            "$not" => Value::Bool(!truthy(&self.eval(arg)?)),
            "$repeat" => {
                let (s, n) = self.pair(arg)?;
                Value::String(text(&s).repeat(as_f64(&n)?.max(0.0) as usize))
            }
            "$concat" => {
                let items = self.eval(arg)?;
                let items = items.as_array().cloned().unwrap_or_default();
                Value::String(items.iter().map(text).collect())
            }
            "$get" => {
                let (v, k) = self.pair(arg)?;
                match (&v, &k) {
                    (Value::Array(a), k) => k
                        .as_f64()
                        .and_then(|i| a.get(i as usize))
                        .cloned()
                        .unwrap_or(Value::Null),
                    (Value::Object(m), k) => m.get(&text(k)).cloned().unwrap_or(Value::Null),
                    _ => Value::Null,
                }
            }
            "$len" => match self.eval(arg)? {
                Value::Array(a) => json!(a.len()),
                Value::String(s) => json!(s.chars().count()),
                Value::Object(m) => json!(m.len()),
                _ => json!(0),
            },
            other => return Err(thrown("type_error", format!("unknown operator {other}"))),
        })
    }

    fn checkpoint(&self) -> Result<(), Stop> {
        if self.host.cancelled() {
            return Err(fail(FailureKind::User, "cancelled"));
        }
        // Reported read waits are given back, without the `read_wait_ms`
        // cap: the orchestrator's own cap is what tests check.
        let counted = (self.started.elapsed().as_millis() as u64).saturating_sub(self.read_wait_ms);
        if counted > self.limits.wall_ms {
            return Err(fail(FailureKind::Limit, "wall_limit"));
        }
        Ok(())
    }

    fn wait(&self, deadline: Option<Instant>) -> Result<(), Stop> {
        loop {
            self.checkpoint()?;
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn block(&mut self, steps: &Value) -> Result<(), Stop> {
        let steps = steps
            .as_array()
            .ok_or_else(|| thrown("type_error", "expected a list of steps"))?;
        for step in steps {
            self.checkpoint()?;
            self.step(step)?;
        }
        Ok(())
    }

    fn assign(&mut self, step: &Map<String, Value>, value: Value) {
        if let Some(name) = step.get("as").and_then(Value::as_str) {
            self.vars.insert(name.to_string(), value);
        }
    }

    fn step(&mut self, step: &Value) -> Result<(), Stop> {
        let s = step
            .as_object()
            .ok_or_else(|| thrown("type_error", "a step must be an object"))?;
        if let Some(op) = s.get("op") {
            let op: HostOp = serde_json::from_value(self.eval(op)?)
                .map_err(|e| thrown("type_error", format!("invalid op: {e}")))?;
            self.usage.host_ops += 1;
            if self.usage.host_ops > self.limits.host_ops {
                return Err(fail(FailureKind::Limit, "rpc_limit"));
            }
            let value = self.host.op(op)?;
            self.assign(s, value);
        } else if let Some(op) = s.get("fire") {
            let op: HostOp = serde_json::from_value(self.eval(op)?)
                .map_err(|e| thrown("type_error", format!("invalid op: {e}")))?;
            self.usage.host_ops += 1;
            if self.usage.host_ops > self.limits.host_ops {
                return Err(fail(FailureKind::Limit, "rpc_limit"));
            }
            self.host.fire(op);
        } else if let Some(v) = s.get("return") {
            return Err(Stop::Return(self.eval(v)?));
        } else if let Some(v) = s.get("throw") {
            return Err(thrown("user_error", text(&self.eval(v)?)));
        } else if let Some(body) = s.get("try") {
            match self.block(body) {
                Err(Stop::Thrown { code, .. }) => {
                    if let Some(name) = s.get("catch").and_then(Value::as_str) {
                        self.vars.insert(name.into(), Value::String(code));
                    }
                }
                other => other?,
            }
        } else if let Some(name) = s.get("let") {
            let value = self.eval(s.get("value").unwrap_or(&Value::Null))?;
            self.vars.insert(text(name), value);
        } else if let Some(name) = s.get("invoke") {
            let name = text(&self.eval(name)?);
            let args = self.eval(s.get("args").unwrap_or(&Value::Null))?;
            let value = self.call(&name, args)?;
            self.assign(s, value);
        } else if let Some(n) = s.get("repeat") {
            let n = as_f64(&self.eval(n)?)? as i64;
            let body = s.get("steps").cloned().unwrap_or(json!([]));
            for i in 0..n {
                self.vars.insert("i".into(), json!(i));
                self.block(&body)?;
            }
        } else if let Some(cond) = s.get("if") {
            let branch = if truthy(&self.eval(cond)?) {
                "then"
            } else {
                "else"
            };
            if let Some(body) = s.get(branch).cloned() {
                self.block(&body)?;
            }
        } else if s.contains_key("spin") {
            self.wait(None)?;
        } else if let Some(ms) = s.get("computeProgress") {
            // What a long ctx.compute call reports as it runs.
            let ms = as_f64(&self.eval(ms)?)?;
            self.host.progress(ms, 1000);
        } else if s.contains_key("hang") {
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        } else if let Some(ms) = s.get("sleep") {
            let ms = as_f64(&self.eval(ms)?)?.max(0.0) as u64;
            self.wait(Some(Instant::now() + Duration::from_millis(ms)))?;
        } else if let Some(ms) = s.get("readWait") {
            // Waits as for a history read, reported every 100 ms like the
            // real sandbox reports its read waits.
            let ms = as_f64(&self.eval(ms)?)?.max(0.0) as u64;
            let (begun, before) = (Instant::now(), self.read_wait_ms);
            let end = begun + Duration::from_millis(ms);
            loop {
                self.wait(Some((Instant::now() + Duration::from_millis(100)).min(end)))?;
                self.read_wait_ms = before + (begun.elapsed().as_millis() as u64).min(ms);
                self.host.read_wait(self.read_wait_ms);
                if Instant::now() >= end {
                    break;
                }
            }
        } else if s.contains_key("crash") {
            std::process::exit(1);
        } else if let Some(n) = s.get("safeLimitTimes") {
            // The real sandbox's `safe_mode_limit`, the first `n` times in
            // this process.
            static SEEN: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
            let n = as_f64(&self.eval(n)?)? as u32;
            if SEEN.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < n {
                return Err(fail(FailureKind::Infrastructure, "safe_mode_limit"));
            }
        } else if let Some(n) = s.get("crashIfAttempt") {
            if as_f64(&self.eval(n)?)? as u32 == self.exec.attempt {
                std::process::exit(1);
            }
        } else if let Some(n) = s.get("read") {
            self.usage.read_bytes += as_f64(&self.eval(n)?)?.max(0.0) as u64;
            self.usage.read_calls += 1;
            if self.usage.read_bytes > self.limits.read_bytes {
                return Err(fail(FailureKind::Limit, "read_limit"));
            }
        } else if let Some(n) = s.get("cpu") {
            self.usage.cpu_ms += as_f64(&self.eval(n)?)?;
            if self.usage.cpu_ms > self.limits.cpu_ms as f64 {
                return Err(fail(FailureKind::Limit, "cpu_limit"));
            }
        } else if let Some(n) = s.get("heap") {
            let bytes = as_f64(&self.eval(n)?)?.max(0.0) as u64;
            self.usage.peak_heap_bytes = self.usage.peak_heap_bytes.max(bytes);
            if bytes > self.limits.heap_bytes {
                return Err(fail(FailureKind::Limit, "memory_limit"));
            }
        } else {
            return Err(thrown("type_error", format!("unknown step {step}")));
        }
        Ok(())
    }

    /// Runs a function's steps with `args`; its own variables are fresh.
    fn call(&mut self, name: &str, args: Value) -> Result<Value, Stop> {
        let steps = self
            .functions
            .get(name)
            .cloned()
            .ok_or_else(|| thrown("unknown_function", format!("Unknown function: {name}")))?;
        let saved_args = std::mem::replace(&mut self.args, args);
        let saved_vars = std::mem::take(&mut self.vars);
        let result = match self.block(&steps) {
            Ok(()) => Ok(Value::Null),
            Err(Stop::Return(v)) => Ok(v),
            Err(other) => Err(other),
        };
        self.args = saved_args;
        self.vars = saved_vars;
        result
    }
}

/// What `Load` answers: `manifest` verbatim when the program gives one
/// (tests of invalid manifests), otherwise derived from it.
fn derived_manifest(program: &Value) -> Result<Manifest, Failure> {
    let mut manifest = match program.get("manifest") {
        Some(m) => m.clone(),
        None => {
            let functions: Vec<&String> = program["functions"]
                .as_object()
                .map(|m| m.keys().collect())
                .unwrap_or_default();
            let mut manifest = json!({
                "functions": functions,
                "stateVersion": program.get("stateVersion").cloned().unwrap_or(json!(0)),
                "subscriptions": program.get("subscriptions").cloned().unwrap_or(json!({})),
            });
            if let Some(m) = program.get("migration") {
                manifest["migration"] = m.clone();
            }
            manifest
        }
    };
    if manifest.get("sdk").is_none() {
        manifest["sdk"] = program.get("sdk").cloned().unwrap_or(json!(SDK_VERSION));
    }
    let manifest: Manifest = serde_json::from_value(manifest).map_err(|e| Failure {
        kind: FailureKind::User,
        code: "invalid_program".into(),
        message: e.to_string(),
    })?;
    if manifest.sdk != SDK_VERSION {
        return Err(Failure {
            kind: FailureKind::User,
            code: "sdk_version_unsupported".into(),
            message: "not an SDK 0.2 bundle".into(),
        });
    }
    Ok(manifest)
}

/// Executes one run to its outcome.
fn execute<H: Host>(host: &mut H, program: &Value, run: &RunRequest) -> (Outcome, Usage) {
    let started = Instant::now();
    let empty = Map::new();
    let functions = program["functions"].as_object().unwrap_or(&empty);
    let mut interp = Interp {
        host,
        functions,
        args: Value::Null,
        exec: &run.execution,
        limits: &run.limits,
        vars: HashMap::new(),
        usage: Usage::default(),
        started,
        read_wait_ms: 0,
    };
    let failed = |kind, code: &str, message: &str| {
        Outcome::Failed(Failure {
            kind,
            code: code.into(),
            message: message.into(),
        })
    };
    let outcome = if json_bytes(&run.args) > run.limits.input_bytes {
        failed(FailureKind::Limit, "input_too_large", "input_too_large")
    } else if !functions.contains_key(&run.function) {
        failed(FailureKind::User, "unknown_function", "unknown_function")
    } else {
        match interp.call(&run.function, run.args.clone()) {
            Ok(value) => {
                interp.usage.output_bytes = json_bytes(&value);
                if json_bytes(&value) > run.limits.output_bytes {
                    failed(FailureKind::Limit, "output_limit", "output_limit")
                } else {
                    Outcome::Ok(value)
                }
            }
            Err(Stop::Thrown {
                kind,
                code,
                message,
            }) => failed(kind, &code, &message),
            Err(Stop::Fail(f)) => Outcome::Failed(f),
            Err(Stop::Return(v)) => Outcome::Ok(v),
        }
    };
    let mut usage = interp.usage;
    usage.wall_ms = started.elapsed().as_secs_f64() * 1000.0;
    (outcome, usage)
}

// ---- process -------------------------------------------------------------

type Writer = Arc<Mutex<UnixStream>>;

fn send(writer: &Writer, message: &FromSandbox) {
    let body = serde_json::to_vec(message).expect("encode");
    let mut stream = writer.lock().unwrap_or_else(|e| e.into_inner());
    let mut frame = (body.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&body);
    if stream.write_all(&frame).is_err() {
        std::process::exit(0);
    }
}

fn read_frame(stream: &mut UnixStream) -> Option<ToSandbox> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).ok()?;
    let mut body = vec![0u8; funrun_proto::ipc::frame_length(len)?];
    stream.read_exact(&mut body).ok()?;
    serde_json::from_slice(&body).ok()
}

struct RunSlot {
    cancelled: Arc<AtomicBool>,
    results: Sender<(CallId, Result<Value, OpError>)>,
}

struct SocketHost {
    exec: ExecId,
    attempt: u32,
    writer: Writer,
    next_call: CallId,
    cancelled: Arc<AtomicBool>,
    results: Receiver<(CallId, Result<Value, OpError>)>,
    started: Instant,
    wall_ms: u64,
}

impl Host for SocketHost {
    fn op(&mut self, op: HostOp) -> Result<Value, Stop> {
        let call = self.next_call;
        self.next_call += 1;
        send(
            &self.writer,
            &FromSandbox::Op {
                exec: self.exec.clone(),
                call,
                op,
            },
        );
        loop {
            if self.cancelled() {
                return Err(fail(FailureKind::Cancelled, "cancelled"));
            }
            if self.started.elapsed().as_millis() as u64 > self.wall_ms {
                return Err(fail(FailureKind::Limit, "wall_limit"));
            }
            match self.results.recv_timeout(Duration::from_millis(5)) {
                Ok((id, result)) if id == call => {
                    return result.map_err(op_error);
                }
                Ok(_) | Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(fail(FailureKind::Infrastructure, "disconnected"));
                }
            }
        }
    }
    fn progress(&mut self, compute_ms: f64, compute_trades: u64) {
        send(
            &self.writer,
            &FromSandbox::Progress {
                exec: self.exec.clone(),
                compute_ms,
                compute_trades,
            },
        );
    }
    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
    fn fire(&mut self, op: HostOp) {
        let call = self.next_call;
        self.next_call += 1;
        send(
            &self.writer,
            &FromSandbox::Op {
                exec: self.exec.clone(),
                call,
                op,
            },
        );
    }
    fn read_wait(&mut self, total_ms: u64) {
        send(
            &self.writer,
            &FromSandbox::ReadWait {
                exec: self.exec.clone(),
                attempt: Some(self.attempt),
                wait_ms: total_ms,
            },
        );
    }
}

fn load(code: &str) -> Result<(Value, Manifest), Failure> {
    let invalid = |message: String| Failure {
        kind: FailureKind::User,
        code: "invalid_program".into(),
        message,
    };
    let program: Value = serde_json::from_str(code).map_err(|e| invalid(e.to_string()))?;
    if !program.is_object() || !program["functions"].is_object() {
        return Err(invalid("expected {functions: {...}}".into()));
    }
    if let Some(message) = program.get("loadError") {
        return Err(invalid(text(message)));
    }
    if program.get("loadCrash").is_some_and(truthy) {
        std::process::exit(3);
    }
    // Top-level code has no context: the real sandbox refuses its ops.
    if program.get("initOps").is_some() {
        return Err(invalid(
            "Context operations are not available at load".into(),
        ));
    }
    let manifest = derived_manifest(&program)?;
    Ok((program, manifest))
}

fn main() {
    // Tests: the environment this process was given, one `key=value` a line.
    if let Ok(dump) = std::env::var("FAKE_ENV_DUMP") {
        let text: String = std::env::vars()
            .map(|(k, v)| format!("{k}={v}\n"))
            .collect();
        std::fs::write(dump, text).expect("FAKE_ENV_DUMP");
    }
    let path = std::env::var(funrun_proto::ipc::env::SOCKET).expect("FUNRUN_SOCKET");
    let mut reader = UnixStream::connect(&path).expect("connect to orchestrator");
    let writer: Writer = Arc::new(Mutex::new(reader.try_clone().expect("clone socket")));
    send(
        &writer,
        &FromSandbox::Ready {
            pid: std::process::id(),
            isolation: std::env::var("FAKE_ISOLATION")
                .ok()
                .and_then(|v| serde_json::from_str(&v).ok())
                .unwrap_or_else(|| IsolationReport {
                    netns: true,
                    netns_error: None,
                    landlock: "FullyEnforced".into(),
                    seccomp: true,
                    uid: 65_000,
                    gid: 65_000,
                }),
        },
    );
    let programs: Arc<Mutex<HashMap<String, Arc<Value>>>> = Arc::default();
    let runs: Arc<Mutex<HashMap<ExecId, RunSlot>>> = Arc::default();
    while let Some(message) = read_frame(&mut reader) {
        match message {
            ToSandbox::Load { code_hash, code } => {
                let result = load(&code).map(|(program, manifest)| {
                    programs
                        .lock()
                        .unwrap()
                        .insert(code_hash.clone(), Arc::new(program));
                    manifest
                });
                send(&writer, &FromSandbox::Loaded { code_hash, result });
            }
            ToSandbox::Run(run) => {
                let exec = run.execution.id.clone();
                let program = programs.lock().unwrap().get(&run.code_hash).cloned();
                let Some(program) = program else {
                    send(
                        &writer,
                        &FromSandbox::Done {
                            exec,
                            outcome: Outcome::Failed(Failure {
                                kind: FailureKind::Infrastructure,
                                code: "bundle_not_loaded".into(),
                                message: "bundle_not_loaded".into(),
                            }),
                            usage: Usage::default(),
                        },
                    );
                    continue;
                };
                let (tx, rx) = channel();
                let cancelled = Arc::new(AtomicBool::new(false));
                runs.lock().unwrap().insert(
                    exec.clone(),
                    RunSlot {
                        cancelled: cancelled.clone(),
                        results: tx,
                    },
                );
                let writer = writer.clone();
                let runs = runs.clone();
                std::thread::spawn(move || {
                    let mut host = SocketHost {
                        exec: exec.clone(),
                        attempt: run.execution.attempt,
                        writer: writer.clone(),
                        next_call: 0,
                        cancelled,
                        results: rx,
                        started: Instant::now(),
                        wall_ms: run.limits.wall_ms,
                    };
                    let (outcome, usage) = execute(&mut host, &program, &run);
                    runs.lock().unwrap().remove(&exec);
                    send(
                        &writer,
                        &FromSandbox::Done {
                            exec,
                            outcome,
                            usage,
                        },
                    );
                });
            }
            ToSandbox::Unload { code_hash } => {
                programs.lock().unwrap().remove(&code_hash);
            }
            ToSandbox::OpResult { exec, call, result } => {
                if let Some(slot) = runs.lock().unwrap().get(&exec) {
                    let _ = slot.results.send((call, result));
                }
            }
            ToSandbox::Cancel { exec } => {
                if let Some(slot) = runs.lock().unwrap().get(&exec) {
                    slot.cancelled.store(true, Ordering::SeqCst);
                }
            }
            ToSandbox::Shutdown => std::process::exit(0),
        }
    }
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;
    use funrun_proto::ipc::ExecutionMeta;
    use std::collections::VecDeque;

    /// Answers ops from a script and records them.
    struct Scripted {
        answers: VecDeque<Result<Value, OpError>>,
        seen: Vec<HostOp>,
    }

    impl Host for Scripted {
        fn op(&mut self, op: HostOp) -> Result<Value, Stop> {
            self.seen.push(op);
            match self.answers.pop_front().unwrap_or(Ok(Value::Null)) {
                Ok(v) => Ok(v),
                Err(e) => Err(op_error(e)),
            }
        }
        fn cancelled(&self) -> bool {
            false
        }
    }

    fn run(
        program: Value,
        function: &str,
        args: Value,
        answers: Vec<Result<Value, OpError>>,
    ) -> (Outcome, Usage, Vec<HostOp>) {
        let mut host = Scripted {
            answers: answers.into(),
            seen: Vec::new(),
        };
        let request = RunRequest {
            execution: ExecutionMeta {
                id: "e1".into(),
                workflow: "w".into(),
                program: "p".into(),
                version: "v".into(),
                attempt: 2,
            },
            code_hash: "h".into(),
            function: function.into(),
            args,
            limits: ExecLimits::default(),
        };
        let (o, u) = execute(&mut host, &program, &request);
        (o, u, host.seen)
    }

    #[test]
    fn arithmetic_and_invoke_produce_integers() {
        let program = json!({"functions": {
            "helper": [{"return": {"$mul": [{"$arg": ""}, 2]}}],
            "main": [
                {"invoke": "helper", "args": {"$arg": "x"}, "as": "y"},
                {"return": {"v": {"$var": "y"}, "a": {"$exec": "attempt"}}}
            ]
        }});
        let (outcome, _, _) = run(program, "main", json!({"x": 21}), vec![]);
        assert_eq!(outcome, Outcome::Ok(json!({"v": 42, "a": 2})));
        assert_eq!(
            serde_json::to_string(&json!(num(21.0 * 2.0))).unwrap(),
            "42"
        );
    }

    #[test]
    fn ops_errors_and_try() {
        let program = json!({"functions": {"main": [
            {"op": {"StateSet": {"key": "k", "value": {"$repeat": ["ab", 2]}}}},
            {"try": [{"op": {"JobResult": {"id": "x"}}}], "catch": "e"},
            {"op": {"Continue": {"args": null}}},
            {"return": {"$var": "e"}}
        ]}});
        let answers = vec![
            Ok(Value::Null),
            Err(OpError {
                kind: FailureKind::User,
                code: "execution_not_found".into(),
                message: "m".into(),
            }),
            Ok(json!("next")),
        ];
        let (outcome, usage, seen) = run(program, "main", Value::Null, answers);
        assert_eq!(outcome, Outcome::Ok(json!("execution_not_found")));
        assert_eq!(usage.host_ops, 3);
        assert_eq!(
            seen[0],
            HostOp::StateSet {
                key: "k".into(),
                value: json!("abab")
            }
        );
    }

    #[test]
    fn uncaught_errors_limits_and_manifest() {
        let program = json!({"functions": {
            "boom": [{"throw": "bad input"}],
            "big": [{"read": 300_000_000u64}],
            "loop": [{"repeat": 3, "steps": [{"if": {"$lt": [{"$var": "i"}, 2]}, "then": [{"cpu": 1}]}]}, {"return": null}]
        }, "stateVersion": 1});
        let (o, _, _) = run(program.clone(), "boom", Value::Null, vec![]);
        assert!(
            matches!(o, Outcome::Failed(Failure { kind: FailureKind::User, ref code, ref message }) if code == "user_error" && message == "bad input")
        );
        let (o, _, _) = run(program.clone(), "big", Value::Null, vec![]);
        assert!(
            matches!(o, Outcome::Failed(Failure { kind: FailureKind::Limit, ref code, .. }) if code == "read_limit")
        );
        let (o, u, _) = run(program.clone(), "loop", Value::Null, vec![]);
        assert_eq!(o, Outcome::Ok(Value::Null));
        assert_eq!(u.cpu_ms, 2.0);
        let m = derived_manifest(&program).unwrap();
        assert_eq!(
            (m.functions, m.state_version, m.sdk.as_str()),
            (
                vec!["big".to_string(), "boom".into(), "loop".into()],
                1,
                "0.2"
            )
        );
        assert_eq!(
            derived_manifest(&json!({"functions": {}, "sdk": "0.1"}))
                .unwrap_err()
                .code,
            "sdk_version_unsupported"
        );
    }

    #[test]
    fn missing_variables_throw() {
        let program = json!({"functions": {"main": [{"try": [{"return": {"$var": "nope"}}], "catch": "e"}, {"return": {"$var": "e"}}]}});
        let (o, _, _) = run(program, "main", Value::Null, vec![]);
        assert_eq!(o, Outcome::Ok(json!("reference_error")));
        assert!(load("not json").is_err());
        assert!(load(r#"{"functions": {}, "loadError": "x"}"#).is_err());
    }
}
