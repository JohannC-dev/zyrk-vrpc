//! Fake orchestrator at the other end of the sandbox socket.
#![allow(dead_code)]
use std::os::unix::net::UnixStream;
use std::process::{Child, Command};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use funrun_proto::columns::HistoryReader;
use funrun_proto::ipc::{
    ExecutionMeta, Failure, FailureKind, FromSandbox, HostOp, IsolationReport, Manifest, OpError,
    Outcome, RunRequest, ToSandbox, Usage,
};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::frame::{read_frame, write_frame};
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::Value;

/// A bundle shaped like the SDK build output (IIFE, `globalName: "__app"`).
pub fn program(functions: &str) -> String {
    format!(
        "var __app = (() => {{ const functions = {{ {functions} }}; return {{ default: {{ __zyrkSdk: \"0.2\", functions }} }}; }})();"
    )
}

pub struct Fake {
    pub stream: UnixStream,
    pub pid: u32,
    pub isolation: IsolationReport,
    thread: Option<JoinHandle<std::io::Result<()>>>,
    child: Option<Child>,
    next: u64,
    /// `ReadWait` frames received, in order (skipped by [`Self::recv`]).
    pub read_waits: Vec<(String, u64)>,
}

pub struct Ran {
    pub outcome: Outcome,
    pub usage: Usage,
    pub ops: Vec<HostOp>,
}

impl Ran {
    pub fn ok(&self) -> &Value {
        match &self.outcome {
            Outcome::Ok(v) => v,
            other => panic!("expected Ok, got {other:?}"),
        }
    }
    pub fn failure(&self) -> &Failure {
        match &self.outcome {
            Outcome::Failed(f) => f,
            other => panic!("expected Failed, got {other:?}"),
        }
    }
}

/// Answers every op: state ops on a map, everything else `null`.
pub fn default_answer(op: &HostOp) -> Result<Value, OpError> {
    match op {
        HostOp::JobStart { .. } => Ok(Value::String("job-1".into())),
        HostOp::Continue { .. } => Ok(Value::String("job-next".into())),
        HostOp::StateGet { key } if key == "quota" => Err(OpError {
            kind: FailureKind::Limit,
            code: "state_too_large".into(),
            message: "over quota".into(),
        }),
        HostOp::StateGet { key } if key == "missing" => Err(OpError {
            kind: FailureKind::User,
            code: "state_missing".into(),
            message: "no such key".into(),
        }),
        // All of the execution's cap (`ExecLimits::compute_ms`).
        HostOp::ComputeAllowance => Ok(serde_json::json!({"ms": u64::MAX})),
        _ => Ok(Value::Null),
    }
}

impl Fake {
    pub fn in_process(history: MemoryHistory, workers: usize) -> Self {
        Self::with_reader(Arc::new(history), workers)
    }

    pub fn with_reader(history: Arc<dyn HistoryReader>, workers: usize) -> Self {
        Self::with_config(
            history,
            SandboxConfig {
                workers,
                ..SandboxConfig::default()
            },
        )
    }

    pub fn with_config(history: Arc<dyn HistoryReader>, config: SandboxConfig) -> Self {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let thread = std::thread::spawn(move || funrun_sandbox::serve(theirs, history, config));
        Self::ready(ours, Some(thread), None)
    }

    /// Spawns the real binary on one end of a socket pair (fd 3).
    pub fn process(args: &[&str]) -> Self {
        Self::process_with(args, None)
    }

    /// [`Self::process`] with only `env` for environment (as funrun spawns
    /// its sandboxes: cleared, then its forwarded variables).
    pub fn process_env(args: &[&str], env: &[(&str, &str)]) -> Self {
        Self::process_with(args, Some(env))
    }

    fn process_with(args: &[&str], env: Option<&[(&str, &str)]>) -> Self {
        use std::os::unix::process::CommandExt;
        let (ours, theirs) = UnixStream::pair().unwrap();
        let fd = std::os::fd::AsRawFd::as_raw_fd(&theirs);
        let mut command = Command::new(env!("CARGO_BIN_EXE_funrun-sandbox"));
        command.arg("--fd").arg("3").args(args);
        if let Some(env) = env {
            command.env_clear().envs(env.iter().copied());
        }
        // SAFETY: dup2 is async-signal-safe.
        unsafe {
            command.pre_exec(move || {
                if libc::dup2(fd, 3) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        drop(theirs);
        Self::ready(ours, None, Some(child))
    }

    fn ready(
        stream: UnixStream,
        thread: Option<JoinHandle<std::io::Result<()>>>,
        child: Option<Child>,
    ) -> Self {
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        let mut fake = Self {
            stream,
            pid: 0,
            isolation: IsolationReport::default(),
            thread,
            child,
            next: 0,
            read_waits: Vec::new(),
        };
        match fake.recv() {
            Some(FromSandbox::Ready { pid, isolation }) => {
                fake.pid = pid;
                fake.isolation = isolation;
            }
            other => panic!("expected Ready, got {other:?}"),
        }
        fake
    }

    pub fn send(&mut self, message: &ToSandbox) {
        write_frame(&mut self.stream, message).unwrap();
    }

    /// The next frame but `ReadWait`s (kept in `read_waits`).
    pub fn recv(&mut self) -> Option<FromSandbox> {
        loop {
            match read_frame(&mut self.stream).unwrap() {
                Some(FromSandbox::ReadWait { exec, wait_ms, .. }) => {
                    self.read_waits.push((exec, wait_ms))
                }
                other => return other,
            }
        }
    }

    pub fn load(&mut self, hash: &str, code: &str) -> Result<Manifest, Failure> {
        self.send(&ToSandbox::Load {
            code_hash: hash.into(),
            code: code.into(),
        });
        match self.recv() {
            Some(FromSandbox::Loaded { code_hash, result }) => {
                assert_eq!(code_hash, hash);
                result
            }
            other => panic!("expected Loaded, got {other:?}"),
        }
    }

    pub fn request(
        &mut self,
        hash: &str,
        function: &str,
        args: Value,
        limits: ExecLimits,
    ) -> RunRequest {
        self.next += 1;
        RunRequest {
            execution: ExecutionMeta {
                id: format!("exec-{}", self.next),
                workflow: "wf-1".into(),
                program: "prog".into(),
                version: "v1".into(),
                attempt: 1,
            },
            code_hash: hash.into(),
            function: function.into(),
            args,
            limits,
        }
    }

    pub fn start(&mut self, request: RunRequest) -> String {
        let id = request.execution.id.clone();
        self.send(&ToSandbox::Run(Box::new(request)));
        id
    }

    /// Answers ops until `Done` of `exec`.
    pub fn finish_with(
        &mut self,
        exec: &str,
        mut answer: impl FnMut(&HostOp) -> Option<Result<Value, OpError>>,
    ) -> Ran {
        let mut ops = Vec::new();
        loop {
            match self.recv() {
                Some(FromSandbox::Op { exec: e, call, op }) => {
                    assert_eq!(e, exec, "op of another execution");
                    if let Some(result) = answer(&op) {
                        self.send(&ToSandbox::OpResult {
                            exec: e,
                            call,
                            result,
                        });
                    }
                    ops.push(op);
                }
                Some(FromSandbox::Done {
                    exec: e,
                    outcome,
                    usage,
                }) => {
                    assert_eq!(e, exec);
                    return Ran {
                        outcome,
                        usage,
                        ops,
                    };
                }
                // A long ctx.compute call reports its usage as it goes.
                Some(FromSandbox::Progress { exec: e, .. }) => assert_eq!(e, exec),
                other => panic!("unexpected frame {other:?}"),
            }
        }
    }

    pub fn finish(&mut self, exec: &str) -> Ran {
        self.finish_with(exec, |op| Some(default_answer(op)))
    }

    pub fn run(&mut self, hash: &str, function: &str, args: Value) -> Ran {
        self.run_limited(hash, function, args, ExecLimits::default())
    }

    pub fn run_limited(
        &mut self,
        hash: &str,
        function: &str,
        args: Value,
        limits: ExecLimits,
    ) -> Ran {
        let request = self.request(hash, function, args, limits);
        let exec = self.start(request);
        self.finish(&exec)
    }

    pub fn shutdown(mut self) {
        self.send(&ToSandbox::Shutdown);
        while self.recv().is_some() {}
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap().unwrap();
        }
        if let Some(mut child) = self.child.take() {
            let status = child.wait().unwrap();
            assert!(status.success(), "sandbox exited with {status}");
        }
    }

    pub fn child(&mut self) -> &mut Child {
        self.child.as_mut().unwrap()
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub fn small_limits() -> ExecLimits {
    ExecLimits {
        cpu_ms: 300,
        wall_ms: 3_000,
        ..ExecLimits::default()
    }
}
