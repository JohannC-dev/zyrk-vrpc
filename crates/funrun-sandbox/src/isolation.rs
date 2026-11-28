//! OS isolation of an account sandbox process (Linux).
//!
//! Applied by the binary in two steps:
//! 1. [`before_threads`], while the process has a single thread: no core
//!    dumps, not dumpable, rlimits, closed inherited descriptors, a new user +
//!    network namespace (no interface but a down loopback), and Landlock (read
//!    only on the THP2 directory and the shared open-hours index, nothing
//!    else; no TCP; no signals or abstract sockets outside the sandbox). Landlock only covers the calling thread
//!    and the threads it creates later, hence "before threads".
//! 2. [`after_threads`], once V8 and every worker thread exist: a seccomp
//!    allow-list on all threads. `socket`, `connect`, `execve`, `fork`,
//!    `ptrace`, `mount`, `unshare`, `bpf`, `io_uring`… are refused.
//!
//! See `README.md` for what the deployment must grant (user namespaces).
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;

use seccompiler::{
    BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
    SeccompRule, TargetArch,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetNs {
    /// Fail to start without a network namespace.
    Required,
    /// Use one when the kernel and container allow it (seccomp still
    /// refuses `socket`).
    BestEffort,
    Off,
}

#[derive(Clone, Debug)]
pub struct Isolation {
    /// THP2 directory, readable after Landlock.
    pub history_dir: Option<PathBuf>,
    /// Open-hours index published by `funrun-live-index` (`Live::Snapshot`),
    /// the only other path readable after Landlock.
    pub live_index_dir: Option<PathBuf>,
    pub netns: NetNs,
    /// `RLIMIT_AS`. V8 reserves large virtual ranges (pointer cages, code
    /// ranges): keep it well above `sandbox_rss_bytes`, or leave it unset and
    /// cap memory with a cgroup.
    pub address_space_bytes: Option<u64>,
    pub open_files: u64,
    /// Descriptors kept open (the orchestrator socket).
    pub keep_fds: Vec<i32>,
}

/// What was actually applied, sent in `Ready` and logged at start.
pub use funrun_proto::ipc::IsolationReport as Report;

/// A report for a sandbox without OS isolation (tests, `--no-isolation`).
pub fn unisolated() -> Report {
    let mut report = Report::default();
    fill_ids(&mut report);
    report
}

fn fill_ids(report: &mut Report) {
    // SAFETY: plain getters.
    unsafe {
        report.uid = libc::getuid().max(libc::geteuid());
        report.gid = libc::getgid().max(libc::getegid());
    }
}

fn check(rc: libc::c_int, what: &str) -> io::Result<()> {
    if rc < 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(e.kind(), format!("{what}: {e}")));
    }
    Ok(())
}

fn set_rlimit(resource: libc::__rlimit_resource_t, value: u64, what: &str) -> io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: value,
        rlim_max: value,
    };
    // SAFETY: valid pointer to a rlimit.
    check(unsafe { libc::setrlimit(resource, &limit) }, what)
}

/// Step 1, single-threaded. See the module documentation.
pub fn before_threads(config: &Isolation) -> io::Result<Report> {
    let mut report = Report::default();
    set_rlimit(libc::RLIMIT_CORE, 0, "RLIMIT_CORE")?;
    set_rlimit(libc::RLIMIT_NOFILE, config.open_files, "RLIMIT_NOFILE")?;
    if let Some(bytes) = config.address_space_bytes {
        set_rlimit(libc::RLIMIT_AS, bytes, "RLIMIT_AS")?;
    }
    close_inherited(&config.keep_fds);

    if config.netns != NetNs::Off {
        match new_network_namespace() {
            Ok(()) => report.netns = true,
            Err(e) if config.netns == NetNs::BestEffort => report.netns_error = Some(e.to_string()),
            Err(e) => return Err(e),
        }
    }

    // After the namespace: a non-dumpable process cannot write its own
    // `/proc/self/uid_map` (owned by root once not dumpable).
    // SAFETY: plain prctl calls.
    check(
        unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) },
        "PR_SET_DUMPABLE",
    )?;
    // SAFETY: plain prctl call; required by seccomp and Landlock.
    check(
        unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) },
        "PR_SET_NO_NEW_PRIVS",
    )?;
    let readable: Vec<&PathBuf> = config
        .history_dir
        .iter()
        .chain(&config.live_index_dir)
        .collect();
    report.landlock = landlock(&readable)?;
    Ok(report)
}

/// Step 2, once every thread exists. See the module documentation.
pub fn after_threads(report: &mut Report) -> io::Result<()> {
    // Before the filter: it refuses `getuid` & co. (they would answer -1).
    fill_ids(report);
    let arch = target_arch()?;
    let allow = allow_list(arch)?;
    // `clone3` gets ENOSYS so that libc falls back to `clone`, which the
    // allow-list only accepts for threads. The allow-list lets `clone3`
    // through; the kernel keeps the most restrictive answer of all filters
    // (ENOSYS). The allow-list goes last: it refuses `seccomp` itself.
    let clone3 = SeccompFilter::new(
        BTreeMap::from([(libc::SYS_clone3, vec![])]),
        SeccompAction::Allow,
        SeccompAction::Errno(libc::ENOSYS as u32),
        arch,
    )
    .map_err(io::Error::other)?;
    for filter in [clone3, allow] {
        let program: BpfProgram = filter.try_into().map_err(io::Error::other)?;
        seccompiler::apply_filter_all_threads(&program).map_err(io::Error::other)?;
    }
    report.seccomp = true;
    Ok(())
}

fn close_inherited(keep: &[i32]) {
    let mut keep: Vec<u32> = keep
        .iter()
        .map(|&fd| fd as u32)
        .filter(|&fd| fd > 2)
        .collect();
    keep.sort_unstable();
    let mut from = 3u32;
    for fd in keep {
        if fd > from {
            // SAFETY: closing descriptors we do not use.
            unsafe { libc::syscall(libc::SYS_close_range, from, fd - 1, 0) };
        }
        from = fd + 1;
    }
    // SAFETY: as above.
    unsafe { libc::syscall(libc::SYS_close_range, from, u32::MAX, 0) };
}

/// New user namespace (unprivileged) holding a new network namespace. The
/// sandbox keeps its uid/gid through a one-to-one mapping, so file
/// permissions on the THP2 directory are unchanged.
fn new_network_namespace() -> io::Result<()> {
    // SAFETY: getuid/getgid never fail.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    // SAFETY: plain unshare; the process is single-threaded here.
    check(
        unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNET) },
        "unshare(CLONE_NEWUSER | CLONE_NEWNET)",
    )?;
    let write = |path: &str, text: String| {
        std::fs::write(path, text).map_err(|e| io::Error::new(e.kind(), format!("{path}: {e}")))
    };
    write("/proc/self/setgroups", "deny".into())?;
    write("/proc/self/uid_map", format!("{uid} {uid} 1"))?;
    write("/proc/self/gid_map", format!("{gid} {gid} 1"))?;
    Ok(())
}

fn landlock(readable: &[&PathBuf]) -> io::Result<String> {
    use landlock::{
        ABI, Access, AccessFs, AccessNet, Ruleset, RulesetAttr, RulesetCreatedAttr, Scope,
        path_beneath_rules,
    };
    let abi = ABI::V6;
    let err = |e: landlock::RulesetError| io::Error::other(format!("landlock: {e}"));
    let mut ruleset = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))
        .map_err(err)?
        .handle_access(AccessNet::from_all(abi))
        .map_err(err)?
        .scope(Scope::from_all(abi))
        .map_err(err)?
        .create()
        .map_err(err)?;
    if !readable.is_empty() {
        ruleset = ruleset
            .add_rules(path_beneath_rules(readable, AccessFs::from_read(abi)))
            .map_err(err)?;
    }
    let status = ruleset.restrict_self().map_err(err)?;
    let text = format!("{:?}", status.ruleset);
    if status.ruleset == landlock::RulesetStatus::NotEnforced {
        return Err(io::Error::other("landlock is not supported by this kernel"));
    }
    Ok(text)
}

fn target_arch() -> io::Result<TargetArch> {
    match std::env::consts::ARCH {
        "x86_64" => Ok(TargetArch::x86_64),
        "aarch64" => Ok(TargetArch::aarch64),
        other => Err(io::Error::other(format!("no seccomp filter for {other}"))),
    }
}

fn cond(arg: u8, op: SeccompCmpOp, value: u64) -> io::Result<SeccompCondition> {
    SeccompCondition::new(arg, SeccompCmpArgLen::Qword, op, value).map_err(io::Error::other)
}

fn rule(conditions: Vec<SeccompCondition>) -> io::Result<SeccompRule> {
    SeccompRule::new(conditions).map_err(io::Error::other)
}

/// Every syscall the sandbox needs after start, nothing else (EPERM).
fn allow_list(arch: TargetArch) -> io::Result<SeccompFilter> {
    let unconditional: &[libc::c_long] = &[
        // Memory (V8 heap, JIT code pages, memory protection keys).
        libc::SYS_mmap,
        libc::SYS_munmap,
        libc::SYS_mprotect,
        libc::SYS_madvise,
        libc::SYS_mremap,
        libc::SYS_brk,
        libc::SYS_pkey_alloc,
        libc::SYS_pkey_free,
        libc::SYS_pkey_mprotect,
        libc::SYS_membarrier,
        // Threads and synchronization.
        libc::SYS_futex,
        libc::SYS_set_robust_list,
        libc::SYS_rseq,
        libc::SYS_sched_yield,
        libc::SYS_sched_getaffinity,
        libc::SYS_sched_getparam,
        libc::SYS_sched_getscheduler,
        // Answered ENOSYS by the first filter.
        libc::SYS_clone3,
        libc::SYS_gettid,
        libc::SYS_getpid,
        libc::SYS_exit,
        libc::SYS_exit_group,
        libc::SYS_rt_sigaction,
        libc::SYS_rt_sigprocmask,
        libc::SYS_rt_sigreturn,
        libc::SYS_sigaltstack,
        libc::SYS_restart_syscall,
        // Time and randomness.
        libc::SYS_clock_gettime,
        libc::SYS_clock_getres,
        libc::SYS_clock_nanosleep,
        libc::SYS_nanosleep,
        libc::SYS_gettimeofday,
        libc::SYS_getrandom,
        libc::SYS_getrusage,
        // Already-open socket and history files (Landlock limits `openat`).
        libc::SYS_read,
        libc::SYS_write,
        libc::SYS_readv,
        libc::SYS_writev,
        libc::SYS_pread64,
        libc::SYS_recvfrom,
        libc::SYS_recvmsg,
        libc::SYS_sendto,
        libc::SYS_sendmsg,
        libc::SYS_shutdown,
        libc::SYS_close,
        libc::SYS_openat,
        libc::SYS_fstat,
        libc::SYS_newfstatat,
        libc::SYS_statx,
        // The store's index in WAL mode (`token_history::index_file`):
        // `index.sqlite` is a symlink to its current file in `index/`,
        // which SQLite resolves, and SQLite checks whether its `-wal`
        // exists before opening it read-only (`access`). Metadata only, as
        // `newfstatat`; Landlock still limits `openat`.
        libc::SYS_readlinkat,
        libc::SYS_faccessat,
        libc::SYS_faccessat2,
        #[cfg(target_arch = "x86_64")]
        libc::SYS_readlink,
        #[cfg(target_arch = "x86_64")]
        libc::SYS_access,
        libc::SYS_lseek,
        libc::SYS_getdents64,
        libc::SYS_fcntl,
        libc::SYS_flock,
        libc::SYS_fsync,
        libc::SYS_fdatasync,
        libc::SYS_ppoll,
        #[cfg(target_arch = "x86_64")]
        libc::SYS_poll,
    ];
    let mut rules: BTreeMap<i64, Vec<SeccompRule>> =
        unconditional.iter().map(|&nr| (nr, vec![])).collect();
    // Threads only: clone without CLONE_THREAD would be a new process.
    let thread = libc::CLONE_THREAD as u64;
    rules.insert(
        libc::SYS_clone,
        vec![rule(vec![cond(
            0,
            SeccompCmpOp::MaskedEq(thread),
            thread,
        )?])?],
    );
    // Cold history reads (src/pread.rs), on files already open: a
    // cache-only first try (`preadv2` with exactly `RWF_NOWAIT`, a `pread`
    // that never waits for the disk) and a readahead hint (`posix_fadvise`
    // with `WILLNEED` only: no `DONTNEED`, which could evict pages shared
    // with other readers).
    rules.insert(
        libc::SYS_preadv2,
        vec![rule(vec![cond(
            5,
            SeccompCmpOp::Eq,
            libc::RWF_NOWAIT as u64,
        )?])?],
    );
    rules.insert(
        libc::SYS_fadvise64,
        vec![rule(vec![cond(
            3,
            SeccompCmpOp::Eq,
            libc::POSIX_FADV_WILLNEED as u64,
        )?])?],
    );
    // Reading limits only (`getrlimit` is `prlimit64(0, r, NULL, old)`).
    rules.insert(
        libc::SYS_prlimit64,
        vec![rule(vec![
            cond(0, SeccompCmpOp::Eq, 0)?,
            cond(2, SeccompCmpOp::Eq, 0)?,
        ])?],
    );
    // Thread names, and reading the dumpable flag.
    rules.insert(
        libc::SYS_prctl,
        vec![
            rule(vec![cond(0, SeccompCmpOp::Eq, libc::PR_SET_NAME as u64)?])?,
            rule(vec![cond(0, SeccompCmpOp::Eq, libc::PR_GET_NAME as u64)?])?,
            rule(vec![cond(
                0,
                SeccompCmpOp::Eq,
                libc::PR_GET_DUMPABLE as u64,
            )?])?,
        ],
    );
    // Signals to our own threads only (abort, V8 internals).
    let pid = std::process::id() as u64;
    rules.insert(
        libc::SYS_tgkill,
        vec![rule(vec![cond(0, SeccompCmpOp::Eq, pid)?])?],
    );
    SeccompFilter::new(
        rules,
        SeccompAction::Errno(libc::EPERM as u32),
        SeccompAction::Allow,
        arch,
    )
    .map_err(io::Error::other)
}

/// Lists `dir` and reads the first regular file found within `depth` levels
/// (the THP2 directory holds subdirectories first, e.g. `hours/`).
fn read_first_file(dir: &std::path::Path, depth: u32) -> io::Result<()> {
    let mut subdirs = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_file() {
            // A few bytes: history files can be large.
            let mut head = [0u8; 4096];
            return std::io::Read::read(&mut std::fs::File::open(entry.path())?, &mut head)
                .map(|_| ());
        }
        if kind.is_dir() {
            subdirs.push(entry.path());
        }
    }
    match subdirs.first() {
        Some(sub) if depth > 1 => read_first_file(sub, depth - 1),
        _ => Ok(()),
    }
}

/// The process-wide read queue of the history reader, started here as on
/// the first cold read (after seccomp): its I/O threads read `file` and send
/// a readahead hint.
fn read_queue(file: &std::fs::File) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    let q = history_columns::read_queue::Queue::global()
        .ok_or_else(|| io::Error::other("read queue off or no I/O thread started"))?;
    let read = q
        .run_all(vec![0u64, 1], |o| {
            let mut b = [0u8; 1];
            file.read_exact_at(&mut b, o)?;
            Ok(b[0])
        })
        .map_err(io::Error::other)?;
    if read.len() != 2 {
        return Err(io::Error::other("read queue lost a read"));
    }
    let hinted = file.try_clone()?;
    let (tx, rx) = std::sync::mpsc::channel();
    q.hint(move || {
        use std::os::fd::AsRawFd;
        // SAFETY: a hint on an open descriptor.
        let rc =
            unsafe { libc::posix_fadvise(hinted.as_raw_fd(), 0, 0, libc::POSIX_FADV_WILLNEED) };
        let _ = tx.send(rc);
    });
    match rx.recv_timeout(std::time::Duration::from_secs(5)) {
        Ok(0) => Ok(()),
        Ok(e) => Err(io::Error::from_raw_os_error(e)),
        Err(_) => Err(io::Error::other("readahead hint not served")),
    }
}

/// Checks run by `funrun-sandbox --probe` after isolation; each value is
/// `"ok"` or the error. Used by the tests and to check a deployment.
pub fn probe(
    history_dir: Option<&PathBuf>,
    live_index_dir: Option<&PathBuf>,
) -> BTreeMap<&'static str, String> {
    let mut out = BTreeMap::new();
    let result = |r: io::Result<()>| match r {
        Ok(()) => "ok".to_string(),
        Err(e) => e.kind().to_string() + ": " + &e.to_string(),
    };
    let readable = |dir: &PathBuf| read_first_file(dir, 3);
    if let Some(dir) = history_dir {
        out.insert("read_history", result(readable(dir)));
        let write = std::fs::write(dir.join("probe-write"), b"x");
        out.insert("write_history", result(write));
        let file = std::fs::read_dir(dir).ok().and_then(|d| {
            d.flatten()
                .map(|e| e.path())
                .find(|p| p.is_file())
                .and_then(|p| std::fs::File::open(p).ok())
        });
        if let Some(f) = file {
            use std::os::fd::AsRawFd;
            let fd = f.as_raw_fd();
            // SAFETY: hints on an open fd; the result is the errno only.
            let advise = |advice| match unsafe { libc::posix_fadvise(fd, 0, 0, advice) } {
                0 => Ok(()),
                e => Err(io::Error::from_raw_os_error(e)),
            };
            out.insert(
                "fadvise_willneed",
                result(advise(libc::POSIX_FADV_WILLNEED)),
            );
            out.insert(
                "fadvise_dontneed",
                result(advise(libc::POSIX_FADV_DONTNEED)),
            );
            let mut buf = [0u8; 8];
            let mut preadv2 = |flags| {
                let iov = libc::iovec {
                    iov_base: buf.as_mut_ptr().cast(),
                    iov_len: buf.len(),
                };
                // SAFETY: one iovec over a local buffer, on an open fd.
                let n = unsafe { libc::preadv2(fd, &iov, 1, 0, flags) };
                let e = io::Error::last_os_error();
                // Not cached yet / unsupported here: the call itself passed.
                match (n, e.raw_os_error()) {
                    (n, _) if n >= 0 => Ok(()),
                    (_, Some(libc::EAGAIN | libc::EOPNOTSUPP)) => Ok(()),
                    _ => Err(e),
                }
            };
            out.insert("preadv2_nowait", result(preadv2(libc::RWF_NOWAIT)));
            out.insert("preadv2_other_flags", result(preadv2(0)));
            out.insert("read_queue", result(read_queue(&f)));
        }
    }
    if let Some(dir) = live_index_dir {
        out.insert("read_live_index", result(readable(dir)));
        let write = std::fs::write(dir.join("probe-write"), b"x");
        out.insert("write_live_index", result(write));
    }
    out.insert(
        "read_etc_passwd",
        result(std::fs::read("/etc/passwd").map(|_| ())),
    );
    out.insert(
        "read_proc_self",
        result(std::fs::read("/proc/self/status").map(|_| ())),
    );
    // Opened before Landlock: the memory headroom reads it under seccomp.
    out.insert(
        "read_own_memory",
        result(
            crate::headroom::process_rss()
                .map(|_| ())
                .ok_or_else(|| io::Error::other("unavailable")),
        ),
    );
    out.insert(
        "write_tmp",
        result(std::fs::write("/tmp/funrun-probe", b"x")),
    );
    // SAFETY: plain syscalls with constant arguments; results only inspected.
    let socket = |domain| unsafe {
        let fd = libc::socket(domain, libc::SOCK_STREAM, 0);
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            libc::close(fd);
            Ok(())
        }
    };
    out.insert("socket_inet", result(socket(libc::AF_INET)));
    out.insert("socket_inet6", result(socket(libc::AF_INET6)));
    out.insert("socket_unix", result(socket(libc::AF_UNIX)));
    // SAFETY: fork in a probe: the child exits immediately.
    let fork = unsafe {
        let pid = libc::fork();
        if pid == 0 {
            libc::_exit(0);
        }
        if pid < 0 {
            Err(io::Error::last_os_error())
        } else {
            libc::waitpid(pid, std::ptr::null_mut(), 0);
            Ok(())
        }
    };
    out.insert("fork", result(fork));
    let exec = std::process::Command::new("/bin/true").status().map(|_| ());
    out.insert("exec", result(exec));
    // SAFETY: as above.
    let ptrace = unsafe {
        if libc::ptrace(libc::PTRACE_TRACEME, 0, 0, 0) < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    };
    out.insert("ptrace", result(ptrace));
    // SAFETY: as above.
    let unshare = unsafe {
        if libc::unshare(libc::CLONE_NEWNS) < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    };
    out.insert("unshare", result(unshare));
    // SAFETY: as above (signal 0 only checks permission).
    let kill = unsafe {
        if libc::kill(1, 0) < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    };
    out.insert("kill_other", result(kill));
    let mut limit = libc::rlimit {
        rlim_cur: 1,
        rlim_max: 1,
    };
    // SAFETY: valid out pointer.
    unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) };
    out.insert("core_limit", limit.rlim_cur.to_string());
    // SAFETY: plain prctl.
    let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
    out.insert("dumpable", dumpable.to_string());
    out
}
