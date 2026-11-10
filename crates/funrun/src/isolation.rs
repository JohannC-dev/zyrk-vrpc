//! What the orchestrator gives each account sandbox process on top of the
//! sandbox's own isolation (`funrun-sandbox/src/isolation.rs`): its own Linux
//! user, a memory cgroup, and the start-up probe of the deployment.
//!
//! # One user per live process, not per account forever
//!
//! The orchestrator owns a range of `count` uids starting at `base`
//! (`FUNRUN_SANDBOX_UID_BASE`, `FUNRUN_SANDBOX_UID_COUNT`). Each sandbox
//! process leases one slot of the range for its whole life: uid = gid =
//! `base + slot`. The preferred slot is a hash of the account, so an account
//! usually gets the same uid again; when it is taken the next free slot is
//! used (linear probing). Two processes alive at the same time therefore
//! **never** share a uid, which is what the kernel wall needs (signals,
//! `ptrace`, `/proc`, per-uid limits). A slot is released only once its
//! process has exited and been reaped.
//!
//! A uid fixed per account by a hash alone would let two accounts collide;
//! a persistent table would outlive the processes for nothing: a sandbox owns
//! no file (Landlock: read-only THP2, nothing else) and keeps no kernel
//! object once it is dead, so reusing a uid after its process is gone gives
//! the next account nothing. Two orchestrators on one host (rolling deploy)
//! may hand out the same uid at the same time, but in different containers
//! (different pid namespaces, they cannot see each other's processes).
//!
//! The range must hold more slots than live processes
//! (`FUNRUN_MAX_SANDBOXES`, plus evicted ones still stopping, plus the probe).
//! The default (10⁹ + 1024 slots) sits far above host users (< 65 536) and
//! the subordinate ranges of rootless containers (100 000 + 65 536·n).
//!
//! # Memory
//!
//! When the orchestrator is at the root of its own cgroup v2 namespace
//! (a container) and the cgroup tree is writable (Docker
//! `security_opt: writable-cgroups=true`), [`MemoryCgroups::setup`] moves the
//! container's processes into `/funrun`, enables the memory controller, and
//! every slot gets `/sbx-<slot>` with `memory.max` = the sandbox RSS limit
//! (no swap). The child enters it before `exec`. Otherwise the RSS watchdog
//! of the pool is the only cap (it runs in both cases).
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use funrun_proto::ipc::IsolationReport;
use serde_json::Value;

use crate::sandbox::{AccountIsolation, Placement, PoolConfig};

/// Default first uid of the sandbox range.
pub const DEFAULT_UID_BASE: u32 = 1_000_000_000;
/// Default number of uids of the range.
pub const DEFAULT_UID_COUNT: u32 = 1024;

/// One uid (and the same gid) per live sandbox process. See the module
/// documentation.
#[derive(Debug)]
pub struct AccountUsers {
    base: u32,
    count: u32,
    used: Arc<Mutex<Vec<bool>>>,
    memory: Option<MemoryCgroups>,
    memory_bytes: u64,
}

impl AccountUsers {
    /// `memory`: per-sandbox cgroups with `memory.max = memory_bytes`.
    pub fn new(
        base: u32,
        count: u32,
        memory: Option<MemoryCgroups>,
        memory_bytes: u64,
    ) -> Result<AccountUsers, String> {
        if base == 0 || count == 0 || base.checked_add(count).is_none_or(|end| end == u32::MAX) {
            return Err(format!(
                "invalid sandbox uid range {base}+{count} (uid 0 and 4294967295 are excluded)"
            ));
        }
        Ok(AccountUsers {
            base,
            count,
            used: Arc::new(Mutex::new(vec![false; count as usize])),
            memory,
            memory_bytes,
        })
    }

    pub fn range(&self) -> (u32, u32) {
        (self.base, self.count)
    }

    pub fn has_memory_cgroups(&self) -> bool {
        self.memory.is_some()
    }

    /// Slot an account gets when it is free (FNV-1a of the name).
    pub fn preferred_slot(&self, account: &str) -> u32 {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in account.bytes() {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        (hash % self.count as u64) as u32
    }

    fn take(&self, account: &str) -> Result<SlotLease, String> {
        let mut used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        let first = self.preferred_slot(account);
        for step in 0..self.count {
            let slot = (first + step) % self.count;
            if !used[slot as usize] {
                used[slot as usize] = true;
                return Ok(SlotLease {
                    used: self.used.clone(),
                    slot,
                });
            }
        }
        Err(format!(
            "all {} sandbox uids are in use (raise FUNRUN_SANDBOX_UID_COUNT)",
            self.count
        ))
    }

    /// Slots currently leased.
    pub fn in_use(&self) -> usize {
        let used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        used.iter().filter(|u| **u).count()
    }
}

/// A leased slot, released on drop.
#[derive(Debug)]
struct SlotLease {
    used: Arc<Mutex<Vec<bool>>>,
    slot: u32,
}

impl Drop for SlotLease {
    fn drop(&mut self) {
        let mut used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        used[self.slot as usize] = false;
    }
}

struct AccountPlacement {
    _lease: SlotLease,
    uid: u32,
    cgroup: Option<SandboxCgroup>,
}

impl Placement for AccountPlacement {
    fn check(&self, report: &IsolationReport) -> Result<(), String> {
        if report.uid != self.uid || report.gid != self.uid {
            return Err(format!(
                "sandbox runs as {}:{}, expected its own user {}:{}",
                report.uid, report.gid, self.uid, self.uid
            ));
        }
        Ok(())
    }

    fn memory_exceeded(&self) -> bool {
        self.cgroup
            .as_ref()
            .is_some_and(|c| c.oom_kills() > c.oom_kills_before)
    }
}

impl AccountIsolation for AccountUsers {
    fn prepare(
        &self,
        account: &str,
        command: &mut tokio::process::Command,
    ) -> Result<Box<dyn Placement>, String> {
        let lease = self.take(account)?;
        let uid = self.base + lease.slot;
        let cgroup = match &self.memory {
            Some(memory) => Some(memory.prepare(lease.slot, self.memory_bytes)?),
            None => None,
        };
        let procs: Option<RawFd> = cgroup.as_ref().map(|c| c.procs.as_raw_fd());
        // SAFETY: between fork and exec the closure only makes raw syscalls
        // (no allocation, no lock). `procs` stays open: the placement that
        // owns it outlives the spawn.
        unsafe {
            command.pre_exec(move || enter(procs, uid));
        }
        Ok(Box::new(AccountPlacement {
            _lease: lease,
            uid,
            cgroup,
        }))
    }
}

/// `oom_score_adj` of every sandbox process: the first the kernel kills.
const SANDBOX_OOM_SCORE_ADJ: &[u8] = b"1000";

/// Memory kept for the orchestrator itself (its database, HTTP, replays'
/// feeds) next to the sandboxes and the tmpfs.
pub const ORCHESTRATOR_MEMORY_BYTES: u64 = 256 << 20;

/// Checks that the container's memory (`limit`, cgroup `memory.max`) holds
/// every sandbox at its cap, the tmpfs mounts (charged to the container)
/// and the orchestrator; the message says what to change.
pub fn check_memory_budget(
    limit: u64,
    sandboxes: usize,
    rss_bytes: u64,
    tmpfs_bytes: u64,
) -> Result<(), String> {
    let needed = (sandboxes as u64)
        .saturating_mul(rss_bytes)
        .saturating_add(tmpfs_bytes)
        .saturating_add(ORCHESTRATOR_MEMORY_BYTES);
    if needed > limit {
        return Err(format!(
            "the container has {} MiB of memory but FUNRUN_MAX_SANDBOXES ({sandboxes}) x \
             FUNRUN_SANDBOX_RSS_BYTES ({} MiB) + tmpfs ({} MiB) + {} MiB for the orchestrator \
             need {} MiB: lower FUNRUN_MAX_SANDBOXES or FUNRUN_SANDBOX_RSS_BYTES, or raise FUNRUN_MEM_LIMIT",
            limit >> 20,
            rss_bytes >> 20,
            tmpfs_bytes >> 20,
            ORCHESTRATOR_MEMORY_BYTES >> 20,
            needed >> 20
        ));
    }
    Ok(())
}

/// `memory.max` of the cgroup at `root`, when it is a number (`max`: none).
pub fn memory_limit(root: &Path) -> Option<u64> {
    std::fs::read_to_string(root.join("memory.max"))
        .ok()
        .and_then(|v| v.trim().parse().ok())
}

/// Size of the tmpfs mounted at `dir` (0 for another file system).
pub fn tmpfs_bytes(dir: &Path) -> u64 {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
        return 0;
    };
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is a valid C string and `stat` a writable statfs.
    if unsafe { libc::statfs(path.as_ptr(), &mut stat) } != 0 || stat.f_type != libc::TMPFS_MAGIC {
        return 0;
    }
    (stat.f_blocks as u64).saturating_mul(stat.f_bsize as u64)
}

/// In the child, before `exec`: join the cgroup (while still allowed to),
/// drop supplementary groups, then become `uid:uid` for real, effective and
/// saved ids. The orchestrator's capabilities are not passed on: the sandbox
/// binary has no file capabilities and no ambient set, so `exec` clears them.
fn enter(procs: Option<RawFd>, uid: u32) -> io::Result<()> {
    let check = |rc: libc::c_int| {
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    };
    // SAFETY: plain syscalls on valid arguments.
    unsafe {
        if let Some(fd) = procs
            && libc::write(fd, b"0".as_ptr().cast(), 1) != 1
        {
            return Err(io::Error::last_os_error());
        }
        // Killed first when the container runs out of memory (the
        // orchestrator runs with a low `oom_score_adj`, compose): raised
        // while still allowed to write it (best effort).
        let path = b"/proc/self/oom_score_adj\0";
        let fd = libc::open(path.as_ptr().cast(), libc::O_WRONLY | libc::O_CLOEXEC);
        if fd >= 0 {
            let _ = libc::write(
                fd,
                SANDBOX_OOM_SCORE_ADJ.as_ptr().cast(),
                SANDBOX_OOM_SCORE_ADJ.len(),
            );
            libc::close(fd);
        }
        let current = libc::getuid() == uid
            && libc::geteuid() == uid
            && libc::getgid() == uid
            && libc::getegid() == uid;
        // Already that user: only when the orchestrator itself runs as a uid
        // of the range, which `main` refuses (tests use it: no privilege).
        if !current {
            check(libc::setgroups(0, std::ptr::null()))?;
            check(libc::setresgid(uid, uid, uid))?;
            check(libc::setresuid(uid, uid, uid))?;
        }
        if libc::getuid() != uid
            || libc::geteuid() != uid
            || libc::getgid() != uid
            || libc::getegid() != uid
        {
            // No allocation between fork and exec.
            return Err(io::Error::from_raw_os_error(libc::EPERM));
        }
    }
    Ok(())
}

/// The delegated cgroup v2 tree of the container.
#[derive(Debug)]
pub struct MemoryCgroups {
    root: PathBuf,
}

/// The cgroup of one slot, ready for a process.
struct SandboxCgroup {
    dir: PathBuf,
    /// `cgroup.procs`, opened before the fork (close-on-exec).
    procs: File,
    oom_kills_before: u64,
}

impl SandboxCgroup {
    fn oom_kills(&self) -> u64 {
        oom_kills(&self.dir)
    }
}

fn oom_kills(dir: &Path) -> u64 {
    fs::read_to_string(dir.join("memory.events"))
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|l| l.strip_prefix("oom_kill "))
                .and_then(|n| n.trim().parse().ok())
        })
        .unwrap_or(0)
}

fn write_file(path: &Path, text: &str) -> io::Result<()> {
    let mut file = OpenOptions::new().write(true).open(path)?;
    file.write_all(text.as_bytes())
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))
}

impl MemoryCgroups {
    /// Takes over the cgroup tree at `root` (normally `/sys/fs/cgroup`), or
    /// says why it cannot. Only at the root of a cgroup namespace (inside a
    /// container): on a host it would move the caller's own session.
    pub fn setup(root: &Path) -> Result<MemoryCgroups, String> {
        let own = fs::read_to_string("/proc/self/cgroup")
            .map_err(|e| format!("/proc/self/cgroup: {e}"))?;
        if own.trim() != "0::/" {
            return Err(format!(
                "not at the root of a cgroup v2 namespace (/proc/self/cgroup: {})",
                own.trim()
            ));
        }
        let controllers = fs::read_to_string(root.join("cgroup.controllers"))
            .map_err(|e| format!("{}: {e} (no cgroup v2?)", root.display()))?;
        if !controllers.split_whitespace().any(|c| c == "memory") {
            return Err(format!(
                "memory controller not delegated ({})",
                controllers.trim()
            ));
        }
        let hint = "(Docker: security_opt writable-cgroups=true)";
        let leaf = root.join("funrun");
        match fs::create_dir(&leaf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(format!("{}: {e} {hint}", leaf.display())),
        }
        // No process may stay in a cgroup that delegates controllers: move
        // every process of the container (tini, us) into the leaf.
        for _ in 0..10 {
            let procs = fs::read_to_string(root.join("cgroup.procs"))
                .map_err(|e| format!("{}: {e}", root.display()))?;
            let pids: Vec<&str> = procs.split_whitespace().collect();
            if pids.is_empty() {
                break;
            }
            for pid in pids {
                match write_file(&leaf.join("cgroup.procs"), pid) {
                    Ok(()) => {}
                    // Exited meanwhile.
                    Err(e) if e.raw_os_error() == Some(libc::ESRCH) => {}
                    Err(e) => {
                        return Err(format!("moving {pid} to {}: {e} {hint}", leaf.display()));
                    }
                }
            }
        }
        let subtree = fs::read_to_string(root.join("cgroup.subtree_control")).unwrap_or_default();
        if !subtree.split_whitespace().any(|c| c == "memory") {
            write_file(&root.join("cgroup.subtree_control"), "+memory")
                .map_err(|e| format!("enabling the memory controller: {e} {hint}"))?;
        }
        Ok(MemoryCgroups {
            root: root.to_path_buf(),
        })
    }

    fn prepare(&self, slot: u32, memory_bytes: u64) -> Result<SandboxCgroup, String> {
        let dir = self.root.join(format!("sbx-{slot}"));
        match fs::create_dir(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(format!("{}: {e}", dir.display())),
        }
        let limit = if memory_bytes == 0 {
            "max".to_string()
        } else {
            memory_bytes.to_string()
        };
        write_file(&dir.join("memory.max"), &limit).map_err(|e| e.to_string())?;
        // Hard cap: no swapping past it (absent without swap accounting), and
        // the whole process is killed at once.
        let _ = write_file(&dir.join("memory.swap.max"), "0");
        let _ = write_file(&dir.join("memory.oom.group"), "1");
        let procs = OpenOptions::new()
            .write(true)
            .open(dir.join("cgroup.procs"))
            .map_err(|e| format!("{}: {e}", dir.display()))?;
        Ok(SandboxCgroup {
            oom_kills_before: oom_kills(&dir),
            dir,
            procs,
        })
    }
}

/// Keys of `funrun-sandbox --probe` that must be refused.
const DENIED: &[&str] = &[
    "read_etc_passwd",
    "read_proc_self",
    "write_tmp",
    "socket_inet",
    "socket_inet6",
    "socket_unix",
    "fork",
    "exec",
    "ptrace",
    "unshare",
    "kill_other",
];

/// Runs `funrun-sandbox --probe` exactly as a sandbox of the pool would run
/// (same binary, arguments, environment, user and cgroup) and checks its
/// answer with [`check_probe`]. Returns the probe's JSON.
pub async fn probe(config: &PoolConfig, history_dir: &Path) -> Result<Value, String> {
    let mut command = tokio::process::Command::new(&config.command);
    command
        .args(&config.args)
        .arg("--probe")
        .arg("--history-dir")
        .arg(history_dir)
        .env_clear()
        .envs(config.env.iter().cloned())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let placement = match &config.accounts {
        Some(accounts) => Some(accounts.prepare("__probe__", &mut command)?),
        None => None,
    };
    let child = command
        .spawn()
        .map_err(|e| format!("{}: {e}", config.command.display()))?;
    let timeout = Duration::from_millis(config.start_timeout_ms.max(1000));
    let output = tokio::time::timeout(timeout, child.wait_with_output())
        .await
        .map_err(|_| "the probe did not finish in time".to_string())?
        .map_err(|e| e.to_string())?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        return Err(format!(
            "probe exited with {}: {}",
            output.status,
            stderr.trim()
        ));
    }
    let value: Value = stdout
        .lines()
        .rev()
        .find_map(|l| serde_json::from_str(l).ok())
        .ok_or_else(|| format!("no JSON on the probe's stdout: {}", stdout.trim()))?;
    check_probe(&value, placement.as_deref())?;
    Ok(value)
}

/// What a deployment must show: a strict isolation report (with the uid the
/// orchestrator chose), THP2 readable, everything in [`DENIED`] refused, no
/// core dumps, not dumpable.
pub fn check_probe(value: &Value, placement: Option<&dyn Placement>) -> Result<(), String> {
    let report: IsolationReport = serde_json::from_value(value["report"].clone())
        .map_err(|e| format!("no isolation report: {e}"))?;
    let mut problems = Vec::new();
    if let Err(missing) = report.strict() {
        problems.push(format!("isolation missing: {missing}"));
    }
    if let Some(Err(e)) = placement.map(|p| p.check(&report)) {
        problems.push(e);
    }
    let probe = &value["probe"];
    let text = |key: &str| probe[key].as_str().unwrap_or("missing").to_string();
    if text("read_history") != "ok" {
        problems.push(format!("read_history: {}", text("read_history")));
    }
    for key in DENIED
        .iter()
        .chain(probe.get("write_history").map(|_| &"write_history"))
    {
        let result = text(key);
        if result == "ok" || result == "missing" {
            problems.push(format!("{key}: {result} (must be refused)"));
        }
    }
    // The shared live index (`FUNRUN_LIVE_INDEX_DIR`): readable, not writable.
    if probe.get("read_live_index").is_some() && text("read_live_index") != "ok" {
        problems.push(format!("read_live_index: {}", text("read_live_index")));
    }
    if let Some(result) = probe
        .get("write_live_index")
        .map(|_| text("write_live_index"))
        && result == "ok"
    {
        problems.push("write_live_index: ok (must be refused)".into());
    }
    for key in ["core_limit", "dumpable"] {
        if text(key) != "0" {
            problems.push(format!("{key}: {} (must be 0)", text(key)));
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn users(count: u32) -> AccountUsers {
        AccountUsers::new(DEFAULT_UID_BASE, count, None, 0).unwrap()
    }

    #[test]
    fn live_processes_never_share_a_uid() {
        let users = users(4);
        let leases: Vec<SlotLease> = (0..4).map(|_| users.take("same").unwrap()).collect();
        let mut slots: Vec<u32> = leases.iter().map(|l| l.slot).collect();
        slots.sort_unstable();
        assert_eq!(slots, [0, 1, 2, 3]);
        assert!(users.take("other").unwrap_err().contains("in use"));
        assert_eq!(users.in_use(), 4);
        drop(leases);
        assert_eq!(users.in_use(), 0);
        // Free again: the account gets its preferred slot back.
        let lease = users.take("same").unwrap();
        assert_eq!(lease.slot, users.preferred_slot("same"));
    }

    #[test]
    fn collisions_probe_to_the_next_free_slot() {
        let users = users(1024);
        let a = users.take("a").unwrap();
        let mut other = None;
        for i in 0.. {
            let name = format!("acct{i}");
            if users.preferred_slot(&name) == a.slot {
                other = Some(name);
                break;
            }
        }
        let b = users.take(&other.unwrap()).unwrap();
        assert_eq!(b.slot, (a.slot + 1) % 1024);
    }

    #[test]
    fn invalid_ranges_are_refused() {
        assert!(AccountUsers::new(0, 10, None, 0).is_err());
        assert!(AccountUsers::new(10, 0, None, 0).is_err());
        assert!(AccountUsers::new(u32::MAX - 10, 10, None, 0).is_err());
        assert!(AccountUsers::new(u32::MAX - 11, 10, None, 0).is_ok());
    }

    struct Fixed(u32);
    impl Placement for Fixed {
        fn check(&self, report: &IsolationReport) -> Result<(), String> {
            (report.uid == self.0)
                .then_some(())
                .ok_or("wrong uid".into())
        }
    }

    fn good_probe() -> Value {
        let mut probe = serde_json::Map::new();
        for key in DENIED.iter().chain(&["write_history"]) {
            probe.insert(key.to_string(), json!("permission denied: x"));
        }
        probe.insert("read_history".into(), json!("ok"));
        probe.insert("core_limit".into(), json!("0"));
        probe.insert("dumpable".into(), json!("0"));
        json!({
            "report": {"netns": true, "netns_error": null, "landlock": "FullyEnforced",
                       "seccomp": true, "uid": 7, "gid": 7},
            "probe": probe,
        })
    }

    #[test]
    fn the_memory_budget_holds_the_sandboxes_the_tmpfs_and_the_orchestrator() {
        let gib = 1u64 << 30;
        // The compose defaults: 2 x 2 GiB + 528 MiB of tmpfs in 6 GiB.
        assert!(check_memory_budget(6 * gib, 2, 2 * gib, 528 << 20).is_ok());
        // 4 x 2 GiB + tmpfs do not fit 6 GiB: refused, with what to change.
        let e = check_memory_budget(6 * gib, 4, 2 * gib, 528 << 20).unwrap_err();
        assert!(e.contains("FUNRUN_MAX_SANDBOXES (4)"), "{e}");
        assert!(check_memory_budget(9 * gib, 4, 2 * gib, 528 << 20).is_ok());
    }

    #[test]
    fn probe_checks() {
        assert_eq!(check_probe(&good_probe(), Some(&Fixed(7))), Ok(()));
        assert_eq!(
            check_probe(&good_probe(), Some(&Fixed(8))),
            Err("wrong uid".into())
        );
        let mut weak = good_probe();
        weak["report"]["netns"] = json!(false);
        weak["probe"]["socket_inet"] = json!("ok");
        weak["probe"]["dumpable"] = json!("1");
        weak["probe"].as_object_mut().unwrap().remove("exec");
        let error = check_probe(&weak, None).unwrap_err();
        assert!(error.contains("network namespace"), "{error}");
        assert!(error.contains("socket_inet: ok"), "{error}");
        assert!(error.contains("exec: missing"), "{error}");
        assert!(error.contains("dumpable: 1"), "{error}");
        let mut unreadable = good_probe();
        unreadable["probe"]["read_history"] = json!("permission denied: x");
        assert!(
            check_probe(&unreadable, None)
                .unwrap_err()
                .contains("read_history")
        );
    }
}
