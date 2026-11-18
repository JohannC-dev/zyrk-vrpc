//! Job policies shared by the engine, attempts and event delivery
//! (`JobPolicy` and `WorkflowBudget` in v1). Every function is a transaction
//! body: call it inside [`crate::store::Db::tx`].
use serde_json::{Value, json};

use crate::error::{Failure, Kind, Result, fault};
use crate::model::{Job, JobStatus, NewJob, Options, completion_id};
use crate::store::{Charge, Store};

/// Refuses when `extra` more active jobs would overflow the account's queue.
pub fn check_queue(store: &Store, options: &Options, account: &str, extra: u64) -> Result<()> {
    if store.active_count(account)? + extra > u64::from(options.account.queued_executions) {
        return Err(fault(Kind::Limit, "service_capacity").into());
    }
    Ok(())
}

/// Refuses unless the version's manifest declares both names.
pub fn check_function(
    store: &Store,
    account: &str,
    program: &str,
    version: &str,
    function: &str,
    completion: Option<&str>,
) -> Result<()> {
    let manifest = store.manifest(account, program, version)?;
    if !manifest.has(function) || completion.is_some_and(|c| !manifest.has(c)) {
        return Err(fault(Kind::Program, "unknown_function").into());
    }
    Ok(())
}

/// Retries infrastructure failures (and once `account_memory_limit`,
/// [`crate::error::kinds::retried_failure`]) with exponential backoff (the job keeps
/// its id, its children and its place in its subscription's queue);
/// otherwise records the failure, cancels its unfinished children, pauses
/// its subscription on a deterministic error and queues its completion.
pub fn fail_job(
    store: &Store,
    options: &Options,
    job: &Job,
    error: Failure,
    now: i64,
) -> Result<()> {
    if crate::error::kinds::retried_failure(
        error.kind,
        &error.code,
        job.attempt,
        options.account.retry_attempts,
    ) {
        let mut retry = job.clone();
        retry.status = JobStatus::Queued;
        retry.available_at =
            Some(now + (options.account.retry_backoff_ms as i64) * (1i64 << job.attempt.min(20)));
        store.put_job(&retry)?;
        return Ok(());
    }
    let mut failed = job.clone();
    failed.status = JobStatus::Failed;
    failed.args = Value::Null;
    failed.logs = Vec::new();
    failed.error = Some(error.clone());
    failed.ended_at = Some(now);
    failed.expires_at = Some(now + options.account.result_ttl_ms as i64);
    store.put_job(&failed)?;
    store.webhook_on_failure(&failed, &options.webhook)?;
    store.cancel_children(&job.account, &job.id, now)?;
    // A full account sandbox is not the program's fault: its subscription
    // goes on.
    if let Some(name) = &job.subscription
        && error.kind != Kind::Infrastructure
        && error.code != crate::error::kinds::ACCOUNT_MEMORY_LIMIT
        && let Some(mut sub) = store
            .subscriptions(&job.account, &job.program)?
            .into_iter()
            .find(|s| &s.name == name)
    {
        sub.paused = true;
        store.put_subscription(&job.account, &job.program, &sub)?;
    }
    queue_completion(store, options, &failed, now)
}

/// Queues the `onComplete` work of a terminal job, once.
pub fn queue_completion(store: &Store, options: &Options, job: &Job, now: i64) -> Result<()> {
    let Some(function) = &job.on_complete else {
        return Ok(());
    };
    if job.depth >= options.account.max_depth {
        return Ok(());
    }
    let id = completion_id(&job.id);
    if store.job(&job.account, &id)?.is_some() {
        return Ok(());
    }
    // Completion work replaces its terminal parent: no queue check.
    store.put_job(&job.derived(
        NewJob {
            id: Some(id),
            function: function.clone(),
            args: json!({"kind": "completion", "executionId": job.id, "status": job.status}),
            depth: job.depth + 1,
            ..Default::default()
        },
        now,
    ))
}

/// What an attempt may spend, reserved on its workflow at admission and
/// passed to the sandbox as its `ExecLimits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reservation {
    pub cpu_ms: u64,
    pub read_bytes: u64,
    pub read_ms: u64,
}

/// Share of a workflow budget reserved by one attempt: the per-execution
/// limit when what remains allows it, else an even share of what remains
/// between this attempt and the `running` others of its workflow, but never
/// less than a quarter of the limit (or what remains). An attempt alone in
/// its workflow gets its whole limit (256 MiB of reads with the default
/// 1 GiB budget, not an eighth of it).
fn share(exec_limit: u64, remaining: u64, running: u32) -> u64 {
    let fair = remaining / (u64::from(running) + 1);
    exec_limit.min(fair.max(exec_limit / 4)).min(remaining)
}

/// Admits an attempt against its workflow budget: charges the attempt and
/// reserves a share of the remaining CPU, read bytes and read time (settled
/// against the sandbox report, the unused part returned), so parallel
/// attempts of one workflow cannot each spend the whole remainder. Refused
/// only when a budget is exhausted.
pub fn admit(store: &Store, options: &Options, job: &Job) -> Result<Reservation> {
    let running = store.running_in_workflow(&job.workflow, &job.id)?;
    let reservation = reserve(&store.workflow_usage(&job.workflow)?, options, running)?;
    store.charge_workflow(job, &reservation.charge())?;
    Ok(reservation)
}

/// The reservation [`admit`] makes for a workflow that used `prior`, with
/// `running` other attempts of it running now (the inline attempts of a
/// replay keep their workflows in memory).
pub fn reserve(
    prior: &crate::store::WorkflowUsage,
    options: &Options,
    running: u32,
) -> Result<Reservation> {
    let limits = &options.account;
    let remaining = |limit: u64, used: f64| (limit as f64 - used).max(0.0) as u64;
    let cpu_left = remaining(limits.workflow_cpu_ms, prior.cpu);
    let reads_left = limits.workflow_read_bytes.saturating_sub(prior.reads);
    let read_ms_left = remaining(limits.workflow_read_ms, prior.read_ms);
    if prior.attempts >= u64::from(limits.workflow_attempts)
        || cpu_left == 0
        || reads_left == 0
        || read_ms_left == 0
    {
        return Err(fault(Kind::Limit, "workflow_budget_exhausted").into());
    }
    Ok(Reservation {
        cpu_ms: share(options.exec.cpu_ms, cpu_left, running),
        read_bytes: share(options.exec.read_bytes, reads_left, running),
        read_ms: share(options.exec.read_ms, read_ms_left, running),
    })
}

impl Reservation {
    /// What admission adds to the workflow: one attempt and the reservation.
    pub fn charge(&self) -> Charge {
        Charge {
            attempts: 1,
            cpu_ms: self.cpu_ms as f64,
            read_bytes: self.read_bytes as i64,
            read_ms: self.read_ms as f64,
            output_bytes: 0,
        }
    }
}

/// Most output bytes an attempt reserves on its workflow at once, so that
/// its logs need no commit each: one commit reserves a block, the next
/// calls use it in memory ([`charge_output_reserved`]).
pub const OUTPUT_BLOCK: u64 = 64 << 10;

/// The block reserved under an output limit: a sixteenth of it (4 KiB of
/// the default 64 KiB), at most [`OUTPUT_BLOCK`].
pub fn output_block(limit: u64) -> u64 {
    (limit / 16).min(OUTPUT_BLOCK)
}

/// A workflow's output limit. A large replay delivery (and its chain)
/// keeps its ×scale output.
fn output_limit(options: &Options, job: &Job) -> u64 {
    options
        .exec
        .output_bytes
        .saturating_mul(u64::from(job.scale.max(1)))
}

/// Output a workflow charged: what is stored minus what running attempts
/// reserved and did not use yet. Without reservations, `outputs` itself.
fn charged_outputs(store: &Store, workflow: &str) -> Result<u64> {
    Ok(store
        .workflow_usage(workflow)?
        .outputs
        .saturating_sub(store.workflow_holds(workflow)))
}

/// Charges `size` output bytes from the job's reservation, in memory (no
/// write, no transaction: under [`crate::store::Db::with`]). `None` when
/// the reservation does not cover it: [`charge_output`] then. `Some(true)`
/// when the workflow is now over its limit: exactly when [`charge_output`]
/// would say so, the bytes kept charged the same way.
pub fn charge_output_reserved(
    store: &Store,
    options: &Options,
    job: &Job,
    size: u64,
) -> Result<Option<bool>> {
    let held = store.output_hold(&job.id);
    if held < size {
        return Ok(None);
    }
    let charged = charged_outputs(store, &job.workflow)? + size;
    store.stage_output_hold(&job.id, &job.workflow, held - size);
    Ok(Some(charged > output_limit(options, job)))
}

/// Charges `size` output bytes of a running attempt on its workflow: from
/// its reservation in memory when it covers them, else in one transaction
/// ([`charge_output`]). `at_output` is the attempt's output bytes after
/// this charge, `exec_limit` its own output limit. True when the workflow
/// is over its limit.
pub fn charge_attempt_output(
    db: &crate::store::Db,
    options: &Options,
    job: &Job,
    size: u64,
    at_output: u64,
    exec_limit: u64,
) -> Result<bool> {
    if let Some(over) = db.with(|s| charge_output_reserved(s, options, job, size))? {
        return Ok(over);
    }
    let room = exec_limit.saturating_sub(at_output);
    db.tx(|s| charge_output(s, options, job, size, room, at_output))
}

/// Charges `size` output bytes on the job's workflow (transaction body);
/// true when the workflow is over its limit (the bytes stay charged).
///
/// The charged total ([`charged_outputs`]) moves exactly as `outputs` did
/// when every call was a commit, under the same lock, so the limit stops
/// the same byte, parallel attempts included. What changes is when it is
/// written: unless the workflow is over its limit, the call also reserves
/// a block ([`output_block`]) for the next ones, when both what the workflow
/// has left (other reservations counted as used) and what the attempt may
/// still output (`room`) hold a block; near the limit, every call is
/// charged on its own. `at_output` is the attempt's output bytes after
/// this charge (see [`Store::refund_output_holds`]).
pub fn charge_output(
    store: &Store,
    options: &Options,
    job: &Job,
    size: u64,
    room: u64,
    at_output: u64,
) -> Result<bool> {
    let held = store.output_hold(&job.id);
    let mut hold = held.saturating_sub(size);
    store.charge_workflow(
        job,
        &Charge {
            output_bytes: size.saturating_sub(held),
            ..Charge::default()
        },
    )?;
    store.stage_output_hold(&job.id, &job.workflow, hold);
    let limit = output_limit(options, job);
    let over = charged_outputs(store, &job.workflow)? > limit;
    let stored = store.workflow_usage(&job.workflow)?.outputs;
    let block = output_block(limit);
    if !over && block > 0 && limit.saturating_sub(stored) >= block && room >= block {
        store.charge_workflow(
            job,
            &Charge {
                output_bytes: block,
                ..Charge::default()
            },
        )?;
        hold += block;
    }
    store.put_output_hold(job, hold, at_output)?;
    Ok(over)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{NewJob, now_ms};
    use crate::store::Db;

    fn job(id: &str) -> Job {
        let mut job = Job::queued(
            NewJob {
                id: Some(id.into()),
                account: "alice".into(),
                program: "p".into(),
                version: "v".into(),
                function: "main".into(),
                ..Default::default()
            },
            now_ms(),
        );
        job.workflow = "wf".into();
        job
    }

    /// [`admit`], the job then stored as running (a sibling of the next).
    fn admit_running(db: &Db, options: &Options, id: &str) -> Result<Reservation> {
        db.tx(|s| {
            let r = admit(s, options, &job(id))?;
            let mut running = job(id);
            running.status = crate::model::JobStatus::Running;
            s.put_job(&running)?;
            Ok(r)
        })
    }

    #[test]
    fn an_attempt_alone_in_its_workflow_gets_its_whole_limits() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        let options = Options::default();
        let r = db.tx(|s| admit(s, &options, &job("j0"))).unwrap();
        let exec = &options.exec;
        assert_eq!(
            (r.cpu_ms, r.read_bytes, r.read_ms),
            (exec.cpu_ms, exec.read_bytes, exec.read_ms)
        );
        assert_eq!(r.read_bytes, 256 << 20);
    }

    /// Settles a finished attempt like `Attempt::settle`.
    fn settle(db: &Db, job: &Job, reserved: Reservation, used: Reservation) {
        db.tx(|s| {
            s.charge_workflow(
                job,
                &Charge {
                    cpu_ms: used.cpu_ms as f64 - reserved.cpu_ms as f64,
                    read_bytes: used.read_bytes as i64 - reserved.read_bytes as i64,
                    read_ms: used.read_ms as f64 - reserved.read_ms as f64,
                    ..Charge::default()
                },
            )
        })
        .unwrap();
    }

    /// One running attempt as `Attempt::charge_output` drives the workflow.
    struct Running {
        job: Job,
        output: u64,
    }

    impl Running {
        fn new(id: &str) -> Running {
            Running {
                job: job(id),
                output: 0,
            }
        }

        fn charge(&mut self, db: &Db, options: &Options, size: u64) -> bool {
            self.output += size;
            let limit = options.exec.output_bytes;
            charge_attempt_output(db, options, &self.job, size, self.output, limit).unwrap()
        }

        /// The attempt's record: what it holds goes back.
        fn end(&self, db: &Db) {
            db.tx(|s| s.release_output_hold(&self.job)).unwrap();
        }
    }

    /// Today's rule, one commit per call: `outputs += size`, over when
    /// `outputs > limit` (the bytes stay charged).
    struct Reference {
        outputs: u64,
        limit: u64,
    }

    impl Reference {
        fn charge(&mut self, size: u64) -> bool {
            self.outputs += size;
            self.outputs > self.limit
        }
    }

    fn stored(db: &Db) -> u64 {
        db.read(|s| s.workflow_usage("wf")).unwrap().outputs
    }

    #[test]
    fn many_logs_cost_a_few_commits_and_the_stored_total_ends_exact() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        let options = Options::default();
        let limit = options.exec.output_bytes;
        let mut reference = Reference { outputs: 0, limit };
        let mut a = Running::new("a");
        let before = db.commits();
        // 500 log lines of 60 bytes: 30_000 bytes, under the 64 KiB limit.
        for _ in 0..500 {
            assert!(!a.charge(&db, &options, 60));
            assert!(!reference.charge(60));
        }
        let commits = db.commits() - before;
        // One commit per block of a sixteenth of the limit (4 KiB here).
        assert_eq!(output_block(limit), 4096);
        assert!(commits <= 30_000 / 4096 + 1, "{commits} commits");
        // Reserved, not yet used: stored above what was charged.
        assert!(stored(&db) >= 30_000);
        a.end(&db);
        assert_eq!(stored(&db), 30_000);
        assert_eq!(db.read(|s| Ok(s.workflow_holds("wf"))).unwrap(), 0);
    }

    #[test]
    fn the_limit_stops_the_same_byte_as_one_commit_per_call() {
        let options = Options::default();
        let limit = options.exec.output_bytes;
        // Sizes that end exactly on, one under and one over the limit.
        for (size, count) in [(64u64, 1024u64), (64, 1023), (65, 1009), (4096, 16), (1, 0)] {
            for extra in [0u64, 1] {
                let dir = tempfile::tempdir().unwrap();
                let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
                let mut reference = Reference { outputs: 0, limit };
                let mut a = Running::new("a");
                for i in 0..count {
                    assert_eq!(
                        a.charge(&db, &options, size),
                        reference.charge(size),
                        "{size} #{i}"
                    );
                }
                // The next calls: refused from the same byte on, by both.
                for n in [extra, 1, 1, 200] {
                    assert_eq!(
                        a.charge(&db, &options, n),
                        reference.charge(n),
                        "{size}+{n}"
                    );
                }
                a.end(&db);
                assert_eq!(stored(&db), reference.outputs);
            }
        }
    }

    #[test]
    fn parallel_attempts_of_one_workflow_neither_starve_nor_overshoot() {
        let options = Options::default();
        let limit = options.exec.output_bytes;
        // A holds a block it never uses while B writes to the limit: B gets
        // exactly what one commit per call gave it.
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        let mut reference = Reference { outputs: 0, limit };
        let mut a = Running::new("a");
        let mut b = Running::new("b");
        assert!(!a.charge(&db, &options, 10));
        assert!(!reference.charge(10));
        assert!(
            db.read(|s| Ok(s.output_hold("a"))).unwrap() > 0,
            "a reserved"
        );
        let mut allowed = 10;
        while !b.charge(&db, &options, 100) {
            assert!(!reference.charge(100));
            allowed += 100;
        }
        assert!(reference.charge(100));
        assert_eq!(allowed, 10 + (limit - 10) / 100 * 100);
        // The workflow is over: A's reserved bytes are refused too, as before.
        assert_eq!(a.charge(&db, &options, 1), reference.charge(1));
        assert!(reference.outputs > limit);
        a.end(&db);
        b.end(&db);
        assert_eq!(stored(&db), reference.outputs);

        // Interleaved attempts with mixed sizes, call for call.
        for seed in 1..40u64 {
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
            let mut reference = Reference { outputs: 0, limit };
            let mut attempts = [Running::new("a"), Running::new("b"), Running::new("c")];
            let mut x = seed;
            for call in 0..400 {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let who = (x >> 33) as usize % attempts.len();
                let size = match (x >> 40) % 8 {
                    0 => 5_000,
                    1 => 1,
                    _ => (x >> 45) % 400,
                };
                assert_eq!(
                    attempts[who].charge(&db, &options, size),
                    reference.charge(size),
                    "seed {seed} call {call}"
                );
                // Stored: what was charged plus what is reserved.
                let held = db.read(|s| Ok(s.workflow_holds("wf"))).unwrap();
                assert_eq!(stored(&db), reference.outputs + held);
                if call % 97 == 96 {
                    attempts[who].end(&db);
                }
            }
            for attempt in &attempts {
                attempt.end(&db);
            }
            assert_eq!(stored(&db), reference.outputs, "seed {seed}");
        }
    }

    #[test]
    fn a_restart_gives_back_what_an_interrupted_attempt_held() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.sqlite");
        let options = Options::default();
        let db = Db::open(&path).unwrap();
        let mut a = Running::new("a");
        db.tx(|s| s.put_job(&a.job)).unwrap();
        for _ in 0..10 {
            a.charge(&db, &options, 100);
        }
        // The process dies: its reservation stays in the store.
        let block = output_block(options.exec.output_bytes);
        assert_eq!(stored(&db), 100 + block);
        drop(db);
        let db = Db::open(&path).unwrap();
        db.tx(|s| s.refund_output_holds()).unwrap();
        // What the last commit had charged (the logs after it died with
        // the process, their charge too): never more than before.
        assert_eq!(stored(&db), 100);
        let rows: i64 = db
            .read(|s| {
                Ok(s.conn
                    .query_row("SELECT COUNT(*) FROM output_holds", [], |r| r.get(0))?)
            })
            .unwrap();
        assert_eq!(rows, 0);

        // Output saved with the job's usage after the reservation (an
        // emit) stays charged.
        let mut b = Running::new("b");
        b.job.workflow = "wf2".into();
        db.tx(|s| s.put_job(&b.job)).unwrap();
        b.charge(&db, &options, 100);
        b.charge(&db, &options, 300);
        let mut saved = b.job.clone();
        saved.usage.output_bytes = b.output;
        db.tx(|s| s.put_job(&saved)).unwrap();
        drop(db);
        let db = Db::open(&path).unwrap();
        db.tx(|s| s.refund_output_holds()).unwrap();
        assert_eq!(db.read(|s| s.workflow_usage("wf2")).unwrap().outputs, 400);
    }

    #[test]
    fn a_reservation_left_through_a_retry_by_an_older_binary_is_given_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.sqlite");
        let options = Options::default();
        let db = Db::open(&path).unwrap();
        let mut a = Running::new("a");
        db.tx(|s| s.put_job(&a.job)).unwrap();
        a.charge(&db, &options, 100);
        let block = output_block(options.exec.output_bytes);
        assert_eq!(stored(&db), 100 + block);
        drop(db);
        // A binary that does not know `output_holds` restarts and retries
        // the job: no refund, the retry's output charged call by call.
        let db = Db::open(&path).unwrap();
        db.tx(|s| {
            s.charge_workflow(
                &a.job,
                &Charge {
                    output_bytes: 5000,
                    ..Charge::default()
                },
            )?;
            let mut retried = a.job.clone();
            retried.attempt += 1;
            retried.usage.output_bytes = 5000;
            s.put_job(&retried)
        })
        .unwrap();
        drop(db);
        let db = Db::open(&path).unwrap();
        db.tx(|s| s.refund_output_holds()).unwrap();
        assert_eq!(stored(&db), 100 + 5000);
    }

    #[test]
    fn a_parent_and_seven_children_run_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        let options = Options::default();
        let exec = &options.exec;
        let parallel = options.account.parallel_executions;
        assert_eq!(parallel, 8);
        let mut reserved = Vec::new();
        for i in 0..parallel {
            let r = admit_running(&db, &options, &format!("j{i}")).unwrap();
            // A share, never less than a quarter of the per-execution limit.
            assert!(
                r.cpu_ms <= exec.cpu_ms && r.cpu_ms >= exec.cpu_ms / 4,
                "{r:?}"
            );
            assert!(r.read_bytes <= exec.read_bytes && r.read_bytes >= exec.read_bytes / 4);
            assert!(r.read_ms <= exec.read_ms && r.read_ms >= exec.read_ms / 4);
            reserved.push(r);
        }
        // The first one, alone then, gets its whole limits; together they
        // stay within the workflow's budget.
        assert_eq!(reserved[0].cpu_ms, exec.cpu_ms);
        assert_eq!(reserved[0].read_bytes, exec.read_bytes);
        assert_eq!(reserved[0].read_ms, exec.read_ms);
        let sum = |f: fn(&Reservation) -> u64| reserved.iter().map(f).sum::<u64>();
        assert!(sum(|r| r.cpu_ms) <= options.account.workflow_cpu_ms);
        assert!(sum(|r| r.read_bytes) <= options.account.workflow_read_bytes);
        assert!(sum(|r| r.read_ms) <= options.account.workflow_read_ms);
        // Unused reservations are returned when attempts end.
        let used = Reservation {
            cpu_ms: 150,
            read_bytes: 20 << 20,
            read_ms: 1_000,
        };
        for (i, r) in reserved.iter().enumerate() {
            settle(&db, &job(&format!("j{i}")), *r, used);
        }
        let usage = db.read(|s| s.workflow_usage("wf")).unwrap();
        assert_eq!(usage.attempts, 8);
        assert_eq!(usage.cpu, 8.0 * 150.0);
        assert_eq!(usage.reads, 8 * (20 << 20));
        assert_eq!(usage.read_ms, 8_000.0);
        // With the budget back and its siblings still marked running, the
        // next attempt gets an even share of what remains.
        let next = db.tx(|s| admit(s, &options, &job("j8"))).unwrap();
        assert_eq!(next.cpu_ms, exec.cpu_ms.min((60_000 - 1_200) / 9));
    }

    #[test]
    fn a_workflow_still_stops_at_its_budget() {
        for budget in ["cpu", "read_bytes", "read_ms"] {
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
            let options = Options::default();
            let mut admitted = 0;
            let refused = loop {
                let job = job(&format!("j{admitted}"));
                match db.tx(|s| admit(s, &options, &job)) {
                    Ok(r) => {
                        admitted += 1;
                        // Every attempt spends all it reserved of one budget.
                        let used = Reservation {
                            cpu_ms: if budget == "cpu" { r.cpu_ms } else { 1 },
                            read_bytes: if budget == "read_bytes" {
                                r.read_bytes
                            } else {
                                1
                            },
                            read_ms: if budget == "read_ms" { r.read_ms } else { 1 },
                        };
                        settle(&db, &job, r, used);
                    }
                    Err(error) => break error,
                }
                assert!(admitted < 100, "{budget}: never refused");
            };
            assert!(
                refused.to_string().contains("workflow_budget_exhausted"),
                "{budget}: {refused}"
            );
            let usage = db.read(|s| s.workflow_usage("wf")).unwrap();
            let limits = &options.account;
            match budget {
                "cpu" => assert_eq!(usage.cpu, limits.workflow_cpu_ms as f64),
                "read_bytes" => assert_eq!(usage.reads, limits.workflow_read_bytes),
                _ => assert_eq!(usage.read_ms, limits.workflow_read_ms as f64),
            }
            // One after another, each spending its whole limit: the budget
            // over the per-execution limit (1 GiB / 256 MiB of reads).
            assert!(admitted >= 4, "{budget}: {admitted}");
        }
    }

    #[test]
    fn reservations_of_running_siblings_count() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        let options = Options::default();
        let mut cpu = 0;
        let mut n = 0;
        while let Ok(r) = admit_running(&db, &options, &format!("j{n}")) {
            cpu += r.cpu_ms;
            n += 1;
            assert!(n < 100);
        }
        // Without any settlement, reservations never exceed the budget.
        assert!(cpu <= options.account.workflow_cpu_ms);
        assert!(n >= 8, "{n}");
    }

    /// A full account sandbox is not the program's fault: a delivery that
    /// fails for good with `account_memory_limit` leaves its subscription
    /// running; a limit of its own (`cpu_limit`) pauses it.
    #[test]
    fn a_full_account_sandbox_does_not_pause_the_subscription() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        let options = Options::default();
        let sub: crate::model::StoredSubscription = serde_json::from_value(serde_json::json!({
            "function": "main", "trigger": {"kind": "trade"}, "recovery": "latest",
            "name": "s", "cursor": 0, "nextAt": 0, "paused": false
        }))
        .unwrap();
        db.tx(|s| s.put_subscription("alice", "p", &sub)).unwrap();
        let paused = |code: &str, id: &str| {
            let mut j = job(id);
            j.subscription = Some("s".into());
            // Past its retries: this failure is final.
            j.attempt = options.account.retry_attempts;
            let error = Failure {
                kind: Kind::Limit,
                code: code.into(),
                message: "m".into(),
            };
            db.tx(|s| {
                s.put_job(&j)?;
                fail_job(s, &options, &j, error.clone(), now_ms())
            })
            .unwrap();
            db.read(|s| s.subscriptions("alice", "p")).unwrap()[0].paused
        };
        assert!(!paused(crate::error::kinds::ACCOUNT_MEMORY_LIMIT, "a"));
        assert!(paused("cpu_limit", "b"));
    }
}
