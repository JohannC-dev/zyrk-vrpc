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

/// Retries infrastructure failures with exponential backoff (the job keeps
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
    if crate::error::kinds::retried(error.kind) && job.attempt < options.account.retry_attempts {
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
    if let Some(name) = &job.subscription
        && error.kind != Kind::Infrastructure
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
/// limit when the budget is large, else a share of what remains so that
/// `parallel_executions` attempts (a parent and its children) can run at
/// once, but never less than a quarter of the limit (or what remains).
fn share(exec_limit: u64, remaining: u64, parallel: u32) -> u64 {
    let fair = remaining / u64::from(parallel.max(1));
    exec_limit.min(fair.max(exec_limit / 4)).min(remaining)
}

/// Admits an attempt against its workflow budget: charges the attempt and
/// reserves a share of the remaining CPU, read bytes and read time (settled
/// against the sandbox report, the unused part returned), so parallel
/// attempts of one workflow cannot each spend the whole remainder. Refused
/// only when a budget is exhausted.
pub fn admit(store: &Store, options: &Options, job: &Job) -> Result<Reservation> {
    let reservation = reserve(&store.workflow_usage(&job.workflow)?, options)?;
    store.charge_workflow(job, &reservation.charge())?;
    Ok(reservation)
}

/// The reservation [`admit`] makes for a workflow that used `prior` (the
/// inline attempts of a replay keep their workflows in memory).
pub fn reserve(prior: &crate::store::WorkflowUsage, options: &Options) -> Result<Reservation> {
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
    let parallel = limits.parallel_executions;
    Ok(Reservation {
        cpu_ms: share(options.exec.cpu_ms, cpu_left, parallel),
        read_bytes: share(options.exec.read_bytes, reads_left, parallel),
        read_ms: share(options.exec.read_ms, read_ms_left, parallel),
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

pub fn charge_output(store: &Store, options: &Options, job: &Job, size: u64) -> Result<bool> {
    store.charge_workflow(
        job,
        &Charge {
            output_bytes: size,
            ..Charge::default()
        },
    )?;
    // A large replay delivery (and its chain) keeps its ×scale output.
    let limit = options
        .exec
        .output_bytes
        .saturating_mul(u64::from(job.scale.max(1)));
    Ok(store.workflow_usage(&job.workflow)?.outputs > limit)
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
            let r = db
                .tx(|s| admit(s, &options, &job(&format!("j{i}"))))
                .unwrap();
            // A share, never less than a quarter of the per-execution limit.
            assert!(
                r.cpu_ms <= exec.cpu_ms && r.cpu_ms >= exec.cpu_ms / 4,
                "{r:?}"
            );
            assert!(r.read_bytes <= exec.read_bytes && r.read_bytes >= exec.read_bytes / 4);
            assert!(r.read_ms <= exec.read_ms && r.read_ms >= exec.read_ms / 4);
            reserved.push(r);
        }
        // The first one gets an even share of the whole budget.
        assert_eq!(reserved[0].cpu_ms, options.account.workflow_cpu_ms / 8);
        assert_eq!(
            reserved[0].read_bytes,
            options.account.workflow_read_bytes / 8
        );
        assert_eq!(reserved[0].read_ms, options.account.workflow_read_ms / 8);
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
        // With the budget back, the next attempt gets a full limit again.
        let next = db.tx(|s| admit(s, &options, &job("j8"))).unwrap();
        assert_eq!(next.cpu_ms, exec.cpu_ms.min((60_000 - 1_200) / 8));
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
            // Running attempts' reservations also count: none is admitted
            // past the budget while siblings hold all of it.
            assert!(admitted >= 6, "{budget}: {admitted}");
        }
    }

    #[test]
    fn reservations_of_running_siblings_count() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        let options = Options::default();
        let mut cpu = 0;
        let mut n = 0;
        while let Ok(r) = db.tx(|s| admit(s, &options, &job(&format!("j{n}")))) {
            cpu += r.cpu_ms;
            n += 1;
            assert!(n < 100);
        }
        // Without any settlement, reservations never exceed the budget.
        assert!(cpu <= options.account.workflow_cpu_ms);
        assert!(n >= 8, "{n}");
    }
}
