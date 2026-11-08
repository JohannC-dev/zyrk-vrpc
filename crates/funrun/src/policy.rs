//! Job policies shared by the engine, attempts and event delivery
//! (`JobPolicy` and `WorkflowBudget` in v1). Every function is a transaction
//! body: call it inside [`crate::store::Db::tx`].
use serde_json::{Value, json};

use crate::error::{Failure, Kind, Result, fault};
use crate::model::{Job, JobStatus, NewJob, Options, completion_id};
use crate::store::Store;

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

/// Admits an attempt against its workflow budget: charges the attempt and
/// reserves CPU and read bytes (settled against the sandbox report), so
/// parallel attempts of one workflow cannot each spend the whole remainder.
pub fn admit(store: &Store, options: &Options, job: &Job) -> Result<(u64, u64)> {
    let prior = store.workflow_usage(&job.workflow)?;
    let limits = &options.account;
    if prior.attempts >= u64::from(limits.workflow_attempts)
        || prior.reads >= limits.workflow_read_bytes
        || prior.cpu >= limits.workflow_cpu_ms as f64
    {
        return Err(fault(Kind::Limit, "workflow_budget_exhausted").into());
    }
    let cpu = (options.exec.cpu_ms as f64).min(limits.workflow_cpu_ms as f64 - prior.cpu);
    let reads = options
        .exec
        .read_bytes
        .min(limits.workflow_read_bytes - prior.reads);
    store.charge_workflow(job, 1, cpu, reads as i64, 0)?;
    Ok((cpu.max(0.0) as u64, reads))
}

/// Charges output bytes (kept when over the limit); true if the workflow is over it.
pub fn charge_output(store: &Store, options: &Options, job: &Job, size: u64) -> Result<bool> {
    store.charge_workflow(job, 0, 0.0, 0, size)?;
    Ok(store.workflow_usage(&job.workflow)?.outputs > options.exec.output_bytes)
}
