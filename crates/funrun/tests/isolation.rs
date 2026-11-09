//! Per-account users of the pool (`funrun::isolation::AccountUsers`) with the
//! fake sandbox, which reports the isolation of `FAKE_ISOLATION`.
//!
//! Changing uid needs privileges, so these tests give the range a single uid:
//! the test's own (the pool then has nothing to change, but checks it all).
mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use funrun::error::{Kind, fault};
use funrun::isolation::AccountUsers;
use funrun::sandbox::Pool;
use serde_json::json;

fn report(uid: u32, netns: bool) -> String {
    json!({"netns": netns, "netns_error": null, "landlock": "FullyEnforced",
           "seccomp": true, "uid": uid, "gid": uid})
    .to_string()
}

/// The test's uid when it can serve as a one-uid range (uid = gid, not root).
fn own_uid() -> Option<u32> {
    // SAFETY: plain getters.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    if uid == 0 || uid != gid {
        eprintln!("SKIP: needs a non-root user whose uid equals its gid");
        return None;
    }
    Some(uid)
}

async fn released(users: &AccountUsers) {
    for _ in 0..200 {
        if users.in_use() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the uid was not released after the process exited");
}

#[tokio::test]
async fn a_sandbox_must_report_the_uid_it_was_given_and_live_ones_never_share_it() {
    let Some(uid) = own_uid() else { return };
    let dir = tempfile::tempdir().unwrap();
    let users = Arc::new(AccountUsers::new(uid, 1, None, 0).unwrap());
    let mut config = pool_config(dir.path());
    config.accounts = Some(users.clone());
    config.env = vec![("FAKE_ISOLATION".into(), report(uid, true))];
    let pool = Pool::new(config);

    let alice = pool.get("alice").await.expect("its own uid is accepted");
    assert_eq!(users.in_use(), 1);
    // The only uid is taken while alice's process lives.
    let refused = pool.get("bob").await.err().expect("no free uid");
    assert_eq!(refused.0.code, "sandbox_start_failed");
    alice.kill(fault(Kind::Infrastructure, "test"));
    drop(alice);
    released(&users).await;
    // Free again once the process is reaped.
    let bob = pool.get("bob").await.expect("uid reused after exit");
    bob.kill(fault(Kind::Infrastructure, "test"));
    drop(bob);
    released(&users).await;

    // A sandbox that reports another uid is refused, and its uid released.
    let mut config = pool_config(&dir.path().join("other"));
    config.accounts = Some(users.clone());
    config.env = vec![("FAKE_ISOLATION".into(), report(uid + 1, true))];
    let pool = Pool::new(config);
    let refused = pool.get("carol").await.err().expect("wrong uid");
    assert_eq!(refused.0.code, "sandbox_isolation");
    released(&users).await;
}

#[tokio::test]
async fn weak_isolation_is_refused_unless_explicitly_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = pool_config(dir.path());
    config.env = vec![("FAKE_ISOLATION".into(), report(65_000, false))];
    let pool = Pool::new(config.clone());
    let refused = pool.get("alice").await.err().expect("no network namespace");
    assert_eq!(refused.0.code, "sandbox_isolation");

    config.allow_weak_isolation = true;
    config.run_dir = dir.path().join("weak");
    let pool = Pool::new(config);
    let lease = pool.get("alice").await.expect("allowed in development");
    lease.kill(fault(Kind::Infrastructure, "test"));
}
