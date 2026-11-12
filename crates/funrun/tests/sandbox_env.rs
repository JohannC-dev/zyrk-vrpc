//! The sandbox environment is cleared before each spawn: the read path
//! switches (docs/READ_PATH.md) reach the sandboxes only through
//! `funrun::sandbox::FORWARDED_ENV`. Every switch the docs and the code name
//! is in it, and a sandbox the pool spawns sees them.
mod common;
use std::collections::HashMap;

use common::pool_config;
use funrun::sandbox::{FORWARDED_ENV, Pool, forwarded_env};

/// Names `TOKEN_HISTORY_*` and `FUNRUN_BATCH_READS` in `text`.
fn switches(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for prefix in ["TOKEN_HISTORY_", "FUNRUN_BATCH_READS"] {
        let mut rest = text;
        while let Some(at) = rest.find(prefix) {
            let name: String = rest[at..]
                .chars()
                .take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_')
                .collect();
            rest = &rest[at + name.len()..];
            if !out.contains(&name) {
                out.push(name);
            }
        }
    }
    out
}

#[test]
fn every_read_path_switch_is_forwarded() {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    let read = |p: &str| std::fs::read_to_string(format!("{root}/{p}")).unwrap();
    let docs = read("docs/READ_PATH.md");
    let table = &docs[docs.find("## Interrupteurs").unwrap()..docs.find("## 1.").unwrap()];
    let mut named = switches(table);
    // The code that reads them (`TOKEN_HISTORY_RPC` is the indexer's, not a
    // switch of the read path, and in none of these files).
    for p in [
        "src/read_queue.rs",
        "crates/history-columns/src/lib.rs",
        "crates/history-columns/src/ahead.rs",
        "crates/history-columns/src/days.rs",
        "crates/funrun-sandbox/src/server.rs",
    ] {
        named.extend(switches(&read(p)));
    }
    // The collector's own switch: no sandbox reads it.
    named.retain(|n| n != "TOKEN_HISTORY_BUILD_WALLET_DAYS");
    named.sort();
    named.dedup();
    assert!(named.len() >= 10, "{named:?}");
    for name in &named {
        assert!(
            FORWARDED_ENV.contains(&name.as_str()),
            "{name} is not forwarded"
        );
    }
}

#[tokio::test]
async fn a_spawned_sandbox_sees_the_forwarded_switches_only() {
    let dir = tempfile::tempdir().unwrap();
    let dump = dir.path().join("env.txt");
    let mut service: HashMap<String, String> = FORWARDED_ENV
        .iter()
        .map(|k| (k.to_string(), format!("value-of-{k}")))
        .collect();
    service.insert("FUNRUN_BATCH_READS".into(), "on".into());
    service.insert("NOT_FORWARDED".into(), "secret".into());
    let mut config = pool_config(dir.path());
    config.env = forwarded_env(|k| service.get(k).cloned());
    config
        .env
        .push(("FAKE_ENV_DUMP".into(), dump.to_string_lossy().into_owned()));
    let pool = Pool::new(config);
    let lease = pool.get("alice").await.expect("sandbox started");
    let seen: HashMap<String, String> = std::fs::read_to_string(&dump)
        .unwrap()
        .lines()
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    for key in FORWARDED_ENV {
        assert_eq!(seen.get(*key), service.get(*key), "{key}");
    }
    assert_eq!(seen["FUNRUN_BATCH_READS"], "on");
    assert!(!seen.contains_key("NOT_FORWARDED"));
    // Nothing of the test process leaks in (the environment is cleared).
    assert!(!seen.contains_key("CARGO_MANIFEST_DIR"));
    drop(lease);
}
