use serde_json::{Value, json};
use std::{fs, process::Command};

#[test]
fn audit_filters_preserves_breakdown_and_detects_chain_order() {
    let temp = tempfile::tempdir().unwrap();
    let input = temp.path().join("source.jsonl");
    let reference = temp.path().join("reference.jsonl");
    let out = temp.path().join("output");
    let event = |signature: &str| json!({"pool":"pump","poolId":"pool", "mint":"So11111111111111111111111111111111111111112","signature":signature,"action":"buy","block":1,"timestamp":1000,"tokenAmount":1.0000001,"decimals":6,"breakdown":[{"action":"buy"},{"action":"sell"}]});
    fs::write(
        &input,
        format!(
            "{}\n{}\n{}\n",
            json!({"pool":"unrelated"}),
            event("later"),
            event("earlier")
        ),
    )
    .unwrap();
    fs::write(&reference,json!({"header":{"number":1},"transactions":[{"signatures":["earlier"],"transactionIndex":2},{"signatures":["later"],"transactionIndex":4}]}).to_string()).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_pumpapi-audit"))
        .arg(&input)
        .arg(&out)
        .arg(&reference)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: Value =
        serde_json::from_slice(&fs::read(out.join("report.json")).unwrap()).unwrap();
    assert_eq!(report["selected_events"], 2);
    assert_eq!(report["multiple_breakdown_records"], 2);
    assert_eq!(report["sqd_same_pool_tx_order_inversions"], 1);
    assert_eq!(report["base_decimal_off_grid"]["pump/tokenAmount"], 2);
    let output = zstd::stream::decode_all(fs::File::open(out.join("events.zst")).unwrap()).unwrap();
    assert!(String::from_utf8(output).unwrap().contains("breakdown"));
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_pumpapi-audit"))
            .arg(&input)
            .arg(&out)
            .output()
            .unwrap()
            .status
            .success()
    );
}

#[test]
fn corrupt_archive_never_gets_completion_report() {
    let temp = tempfile::tempdir().unwrap();
    let input = temp.path().join("bad.jsonl.zst");
    let out = temp.path().join("output");
    let data = zstd::stream::encode_all(b"{\"pool\":\"unrelated\"}\n".as_slice(), 3).unwrap();
    fs::write(&input, &data[..data.len() - 3]).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_pumpapi-audit"))
        .arg(&input)
        .arg(&out)
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(!out.join("report.json").exists());
}
