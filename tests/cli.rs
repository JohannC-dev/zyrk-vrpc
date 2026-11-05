use std::process::Command;

use serde_json::Value;

#[test]
fn offline_import_replay_status_volume_and_curve() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("history.sqlite");
    let run = |args: &[&str]| -> Value {
        let output = Command::new(env!("CARGO_BIN_EXE_token-history"))
            .args(args)
            .arg("--db")
            .arg(&db)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mainnet-465321835.json"
    );
    let args = [
        "import-block",
        "--file",
        fixture,
        "--slot",
        "465321835",
        "--genesis",
        "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
    ];
    let first = run(&args);
    assert_eq!(first["inserted"], true);
    assert_eq!(run(&args)["inserted"], false);
    assert_eq!(run(&["status"])["cursor"]["trades"], first["trades"]);
    let quote = "3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh";
    let top = run(&[
        "top",
        "--quote",
        quote,
        "--since",
        "1793799540",
        "--until",
        "1793799600",
    ]);
    assert!(!top["result"]["tokens"].as_array().unwrap().is_empty());
    let curve = run(&[
        "curve",
        "--mint",
        "5Qfj5KTZPZMUTr1esg9hiWwiKXXzQejfYxSHCmi1pump",
        "--quote",
        quote,
        "--since",
        "1793799540",
        "--until",
        "1793799600",
    ]);
    assert_eq!(curve["result"]["candles"].as_array().unwrap().len(), 1);
    assert_eq!(curve["result"]["candles"][0]["trades"], 2);
    assert!(curve["result"]["candles"][0]["close"].as_f64().unwrap() > 0.0);
}
