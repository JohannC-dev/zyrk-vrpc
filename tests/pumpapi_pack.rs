use serde_json::{Value, json};
use std::{fs, process::Command};

#[test]
fn packed_archive_preserves_every_field_and_queries_by_mint() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let output = temp.path().join("packed");
    fs::create_dir(&source).unwrap();
    let mint = "So11111111111111111111111111111111111111112";
    let rows:Vec<Value>=serde_json::from_str(&format!(r#"[
        {{"mint":"{mint}","_archiveLine":1,"exact":18446744073709.551615,"breakdown":[{{"action":"buy"}},{{"action":"sell"}}],"unknown":{{"x":null}}}},
        {{"mint":"11111111111111111111111111111111","_archiveLine":2,"exact":-0.0}},
        {{"mint":"{mint}","_archiveLine":3,"exact":1e-12,"unknown":false}}
    ]"#)).unwrap();
    let jsonl = rows.iter().map(|r| format!("{r}\n")).collect::<String>();
    fs::write(
        source.join("events.zst"),
        zstd::stream::encode_all(jsonl.as_bytes(), 3).unwrap(),
    )
    .unwrap();
    fs::write(
        source.join("report.json"),
        json!({"selected_events":3}).to_string(),
    )
    .unwrap();
    let run = Command::new(env!("CARGO_BIN_EXE_pumpapi-pack"))
        .arg("pack")
        .arg(&source)
        .arg(&output)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let report: Value =
        serde_json::from_slice(&fs::read(output.join("report.json")).unwrap()).unwrap();
    assert_eq!(report["verified_roundtrip_rows"], 3);
    let query = Command::new(env!("CARGO_BIN_EXE_pumpapi-pack"))
        .arg("query")
        .arg(&output)
        .arg(mint)
        .output()
        .unwrap();
    assert!(query.status.success());
    let returned: Vec<Value> = String::from_utf8(query.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(returned, vec![rows[0].clone(), rows[2].clone()]);
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_pumpapi-pack"))
            .arg("pack")
            .arg(&source)
            .arg(&output)
            .output()
            .unwrap()
            .status
            .success()
    );
    // A truncated frame cannot return a successful query.
    let packed = output.join("events.thp.zst");
    let bytes = fs::read(&packed).unwrap();
    fs::write(&packed, &bytes[..bytes.len() / 2]).unwrap();
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_pumpapi-pack"))
            .arg("query")
            .arg(&output)
            .arg(mint)
            .output()
            .unwrap()
            .status
            .success()
    );
}

#[test]
fn wrong_source_count_does_not_mark_archive_complete() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let out = temp.path().join("packed");
    fs::create_dir(&source).unwrap();
    fs::write(
        source.join("events.zst"),
        zstd::stream::encode_all(b"{\"_archiveLine\":1}\n".as_slice(), 3).unwrap(),
    )
    .unwrap();
    fs::write(source.join("report.json"), b"{\"selected_events\":2}").unwrap();
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_pumpapi-pack"))
            .arg("pack")
            .arg(&source)
            .arg(&out)
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(!out.join("report.json").exists());
}

#[test]
fn direct_archive_filters_without_losing_projected_values() {
    let temp = tempfile::tempdir().unwrap();
    let input = temp.path().join("source.zst");
    let out = temp.path().join("packed");
    let mint = "So11111111111111111111111111111111111111112";
    let event = json!({"pool":"pump","mint":mint,"timestamp":1234,"block":42,"action":"buy","name":"omitted","unknown":{"precision":"preserved"},"breakdown":[{"action":"buy","tokenAmount":1}]});
    let body = format!("{}\n{event}\n", json!({"pool":"elsewhere"}));
    fs::write(
        &input,
        zstd::stream::encode_all(body.as_bytes(), 3).unwrap(),
    )
    .unwrap();
    let run = Command::new(env!("CARGO_BIN_EXE_pumpapi-pack"))
        .arg("archive")
        .arg(&input)
        .arg(&out)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let report: Value =
        serde_json::from_slice(&fs::read(out.join("report.json")).unwrap()).unwrap();
    assert_eq!(report["source_audit"]["lines"], 2);
    assert_eq!(report["rows"], 1);
    assert_eq!(report["all_input_fields_preserved"], false);
    assert_eq!(report["all_projected_fields_preserved"], true);
    let result = Command::new(env!("CARGO_BIN_EXE_pumpapi-pack"))
        .arg("query")
        .arg(&out)
        .arg(mint)
        .output()
        .unwrap();
    assert!(result.status.success());
    let row: Value = serde_json::from_slice(&result.stdout).unwrap();
    let mut expected = event;
    expected.as_object_mut().unwrap().remove("name");
    expected["_archiveLine"] = 2.into();
    assert_eq!(row, expected);
}
