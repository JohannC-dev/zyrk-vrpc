//! `HISTORY_COLUMNS_DECODER`, read once per process: each value is tried in
//! a child process (this test binary again), which reads one sealed hour and
//! reports the frames each decoder read. A value not understood must select
//! the old decoder, with one warning.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, Scope, SideFilter};
use history_columns::{ColumnsReader, DECODER_ENV, Live};
use std::{collections::BTreeMap, process::Command};
use support::*;

const H0: i64 = 520_000;
const CHILD: &str = "DECODER_ENV_TEST_STORE";

/// In the child (`CHILD` set): one read, its frame counts on stdout.
#[test]
fn child_reads_one_hour() -> Result<()> {
    let Ok(dir) = std::env::var(CHILD) else {
        return Ok(());
    };
    let reader = ColumnsReader::open(dir.as_ref(), Live::Off)?;
    history_columns::frame_counts();
    let r = request(
        &Scope::Token(address("mint", 0)),
        SideFilter::Any,
        H0 * H,
        (H0 + 1) * H,
        true,
        false,
    );
    let b = reader.read_hour(&r).unwrap().expect("one hour");
    assert!(b.len > 0);
    let n = history_columns::frame_counts();
    println!("FRAMES flat={} old={}", n.flat, n.old());
    Ok(())
}

#[test]
fn unknown_values_select_the_old_decoder_with_a_warning() -> Result<()> {
    if std::env::var(CHILD).is_ok() {
        return Ok(());
    }
    let wallet = address("wallet", 0);
    let rows: Vec<_> = (0..6u64)
        .map(|i| {
            let ops = [("buy", wallet.as_str(), "10.5", "0.25")];
            trade(&address("mint", 0), H0 * H + i as i64 * 1000, i + 1, &ops)
        })
        .collect();
    let built = build(&BTreeMap::from([(H0, rows)]), 4, 0)?;
    // (value, new decoder, warning)
    let cases: &[(Option<&str>, bool, bool)] = &[
        (None, true, false),
        (Some(""), true, false),
        (Some("flat"), true, false),
        (Some("NEW"), true, false),
        (Some(" on "), true, false),
        (Some("tree"), false, false),
        (Some("TREE"), false, false),
        (Some("Old"), false, false),
        (Some("off"), false, false),
        (Some("tre"), false, true),
        (Some("0"), false, true),
        (Some("false"), false, true),
        (Some("disabled"), false, true),
    ];
    for &(value, flat, warns) in cases {
        let mut c = Command::new(std::env::current_exe()?);
        c.args([
            "--exact",
            "child_reads_one_hour",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD, built.dir.path())
        .env_remove(DECODER_ENV);
        if let Some(v) = value {
            c.env(DECODER_ENV, v);
        }
        let out = c.output()?;
        let (stdout, stderr) = (
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        assert!(out.status.success(), "{value:?}: {stdout}\n{stderr}");
        // After the test name, on its line.
        let line = stdout
            .lines()
            .find_map(|l| l.find("FRAMES").map(|i| &l[i..]))
            .unwrap_or_else(|| panic!("{value:?}: {stdout}"));
        let expected = if flat {
            "FRAMES flat=2 old=0"
        } else {
            "FRAMES flat=0 old=2"
        };
        assert_eq!(line, expected, "{value:?}");
        let warnings = stderr.matches(DECODER_ENV).count();
        assert_eq!(warnings, usize::from(warns), "{value:?}: {stderr}");
        if warns {
            assert!(stderr.contains("OLD decoder"), "{stderr}");
        }
    }
    Ok(())
}
