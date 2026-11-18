//! A replay directory that cannot be written: replay requests fail at once
//! with `503 replay_unavailable`, `/health/ready`'s detail says so. Alone in
//! its test binary: the directory is checked once per process.
mod common;
use anyhow::Result;
use common::*;
use std::os::unix::fs::PermissionsExt;
use token_history::{
    serve::{http::parse_query, query, replay},
    thp2::Store,
};

#[test]
fn an_unwritable_replay_dir_fails_replays_at_once_with_a_clear_error() -> Result<()> {
    // On the build's file system (a tmpfs `TMPDIR` would do as well).
    let base = tempfile::tempdir()?;
    let writable = base.path().join("ok");
    assert_eq!(replay::probe_dir(&writable), Ok(()));
    assert!(writable.is_dir());
    let locked = base.path().join("locked");
    std::fs::create_dir(&locked)?;
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o555))?;
    let dir = locked.join("replay");
    if replay::probe_dir(&dir).is_ok() {
        // Running as root: permissions do not stop it.
        return Ok(());
    }
    // SAFETY: the only test of this binary; set before any replay call.
    unsafe { std::env::set_var("TOKEN_API_REPLAY_DIR", &dir) };
    assert!(replay::check_dir().is_err());
    assert_eq!(replay::dir_status()["available"], false);
    assert_eq!(replay::dir_status()["error"], "replay_dir_unwritable");
    let store = fixture(&[row(1, true)])?;
    let mut s = Store::snapshot(store.path())?;
    let window = format!("since_ms={}&until_ms={}", START, START + query::HOUR);
    for p in [format!("{window}&mints={MINT}"), window.clone()] {
        let e = replay::events(&mut s, &parse_query(&p))
            .unwrap_err()
            .downcast::<query::ApiError>()?;
        assert_eq!((e.status, e.code), (503, "replay_unavailable"));
        assert_eq!(e.detail["reason"], "replay_dir_unwritable");
        assert!(
            e.detail["message"]
                .as_str()
                .unwrap()
                .contains("cannot be written")
        );
        // The deployment setting stays in the log and the docs.
        assert!(!e.detail.to_string().contains("TOKEN_API_REPLAY_DIR"));
    }
    let e = replay::price_signals(
        &mut s,
        &parse_query(&format!(
            "{window}&mints={MINT}&mode=breakout&factor=2&duration_ms=60000"
        )),
    )
    .unwrap_err()
    .downcast::<query::ApiError>()?;
    assert_eq!((e.status, e.code), (503, "replay_unavailable"));
    // Nothing was queued: no preparation ran, none can fail later.
    assert_eq!(replay::prepare_count(store.path()), 0);
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755))?;
    Ok(())
}
