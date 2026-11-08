//! What indexing the open live hours costs each account process.
//!
//!   cargo build --release -p history-columns --example live_cost
//!   B=target/release/examples/live_cost
//!   $B gen   DIR 1000000          # store + an open hour of 1 M journal rows
//!   $B drive DIR 8 100 60 278     # 8 readers ticking every 100 ms for 60 s,
//!                                 # while one ingester appends 278 rows/s
//!
//! `gen` writes an empty THP2 store and the journal of the current hour as the
//! collector does (`history2`: one zstd level-3 frame per second, `last_rx`
//! after each flush). `ingest` keeps appending one frame per second. `reader`
//! runs the `Live::Ticker` loop (`OpenHours::tick`, then sleep) and reports
//! per-tick wall/CPU time, catch-up time and RSS; with `--columns` it is a
//! plain `ColumnsReader::open(dir, Live::Ticker)` (no instrumentation).
//! `--snapshot SNAPDIR` measures `Live::Snapshot` instead (the shared index
//! published by `publish`). `drive` spawns N readers plus the ingester (plus
//! the publisher with `--snapshot`) and samples `/proc/<pid>/{stat,status}`.
use anyhow::{Context, Result, bail};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use token_history::{
    serve::{
        open::{LiveCurves, OpenHours},
        ops::SOL_MINT,
        query::now_ms,
    },
    thp2::{SCHEMA, hour_name},
    wallet_trades,
};

const H: i64 = 3_600_000;
/// Distinct mints and trader wallets of an hour (audit: 129 643 mints and
/// 1.8 M addresses over 48 real hours).
const MINTS: u64 = 15_000;
const WALLETS: u64 = 70_000;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    /// Skewed index in 0..n (a few busy keys, a long tail).
    fn skewed(&mut self, n: u64) -> u64 {
        let u = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        ((u * u * u) * n as f64) as u64 % n
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next() as u8).collect()
    }
}

fn address(kind: u64, i: u64) -> String {
    let mut r = Rng(kind << 40 ^ i);
    bs58::encode(r.bytes(32)).into_string()
}

struct Gen {
    hour: i64,
    rate: u64,
    mints: Vec<String>,
    pools: Vec<String>,
    wallets: Vec<String>,
}
impl Gen {
    fn new(hour: i64, rate: u64) -> Self {
        Self {
            hour,
            rate,
            mints: (0..MINTS).map(|i| address(1, i)).collect(),
            pools: (0..MINTS).map(|i| address(2, i)).collect(),
            wallets: (0..WALLETS).map(|i| address(3, i)).collect(),
        }
    }

    /// One journal line, shaped as the collector writes it (`OMIT_V2` applied).
    fn row(&self, line: u64, out: &mut String) {
        use std::fmt::Write as _;
        let mut r = Rng(line.wrapping_mul(0x2545_f491_4f6c_dd1d));
        let m = if r.next().is_multiple_of(5) {
            r.next() % 50
        } else {
            r.skewed(MINTS)
        } as usize;
        let ts = self.hour * H + (line * 1000 / self.rate) as i64 % H;
        let sig = bs58::encode(r.bytes(64)).into_string();
        let signer = &self.wallets[r.skewed(WALLETS) as usize];
        let create = r.next().is_multiple_of(100);
        let action = if create {
            "create"
        } else if r.next().is_multiple_of(3) {
            "sell"
        } else {
            "buy"
        };
        let amm = r.next().is_multiple_of(4);
        let (tok, quote) = (r.next() % 50_000_000_000, r.next() % 5_000_000_000);
        let _ = write!(
            out,
            r#"{{"mint":"{mint}","pool":"{pool}","poolId":"{pid}","quoteMint":"{SOL_MINT}","decimals":6,"signature":"{sig}","block":{blk},"timestamp":{ts},"txSigner":"{signer}","action":"{action}","price":"0.0000{p}","priceSol":0.0000{p},"priceUsd":"0.00{p}","quotePriceUsd":151.{q},"poolBaseReserve":{br},"poolQuoteReserve":{qr},"breakdown":[{{"action":"{op}","trader":"{signer}","tokenAmount":{ti}.{tf:06},"quoteAmount":{qi}.{qf:09}}}"#,
            mint = self.mints[m],
            pool = if amm { "pump-amm" } else { "pump" },
            pid = self.pools[m],
            blk = 400_000_000 + line / 90,
            p = 1000 + r.next() % 9000,
            q = r.next() % 100,
            br = r.next() % 1_000_000_000_000_000,
            qr = r.next() % 100_000_000_000,
            op = if create { "buy" } else { action },
            ti = tok / 1_000_000,
            tf = tok % 1_000_000,
            qi = quote / 1_000_000_000,
            qf = quote % 1_000_000_000,
        );
        // A tenth of the transactions route through a second trader.
        if r.next().is_multiple_of(10) {
            let other = &self.wallets[r.skewed(WALLETS) as usize];
            let _ = write!(
                out,
                r#",{{"action":"sell","trader":"{other}","tokenAmount":{}.5,"quoteAmount":0.{:09}}}"#,
                r.next() % 1_000_000,
                r.next() % 1_000_000_000
            );
        }
        let _ = writeln!(out, r#"],"_liveLine":{line},"_receivedMs":{}}}"#, ts + 250);
    }

    fn frame(&self, lines: std::ops::Range<u64>) -> Result<Vec<u8>> {
        let mut text = String::new();
        for l in lines {
            self.row(l, &mut text);
        }
        Ok(zstd::stream::encode_all(text.as_bytes(), 3)?)
    }
}

fn journal(dir: &Path, hour: i64) -> PathBuf {
    dir.join(format!("live/{}.jsonl.zst", hour_name(hour * H)))
}

/// `gen_state`: hour, rate and next line, shared by `gen` and `ingest`.
fn state(dir: &Path) -> Result<(i64, u64, u64)> {
    let v: Value = serde_json::from_slice(&fs::read(dir.join("gen_state.json"))?)?;
    Ok((
        v["hour"].as_i64().context("hour")?,
        v["rate"].as_u64().context("rate")?,
        v["next"].as_u64().context("next")?,
    ))
}
fn save_state(dir: &Path, hour: i64, rate: u64, next: u64) -> Result<()> {
    let tmp = dir.join("gen_state.tmp");
    fs::write(
        &tmp,
        json!({"hour": hour, "rate": rate, "next": next}).to_string(),
    )?;
    fs::rename(tmp, dir.join("gen_state.json"))?;
    Ok(())
}
fn set_rx(dir: &Path) -> Result<()> {
    let tmp = dir.join("live/last_rx.tmp");
    fs::write(&tmp, now_ms().to_string())?;
    fs::rename(tmp, dir.join("live/last_rx"))?;
    Ok(())
}

fn generate(dir: &Path, rows: u64, rate: u64) -> Result<()> {
    if dir.exists() {
        bail!("{} exists", dir.display());
    }
    fs::create_dir_all(dir.join("live/sealed"))?;
    fs::write(dir.join("report.json"), r#"{"format":"THP2"}"#)?;
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    db.execute_batch(SCHEMA)?;
    db.execute_batch("CREATE TABLE gaps(from_ms INTEGER,to_ms INTEGER,reason TEXT)")?;
    db.execute_batch(wallet_trades::SCHEMA)?;
    drop(db);
    fs::write(dir.join("addrs.bin"), [])?;
    let hour = now_ms() / H;
    let g = Gen::new(hour, rate);
    let t = Instant::now();
    let mut f = fs::File::create(journal(dir, hour))?;
    let mut bytes = 0;
    let mut raw = 0;
    for start in (0..rows).step_by(rate as usize) {
        let mut text = String::new();
        for l in start..(start + rate).min(rows) {
            g.row(l, &mut text);
        }
        raw += text.len();
        let z = zstd::stream::encode_all(text.as_bytes(), 3)?;
        bytes += z.len();
        f.write_all(&z)?;
    }
    save_state(dir, hour, rate, rows)?;
    set_rx(dir)?;
    println!(
        "{}",
        json!({"rows": rows, "frames": rows.div_ceil(rate), "journal_bytes": bytes,
            "raw_bytes": raw, "raw_bytes_per_row": raw as f64 / rows as f64,
            "gen_s": t.elapsed().as_secs_f64()})
    );
    Ok(())
}

fn ingest(dir: &Path, secs: u64) -> Result<()> {
    let (hour, rate, mut next) = state(dir)?;
    let g = Gen::new(hour, rate);
    let start = Instant::now();
    let mut k = 0;
    while start.elapsed().as_secs() < secs {
        let frame = g.frame(next..next + rate)?;
        OpenOptions::new()
            .append(true)
            .open(journal(dir, hour))?
            .write_all(&frame)?;
        next += rate;
        set_rx(dir)?;
        save_state(dir, hour, rate, next)?;
        k += 1;
        let due = start + Duration::from_secs(k);
        std::thread::sleep(due.saturating_duration_since(Instant::now()));
    }
    Ok(())
}

fn thread_cpu() -> Duration {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid out pointer.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    Duration::new(t.tv_sec as u64, t.tv_nsec as u32)
}

/// (VmRSS, RssAnon, RssFile, RssShmem) in bytes.
fn rss(pid: &str) -> Result<[u64; 4]> {
    let s = fs::read_to_string(format!("/proc/{pid}/status"))?;
    let get = |k: &str| -> u64 {
        s.lines()
            .find_map(|l| l.strip_prefix(k))
            .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
            .unwrap_or(0)
            * 1024
    };
    Ok([
        get("VmRSS:"),
        get("RssAnon:"),
        get("RssFile:"),
        get("RssShmem:"),
    ])
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(f64::total_cmp);
    v[((v.len() - 1) as f64 * p).round() as usize]
}

/// The `Live::Ticker` loop, instrumented.
fn reader(dir: &Path, every: Duration, secs: u64, snapshot: Option<&Path>) -> Result<()> {
    let base = rss("self")?;
    let start = Instant::now();
    let (open, snap) = match snapshot {
        None => (Some(OpenHours::new()), None),
        Some(s) => (None, Some(history_columns::snapshot::Reader::new(s, dir))),
    };
    let mut caught: Option<(f64, u64, f64, [u64; 4])> = None;
    let (mut wall, mut cpu) = (Vec::new(), Vec::new());
    let mut ticks = 0;
    let mut cpu_total = Duration::ZERO;
    while start.elapsed().as_secs() < secs {
        let (t0, c0) = (Instant::now(), thread_cpu());
        let until = match (&open, &snap) {
            (Some(o), _) => {
                let _ = o.tick(dir, now_ms());
                o.coverage(&Default::default()).until
            }
            // What one read does first: refresh the mapped state, take coverage.
            (_, Some(s)) => s.coverage(&Default::default()).until,
            _ => unreachable!(),
        };
        let (w, c) = (t0.elapsed(), thread_cpu() - c0);
        ticks += 1;
        cpu_total += c;
        match caught {
            None if until.is_some() => {
                caught = Some((
                    start.elapsed().as_secs_f64() * 1000.0,
                    ticks,
                    cpu_total.as_secs_f64() * 1000.0,
                    rss("self")?,
                ))
            }
            None => {}
            Some(_) => {
                wall.push(w.as_secs_f64() * 1000.0);
                cpu.push(c.as_secs_f64() * 1000.0);
            }
        }
        std::thread::sleep(every);
    }
    let end = rss("self")?;
    let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len().max(1) as f64;
    let (cm, wm) = (mean(&cpu), mean(&wall));
    let (c50, c99, cmax) = (pct(&mut cpu, 0.5), pct(&mut cpu, 0.99), pct(&mut cpu, 1.0));
    let (w50, w99) = (pct(&mut wall, 0.5), pct(&mut wall, 0.99));
    println!(
        "{}",
        json!({
            "rows": open.as_ref().map(|o| o.rows()),
            "ticks": ticks,
            "catch_up": caught.map(|c| json!({"ms": c.0, "ticks": c.1, "cpu_ms": c.2,
                "rss_anon_growth": c.3[1].saturating_sub(base[1]), "rss_file": c.3[2], "rss_shmem": c.3[3]})),
            "steady_tick": {"n": cpu.len(), "cpu_ms_mean": cm, "cpu_ms_p50": c50, "cpu_ms_p99": c99, "cpu_ms_max": cmax,
                "wall_ms_mean": wm, "wall_ms_p50": w50, "wall_ms_p99": w99},
            "rss_base": base, "rss_end": end,
            "rss_anon_growth_end": end[1].saturating_sub(base[1]),
        })
    );
    Ok(())
}

/// A real `ColumnsReader` with its own ticker, measured from outside only.
fn columns(dir: &Path, live: Live, secs: u64) -> Result<()> {
    let _r = ColumnsReader::open(dir, live)?;
    std::thread::sleep(Duration::from_secs(secs));
    Ok(())
}

fn cpu_ticks(pid: u32) -> Option<u64> {
    let s = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let f: Vec<&str> = s.rsplit_once(')')?.1.split_whitespace().collect();
    Some(f[11].parse::<u64>().ok()? + f[12].parse::<u64>().ok()?)
}

struct Sample {
    t: f64,
    cpu: Vec<Option<u64>>,
    rss: Vec<[u64; 4]>,
}

fn drive(dir: &Path, n: usize, tick_ms: u64, secs: u64, opts: &[String]) -> Result<()> {
    let exe = std::env::current_exe()?;
    let snapshot = opts
        .iter()
        .position(|o| o == "--snapshot")
        .map(|i| PathBuf::from(&opts[i + 1]));
    let columns = opts.iter().any(|o| o == "--columns");
    let (_, rate, _) = state(dir)?;
    let spawn = |args: &[String]| -> Result<Child> {
        Ok(Command::new(&exe)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?)
    };
    let d = dir.display().to_string();
    let mut helpers = vec![spawn(&[
        "ingest".into(),
        d.clone(),
        (secs + 5).to_string(),
    ])?];
    if let Some(s) = &snapshot {
        helpers.push(spawn(&[
            "publish".into(),
            d.clone(),
            s.display().to_string(),
            tick_ms.to_string(),
            (secs + 5).to_string(),
        ])?);
        // The publisher catches up first, as it would on orchestrator start.
        let t = Instant::now();
        let r = history_columns::snapshot::Reader::new(s, dir);
        while r.coverage(&Default::default()).until.is_none() {
            std::thread::sleep(Duration::from_millis(20));
        }
        eprintln!(
            "publisher ready after {:.0} ms",
            t.elapsed().as_secs_f64() * 1000.0
        );
    }
    let mut args = vec![
        "reader".to_string(),
        d.clone(),
        tick_ms.to_string(),
        secs.to_string(),
    ];
    if columns {
        args.push("--columns".into());
    }
    if let Some(s) = &snapshot {
        args.extend(["--snapshot".into(), s.display().to_string()]);
    }
    let start = Instant::now();
    let mut kids: Vec<Child> = (0..n).map(|_| spawn(&args)).collect::<Result<_>>()?;
    let pids: Vec<u32> = kids
        .iter()
        .map(Child::id)
        .chain(helpers.iter().map(Child::id))
        .collect();
    let mut samples = Vec::new();
    let mut peak_total_rss = 0u64;
    let mut peak_rss = 0u64;
    while kids
        .iter_mut()
        .any(|k| k.try_wait().ok().flatten().is_none())
    {
        let rss: Vec<[u64; 4]> = pids
            .iter()
            .map(|p| rss(&p.to_string()).unwrap_or_default())
            .collect();
        peak_total_rss = peak_total_rss.max(rss[..n].iter().map(|r| r[1]).sum());
        peak_rss = peak_rss.max(rss[..n].iter().map(|r| r[1]).max().unwrap_or(0));
        samples.push(Sample {
            t: start.elapsed().as_secs_f64(),
            cpu: pids.iter().map(|p| cpu_ticks(*p)).collect(),
            rss,
        });
        std::thread::sleep(Duration::from_millis(500));
    }
    let mut reports = Vec::new();
    for k in &mut kids {
        let mut s = String::new();
        k.stdout.take().unwrap().read_to_string(&mut s)?;
        k.wait()?;
        reports.push(serde_json::from_str::<Value>(s.trim()).unwrap_or(Value::Null));
    }
    // The ingester stops by itself (a kill could cut a frame and stall the
    // journal for the next run); the publisher is killed.
    for (i, h) in helpers.iter_mut().enumerate() {
        if i > 0 {
            let _ = h.kill();
        }
        let _ = h.wait();
    }
    let catch: Vec<f64> = reports
        .iter()
        .filter_map(|r| r["catch_up"]["ms"].as_f64())
        .collect();
    let worst = catch.iter().copied().fold(0.0, f64::max);
    // Steady state: from 3 s after the last reader caught up to the last sample
    // where every reader was alive.
    let from = samples
        .iter()
        .position(|s| s.t >= worst / 1000.0 + 3.0)
        .context("run too short for a steady window")?;
    let to = samples
        .iter()
        .rposition(|s| s.cpu[..n].iter().all(Option::is_some))
        .context("no sample")?;
    if to <= from {
        bail!("run too short for a steady window");
    }
    let clk = 100.0; // USER_HZ
    let dt = samples[to].t - samples[from].t;
    let used = |i: usize| {
        (samples[to].cpu[i].unwrap_or(0) - samples[from].cpu[i].unwrap_or(0)) as f64 / clk / dt
    };
    let readers: f64 = (0..n).map(used).sum();
    let helper_cpu: Vec<f64> = (n..pids.len()).map(used).collect();
    let last = &samples[to];
    let mean_rss = |k: usize| last.rss[..n].iter().map(|r| r[k]).sum::<u64>() / n as u64;
    let mut r0: Vec<f64> = catch.clone();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "readers": n, "tick_ms": tick_ms, "rate_rows_per_s": rate, "secs": secs,
            "mode": if snapshot.is_some() { "snapshot" } else if columns { "columns-ticker" } else { "ticker" },
            "steady_window_s": dt,
            "steady_cpu_cores_total": readers,
            "steady_cpu_pct_per_reader": readers / n as f64 * 100.0,
            "helpers_cpu_cores": helper_cpu,
            "catch_up_ms": {"min": pct(&mut r0, 0.0), "p50": pct(&mut r0, 0.5), "max": worst},
            "rss_end_mean": {"vm": mean_rss(0), "anon": mean_rss(1), "file": mean_rss(2), "shmem": mean_rss(3)},
            "rss_anon_peak_one_reader": peak_rss,
            "rss_anon_peak_all_readers": peak_total_rss,
            "helper_rss_end": last.rss[n..].to_vec(),
            "reader_0": reports.first(),
        }))?
    );
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let arg =
        |i: usize| -> Result<&str> { a.get(i).map(String::as_str).context("missing argument") };
    let dir = Path::new(arg(1)?);
    match arg(0)? {
        "gen" => generate(
            dir,
            arg(2)?.parse()?,
            a.get(3).map_or(Ok(278), |r| r.parse())?,
        ),
        "ingest" => ingest(dir, arg(2)?.parse()?),
        "publish" => {
            let every = Duration::from_millis(arg(3)?.parse()?);
            let secs: u64 = arg(4)?.parse()?;
            let mut p = history_columns::snapshot::Publisher::new(dir, Path::new(arg(2)?))?;
            let start = Instant::now();
            while start.elapsed().as_secs() < secs {
                if let Err(e) = p.tick(now_ms()) {
                    eprintln!("publish: {e:#}");
                }
                std::thread::sleep(every);
            }
            Ok(())
        }
        "reader" => {
            let every = Duration::from_millis(arg(2)?.parse()?);
            let secs = arg(3)?.parse()?;
            let snapshot = a
                .iter()
                .position(|o| o == "--snapshot")
                .map(|i| PathBuf::from(&a[i + 1]));
            if a.iter().any(|o| o == "--columns") {
                let live = match snapshot {
                    Some(s) => Live::Snapshot(s),
                    None => Live::Ticker(every),
                };
                return columns(dir, live, secs);
            }
            reader(dir, every, secs, snapshot.as_deref())
        }
        "drive" => drive(
            dir,
            arg(2)?.parse()?,
            arg(3)?.parse()?,
            arg(4)?.parse()?,
            &a[5..],
        ),
        other => bail!("unknown command {other}"),
    }
}
