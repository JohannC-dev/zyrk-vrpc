//! `thp2-quotes` sidecar: captures live SOL-leg quotes for active non-SOL
//! `quoteMint`s used by `pump` / `pump-amm` pools into `quotes/<hour>/quotes.t2`.
//!
//! Primary source: DFlow WebSocket PUSH (`DFLOW_WS_URL`, default
//! `wss://dev-quote-api.dflow.net/quote-stream`, optional `DFLOW_API_KEY`).
//! Fallback source: Jupiter Free `/price/v3` (`JUPITER_API_URL`, default
//! `https://api.jup.ag`, optional `JUPITER_API_KEY`), strictly capped below
//! 0.8 RPS (default 1 batched request every 5s for up to 50 mints, paginated
//! round-robin when more than 49 active mints exist, with exponential backoff).
use anyhow::{Context, Result, anyhow};
use serde_json::json;
use std::{
    collections::{HashMap, HashSet},
    env, fs,
    net::{TcpStream, ToSocketAddrs},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use token_history::{
    quotes::{
        ActiveQuoteMints, Downsampler, MAX_ACTIVE_MINTS, QUOTES_DIR, QuoteWriter,
        parse_dflow_frame, parse_jupiter_price_v3, prune_old_hours, scan_live_journals,
    },
    serve::ops::SOL_MINT,
};
use tungstenite::{
    Message, WebSocket, client::IntoClientRequest, http::HeaderValue, stream::MaybeTlsStream,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const READ_TIMEOUT: Duration = Duration::from_millis(250);
const JUP_BASE_INTERVAL_SECS: u64 = 5;
const JUP_MAX_BACKOFF_SECS: u64 = 120;
const WS_PING_SECS: u64 = 15;
const WS_SILENCE_SECS: u64 = 45;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default.to_owned())
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn set_ws_timeouts(ws: &mut WebSocket<MaybeTlsStream<TcpStream>>, read: Duration, write: Duration) {
    match ws.get_mut() {
        MaybeTlsStream::Plain(s) => {
            let _ = s.set_read_timeout(Some(read));
            let _ = s.set_write_timeout(Some(write));
        }
        MaybeTlsStream::Rustls(s) => {
            let _ = s.get_ref().set_read_timeout(Some(read));
            let _ = s.get_ref().set_write_timeout(Some(write));
        }
        _ => {}
    }
}

fn connect_dflow(
    ws_url: &str,
    api_key: Option<&str>,
) -> Result<WebSocket<MaybeTlsStream<TcpStream>>> {
    let mut req = ws_url.into_client_request()?;
    if let Some(k) = api_key {
        req.headers_mut()
            .insert("x-api-key", HeaderValue::from_str(k)?);
    }
    let uri = req.uri();
    let host = uri
        .host()
        .ok_or_else(|| anyhow!("missing host in DFLOW_WS_URL"))?;
    let port = uri.port_u16().unwrap_or_else(|| match uri.scheme_str() {
        Some("wss") => 443,
        _ => 80,
    });
    let addrs: Vec<_> = (host, port)
        .to_socket_addrs()
        .with_context(|| format!("resolve {host}:{port}"))?
        .collect();
    let mut last_err = None;
    let mut stream = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(e) => last_err = Some(e),
        }
    }
    let stream = stream.ok_or_else(|| {
        last_err
            .map(anyhow::Error::from)
            .unwrap_or_else(|| anyhow!("no addresses resolved for {host}:{port}"))
    })?;
    stream.set_read_timeout(Some(CONNECT_TIMEOUT))?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;

    let (mut ws, _resp) = tungstenite::client_tls(req, stream)
        .map_err(|e| anyhow!("dflow websocket handshake failed: {e}"))?;
    set_ws_timeouts(&mut ws, READ_TIMEOUT, WRITE_TIMEOUT);
    Ok(ws)
}

fn send_dflow_op(
    ws: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    op: &str,
    mint: &str,
) -> Result<()> {
    let msg = json!({
        "op": op,
        "base_mint": mint,
        "quote_mint": SOL_MINT,
    });
    ws.send(Message::Text(msg.to_string().into()))?;
    Ok(())
}

/// Applies the diff between `subscribed` and `active_mints` on the live DFlow
/// connection. If any send fails, closes `ws` and clears `subscribed` immediately.
fn sync_dflow_subscriptions(
    ws: &mut Option<WebSocket<MaybeTlsStream<TcpStream>>>,
    subscribed: &mut HashSet<String>,
    active_mints: &[String],
) {
    let Some(sock) = ws.as_mut() else {
        subscribed.clear();
        return;
    };
    let desired: HashSet<&str> = active_mints.iter().map(String::as_str).collect();
    let to_remove: Vec<String> = subscribed
        .iter()
        .filter(|m| !desired.contains(m.as_str()))
        .cloned()
        .collect();
    let to_add: Vec<String> = active_mints
        .iter()
        .filter(|m| !subscribed.contains(m.as_str()))
        .cloned()
        .collect();

    for mint in to_remove {
        if let Err(e) = send_dflow_op(sock, "unsubscribe", &mint) {
            eprintln!("[thp2-quotes] dflow unsubscribe error ({mint}): {e}");
            *ws = None;
            subscribed.clear();
            return;
        }
        subscribed.remove(&mint);
    }
    for mint in to_add {
        if let Err(e) = send_dflow_op(sock, "subscribe", &mint) {
            eprintln!("[thp2-quotes] dflow subscribe error ({mint}): {e}");
            *ws = None;
            subscribed.clear();
            return;
        }
        subscribed.insert(mint);
    }
}

fn poll_jupiter_fallback(
    agent: &ureq::Agent,
    api_url: &str,
    api_key: Option<&str>,
    mints: &[String],
) -> Result<Vec<token_history::quotes::QuoteSample>, ureq::Error> {
    if mints.is_empty() {
        return Ok(Vec::new());
    }
    let mut ids: Vec<&str> = Vec::with_capacity(mints.len().min(49) + 1);
    ids.push(SOL_MINT);
    for m in mints.iter().take(49) {
        ids.push(m.as_str());
    }
    let url = format!(
        "{}/price/v3?ids={}",
        api_url.trim_end_matches('/'),
        ids.join(",")
    );
    let mut req = agent.get(&url).header("User-Agent", "token-history/0.1");
    if let Some(k) = api_key {
        req = req.header("x-api-key", k);
    }
    let mut resp = req.call()?;
    let body = resp.body_mut().read_to_string()?;
    parse_jupiter_price_v3(&body, now_ms())
        .map_err(|e| ureq::Error::Io(std::io::Error::other(e.to_string())))
}

fn main() -> Result<()> {
    let thp2_dir = env::args()
        .nth(1)
        .map(PathBuf::from)
        .or_else(|| env::var("THP2_DIR").ok().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("/data/thp2"));

    let quotes_dir = thp2_dir.join(QUOTES_DIR);
    fs::create_dir_all(&quotes_dir)?;
    let lock_path = quotes_dir.join("run.lock");
    let _lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)?;
    _lock
        .try_lock()
        .map_err(|_| anyhow!("another thp2-quotes holds {}", lock_path.display()))?;

    let dflow_base = env_or("DFLOW_WS_URL", "wss://dev-quote-api.dflow.net");
    let dflow_url = if dflow_base.ends_with("/quote-stream") {
        dflow_base
    } else {
        format!("{}/quote-stream", dflow_base.trim_end_matches('/'))
    };
    let dflow_key = env::var("DFLOW_API_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let jup_url = env_or("JUPITER_API_URL", "https://api.jup.ag");
    let jup_key = env::var("JUPITER_API_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let jup_agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(5)))
        .build()
        .into();

    let min_interval_ms = env_u64("QUOTES_MIN_INTERVAL_MS", 1000) as i64;
    let min_bps = env_u64("QUOTES_MIN_BPS", 15) as f64;
    let ttl_ms = (env_u64("QUOTES_TTL_SECS", 3600) * 1000) as i64;
    let retention_days = env_u64("QUOTES_RETENTION_DAYS", 60);

    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stop))?;
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stop))?;

    let mut active = ActiveQuoteMints::new(MAX_ACTIVE_MINTS, ttl_ms);
    if let Ok(seeds) = env::var("QUOTES_SEED_MINTS") {
        let t = now_ms();
        for m in seeds.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            active.observe(m, t);
        }
    }
    let mut offsets: HashMap<PathBuf, (u64, u64)> = HashMap::new();
    let mut downsampler = Downsampler::new(min_interval_ms, min_bps);
    let mut writer = QuoteWriter::new(thp2_dir.clone());

    let mut ws: Option<WebSocket<MaybeTlsStream<TcpStream>>> = None;
    let mut subscribed: HashSet<String> = HashSet::new();
    let mut backoff_secs = 1u64;
    let mut jup_backoff_secs = JUP_BASE_INTERVAL_SECS;
    let mut jup_page: usize = 0;
    let mut last_connect_attempt: Option<Instant> = None;
    let mut last_scan: Option<Instant> = None;
    let mut last_flush = Instant::now();
    let mut last_jup: Option<Instant> = None;
    let mut last_prune: Option<Instant> = None;
    let mut last_ws_tick: Option<Instant> = None;
    // Any frame from DFlow (pongs included): a half-open connection only times out reads.
    let mut last_ws_msg = Instant::now();
    let mut last_ping = Instant::now();

    eprintln!(
        "[thp2-quotes] starting dir={} dflow={} jup={} min_interval_ms={} min_bps={}",
        thp2_dir.display(),
        dflow_url,
        jup_url,
        min_interval_ms,
        min_bps
    );

    while !stop.load(Ordering::Relaxed) {
        let t = now_ms();

        // 1. Discover active non-SOL quoteMints from live Pump journals every 2s.
        if last_scan.is_none_or(|t0| t0.elapsed() >= Duration::from_secs(2)) {
            last_scan = Some(Instant::now());
            match scan_live_journals(&thp2_dir, &mut offsets, &mut active, t) {
                Ok(true) => {
                    sync_dflow_subscriptions(&mut ws, &mut subscribed, &active.mints());
                }
                Ok(false) => {}
                Err(e) => eprintln!("[thp2-quotes] journal scan error: {e}"),
            }
        }

        // 2. Connect / read DFlow WebSocket PUSH if we have active mints.
        if !active.is_empty() {
            if ws.is_none()
                && last_connect_attempt
                    .is_none_or(|t0| t0.elapsed() >= Duration::from_secs(backoff_secs))
            {
                last_connect_attempt = Some(Instant::now());
                subscribed.clear();
                match connect_dflow(&dflow_url, dflow_key.as_deref()) {
                    Ok(sock) => {
                        ws = Some(sock);
                        last_ws_msg = Instant::now();
                        last_ping = Instant::now();
                        sync_dflow_subscriptions(&mut ws, &mut subscribed, &active.mints());
                        if ws.is_some() {
                            eprintln!(
                                "[thp2-quotes] dflow connected ({} subscribed quote mints)",
                                subscribed.len()
                            );
                            backoff_secs = 1;
                        } else {
                            backoff_secs = (backoff_secs * 2).min(30);
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "[thp2-quotes] dflow connect error: {e} (retry in {backoff_secs}s)"
                        );
                        backoff_secs = (backoff_secs * 2).min(30);
                    }
                }
            }

            if let Some(sock) = ws.as_mut() {
                let read = sock.read();
                if read.is_ok() {
                    last_ws_msg = Instant::now();
                }
                let mut dead = false;
                if last_ws_msg.elapsed() >= Duration::from_secs(WS_SILENCE_SECS) {
                    eprintln!("[thp2-quotes] dflow silent {WS_SILENCE_SECS}s, reconnecting");
                    dead = true;
                } else if last_ping.elapsed() >= Duration::from_secs(WS_PING_SECS) {
                    last_ping = Instant::now();
                    if let Err(e) = sock.send(Message::Ping(Vec::new().into())) {
                        eprintln!("[thp2-quotes] dflow ping error: {e}");
                        dead = true;
                    }
                }
                if dead {
                    ws = None;
                    subscribed.clear();
                } else {
                    match read {
                        Ok(Message::Text(txt)) => {
                            let samples = parse_dflow_frame(&txt, now_ms());
                            if !samples.is_empty() {
                                last_ws_tick = Some(Instant::now());
                                for sample in samples {
                                    if downsampler.accept(&sample) {
                                        let _ = writer.push(&sample);
                                    }
                                }
                            }
                        }
                        Ok(Message::Ping(p)) => {
                            if let Err(e) = sock.send(Message::Pong(p)) {
                                eprintln!("[thp2-quotes] dflow pong error: {e}");
                                ws = None;
                                subscribed.clear();
                            }
                        }
                        Ok(Message::Close(_)) => {
                            eprintln!("[thp2-quotes] dflow closed by server");
                            ws = None;
                            subscribed.clear();
                        }
                        Ok(_) => {}
                        Err(tungstenite::Error::Io(ref e))
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                || e.kind() == std::io::ErrorKind::TimedOut => {}
                        Err(e) => {
                            eprintln!("[thp2-quotes] dflow read error: {e}");
                            ws = None;
                            subscribed.clear();
                        }
                    }
                }
            } else {
                thread::sleep(Duration::from_millis(200));
            }

            // 3. Jupiter Free fallback (<= 0.2 RPS: 1 batch / 5s, paginated round-robin
            //    by 49 mints with exponential backoff on error / HTTP 429) when WS is down
            //    or quiet > 10s.
            if (ws.is_none()
                || last_ws_tick.is_none_or(|t0| t0.elapsed() >= Duration::from_secs(10)))
                && last_jup.is_none_or(|t0| t0.elapsed() >= Duration::from_secs(jup_backoff_secs))
            {
                last_jup = Some(Instant::now());
                let all_mints = active.mints();
                let chunks: Vec<&[String]> = all_mints.chunks(49).collect();
                if !chunks.is_empty() {
                    let slice = chunks[jup_page % chunks.len()];
                    jup_page = jup_page.wrapping_add(1);
                    match poll_jupiter_fallback(&jup_agent, &jup_url, jup_key.as_deref(), slice) {
                        Ok(samples) => {
                            jup_backoff_secs = JUP_BASE_INTERVAL_SECS;
                            for s in samples {
                                if downsampler.accept(&s) {
                                    let _ = writer.push(&s);
                                }
                            }
                        }
                        Err(ureq::Error::StatusCode(429)) => {
                            jup_backoff_secs =
                                (jup_backoff_secs * 2).clamp(15, JUP_MAX_BACKOFF_SECS);
                            eprintln!(
                                "[thp2-quotes] jupiter HTTP 429 rate-limited (backoff {jup_backoff_secs}s)"
                            );
                        }
                        Err(e) => {
                            jup_backoff_secs = (jup_backoff_secs * 2).min(JUP_MAX_BACKOFF_SECS);
                            eprintln!(
                                "[thp2-quotes] jupiter fallback error: {e} (backoff {jup_backoff_secs}s)"
                            );
                        }
                    }
                }
            }
        } else {
            if ws.is_some() {
                ws = None;
                subscribed.clear();
            }
            thread::sleep(Duration::from_millis(500));
        }

        // 4. Flush zstd frames every 5s or 256 samples.
        if writer.pending_count() >= 256
            || (writer.pending_count() > 0 && last_flush.elapsed() >= Duration::from_secs(5))
        {
            if let Err(e) = writer.flush() {
                eprintln!("[thp2-quotes] flush error: {e}");
            }
            last_flush = Instant::now();
        }

        // 5. Prune old quote hours once per hour.
        if last_prune.is_none_or(|t0| t0.elapsed() >= Duration::from_secs(3600)) {
            last_prune = Some(Instant::now());
            if let Err(e) = prune_old_hours(&thp2_dir, now_ms(), retention_days) {
                eprintln!("[thp2-quotes] prune error: {e}");
            }
        }
    }

    let _ = writer.flush();
    eprintln!("[thp2-quotes] stopped cleanly");
    Ok(())
}
