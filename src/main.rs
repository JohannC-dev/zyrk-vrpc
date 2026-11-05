use std::{collections::BTreeMap, io::Read, path::Path, str::FromStr, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use token_history::{
    decode,
    model::SOL,
    rpc::{BlockSource, Rpc, ingest},
    store::Store,
};

const HELP: &str = "token-history — local finalized Pump/PumpSwap history

Commands:
  ingest        --start-slot N | --recent-slots N (first run), [--end-slot N]
                [--max-blocks 100] [--interval-ms 500] [--retention-days 21] [--follow]
                [--rpc URL] (prefer TOKEN_HISTORY_RPC environment variable for credentials)
  status
  top           --since UNIX --until UNIX [--quote MINT] [--min-volume 0] [--limit 100]
  curve         --mint MINT --since UNIX --until UNIX [--quote MINT] [--bucket-secs 60]
  prune         --before UNIX
  import-block  --file FILE --slot N --genesis HASH (offline getBlock result, known finalized)

All commands: [--db history.sqlite] [--max-db-gib 8]
Query/retention timestamps must align to UTC minutes. Curve boundaries must align to its bucket.
Quote defaults to wrapped SOL; amounts/prices use token units, not USD.
Ingest stops on an unavailable block or undecodable trade; rerun to resume.
--follow repeats bounded batches, waits 30 seconds when caught up, exits on errors.
RPC defaults to https://api.mainnet-beta.solana.com (public, rate limited).
";

struct Args {
    values: BTreeMap<String, String>,
}
impl Args {
    fn take(&mut self, key: &str) -> Option<String> {
        self.values.remove(key)
    }
    fn required(&mut self, key: &str) -> Result<String> {
        self.take(key).with_context(|| format!("missing --{key}"))
    }
    fn number<T: FromStr>(&mut self, key: &str, default: T) -> Result<T> {
        self.take(key)
            .map(|v| v.parse().map_err(|_| anyhow::anyhow!("invalid --{key}")))
            .unwrap_or(Ok(default))
    }
    fn required_number<T: FromStr>(&mut self, key: &str) -> Result<T> {
        self.required(key)?
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid --{key}"))
    }
    fn finish(self) -> Result<()> {
        ensure!(
            self.values.is_empty(),
            "unknown option(s): {}",
            self.values.keys().cloned().collect::<Vec<_>>().join(", ")
        );
        Ok(())
    }
}

fn output(value: &impl serde::Serialize) -> Result<()> {
    serde_json::to_writer_pretty(std::io::stdout().lock(), value)?;
    println!();
    Ok(())
}

fn run() -> Result<()> {
    let mut cli = std::env::args().skip(1);
    let Some(command) = cli.next() else {
        print!("{HELP}");
        return Ok(());
    };
    if matches!(command.as_str(), "help" | "--help" | "-h") {
        print!("{HELP}");
        return Ok(());
    }
    let mut args = Args {
        values: BTreeMap::new(),
    };
    while let Some(flag) = cli.next() {
        if flag == "--help" {
            print!("{HELP}");
            return Ok(());
        }
        let key = flag.strip_prefix("--").context("expected --option value")?;
        let value = if key == "follow" {
            "true".into()
        } else {
            cli.next()
                .with_context(|| format!("missing value for --{key}"))?
        };
        ensure!(
            args.values.insert(key.into(), value).is_none(),
            "duplicate --{key}"
        );
    }
    let db = args.take("db").unwrap_or_else(|| "history.sqlite".into());
    let gib = args.number::<u64>("max-db-gib", 8)?;
    ensure!(
        (1..=1024).contains(&gib),
        "max-db-gib must be between 1 and 1024"
    );
    let mut store = Store::open(Path::new(&db), gib * 1024 * 1024 * 1024)?;
    match command.as_str() {
        "status" => {
            args.finish()?;
            output(&store.status()?)?;
        }
        "top" | "curve" => {
            let since = args.required_number("since")?;
            let until = args.required_number("until")?;
            let quote = args.take("quote").unwrap_or_else(|| SOL.into());
            let value = if command == "top" {
                let minimum = args.number("min-volume", 0.0)?;
                let limit = args.number("limit", 100)?;
                args.finish()?;
                store.top(&quote, since, until, minimum, limit)?
            } else {
                let mint = args.required("mint")?;
                let bucket = args.number("bucket-secs", 60)?;
                args.finish()?;
                store.curve(&mint, &quote, since, until, bucket)?
            };
            output(&serde_json::json!({"coverage":store.status()?,"result":value}))?;
        }
        "prune" => {
            let before = args.required_number("before")?;
            args.finish()?;
            output(
                &serde_json::json!({"blocks_deleted":store.prune(before)?,"status":store.status()?}),
            )?;
        }
        "import-block" => {
            let file = args.required("file")?;
            let slot = args.required_number("slot")?;
            let genesis = args.required("genesis")?;
            args.finish()?;
            let mut bytes = Vec::new();
            std::fs::File::open(file)?
                .take(64 * 1024 * 1024 + 1)
                .read_to_end(&mut bytes)?;
            ensure!(bytes.len() <= 64 * 1024 * 1024, "block file exceeds 64 MiB");
            let value: Value = serde_json::from_slice(&bytes)?;
            let block = decode::block(slot, value.get("result").unwrap_or(&value))?;
            let start = store.cursor()?.map_or(slot, |c| c.start_slot);
            let cursor = store.initialize(&genesis, start)?;
            let inserted = store.commit(&block, cursor.next_slot)?;
            output(
                &serde_json::json!({"inserted":inserted,"trades":block.trades.len(),"status":store.status()?}),
            )?;
        }
        "ingest" => {
            let start: Option<u64> = args
                .take("start-slot")
                .map(|s| s.parse())
                .transpose()
                .context("invalid --start-slot")?;
            let recent: Option<u64> = args
                .take("recent-slots")
                .map(|s| s.parse())
                .transpose()
                .context("invalid --recent-slots")?;
            ensure!(
                start.is_none() || recent.is_none(),
                "choose start-slot or recent-slots"
            );
            let end = args
                .take("end-slot")
                .map(|s| s.parse())
                .transpose()
                .context("invalid --end-slot")?;
            let maximum = args.number("max-blocks", 100)?;
            let interval = args.number("interval-ms", 500)?;
            let retention = args.number("retention-days", 21)?;
            let follow = args.take("follow").is_some();
            let endpoint = args
                .take("rpc")
                .or_else(|| std::env::var("TOKEN_HISTORY_RPC").ok())
                .unwrap_or_else(|| "https://api.mainnet-beta.solana.com".into());
            args.finish()?;
            let mut rpc = Rpc::new(endpoint, Duration::from_millis(interval))?;
            let genesis = rpc.genesis()?;
            let existing = store.cursor()?;
            let first = match (existing.as_ref(), start, recent) {
                (Some(c), None, None) => c.start_slot,
                (Some(_), _, Some(_)) => {
                    bail!("recent-slots only initializes a new database; omit it to resume")
                }
                (_, Some(slot), None) => slot,
                (None, None, Some(n)) => {
                    ensure!(n > 0, "recent-slots must be positive");
                    rpc.finalized_slot()?.saturating_sub(n - 1)
                }
                _ => bail!("new history requires --start-slot or --recent-slots"),
            };
            ensure!(
                end.is_none_or(|end| end >= first),
                "end-slot precedes start-slot"
            );
            store.initialize(&genesis, first)?;
            loop {
                let began = std::time::Instant::now();
                let report = ingest(&mut rpc, &mut store, end, maximum, retention)?;
                output(
                    &serde_json::json!({"ingest":report,"elapsed_seconds":began.elapsed().as_secs_f64(),"status":store.status()?}),
                )?;
                if !follow
                    || end.is_some_and(|end| report.scanned_through.is_some_and(|slot| slot >= end))
                {
                    break;
                }
                if report.blocks == 0 || report.next_slot > report.finalized_head {
                    std::thread::sleep(Duration::from_secs(30));
                }
            }
        }
        _ => bail!("unknown command; use --help"),
    }
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("error: {error:#}");
        std::process::exit(1);
    }
}
