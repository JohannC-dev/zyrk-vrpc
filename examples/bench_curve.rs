//! Measure a provisional provider-price curve, not a trading simulation.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::Path,
    process::{Command, Stdio},
    time::Instant,
};

fn candles(data: &[u8], mint: &str) -> Result<(usize, usize, Value)> {
    let mut rows = 0;
    let mut trades = 0;
    // Key by pool AND quote currency; never combine different quote units.
    let mut candles = BTreeMap::<(String, String, u64), [f64; 7]>::new();
    for line in data.split(|b| *b == b'\n').filter(|s| !s.is_empty()) {
        let row: Value = serde_json::from_slice(line)?;
        ensure!(row["mint"].as_str() == Some(mint), "wrong token returned");
        rows += 1;
        let pool = row["poolId"].as_str().context("pool")?;
        let quote = row["quoteMint"].as_str().context("quote")?;
        let minute = row["timestamp"].as_u64().context("provider timestamp")? / 60000 * 60;
        // Includes initial buys inside create records. No net top-level fallback.
        let Some(parts) = row["breakdown"].as_array() else {
            continue;
        };
        for trade in parts {
            if !matches!(trade["action"].as_str(), Some("buy" | "sell")) {
                continue;
            }
            let base = trade["tokenAmount"].as_f64().context("base")?;
            let quote_amount = trade["quoteAmount"].as_f64().context("quote amount")?;
            ensure!(
                base.is_finite() && base > 0.0 && quote_amount.is_finite() && quote_amount >= 0.0,
                "invalid amount"
            );
            let price = quote_amount / base;
            ensure!(price.is_finite(), "invalid price");
            let candle = candles
                .entry((pool.to_owned(), quote.to_owned(), minute))
                .or_insert([price, price, price, price, 0.0, 0.0, 0.0]);
            candle[1] = candle[1].max(price);
            candle[2] = candle[2].min(price);
            candle[3] = price;
            candle[4] += base;
            candle[5] += quote_amount;
            candle[6] += 1.0;
            trades += 1;
        }
    }
    let result:Vec<_>=candles.into_iter().map(|((pool,quote,time),c)|json!({"pool":pool,"quote":quote,"time":time,"open":c[0],"high":c[1],"low":c[2],"close":c[3],"base_volume":c[4],"quote_volume":c[5],"trades":c[6] as u64})).collect();
    Ok((rows, trades, json!(result)))
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(
        args.len() == 4,
        "usage: bench_curve PACKED_DIR MINT NEW_OUTPUT_DIR"
    );
    let dir = Path::new(&args[1]);
    let out = Path::new(&args[3]);
    fs::create_dir(out)?;
    let binary = std::env::current_exe()?
        .parent()
        .context("examples dir")?
        .parent()
        .context("release dir")?
        .join("pumpapi-pack");
    let db =
        Connection::open_with_flags(dir.join("index.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let key = bs58::decode(&args[2]).into_vec()?;
    let (frames,bytes,candidate_rows):(u64,u64,u64)=db.query_row("SELECT count(*),coalesce(sum(length),0),coalesce(sum(rows),0) FROM frames JOIN tokens ON tokens.frame=frames.id WHERE mint=?1",[key],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let mut runs = Vec::new();
    let mut expected = None;
    for _ in 0..5 {
        let start = Instant::now();
        let mut child = Command::new(&binary)
            .arg("query")
            .arg(dir)
            .arg(&args[2])
            .stdout(Stdio::piped())
            .spawn()?;
        let mut data = Vec::new();
        let read = child
            .stdout
            .take()
            .context("stdout")?
            .take(64 * 1024 * 1024 + 1)
            .read_to_end(&mut data);
        if read.is_err() || data.len() > 64 * 1024 * 1024 {
            let _ = child.kill();
            let _ = child.wait();
            read?;
            anyhow::bail!("query output exceeds benchmark budget");
        }
        ensure!(child.wait()?.success(), "query failed");
        let read_ms = start.elapsed().as_secs_f64() * 1000.0;
        let aggregate = Instant::now();
        let (rows, trades, curve) = candles(&data, &args[2])?;
        ensure!(rows > 0 && trades > 0, "empty benchmark");
        let result = serde_json::to_vec(&curve)?;
        let aggregate_ms = aggregate.elapsed().as_secs_f64() * 1000.0;
        let total_ms = start.elapsed().as_secs_f64() * 1000.0;
        if let Some(ref previous) = expected {
            ensure!(previous == &result, "nonrepeatable query");
        } else {
            expected = Some(result.clone());
            fs::write(out.join("curve.json"), &result)?;
        }
        runs.push(json!({"read_decode_serialize_ms":read_ms,"aggregate_parse_serialize_ms":aggregate_ms,"total_ms":total_ms,"records":rows,"trades_in_breakdown":trades,"candles":curve.as_array().unwrap().len(),"json_bytes":data.len(),"curve_bytes":result.len()}));
    }
    let report = json!({"source":args[1],"mint":args[2],"runs":runs,"selected_frames":frames,"compressed_bytes_read_per_run":bytes,"decoded_records_per_run":candidate_rows,"cache":"uncontrolled; repeated local reads, no cold-cache claim","scope":"one historical hour; provider ordering and timestamp; indicative average execution prices; no chain certification, simulation or UI rendering"});
    fs::write(out.join("report.json"), serde_json::to_vec_pretty(&report)?)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn uses_gross_breakdown_and_separates_quote_currencies() -> Result<()> {
        let source = concat!(
            r#"{"mint":"m","poolId":"p","quoteMint":"q","timestamp":60000,"tokenAmount":1,"breakdown":[{"action":"buy","tokenAmount":10,"quoteAmount":20},{"action":"sell","tokenAmount":9,"quoteAmount":27}]}"#,
            "\n",
            r#"{"mint":"m","poolId":"p","quoteMint":"other","timestamp":60000,"breakdown":[{"action":"buy","tokenAmount":1,"quoteAmount":100}]}"#
        );
        let (_, trades, curve) = candles(source.as_bytes(), "m")?;
        assert_eq!(trades, 3);
        assert_eq!(curve.as_array().unwrap().len(), 2);
        let c = curve
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["quote"] == "q")
            .unwrap();
        assert_eq!(c["open"], 2.0);
        assert_eq!(c["close"], 3.0);
        assert_eq!(c["base_volume"], 19.0);
        assert_eq!(c["quote_volume"], 47.0);
        Ok(())
    }
}
