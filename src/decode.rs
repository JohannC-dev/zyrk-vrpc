use anyhow::{Context, Result, bail, ensure};
use base64::Engine;
use pump_decode::{Decoder, Event, Instruction, PUMP_FUN, PUMP_SWAP};
use serde_json::Value;

use crate::model::{FinalizedBlock, Instrument, SOL, Trade};

const EVENT_TAG: [u8; 8] = [0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d];

fn target(program: &str) -> bool {
    program == PUMP_FUN || program == PUMP_SWAP
}
fn trade_event(e: &Event) -> bool {
    matches!(e.name.as_str(), "TradeEvent" | "BuyEvent" | "SellEvent")
}
fn string<'a>(v: &'a Value, name: &str) -> Result<&'a str> {
    v[name]
        .as_str()
        .with_context(|| format!("missing string {name}"))
}
fn number(v: &Value, name: &str) -> Result<u64> {
    v[name]
        .as_u64()
        .or_else(|| v[name].as_str()?.parse().ok())
        .with_context(|| format!("missing integer {name}"))
}

struct Invocation {
    order: usize,
    program: String,
    parent: Option<usize>,
    success: bool,
    events: Vec<(usize, Event)>,
    cpi_events: Vec<(usize, Event)>,
    instruction: Option<Instruction>,
}

fn event(decoder: &Decoder, bytes: &[u8], program: &str) -> Result<Event> {
    let e = decoder
        .decode_event_for_program(
            &pump_decode::decode_pubkey(program).context("invalid event program")?,
            bytes,
        )
        .context("unknown or truncated Pump event; update IDL before resuming")?;
    ensure!(
        (program == PUMP_FUN && e.program == pump_decode::Program::PumpFun)
            || (program == PUMP_SWAP && e.program == pump_decode::Program::PumpSwap),
        "event emitter mismatch"
    );
    Ok(e)
}

// Successful children of a failed parent are rolled back too, even if the caller catches the error.
fn invocations(logs: &[Value], decoder: &Decoder) -> Result<Vec<Invocation>> {
    let mut calls: Vec<Invocation> = Vec::new();
    let mut stack: Vec<usize> = Vec::new();
    for (order, value) in logs.iter().enumerate() {
        let line = value.as_str().context("non-string log")?;
        ensure!(!line.contains("Log truncated"), "truncated execution logs");
        if let Some(rest) = line.strip_prefix("Program ") {
            if let Some((program, depth)) = rest.split_once(" invoke [") {
                let depth: usize = depth.trim_end_matches(']').parse()?;
                ensure!(depth == stack.len() + 1, "invalid invocation depth");
                let id = calls.len();
                calls.push(Invocation {
                    order,
                    program: program.into(),
                    parent: stack.last().copied(),
                    success: false,
                    events: Vec::new(),
                    cpi_events: Vec::new(),
                    instruction: None,
                });
                stack.push(id);
            } else if rest.ends_with(" success") || rest.contains(" failed: ") {
                let program = rest
                    .split_whitespace()
                    .next()
                    .context("missing log program")?;
                let id = stack.pop().context("unmatched invocation completion")?;
                ensure!(
                    calls[id].program == program,
                    "invocation completion mismatch"
                );
                calls[id].success = rest.ends_with(" success");
            } else if let Some(data) = rest.strip_prefix("data: ")
                && let Some(&id) = stack.last().filter(|&&id| target(&calls[id].program))
            {
                let bytes = base64::engine::general_purpose::STANDARD.decode(data)?;
                let decoded = event(decoder, &bytes, &calls[id].program)?;
                calls[id].events.push((order, decoded));
            }
        }
    }
    ensure!(stack.is_empty(), "incomplete execution logs");
    for id in 0..calls.len() {
        if let Some(parent) = calls[id].parent {
            calls[id].success &= calls[parent].success;
        }
    }
    Ok(calls)
}

fn keys(tx: &Value) -> Result<Vec<String>> {
    let mut keys: Vec<String> = tx["transaction"]["message"]["accountKeys"]
        .as_array()
        .context("missing account keys")?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .context("use RPC json encoding, not jsonParsed")
        })
        .collect::<Result<_>>()?;
    for kind in ["writable", "readonly"] {
        if let Some(loaded) = tx["meta"]["loadedAddresses"][kind].as_array() {
            for key in loaded {
                keys.push(key.as_str().context("invalid loaded address")?.into());
            }
        }
    }
    Ok(keys)
}

fn program<'a>(ix: &Value, keys: &'a [String]) -> Result<&'a str> {
    let index = ix["programIdIndex"]
        .as_u64()
        .context("missing program index")? as usize;
    Ok(keys.get(index).context("program index out of bounds")?)
}

fn ordered_instructions(tx: &Value) -> Result<Vec<&Value>> {
    let top = tx["transaction"]["message"]["instructions"]
        .as_array()
        .context("missing instructions")?;
    let groups = tx["meta"]["innerInstructions"]
        .as_array()
        .context("inner instructions unavailable")?;
    let mut inner = vec![None; top.len()];
    for group in groups {
        let index = group["index"]
            .as_u64()
            .context("missing inner group index")? as usize;
        let entry = inner
            .get_mut(index)
            .context("inner group index out of bounds")?;
        ensure!(entry.is_none(), "duplicate inner instruction group");
        *entry = Some(
            group["instructions"]
                .as_array()
                .context("missing inner instructions")?,
        );
    }
    let mut result = Vec::new();
    for (index, ix) in top.iter().enumerate() {
        result.push(ix);
        if let Some(children) = inner[index] {
            result.extend(children);
        }
    }
    Ok(result)
}

fn decimals(meta: &Value, mint: &str) -> Result<u8> {
    if mint == SOL {
        return Ok(9);
    }
    let mut found = None;
    for kind in ["preTokenBalances", "postTokenBalances"] {
        for balance in meta[kind].as_array().into_iter().flatten() {
            if balance["mint"].as_str() == Some(mint) {
                let d = u8::try_from(
                    balance["uiTokenAmount"]["decimals"]
                        .as_u64()
                        .context("missing decimals")?,
                )?;
                ensure!(
                    found.is_none_or(|old| old == d),
                    "conflicting mint decimals"
                );
                found = Some(d);
            }
        }
    }
    found.with_context(|| format!("decimals unavailable for mint {mint}"))
}

fn token_mint(meta: &Value, keys: &[String], account: &str, owner: &str) -> Result<String> {
    let index = keys
        .iter()
        .position(|k| k == account)
        .context("event token account missing from transaction")?;
    let mut mint = None;
    for kind in ["preTokenBalances", "postTokenBalances"] {
        for b in meta[kind]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|b| b["accountIndex"].as_u64() == Some(index as u64))
        {
            let current = string(b, "mint")?;
            ensure!(string(b, "owner")? == owner, "pool vault owner mismatch");
            ensure!(
                mint.is_none_or(|m| m == current),
                "token account mint changed during transaction"
            );
            mint = Some(current);
        }
    }
    mint.map(str::to_owned)
        .context("event token account mint unavailable")
}

fn normalize(
    e: &Event,
    ix: &Instruction,
    meta: &Value,
    keys: &[String],
) -> Result<(Instrument, bool, u64, u64)> {
    let field = |name| string(&e.fields, name).map(str::to_owned);
    let account = |name: &str| {
        ix.account(name)
            .map(str::to_owned)
            .with_context(|| format!("missing instruction account {name}"))
    };
    let (program, pool, mint, quote, buy, base, amount) = match e.name.as_str() {
        "TradeEvent" => {
            let mint = field("mint")?;
            let pool = if ix.name == "multi_hop_curve_swap" {
                let mint_key: solana_pubkey::Pubkey = mint.parse()?;
                let program_key: solana_pubkey::Pubkey = PUMP_FUN.parse()?;
                let (pool, _) = solana_pubkey::Pubkey::find_program_address(
                    &[b"bonding-curve", mint_key.as_ref()],
                    &program_key,
                );
                let pool = pool.to_string();
                ensure!(
                    ix.accounts.iter().any(|(_, a)| a == &pool),
                    "derived curve absent from multi-hop accounts"
                );
                pool
            } else {
                ensure!(
                    ix.token_mint() == Some(&mint),
                    "event/instruction mint mismatch"
                );
                account("bonding_curve")?
            };
            let quote = match e.fields["quote_mint"].as_str() {
                None | Some("11111111111111111111111111111111") => SOL.to_owned(),
                Some(mint) => mint.to_owned(),
            };
            let amount = if matches!(
                e.fields["quote_mint"].as_str(),
                None | Some("11111111111111111111111111111111")
            ) {
                number(&e.fields, "sol_amount")?
            } else {
                number(&e.fields, "quote_amount")?
            };
            (
                PUMP_FUN,
                pool,
                mint,
                quote,
                e.fields["is_buy"].as_bool().context("missing trade side")?,
                number(&e.fields, "token_amount")?,
                amount,
            )
        }
        "BuyEvent" | "SellEvent" => {
            let buy = e.name == "BuyEvent";
            let pool = field("pool")?;
            let (base_mint, quote_mint) = if ix.name == "multi_hop_swap" {
                let hops: Vec<_> = ix
                    .accounts
                    .windows(5)
                    .filter(|w| w[0].0.starts_with("remaining_") && w[2].1 == pool)
                    .collect();
                ensure!(
                    hops.len() == 1,
                    "ambiguous or missing multi-hop pool accounts"
                );
                let hop = hops[0];
                let base = token_mint(meta, keys, &hop[3].1, &pool)?;
                let quote = token_mint(meta, keys, &hop[4].1, &pool)?;
                ensure!(
                    base == hop[0].1 && quote == hop[1].1,
                    "multi-hop mint/vault mismatch"
                );
                (base, quote)
            } else {
                ensure!(
                    ix.account("pool") == Some(&pool),
                    "event/instruction pool mismatch"
                );
                (account("base_mint")?, account("quote_mint")?)
            };
            (
                PUMP_SWAP,
                pool,
                base_mint,
                quote_mint,
                buy,
                number(
                    &e.fields,
                    if buy {
                        "base_amount_out"
                    } else {
                        "base_amount_in"
                    },
                )?,
                number(
                    &e.fields,
                    if buy {
                        "quote_amount_in"
                    } else {
                        "quote_amount_out"
                    },
                )?,
            )
        }
        _ => bail!("not a trade event"),
    };
    ensure!(
        (buy && ix.name == "boost_buy_and_burn")
            || matches!(ix.name.as_str(), "multi_hop_curve_swap" | "multi_hop_swap")
            || ix.name.starts_with(if buy { "buy" } else { "sell" }),
        "event/instruction side mismatch: instruction {}, event {}",
        ix.name,
        e.name
    );
    let instrument = Instrument {
        program: program.into(),
        pool,
        base_decimals: decimals(meta, &mint)?,
        quote_decimals: decimals(meta, &quote)?,
        mint,
        quote,
    };
    Ok((instrument, buy, base, amount))
}

/// One trade event of a transaction, decoded: the event, the instruction
/// that emitted it and its normalized trade (`tx_index` as given).
#[derive(Clone, Debug)]
pub struct DecodedTrade {
    pub event: Event,
    pub instruction: Instruction,
    pub trade: Trade,
}

fn transaction(tx: &Value, tx_index: u32, decoder: &Decoder) -> Result<Vec<Trade>> {
    Ok(trade_events(tx, tx_index, decoder)?
        .into_iter()
        .map(|d| d.trade)
        .collect())
}

/// The successful Pump.fun / PumpSwap trade events of a transaction (RPC
/// `json` encoding, as `getBlock` or `getTransaction` return it), in
/// execution order. A failed transaction has none.
pub fn trade_events(tx: &Value, tx_index: u32, decoder: &Decoder) -> Result<Vec<DecodedTrade>> {
    let meta = tx
        .get("meta")
        .filter(|v| v.is_object())
        .context("transaction metadata unavailable")?;
    let err = meta.get("err").context("missing transaction status")?;
    if !err.is_null() {
        return Ok(Vec::new());
    }
    let keys = keys(tx)?;
    if !keys.iter().any(|k| target(k)) {
        return Ok(Vec::new());
    }
    let signature = tx["transaction"]["signatures"][0]
        .as_str()
        .context("missing signature")?;
    let mut calls = invocations(
        meta["logMessages"]
            .as_array()
            .context("execution logs unavailable")?,
        decoder,
    )?;
    let ids: Vec<usize> = calls
        .iter()
        .enumerate()
        .filter(|(_, c)| target(&c.program))
        .map(|(id, _)| id)
        .collect();
    let instructions = ordered_instructions(tx)?;
    let pump_ix: Vec<_> = instructions
        .into_iter()
        .filter_map(|ix| match program(ix, &keys) {
            Ok(p) if target(p) => Some(Ok((ix, p))),
            Ok(_) => None,
            Err(e) => Some(Err(e)),
        })
        .collect::<Result<_>>()?;
    ensure!(
        ids.len() == pump_ix.len(),
        "logs/instruction invocation count mismatch"
    );
    for (&id, (raw, p)) in ids.iter().zip(pump_ix) {
        ensure!(calls[id].program == p, "logs/instruction program mismatch");
        if !calls[id].success {
            continue;
        }
        let data = bs58::decode(string(raw, "data")?).into_vec()?;
        if data.starts_with(&EVENT_TAG) {
            let parent = calls[id]
                .parent
                .context("event without parent invocation")?;
            ensure!(calls[parent].program == p, "event not emitted by self CPI");
            let order = calls[id].order;
            calls[parent]
                .cpi_events
                .push((order, event(decoder, &data, p)?));
        } else {
            let accounts = raw["accounts"]
                .as_array()
                .context("missing instruction accounts")?
                .iter()
                .map(|v| {
                    let index = v.as_u64().context("invalid account index")? as usize;
                    pump_decode::decode_pubkey(
                        keys.get(index).context("account index out of bounds")?,
                    )
                    .context("invalid account key")
                })
                .collect::<Result<Vec<_>>>()?;
            let decoded = decoder
                .decode_instruction(&pump_decode::decode_pubkey(p).unwrap(), &data, &accounts)
                .context("unknown Pump instruction; update IDL before resuming")?;
            calls[id].instruction = Some(decoded);
        }
    }
    let mut ordered_trades = Vec::new();
    for id in ids {
        let call = &calls[id];
        if !call.success {
            continue;
        }
        let Some(ix) = &call.instruction else {
            continue;
        };
        let logs: Vec<_> = call.events.iter().filter(|(_, e)| trade_event(e)).collect();
        let cpi: Vec<_> = call
            .cpi_events
            .iter()
            .filter(|(_, e)| trade_event(e))
            .collect();
        if !logs.is_empty() && !cpi.is_empty() {
            ensure!(
                logs.len() == cpi.len()
                    && logs
                        .iter()
                        .zip(&cpi)
                        .all(|((_, a), (_, b))| a.name == b.name && a.fields == b.fields),
                "log/CPI trade events disagree"
            );
        }
        let events = if cpi.is_empty() { logs } else { cpi };
        if ix.name.starts_with("buy")
            || ix.name.starts_with("sell")
            || ix.name == "boost_buy_and_burn"
        {
            ensure!(
                !events.is_empty(),
                "successful trade instruction without an event"
            );
        }
        for (order, e) in events {
            let (instrument, buy, base_raw, quote_raw) = normalize(e, ix, meta, &keys)?;
            ordered_trades.push((
                *order,
                DecodedTrade {
                    event: e.clone(),
                    instruction: ix.clone(),
                    trade: Trade {
                        tx_index,
                        event_index: 0,
                        signature: signature.into(),
                        instrument,
                        buy,
                        base_raw,
                        quote_raw,
                    },
                },
            ));
        }
    }
    ordered_trades.sort_by_key(|(order, _)| *order);
    ordered_trades
        .into_iter()
        .enumerate()
        .map(|(index, (_, mut t))| {
            t.trade.event_index = u32::try_from(index)?;
            Ok(t)
        })
        .collect()
}

pub fn block(slot: u64, value: &Value) -> Result<FinalizedBlock> {
    let decoder = Decoder::new();
    let mut trades = Vec::new();
    for (index, tx) in value["transactions"]
        .as_array()
        .context("block transactions unavailable")?
        .iter()
        .enumerate()
    {
        trades.extend(
            transaction(tx, u32::try_from(index)?, &decoder)
                .with_context(|| format!("slot {slot}, transaction {index}"))?,
        );
    }
    let result = FinalizedBlock {
        slot,
        parent_slot: number(value, "parentSlot")?,
        hash: string(value, "blockhash")?.into(),
        parent_hash: string(value, "previousBlockhash")?.into(),
        time: value["blockTime"]
            .as_i64()
            .context("block time unavailable")?,
        trades,
    };
    result.validate()?;
    Ok(result)
}
