//! Vérification de finalité par rapprochement avec le décodeur canonique.
//!
//! Une opération fournisseur n'est publiée que si une opération canonique du
//! bloc finalisé de son slot a la même signature, le même mint, le même sens
//! et les mêmes montants bruts. Un slot inférieur à la tête finalisée ou la
//! simple présence de la signature ne suffisent pas. Le décodeur fournit
//! l'ordre canonique (index d'événement) ; la preuve (hash du bloc, slot,
//! index) reste en base même quand la signature n'est plus exposée.
//!
//! Finalité n'est pas exhaustivité : les opérations canoniques sans
//! contrepartie fournisseur sont comptées (`provider_missing`), pas inventées.
use super::db::{
    FIN_MISMATCH, FIN_PENDING, FIN_UNVERIFIABLE, FIN_VERIFIED, Writer, now_ms, ord_of,
};
use super::ops::{SOL_MINT, USDC_MINT};
use crate::model::FinalizedBlock;
use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, Transaction, params};

/// Source de blocs finalisés décodés. `Ok(None)` : slot sans bloc (sauté).
pub trait FinalizedSource {
    fn finalized_slot(&mut self) -> Result<u64>;
    fn finalized_block(&mut self, slot: u64) -> Result<Option<FinalizedBlock>>;
}

pub const SLOT_VERIFIED: i64 = 1;
pub const SLOT_SKIPPED: i64 = 2;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct VerifyStats {
    pub slots: u64,
    pub verified: u64,
    pub mismatched: u64,
    pub unverifiable: u64,
    pub published: u64,
}

/// Enregistre les opérations canoniques d'un bloc finalisé (idempotent).
pub fn store_block(w: &mut Writer, b: &FinalizedBlock) -> Result<()> {
    let tx = w.db.transaction()?;
    for t in &b.trades {
        // Pools PumpSwap inversés (WSOL/USDC en base) : le fournisseur oriente
        // toujours token/quote. On aligne : mint = token, sens vu du token.
        let quote_like = |m: &str| m == SOL_MINT || m == USDC_MINT;
        let inverted = quote_like(&t.instrument.mint) && !quote_like(&t.instrument.quote);
        let (mint, buy, base, quote) = if inverted {
            (&t.instrument.quote, !t.buy, t.quote_raw, t.base_raw)
        } else {
            (&t.instrument.mint, t.buy, t.base_raw, t.quote_raw)
        };
        tx.execute(
            "INSERT OR IGNORE INTO canonical_trades(slot,event_index,tx_index,signature,mint,buy,base_raw,quote_raw)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                b.slot as i64,
                t.event_index,
                t.tx_index,
                t.signature,
                mint,
                buy,
                base as i64,
                quote as i64
            ],
        )?;
    }
    tx.execute(
        "INSERT OR REPLACE INTO slot_proofs VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            b.slot as i64,
            b.hash,
            b.parent_hash,
            SLOT_VERIFIED,
            b.trades.len() as i64,
            now_ms()
        ],
    )?;
    tx.commit()?;
    Ok(())
}

/// Rapproche les opérations en attente des slots déjà prouvés puis publie
/// les opérations vérifiées dans l'ordre canonique.
pub fn reconcile(w: &mut Writer) -> Result<VerifyStats> {
    let mut st = VerifyStats::default();
    let tx = w.db.transaction()?;
    let pending: Vec<(Vec<u8>, i64, String, String, i64, i64, i64, Option<i64>)> = tx
        .prepare(
            "SELECT o.op_id,o.slot,o.signature,o.mint,o.side,o.token_raw,o.quote_raw,p.status
             FROM operations o JOIN slot_proofs p ON p.slot=o.slot
             WHERE o.finality=0 ORDER BY o.slot, o.signature, o.op_index",
        )?
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    for (id, slot, sig, mint, side, t, q, status) in pending {
        if status == Some(SLOT_SKIPPED) {
            tx.execute(
                "UPDATE operations SET finality=?2 WHERE op_id=?1",
                params![id, FIN_UNVERIFIABLE],
            )?;
            st.unverifiable += 1;
            continue;
        }
        let m: Option<(i64, i64)> = tx
            .query_row(
                "SELECT event_index,tx_index FROM canonical_trades
                 WHERE slot=?1 AND signature=?2 AND mint=?3 AND buy=?4 AND base_raw=?5 AND quote_raw=?6 AND op_id IS NULL
                 ORDER BY tx_index, event_index LIMIT 1",
                params![slot, sig, mint, side == 0, t, q],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match m {
            Some((ev, txi)) => {
                tx.execute(
                    "UPDATE canonical_trades SET op_id=?3 WHERE slot=?1 AND tx_index=?4 AND event_index=?2",
                    params![slot, ev, id, txi],
                )?;
                tx.execute(
                    "UPDATE operations SET finality=?2, tx_index=?3, event_index=?4, ord=?5 WHERE op_id=?1",
                    params![id, FIN_VERIFIED, txi, ev, ord_of(slot, txi, ev).context("ord overflow")?],
                )?;
                st.verified += 1;
            }
            None => {
                tx.execute(
                    "UPDATE operations SET finality=?2 WHERE op_id=?1",
                    params![id, FIN_MISMATCH],
                )?;
                tx.execute(
                    "UPDATE token_coverage SET complete=0, reason='finality mismatch' WHERE mint=?1 AND complete=1",
                    [&mint],
                )?;
                st.mismatched += 1;
            }
        }
    }
    st.published = publish(&tx)?;
    tx.commit()?;
    Ok(st)
}

/// Publie les opérations vérifiées non publiées, ordre canonique.
fn publish(tx: &Transaction) -> Result<u64> {
    let mut seq: i64 = tx.query_row("SELECT IFNULL(MAX(pub_seq),0) FROM operations", [], |r| {
        r.get(0)
    })?;
    let rows: Vec<(Vec<u8>, String, String, i64, i64, i64, Option<i64>)> = tx
        .prepare(
            "SELECT op_id,mint,quote_mint,side,quote_raw,ts_ms,usd_micro FROM operations
             WHERE finality=1 AND pub_seq IS NULL ORDER BY ord",
        )?
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    let now = now_ms();
    for (id, mint, quote, side, q, ts, usd) in &rows {
        seq += 1;
        let (b, s) = if *side == 0 { (*q, 0) } else { (0, *q) };
        tx.execute(
            "INSERT INTO token_totals VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(mint,quote_mint) DO UPDATE SET
               buy_raw=buy_raw+excluded.buy_raw, sell_raw=sell_raw+excluded.sell_raw,
               buys=buys+excluded.buys, sells=sells+excluded.sells",
            params![mint, quote, b, s, (*side == 0) as i64, (*side == 1) as i64],
        )?;
        let cum: i64 = tx.query_row(
            "SELECT buy_raw+sell_raw FROM token_totals WHERE mint=?1 AND quote_mint=?2",
            params![mint, quote],
            |r| r.get(0),
        )?;
        let (bu, su) = match (side, usd) {
            (0, Some(u)) => (*u, 0),
            (_, Some(u)) => (0, *u),
            _ => (0, 0),
        };
        tx.execute(
            "INSERT INTO minute_volume VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
             ON CONFLICT(mint,quote_mint,minute) DO UPDATE SET
               buy_raw=buy_raw+excluded.buy_raw, sell_raw=sell_raw+excluded.sell_raw,
               buys=buys+excluded.buys, sells=sells+excluded.sells,
               buy_usd_micro=buy_usd_micro+excluded.buy_usd_micro, sell_usd_micro=sell_usd_micro+excluded.sell_usd_micro,
               usd_missing=usd_missing+excluded.usd_missing",
            params![mint, quote, ts / 60_000, b, s, (*side == 0) as i64, (*side == 1) as i64, bu, su, usd.is_none() as i64],
        )?;
        tx.execute(
            "UPDATE operations SET pub_seq=?2, published_ms=?3, cum_quote_after=?4 WHERE op_id=?1",
            params![id, seq, now, cum],
        )?;
    }
    Ok(rows.len() as u64)
}

/// Une passe : prouve les slots en attente jusqu'à la tête finalisée, dans
/// l'ordre croissant, puis rapproche. S'arrête au premier échec de source
/// (les opérations restent en attente, donc non publiées).
pub fn verify_pass(
    w: &mut Writer,
    src: &mut dyn FinalizedSource,
    max_slots: usize,
) -> Result<VerifyStats> {
    let head = src.finalized_slot()? as i64;
    let slots: Vec<i64> =
        w.db.prepare(
            "SELECT DISTINCT o.slot FROM operations o LEFT JOIN slot_proofs p ON p.slot=o.slot
             WHERE o.finality=?1 AND p.slot IS NULL AND o.slot<=?2 ORDER BY o.slot LIMIT ?3",
        )?
        .query_map(params![FIN_PENDING, head, max_slots as i64], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let mut n = 0;
    let mut err = None;
    for slot in slots {
        match src.finalized_block(slot as u64) {
            Ok(Some(b)) => store_block(w, &b)?,
            Ok(None) => {
                w.db.execute(
                    "INSERT OR REPLACE INTO slot_proofs VALUES(?1,NULL,NULL,?2,0,?3)",
                    params![slot, SLOT_SKIPPED, now_ms()],
                )?;
            }
            Err(e) => {
                err = Some(e);
                break;
            }
        }
        n += 1;
    }
    let mut st = reconcile(w)?;
    st.slots = n;
    w.set_meta("verifier_last_ok_ms", &now_ms().to_string())?;
    if let Some(e) = err {
        w.set_meta("verifier_error", &format!("{e:#}"))?;
        return Err(e);
    }
    w.set_meta("verifier_error", "")?;
    Ok(st)
}

/// Adaptateur RPC : getBlock finalisé puis décodage canonique Pump/PumpSwap.
pub struct RpcSource(pub crate::rpc::Rpc);

impl FinalizedSource for RpcSource {
    fn finalized_slot(&mut self) -> Result<u64> {
        use crate::rpc::BlockSource;
        self.0.finalized_slot()
    }
    fn finalized_block(&mut self, slot: u64) -> Result<Option<FinalizedBlock>> {
        use crate::rpc::BlockSource;
        // Un slot absent de getBlocks sur [slot,slot] est un slot sauté.
        if self.0.slots(slot, slot)?.is_empty() {
            return Ok(None);
        }
        let v = self.0.block(slot)?;
        Ok(Some(crate::decode::block(slot, &v)?))
    }
}
