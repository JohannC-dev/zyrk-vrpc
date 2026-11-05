use anyhow::Result;
use serde_json::{Value, json};
use std::collections::HashMap;
use token_history::model::{FinalizedBlock, Instrument, Trade};
use token_history::serve::{
    db::{Writer, open_read},
    finality::{FinalizedSource, verify_pass},
    http::{HttpConfig, parse_query, route, route_with_budget},
    ops::{Origin, SOL_MINT},
    query::{self, Params},
};

const MINT: &str = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E";
const BUYER: &str = "Ffhmu4ax9KhXoRqLEh4D754XwbpbGtuzCrwZssegrtHe";
const SELLER: &str = "33sv94hs6bmXTs6eE3tumf9BnuGUDVTu65SG3x4vdUk3";
const HASH: &str = "5CeDYrzArdSpoDZ5oCcSje5CeUoH449CzaoEdi3fqCvM";

fn example() -> Value {
    let d: Value = serde_json::from_str(
        &std::fs::read_to_string("audits/pumpapi/examples-2026-10-14-00.json").unwrap(),
    )
    .unwrap();
    d["multiple_breakdown"].clone()
}

/// Ligne synthétique d'un achat simple, signature et slot paramétrables.
fn buy_row(sig: &str, slot: i64, ts: i64, sol: &str, trader: &str) -> Value {
    let mut r = example();
    r["signature"] = sig.into();
    r["block"] = slot.into();
    r["timestamp"] = ts.into();
    r["breakdown"] = json!([{"action":"buy","quoteAmount": serde_json::from_str::<Value>(sol).unwrap(),
        "tokenAmount": serde_json::from_str::<Value>("1000.5").unwrap(), "trader": trader}]);
    r
}

fn trade(sig: &str, tx: u32, ev: u32, buy: bool, base: u64, quote: u64) -> Trade {
    Trade {
        tx_index: tx,
        event_index: ev,
        signature: sig.into(),
        instrument: Instrument {
            program: "pump-amm".into(),
            pool: "p".into(),
            mint: MINT.into(),
            quote: SOL_MINT.into(),
            base_decimals: 6,
            quote_decimals: 9,
        },
        buy,
        base_raw: base,
        quote_raw: quote,
    }
}

struct Fake {
    head: u64,
    blocks: HashMap<u64, Vec<Trade>>,
    calls: u64,
}
impl FinalizedSource for Fake {
    fn finalized_slot(&mut self) -> Result<u64> {
        Ok(self.head)
    }
    fn finalized_block(&mut self, slot: u64) -> Result<Option<FinalizedBlock>> {
        self.calls += 1;
        Ok(self.blocks.get(&slot).map(|t| FinalizedBlock {
            slot,
            parent_slot: slot - 1,
            hash: HASH.into(),
            parent_hash: HASH.into(),
            time: 0,
            trades: t.clone(),
        }))
    }
}

fn p(q: &str) -> Params {
    parse_query(q)
}

#[test]
fn end_to_end_finality_cursor_volume_signals() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    assert!(Writer::open(dir.path()).is_err(), "single writer lock");

    let ex = example();
    let sig = ex["signature"].as_str().unwrap().to_owned();
    let slot = ex["block"].as_i64().unwrap();
    let ts0 = ex["timestamp"].as_i64().unwrap();
    // token créé dans notre couverture
    let mut create = ex.clone();
    create["action"] = "create".into();
    create["breakdown"] = json!([]);
    create["signature"] = "createSig".into();
    w.ingest_rows([&create], Origin::Live, None)?;
    let st = w.ingest_rows([&ex], Origin::Live, None)?;
    assert_eq!(st.ops_new, 2);
    // réimport (réparation d'heure) : aucune duplication
    let mut again = ex.clone();
    again["_archiveLine"] = 7.into();
    assert_eq!(w.ingest_rows([&again], Origin::Catchup, None)?.ops_dup, 2);

    let rows: Vec<Value> = (0..5)
        .map(|i| {
            buy_row(
                &format!("s{i}"),
                slot + 1 + i,
                ts0 + 1000 * (i + 1),
                "0.5",
                BUYER,
            )
        })
        .collect();
    w.ingest_rows(rows.iter(), Origin::Live, None)?;
    // une opération que la chaîne ne confirme pas
    let bad = buy_row("forged", slot + 2, ts0 + 2500, "9", BUYER);
    w.ingest_rows([&bad], Origin::Live, None)?;

    // Avant vérification : rien n'est publié.
    let db = open_read(&w.path)?;
    let r = query::token_operations(
        &db,
        MINT,
        &p(&format!(
            "since_ms={}&until_ms={}&allow_partial=1",
            ts0 - 1,
            ts0 + 10_000
        )),
    )?;
    assert_eq!(r["items"].as_array().unwrap().len(), 0);

    let mut blocks = HashMap::new();
    // breakdown fournisseur dans l'ordre achat puis vente ; la chaîne met la vente d'abord.
    blocks.insert(
        slot as u64,
        vec![
            trade(&sig, 3, 0, false, 5_629_842_680_858, 5_650_000_000),
            trade(&sig, 3, 1, true, 5_657_486_472_431, 5_677_595_567),
            trade("unseen-by-provider", 4, 2, true, 1, 1),
        ],
    );
    for i in 0..5u64 {
        blocks.insert(
            slot as u64 + 1 + i,
            vec![trade(
                &format!("s{i}"),
                0,
                0,
                true,
                1_000_500_000,
                500_000_000,
            )],
        );
    }
    let mut src = Fake {
        head: slot as u64 + 3,
        blocks,
        calls: 0,
    };
    let s1 = verify_pass(&mut w, &mut src, 100)?;
    assert_eq!(
        s1.published, 5,
        "slots au-delà de la tête finalisée restent en attente"
    );
    assert_eq!(s1.mismatched, 1);
    src.head = slot as u64 + 10;
    let s2 = verify_pass(&mut w, &mut src, 100)?;
    assert_eq!(s2.published, 2);

    // Historique token : ordre canonique (vente ev0 avant achat ev1), curseur.
    let base = format!("since_ms={}&until_ms={}", ts0 - 1, ts0 + 10_000);
    let e = query::token_operations(&db, MINT, &p(&base)).unwrap_err();
    assert!(
        e.to_string().contains("409"),
        "fenêtre avec rejet de finalité => partiel opt-in"
    );
    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let q = match &cursor {
            Some(c) => format!("{base}&allow_partial=true&limit=2&cursor={c}"),
            None => format!("{base}&allow_partial=true&limit=2"),
        };
        let r = query::token_operations(&db, MINT, &p(&q))?;
        assert_eq!(r["partial"], true);
        for it in r["items"].as_array().unwrap() {
            seen.push((
                it["side"].as_str().unwrap().to_owned(),
                it["id"].as_str().unwrap().to_owned(),
            ));
        }
        match r["nextCursor"].as_str() {
            Some(c) => cursor = Some(c.to_owned()),
            None => break,
        }
    }
    assert_eq!(seen.len(), 7);
    assert_eq!(seen[0].0, "sell");
    assert_eq!(seen[1].0, "buy");

    // Achats wallet : chaque opération, pas de dédup par token.
    let r = query::wallet_buys(&db, BUYER, &p(&format!("{base}&allow_partial=1&limit=100")))?;
    assert_eq!(r["items"].as_array().unwrap().len(), 6);
    let r = query::wallet_buys(&db, SELLER, &p(&format!("{base}&allow_partial=1")))?;
    assert_eq!(r["items"].as_array().unwrap().len(), 0);
    let r = query::wallet_operations(&db, SELLER, &p(&format!("{base}&allow_partial=1")))?;
    assert_eq!(r["items"].as_array().unwrap().len(), 1);
    assert_eq!(r["items"][0]["side"], "sell");
    assert_eq!(r["items"][0]["trader"], SELLER);

    // Recherche par volume : brut achats+ventes, jamais le net top-level.
    let m0 = (ts0 / 60_000) * 60;
    let r = query::volume_search(
        &db,
        &p(&format!("since={}&until={}&allow_partial=1", m0, m0 + 120)),
    )?;
    let it = &r["items"][0];
    assert_eq!(it["mint"], MINT);
    assert_eq!(it["buyVolume"], "8.177595567");
    assert_eq!(it["sellVolume"], "5.65");
    assert_eq!(it["volume"], "13.827595567");
    let r = query::volume_search(
        &db,
        &p(&format!(
            "since={}&until={}&allow_partial=1&min=100",
            m0,
            m0 + 120
        )),
    )?;
    assert_eq!(r["items"].as_array().unwrap().len(), 0);
    assert!(
        query::volume_search(&db, &p("since=61&until=120")).is_err(),
        "bornes minute"
    );
    // USD : aucune valorisation disponible sur cet exemple => partiel explicite
    let r = query::volume_search(
        &db,
        &p(&format!(
            "since={}&until={}&allow_partial=1&currency=USD",
            m0,
            m0 + 120
        )),
    )?;
    assert_eq!(r["coverage"]["complete"], false);

    // Cumul depuis création + flux d'événements.
    let t = query::token_totals(&db, MINT, &p(""))?;
    assert_eq!(t["cumulativeRaw"], "13827595567");
    assert_eq!(
        t["sinceCreation"]["complete"], false,
        "rejet de finalité => cumul incomplet"
    );
    let ev = query::events(&db, 0, 100, 3_600_000_000_000)?;
    let items = ev["items"].as_array().unwrap();
    assert_eq!(items.len(), 7);
    assert!(
        items
            .windows(2)
            .all(|w| w[0]["publishSeq"].as_i64() < w[1]["publishSeq"].as_i64())
    );
    assert_eq!(ev["contract"], 1);

    // Purge : opérations supprimées, cumul conservé.
    let far = ts0 + 40 * 86_400_000;
    w.purge(30, far)?;
    let t2 = query::token_totals(&db, MINT, &p(""))?;
    assert_eq!(t2["cumulativeRaw"], "13827595567");
    let r = query::token_operations(&db, MINT, &p(&format!("{base}&allow_partial=1")))?;
    assert_eq!(r["items"].as_array().unwrap().len(), 0);
    assert_eq!(r["coverage"]["beforeRetention"], true);

    // Routage HTTP et readiness.
    let cfg = HttpConfig {
        db_path: w.path.clone(),
        token: "x".repeat(32),
        threads: 1,
        heartbeat_max_ms: 15_000,
        signal_max_lag_ms: 1,
    };
    let (s, b) = route(&db, &cfg, false, "/health/ready", &p(""));
    assert_eq!(s, 503, "pas de heartbeat écrivain => pas prêt: {b}");
    w.set_meta(
        "writer_heartbeat_ms",
        &token_history::serve::db::now_ms().to_string(),
    )?;
    assert_eq!(route(&db, &cfg, false, "/health/ready", &p("")).0, 200);
    assert_eq!(
        route(&db, &cfg, true, "/health/ready", &p("")).0,
        503,
        "drainage"
    );
    assert_eq!(
        route(
            &db,
            &cfg,
            false,
            "/internal/v1/volume/search",
            &p("since=1")
        )
        .0,
        400
    );
    assert_eq!(route(&db, &cfg, false, "/nope", &p("")).0, 404);
    Ok(())
}

#[test]
fn creation_covered_token_is_complete_and_gap_breaks_it() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    let mut create = example();
    create["action"] = "create".into();
    create["breakdown"] = json!([]);
    w.ingest_rows([&create], Origin::Live, None)?;
    let row = buy_row(
        "only",
        10,
        create["timestamp"].as_i64().unwrap() + 5,
        "1",
        BUYER,
    );
    w.ingest_rows([&row], Origin::Live, None)?;
    let mut src = Fake {
        head: 100,
        blocks: HashMap::from([(
            10,
            vec![trade("only", 0, 0, true, 1_000_500_000, 1_000_000_000)],
        )]),
        calls: 0,
    };
    verify_pass(&mut w, &mut src, 10)?;
    let db = open_read(&w.path)?;
    let t = query::token_totals(&db, MINT, &p(""))?;
    assert_eq!(t["sinceCreation"]["complete"], true);
    assert_eq!(t["cumulativeRaw"], "1000000000");
    let ev = query::events(&db, 0, 10, 3_600_000_000_000)?;
    assert_eq!(ev["items"][0]["sinceCreationComplete"], true);
    // événement collecté en rattrapage => jamais éligible aux signaux globaux
    assert_eq!(
        query::events(&db, 0, 10, -1)?["items"][0]["signalEligible"],
        false
    );
    w.record_gap(0, i64::MAX, "test", "unit")?;
    assert_eq!(
        query::token_totals(&db, MINT, &p(""))?["sinceCreation"]["complete"],
        false
    );
    // un slot déjà prouvé n'est pas redemandé
    let calls = src.calls;
    verify_pass(&mut w, &mut src, 10)?;
    assert_eq!(src.calls, calls);
    Ok(())
}

#[test]
fn backup_and_schema_guard() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let w = Writer::open(dir.path())?;
    let to = dir.path().join("b.sqlite");
    // à chaud, écrivain ouvert
    token_history::serve::db::backup(&w.path, &to)?;
    let b = rusqlite::Connection::open(&to)?;
    assert_eq!(
        b.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?,
        token_history::serve::db::SCHEMA_VERSION
    );
    // Une base d'un schéma futur refuse un binaire plus ancien (rollback image != données).
    w.db.pragma_update(None, "user_version", 99)?;
    drop(w);
    assert!(Writer::open(dir.path()).is_err());
    Ok(())
}

#[test]
fn packed2_roundtrips_provider_price_fields() -> Result<()> {
    let mut r = example();
    for k in token_history::pumpapi::OMIT_V2 {
        r.as_object_mut().unwrap().remove(*k);
    }
    r["priceSol"] = serde_json::from_str("9.927296813145536e-07")?;
    r["priceUsd"] = serde_json::from_str("0.00017338")?;
    let (red, sig) = token_history::history::reduce(r.clone())?;
    let enc = token_history::packed2::encode_with(&[red], &mut |_| None)?;
    let back = token_history::packed2::decode_with(&enc, &|_| anyhow::bail!("no dict"))?;
    assert_eq!(token_history::history::expand(back[0].clone(), &sig)?, r);
    Ok(())
}

/// Bloc finalisé réel (tx 889 seule) vs exemple PumpAPI : pool PumpSwap
/// inversé (WSOL en base) ; montants exacts identiques après orientation.
#[test]
fn real_finalized_block_matches_pumpapi_example() -> Result<()> {
    let v: Value = serde_json::from_str(&std::fs::read_to_string(
        "tests/fixtures/mainnet-456631810-tx889.json",
    )?)?;
    let b = token_history::decode::block(456631810, &v["result"])?;
    struct One(FinalizedBlock);
    impl FinalizedSource for One {
        fn finalized_slot(&mut self) -> Result<u64> {
            Ok(self.0.slot)
        }
        fn finalized_block(&mut self, s: u64) -> Result<Option<FinalizedBlock>> {
            Ok((s == self.0.slot).then(|| self.0.clone()))
        }
    }
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    w.ingest_rows([&example()], Origin::Catchup, None)?;
    let st = verify_pass(&mut w, &mut One(b), 10)?;
    assert_eq!((st.verified, st.mismatched, st.published), (2, 0, 2));
    Ok(())
}

#[test]
fn canonical_identity_and_missing_coverage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    let row = buy_row("identity", 100, 120_000, "1", BUYER);
    w.ingest_rows([&row], Origin::Live, None)?;
    let mut wrong = trade("identity", 0, 0, true, 1_000_500_000, 1_000_000_000);
    wrong.instrument.quote = token_history::serve::ops::USDC_MINT.into();
    let mut src = Fake {
        head: 100,
        blocks: HashMap::from([(100, vec![wrong])]),
        calls: 0,
    };
    verify_pass(&mut w, &mut src, 1)?;
    assert_eq!(
        query::events(&w.db, 0, 100, 1000)?["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    let c = serde_json::to_value(query::coverage(
        &w.db,
        0,
        200_000,
        query::Scope::Mint(MINT),
    )?)?;
    assert_eq!(c["complete"], false);
    assert_eq!(c["missingCanonicalOperations"], 1);
    assert_eq!(
        query::token_totals(&w.db, MINT, &p(""))?["sinceCreation"]["complete"],
        false
    );
    Ok(())
}

#[test]
fn usd_coverage_is_independent_of_filters_and_cursor() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let w = Writer::open(dir.path())?;
    w.db.execute(
        "INSERT INTO minute_volume VALUES(?1,?2,1,0,1,0,1,0,0,1)",
        rusqlite::params![MINT, SOL_MINT],
    )?;
    let result = query::volume_search(
        &w.db,
        &p("since=60&until=120&currency=USD&min=1&allow_partial=true"),
    )?;
    assert_eq!(result["items"].as_array().unwrap().len(), 0);
    assert_eq!(result["partial"], true);
    assert_eq!(result["coverage"]["usdUnvaluedOperations"], 1);
    Ok(())
}

#[test]
fn publication_head_survives_retention() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    w.db.execute(
        "UPDATE meta SET value='7' WHERE key='publication_high_water'",
        [],
    )?;
    w.purge(1, 200_000_000)?;
    assert_eq!(query::events(&w.db, 7, 10, 1000)?["headSeq"], 7);
    assert_eq!(query::events(&w.db, 7, 10, 1000)?["oldestSeq"], 8);
    Ok(())
}

#[test]
fn hosted_query_budget_bounds_scans_even_when_the_result_is_small() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let writer = Writer::open(dir.path())?;
    writer.db.execute(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<10000)
         INSERT INTO minute_volume SELECT ?1,?2,x,1,0,1,0,0,0,0 FROM n",
        rusqlite::params![MINT, SOL_MINT],
    )?;
    let cfg = HttpConfig {
        db_path: dir.path().join("serve.sqlite"),
        token: "test".into(),
        threads: 1,
        heartbeat_max_ms: 1000,
        signal_max_lag_ms: 1000,
    };
    let params = p("since=60&until=600060&allow_partial=true");
    let (status, body) = route_with_budget(
        &writer.db,
        &cfg,
        false,
        "/internal/v1/volume/search",
        &params,
        1000,
    );
    assert_eq!(status, 429);
    assert_eq!(body["error"], "query_work_limit");
    assert!(body["queryCost"]["sqliteSteps"].as_u64().unwrap() >= 1000);
    let (status, body) = route(
        &writer.db,
        &cfg,
        false,
        "/internal/v1/volume/search",
        &params,
    );
    assert_eq!(status, 200);
    assert_eq!(body["items"].as_array().unwrap().len(), 1);
    Ok(())
}
