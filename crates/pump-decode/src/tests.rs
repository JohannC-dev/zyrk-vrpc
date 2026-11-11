//! Tests sur de vraies transactions mainnet (tests/fixtures/transactions.json),
//! récupérées par getTransaction : instructions Pump (directes et internes) et logs.

use serde_json::Value;

use super::*;

fn fixtures() -> Vec<Value> {
    serde_json::from_str(include_str!("../tests/fixtures/transactions.json")).unwrap()
}

fn decode_ix(d: &Decoder, ix: &Value) -> Option<Instruction> {
    let program = decode_pubkey(ix["program"].as_str().unwrap()).unwrap();
    let data = bs58::decode(ix["data"].as_str().unwrap())
        .into_vec()
        .unwrap();
    let accounts: Vec<[u8; 32]> = ix["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| decode_pubkey(a.as_str().unwrap()).unwrap())
        .collect();
    d.decode_instruction(&program, &data, &accounts)
}

#[test]
fn idl_charges() {
    let d = Decoder::new();
    let names = d.instruction_names();
    assert!(names["pump.fun"].iter().any(|n| n == "buy"));
    assert!(names["pumpswap"].iter().any(|n| n == "sell"));
}

#[test]
fn instructions_directes_decodees() {
    let d = Decoder::new();
    let mut n = 0;
    for tx in fixtures() {
        for ix in tx["top_level"].as_array().unwrap() {
            let dec = decode_ix(&d, ix)
                .unwrap_or_else(|| panic!("{}: instruction inconnue", tx["signature"]));
            n += 1;
            if dec.name.starts_with("buy") || dec.name.starts_with("sell") {
                // Les échanges désignent toujours leur mint (pump.fun) ou base_mint (PumpSwap).
                assert!(
                    dec.account("mint").or(dec.account("base_mint")).is_some(),
                    "{dec:?}"
                );
            }
        }
    }
    assert!(n > 0, "aucune instruction directe dans les fixtures");
}

#[test]
fn instructions_internes_decodees() {
    // Appels via routeur (CPI) : les données ne sont pas dans les shreds, mais le décodeur
    // doit savoir les lire quand on les a (getTransaction).
    let d = Decoder::new();
    for tx in fixtures() {
        for ix in tx["inner"].as_array().unwrap() {
            let data = bs58::decode(ix["data"].as_str().unwrap())
                .into_vec()
                .unwrap();
            // Les events émis par auto-CPI passent aussi par des instructions internes.
            if data.starts_with(&EVENT_IX_TAG) {
                assert!(
                    d.decode_event(&data).is_some(),
                    "{}: event CPI inconnu",
                    tx["signature"]
                );
                continue;
            }
            assert!(
                decode_ix(&d, ix).is_some(),
                "{}: instruction interne inconnue",
                tx["signature"]
            );
        }
    }
}

#[test]
fn events_des_logs() {
    let d = Decoder::new();
    let mut trades = 0;
    for tx in fixtures() {
        let logs: Vec<&str> = tx["logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        for ev in d.decode_logs(logs.iter().copied()) {
            match ev.name.as_str() {
                "TradeEvent" => {
                    trades += 1;
                    assert!(
                        ev.fields["mint"].is_string() && ev.fields["is_buy"].is_boolean(),
                        "{:?}",
                        ev.fields
                    );
                }
                "BuyEvent" | "SellEvent" => {
                    trades += 1;
                    assert!(ev.fields["pool"].is_string(), "{:?}", ev.fields);
                }
                _ => {}
            }
        }
    }
    assert!(trades > 0, "aucun event d'échange trouvé dans les logs");
}
