//! Affiche le décodage des fixtures : `cargo run --example dump [fichier.json]`.
use pump_decode::{Decoder, decode_pubkey};
use serde_json::Value;

fn main() {
    let path = std::env::args()
        .nth(1)
        .unwrap_or("tests/fixtures/transactions.json".into());
    let txs: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let d = Decoder::new();
    for tx in txs {
        println!(
            "== {} slot {}",
            &tx["signature"].as_str().unwrap()[..16],
            tx["slot"]
        );
        for (kind, list) in [("direct", &tx["top_level"]), ("cpi", &tx["inner"])] {
            for ix in list.as_array().unwrap() {
                let data = bs58::decode(ix["data"].as_str().unwrap())
                    .into_vec()
                    .unwrap();
                let accs: Vec<[u8; 32]> = ix["accounts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|a| decode_pubkey(a.as_str().unwrap()).unwrap())
                    .collect();
                if let Some(i) = d.decode_instruction(
                    &decode_pubkey(ix["program"].as_str().unwrap()).unwrap(),
                    &data,
                    &accs,
                ) {
                    let mint = i.account("mint").or(i.account("base_mint")).unwrap_or("-");
                    println!(
                        "  [{kind}] {} {} args={} mint={mint}{}",
                        i.program.label(),
                        i.name,
                        i.args,
                        if i.truncated_args {
                            " (args tronqués)"
                        } else {
                            ""
                        }
                    );
                }
            }
        }
        let logs: Vec<&str> = tx["logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        for ev in d.decode_logs(logs) {
            println!("  [event] {} {}", ev.name, ev.fields);
        }
    }
}
