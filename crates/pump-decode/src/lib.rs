//! Décodage des instructions et events Pump.fun / PumpSwap à partir des IDL Anchor
//! officiels (`idl/`, copiés de pump-fun/pump-public-docs).
//!
//! L'IDL est interprété à l'exécution : suivre une mise à jour de Pump revient à
//! remplacer le fichier JSON.

mod borsh;
mod idl;

use std::collections::HashMap;

use base64::Engine;
use serde_json::{Map, Value};

pub use idl::Idl;

pub const PUMP_FUN: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
pub const PUMP_SWAP: &str = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA";

/// Préfixe des events émis par auto-CPI (`emit_cpi!`) : sha256("anchor:event")[..8].
const EVENT_IX_TAG: [u8; 8] = [0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d];

#[derive(Debug, Clone, PartialEq)]
pub enum Program {
    PumpFun,
    PumpSwap,
}

impl Program {
    pub fn label(&self) -> &'static str {
        match self {
            Program::PumpFun => "pump.fun",
            Program::PumpSwap => "pumpswap",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Instruction {
    pub program: Program,
    pub name: String,
    /// Arguments décodés (objet JSON).
    pub args: Value,
    /// Comptes nommés selon l'IDL (base58).
    pub accounts: Vec<(String, String)>,
    /// Les données s'arrêtaient avant la fin des arguments déclarés
    /// (anciens clients qui n'envoient pas les arguments optionnels récents).
    pub truncated_args: bool,
}

impl Instruction {
    pub fn account(&self, name: &str) -> Option<&str> {
        self.accounts
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, a)| a.as_str())
    }

    /// Mint du token échangé, quel que soit le nom du compte selon la version
    /// (`mint` pour les anciennes instructions pump.fun, `base_mint` pour les v3 et PumpSwap).
    pub fn token_mint(&self) -> Option<&str> {
        self.account("mint").or_else(|| self.account("base_mint"))
    }
}

#[derive(Debug, Clone)]
pub struct Event {
    pub program: Program,
    pub name: String,
    pub fields: Value,
}

pub struct Decoder {
    programs: Vec<(Program, [u8; 32], Idl)>,
}

impl Default for Decoder {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder {
    pub fn new() -> Self {
        let load = |p: Program, json: &str| {
            let idl = Idl::parse(json).expect("IDL embarqué invalide");
            let id = decode_pubkey(&idl.address).expect("adresse IDL");
            (p, id, idl)
        };
        Self {
            programs: vec![
                load(Program::PumpFun, include_str!("../idl/pump.json")),
                load(Program::PumpSwap, include_str!("../idl/pump_amm.json")),
            ],
        }
    }

    pub fn program_of(&self, program_id: &[u8; 32]) -> Option<&Program> {
        self.programs
            .iter()
            .find(|(_, id, _)| id == program_id)
            .map(|(p, _, _)| p)
    }

    pub fn program_ids(&self) -> impl Iterator<Item = (&Program, &[u8; 32])> {
        self.programs.iter().map(|(p, id, _)| (p, id))
    }

    /// Décode une instruction adressée à un programme Pump.
    /// `accounts` : clés des comptes de l'instruction, dans l'ordre (déjà résolues).
    pub fn decode_instruction(
        &self,
        program_id: &[u8; 32],
        data: &[u8],
        accounts: &[[u8; 32]],
    ) -> Option<Instruction> {
        let (program, _, idl) = self.programs.iter().find(|(_, id, _)| id == program_id)?;
        let disc: [u8; 8] = data.get(..8)?.try_into().ok()?;
        let ix = idl.instructions.get(&disc)?;
        let mut r = borsh::Reader::new(&data[8..]);
        let mut args = Map::new();
        let mut truncated_args = false;
        for (name, ty) in &ix.args {
            if r.is_empty() {
                truncated_args = true;
                break;
            }
            match r.read(ty, &idl.types) {
                Some(v) => {
                    args.insert(name.clone(), v);
                }
                None => {
                    truncated_args = true;
                    break;
                }
            }
        }
        // Les comptes au-delà de l'IDL (remaining accounts) sont gardés, numérotés.
        let accounts = accounts
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let name = ix
                    .accounts
                    .get(i)
                    .cloned()
                    .unwrap_or_else(|| format!("remaining_{}", i - ix.accounts.len()));
                (name, bs58::encode(k).into_string())
            })
            .collect();
        Some(Instruction {
            program: program.clone(),
            name: ix.name.clone(),
            args: Value::Object(args),
            accounts,
            truncated_args,
        })
    }

    /// Décode un event à partir de ses octets (discriminant inclus), avec ou sans
    /// le préfixe d'auto-CPI.
    pub fn decode_event(&self, data: &[u8]) -> Option<Event> {
        let data = data.strip_prefix(&EVENT_IX_TAG).unwrap_or(data);
        let disc: [u8; 8] = data.get(..8)?.try_into().ok()?;
        for (program, _, idl) in &self.programs {
            if let Some(ev) = idl.events.get(&disc) {
                let mut r = borsh::Reader::new(&data[8..]);
                let fields = r.read(&idl::Type::Defined(ev.clone()), &idl.types)?;
                return Some(Event {
                    program: program.clone(),
                    name: ev.clone(),
                    fields,
                });
            }
        }
        None
    }

    /// Les deux programmes partagent certains discriminants d'event. Quand l'émetteur
    /// est connu, sélectionner son IDL avant de lire les champs.
    pub fn decode_event_for_program(&self, program_id: &[u8; 32], data: &[u8]) -> Option<Event> {
        let data = data.strip_prefix(&EVENT_IX_TAG).unwrap_or(data);
        let disc: [u8; 8] = data.get(..8)?.try_into().ok()?;
        let (program, _, idl) = self.programs.iter().find(|(_, id, _)| id == program_id)?;
        let name = idl.events.get(&disc)?;
        let fields =
            borsh::Reader::new(&data[8..]).read(&idl::Type::Defined(name.clone()), &idl.types)?;
        Some(Event {
            program: program.clone(),
            name: name.clone(),
            fields,
        })
    }

    /// Décode les events présents dans les logs d'une transaction (`Program data: <base64>`).
    pub fn decode_logs<'a>(&self, logs: impl IntoIterator<Item = &'a str>) -> Vec<Event> {
        logs.into_iter()
            .filter_map(|l| l.strip_prefix("Program data: "))
            .filter_map(|b64| {
                base64::engine::general_purpose::STANDARD
                    .decode(b64.trim())
                    .ok()
            })
            .filter_map(|bytes| self.decode_event(&bytes))
            .collect()
    }

    /// Noms des instructions connues, par programme (diagnostic).
    pub fn instruction_names(&self) -> HashMap<&'static str, Vec<String>> {
        self.programs
            .iter()
            .map(|(p, _, idl)| {
                (
                    p.label(),
                    idl.instructions.values().map(|i| i.name.clone()).collect(),
                )
            })
            .collect()
    }
}

pub fn decode_pubkey(s: &str) -> Option<[u8; 32]> {
    bs58::decode(s).into_vec().ok()?.try_into().ok()
}

#[cfg(test)]
mod tests;
