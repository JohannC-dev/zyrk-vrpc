//! Lecture du sous-ensemble d'IDL Anchor (format 0.30+) utilisé par Pump.

use std::collections::HashMap;

use serde_json::Value;

#[derive(Debug, Clone)]
pub enum Type {
    Bool,
    U8,
    U16,
    U32,
    U64,
    U128,
    I8,
    I16,
    I32,
    I64,
    I128,
    Pubkey,
    String,
    Bytes,
    Vec(Box<Type>),
    Option(Box<Type>),
    Array(Box<Type>, usize),
    Defined(String),
}

#[derive(Debug, Clone)]
pub enum TypeDef {
    Struct(Vec<(String, Type)>),
    /// Variantes : nom et champs (nommés ou positionnels, alors nommés "0", "1"…).
    Enum(Vec<(String, Vec<(String, Type)>)>),
}

#[derive(Debug, Clone)]
pub struct InstructionDef {
    pub name: String,
    pub args: Vec<(String, Type)>,
    pub accounts: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct Idl {
    pub address: String,
    pub instructions: HashMap<[u8; 8], InstructionDef>,
    /// Discriminant -> nom du type de l'event.
    pub events: HashMap<[u8; 8], String>,
    pub types: HashMap<String, TypeDef>,
}

impl Idl {
    pub fn parse(json: &str) -> Result<Self, String> {
        let v: Value = serde_json::from_str(json).map_err(|e| e.to_string())?;
        let address = v["address"].as_str().ok_or("address")?.to_owned();

        let mut instructions = HashMap::new();
        for ix in v["instructions"].as_array().ok_or("instructions")? {
            let name = ix["name"].as_str().ok_or("ix name")?.to_owned();
            let disc = discriminator(&ix["discriminator"])
                .ok_or_else(|| format!("{name}: discriminator"))?;
            let args = ix["args"]
                .as_array()
                .unwrap_or(&vec![])
                .iter()
                .map(|a| {
                    Ok((
                        a["name"].as_str().ok_or("arg name")?.to_owned(),
                        parse_type(&a["type"])?,
                    ))
                })
                .collect::<Result<_, String>>()?;
            let accounts = ix["accounts"]
                .as_array()
                .unwrap_or(&vec![])
                .iter()
                .filter_map(|a| a["name"].as_str().map(str::to_owned))
                .collect();
            instructions.insert(
                disc,
                InstructionDef {
                    name,
                    args,
                    accounts,
                },
            );
        }

        let mut events = HashMap::new();
        for ev in v["events"].as_array().unwrap_or(&vec![]) {
            let name = ev["name"].as_str().ok_or("event name")?.to_owned();
            let disc = discriminator(&ev["discriminator"])
                .ok_or_else(|| format!("{name}: discriminator"))?;
            events.insert(disc, name);
        }

        let mut types = HashMap::new();
        for t in v["types"].as_array().unwrap_or(&vec![]) {
            let name = t["name"].as_str().ok_or("type name")?.to_owned();
            let def = &t["type"];
            let td = match def["kind"].as_str() {
                Some("struct") => TypeDef::Struct(parse_fields(&def["fields"])?),
                Some("enum") => TypeDef::Enum(
                    def["variants"]
                        .as_array()
                        .ok_or("variants")?
                        .iter()
                        .map(|var| {
                            Ok((
                                var["name"].as_str().ok_or("variant")?.to_owned(),
                                parse_fields(&var["fields"])?,
                            ))
                        })
                        .collect::<Result<_, String>>()?,
                ),
                k => return Err(format!("{name}: kind {k:?} non géré")),
            };
            types.insert(name, td);
        }

        Ok(Self {
            address,
            instructions,
            events,
            types,
        })
    }
}

fn discriminator(v: &Value) -> Option<[u8; 8]> {
    let bytes: Vec<u8> = v
        .as_array()?
        .iter()
        .map(|b| b.as_u64().map(|b| b as u8))
        .collect::<Option<_>>()?;
    bytes.try_into().ok()
}

/// Champs nommés `[{name, type}]` ou positionnels `[type, …]` ; absents = aucun champ.
fn parse_fields(v: &Value) -> Result<Vec<(String, Type)>, String> {
    let Some(arr) = v.as_array() else {
        return Ok(vec![]);
    };
    arr.iter()
        .enumerate()
        .map(|(i, f)| match f.get("name").and_then(Value::as_str) {
            Some(name) => Ok((name.to_owned(), parse_type(&f["type"])?)),
            None => Ok((i.to_string(), parse_type(f)?)),
        })
        .collect()
}

fn parse_type(v: &Value) -> Result<Type, String> {
    if let Some(s) = v.as_str() {
        return Ok(match s {
            "bool" => Type::Bool,
            "u8" => Type::U8,
            "u16" => Type::U16,
            "u32" => Type::U32,
            "u64" => Type::U64,
            "u128" => Type::U128,
            "i8" => Type::I8,
            "i16" => Type::I16,
            "i32" => Type::I32,
            "i64" => Type::I64,
            "i128" => Type::I128,
            "pubkey" | "publicKey" => Type::Pubkey,
            "string" => Type::String,
            "bytes" => Type::Bytes,
            other => return Err(format!("type {other} non géré")),
        });
    }
    if let Some(inner) = v.get("vec") {
        return Ok(Type::Vec(Box::new(parse_type(inner)?)));
    }
    if let Some(inner) = v.get("option") {
        return Ok(Type::Option(Box::new(parse_type(inner)?)));
    }
    if let Some(arr) = v.get("array").and_then(Value::as_array) {
        let n = arr.get(1).and_then(Value::as_u64).ok_or("array len")? as usize;
        return Ok(Type::Array(Box::new(parse_type(&arr[0])?), n));
    }
    if let Some(d) = v.get("defined") {
        let name = d
            .get("name")
            .and_then(Value::as_str)
            .or_else(|| d.as_str())
            .ok_or("defined")?;
        return Ok(Type::Defined(name.to_owned()));
    }
    Err(format!("type {v} non géré"))
}
