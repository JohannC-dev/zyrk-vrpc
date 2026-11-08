//! Lecture Borsh guidée par les types de l'IDL, vers du JSON.
//! Les entiers de plus de 53 bits sont rendus en chaînes pour ne pas perdre de précision en JSON.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

use crate::idl::{Type, TypeDef};

pub struct Reader<'a> {
    buf: &'a [u8],
}

const MAX_SAFE_JSON_INT: u64 = (1 << 53) - 1;

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.buf.len() < n {
            return None;
        }
        let (h, t) = self.buf.split_at(n);
        self.buf = t;
        Some(h)
    }

    fn arr<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn len(&mut self) -> Option<usize> {
        Some(u32::from_le_bytes(self.arr()?) as usize)
    }

    pub fn read(&mut self, ty: &Type, types: &HashMap<String, TypeDef>) -> Option<Value> {
        Some(match ty {
            Type::Bool => json!(self.arr::<1>()?[0] != 0),
            Type::U8 => json!(self.arr::<1>()?[0]),
            Type::I8 => json!(self.arr::<1>()?[0] as i8),
            Type::U16 => json!(u16::from_le_bytes(self.arr()?)),
            Type::I16 => json!(i16::from_le_bytes(self.arr()?)),
            Type::U32 => json!(u32::from_le_bytes(self.arr()?)),
            Type::I32 => json!(i32::from_le_bytes(self.arr()?)),
            Type::U64 => uint(u64::from_le_bytes(self.arr()?)),
            Type::I64 => {
                let v = i64::from_le_bytes(self.arr()?);
                if v.unsigned_abs() > MAX_SAFE_JSON_INT {
                    json!(v.to_string())
                } else {
                    json!(v)
                }
            }
            Type::U128 => json!(u128::from_le_bytes(self.arr()?).to_string()),
            Type::I128 => json!(i128::from_le_bytes(self.arr()?).to_string()),
            Type::Pubkey => json!(bs58::encode(self.take(32)?).into_string()),
            Type::String => {
                let n = self.len()?;
                json!(String::from_utf8_lossy(self.take(n)?))
            }
            Type::Bytes => {
                let n = self.len()?;
                json!(hex(self.take(n)?))
            }
            Type::Vec(inner) => {
                let n = self.len()?;
                // Garde-fou contre une longueur aberrante (données mal interprétées).
                if n > self.buf.len() {
                    return None;
                }
                Value::Array(
                    (0..n)
                        .map(|_| self.read(inner, types))
                        .collect::<Option<_>>()?,
                )
            }
            Type::Option(inner) => match self.arr::<1>()?[0] {
                0 => Value::Null,
                1 => self.read(inner, types)?,
                _ => return None,
            },
            Type::Array(inner, n) => {
                if matches!(**inner, Type::U8) {
                    json!(hex(self.take(*n)?))
                } else {
                    Value::Array(
                        (0..*n)
                            .map(|_| self.read(inner, types))
                            .collect::<Option<_>>()?,
                    )
                }
            }
            Type::Defined(name) => match types.get(name)? {
                // Struct à un seul champ positionnel (ex. OptionBool(bool)) : on rend la valeur directement.
                TypeDef::Struct(fields) if fields.len() == 1 && fields[0].0 == "0" => {
                    self.read(&fields[0].1, types)?
                }
                TypeDef::Struct(fields) => self.fields(fields, types)?,
                TypeDef::Enum(variants) => {
                    let idx = self.arr::<1>()?[0] as usize;
                    let (vname, fields) = variants.get(idx)?;
                    if fields.is_empty() {
                        json!(vname)
                    } else {
                        json!({ vname: self.fields(fields, types)? })
                    }
                }
            },
        })
    }

    fn fields(
        &mut self,
        fields: &[(String, Type)],
        types: &HashMap<String, TypeDef>,
    ) -> Option<Value> {
        let mut m = Map::new();
        for (name, ty) in fields {
            m.insert(name.clone(), self.read(ty, types)?);
        }
        Some(Value::Object(m))
    }
}

fn uint(v: u64) -> Value {
    if v > MAX_SAFE_JSON_INT {
        json!(v.to_string())
    } else {
        json!(v)
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
