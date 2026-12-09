//! Parameters of the extended query protocol (DESIGN r15): `$n` in a
//! statement is replaced by a literal when the statement is bound. A text
//! value becomes a string literal, which takes its type from the context
//! as PostgreSQL's unknown-typed literals do; a parameter whose type the
//! client declared is cast to that type.

use std::ops::ControlFlow;

use sqlparser::ast;

use super::binder::parse_expr;
use super::datum::{format_float8, format_timestamp};
use super::error::{Result, SqlError, code};
use crate::types::{DataType, Numeric};

/// A parameter's declared type (from Parse), as far as it maps to ours.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamType {
    /// Not given (OID 0) or a type without an equivalent: the value is an
    /// unknown-typed literal.
    Unknown,
    Known(DataType),
    /// int2 and float4: decoded from binary, cast to int4 / float8.
    Int2,
    Float4,
}

impl ParamType {
    pub fn from_oid(oid: u32) -> Self {
        match oid {
            16 => ParamType::Known(DataType::Bool),
            20 => ParamType::Known(DataType::Int8),
            21 => ParamType::Int2,
            23 => ParamType::Known(DataType::Int4),
            25 => ParamType::Known(DataType::Text),
            700 => ParamType::Float4,
            701 => ParamType::Known(DataType::Float8),
            1043 => ParamType::Known(DataType::Varchar(None)),
            1114 => ParamType::Known(DataType::Timestamp),
            1700 => ParamType::Known(DataType::Numeric(None)),
            _ => ParamType::Unknown,
        }
    }

    /// The type the value is cast to, if any.
    fn cast_to(self) -> Option<DataType> {
        match self {
            ParamType::Unknown => None,
            ParamType::Known(DataType::Varchar(_)) => Some(DataType::Text),
            ParamType::Known(t) => Some(t),
            ParamType::Int2 => Some(DataType::Int4),
            ParamType::Float4 => Some(DataType::Float8),
        }
    }
}

/// The number of parameters a statement uses (its highest `$n`).
pub fn param_count(stmt: &ast::Statement) -> Result<usize> {
    let mut max = 0usize;
    let mut bad = None;
    let _ = ast::visit_expressions(stmt, |e| {
        if let ast::Expr::Value(v) = e
            && let ast::Value::Placeholder(p) = &v.value
        {
            match placeholder_index(p) {
                Some(n) => max = max.max(n),
                None => {
                    bad = Some(p.clone());
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    });
    match bad {
        Some(p) => Err(SqlError::new(
            code::SYNTAX_ERROR,
            format!("syntax error at or near \"{p}\""),
        )),
        None => Ok(max),
    }
}

/// `$3` → 3.
fn placeholder_index(p: &str) -> Option<usize> {
    p.strip_prefix('$')?.parse().ok().filter(|&n| n > 0)
}

/// Decodes a binary-format parameter into its text form.
pub fn decode_binary(ty: ParamType, b: &[u8]) -> Result<String> {
    let bad = || {
        SqlError::new(
            code::INVALID_BINARY_REPRESENTATION,
            "incorrect binary data format in bind parameter",
        )
    };
    let fixed = |n: usize| -> Result<&[u8]> { (b.len() == n).then_some(b).ok_or_else(bad) };
    Ok(match ty {
        ParamType::Int2 => i16::from_be_bytes(fixed(2)?.try_into().map_err(|_| bad())?).to_string(),
        ParamType::Float4 => {
            let f = f32::from_be_bytes(fixed(4)?.try_into().map_err(|_| bad())?);
            format_float8(f64::from(f))
        }
        ParamType::Known(DataType::Int4) => {
            i32::from_be_bytes(fixed(4)?.try_into().map_err(|_| bad())?).to_string()
        }
        ParamType::Known(DataType::Int8) => {
            i64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?).to_string()
        }
        ParamType::Known(DataType::Float8) => {
            format_float8(f64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?))
        }
        ParamType::Known(DataType::Bool) => match fixed(1)?[0] {
            0 => "f".to_owned(),
            _ => "t".to_owned(),
        },
        ParamType::Known(DataType::Timestamp) => {
            format_timestamp(i64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?))
        }
        ParamType::Known(DataType::Numeric(_)) => {
            Numeric::from_binary(b).ok_or_else(bad)?.to_string()
        }
        ParamType::Known(DataType::Text | DataType::Varchar(_)) => String::from_utf8(b.to_vec())
            .map_err(|_| {
                SqlError::new(
                    code::CHARACTER_NOT_IN_REPERTOIRE,
                    "invalid byte sequence for encoding \"UTF8\"",
                )
            })?,
        ParamType::Unknown => {
            return Err(SqlError::unsupported(
                "binary format for a parameter of unspecified type",
            ));
        }
    })
}

/// `stmt` with `$n` replaced by `values[n - 1]` (`None`: NULL), each of
/// type `types[n - 1]` (missing entries are unknown).
pub fn substitute(
    stmt: &ast::Statement,
    values: &[Option<String>],
    types: &[ParamType],
) -> Result<ast::Statement> {
    let mut out = stmt.clone();
    let mut exprs = Vec::with_capacity(values.len());
    for (i, v) in values.iter().enumerate() {
        let ty = types.get(i).copied().unwrap_or(ParamType::Unknown);
        let lit = match v {
            None => "NULL".to_owned(),
            Some(s) => quote(s),
        };
        let text = match ty.cast_to() {
            Some(t) => format!("CAST({lit} AS {t})"),
            None => lit,
        };
        exprs.push(parse_expr(&text)?);
    }
    let mut err = None;
    let _ = ast::visit_expressions_mut(&mut out, |e| {
        if let ast::Expr::Value(v) = e
            && let ast::Value::Placeholder(p) = &v.value
        {
            match placeholder_index(p).and_then(|n| exprs.get(n - 1)) {
                Some(x) => *e = ast::Expr::Nested(Box::new(x.clone())),
                None => {
                    err = Some(SqlError::new(
                        code::UNDEFINED_PARAMETER,
                        format!("there is no parameter {p}"),
                    ));
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    });
    match err {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

/// A standard SQL string literal.
fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::session::parse;

    fn one(sql: &str) -> ast::Statement {
        parse(sql).unwrap().remove(0)
    }

    #[test]
    fn counts_and_substitutes() {
        let s = one("SELECT a FROM t WHERE a = $1 AND b IN ($3, $1)");
        assert_eq!(param_count(&s).unwrap(), 3);
        let out = substitute(
            &s,
            &[Some("it's".into()), None, Some("7".into())],
            &[
                ParamType::Unknown,
                ParamType::Unknown,
                ParamType::from_oid(23),
            ],
        )
        .unwrap();
        assert_eq!(
            out.to_string(),
            "SELECT a FROM t WHERE a = ('it''s') AND b IN ((CAST('7' AS INTEGER)), ('it''s'))"
        );
        assert_eq!(
            substitute(&s, &[Some("1".into())], &[]).unwrap_err().code,
            code::UNDEFINED_PARAMETER
        );
        assert_eq!(param_count(&one("SELECT 1")).unwrap(), 0);
        assert!(parse("SELECT ?").is_err());
    }

    #[test]
    fn binary_parameters() {
        let t = ParamType::from_oid;
        assert_eq!(decode_binary(t(23), &(-5i32).to_be_bytes()).unwrap(), "-5");
        assert_eq!(
            decode_binary(t(20), &(1i64 << 40).to_be_bytes()).unwrap(),
            "1099511627776"
        );
        assert_eq!(decode_binary(t(21), &7i16.to_be_bytes()).unwrap(), "7");
        assert_eq!(decode_binary(t(701), &0.5f64.to_be_bytes()).unwrap(), "0.5");
        assert_eq!(
            decode_binary(t(700), &0.25f32.to_be_bytes()).unwrap(),
            "0.25"
        );
        assert_eq!(decode_binary(t(16), &[1]).unwrap(), "t");
        let num = [0, 2, 0, 0, 0x40, 0, 0, 4, 0x04, 0xD2, 0x16, 0x2E];
        assert_eq!(decode_binary(t(1700), &num).unwrap(), "-1234.5678");
        assert_eq!(
            decode_binary(t(1700), &num[..10]).unwrap_err().code,
            "22P03"
        );
        assert_eq!(decode_binary(t(25), "héllo".as_bytes()).unwrap(), "héllo");
        assert_eq!(
            decode_binary(t(1114), &0i64.to_be_bytes()).unwrap(),
            "2000-01-01 00:00:00"
        );
        assert_eq!(
            decode_binary(t(23), &[0, 1]).unwrap_err().code,
            code::INVALID_BINARY_REPRESENTATION
        );
        assert_eq!(
            decode_binary(t(0), b"x").unwrap_err().code,
            code::FEATURE_NOT_SUPPORTED
        );
    }
}
