//! NUMERIC: arbitrary-precision decimal numbers, PostgreSQL-compatible.
//!
//! The representation follows PostgreSQL's `NumericVar`: a sign, a weight
//! and an array of base-10000 digits, plus the display scale (`dscale`, the
//! number of decimal digits printed after the point). Digits are kept
//! normalized (no leading or trailing zero digits), so two equal values have
//! the same digits and weight; only `dscale` may differ (`1.0 = 1.00`).
//!
//! Arithmetic converts to an internal (magnitude, decimal exponent) form and
//! is exact except where PostgreSQL rounds: division rounds to the scale
//! chosen by PostgreSQL's `select_div_scale`, and products whose scale
//! exceeds the storage limit are rounded to it. Rounding is half away from
//! zero, as in PostgreSQL.
//!
//! On-disk payload (inside a varlena): PostgreSQL's long format, little
//! endian — `u16 sign|dscale`, `i16 weight`, then `u16` digits. NaN and the
//! infinities are the header word alone.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

/// Base of one digit.
const NBASE: u32 = 10_000;
/// Decimal digits per base-10000 digit.
const DEC_DIGITS: i32 = 4;

/// Maximum precision in a `NUMERIC(p, s)` type modifier.
pub const MAX_PRECISION: i32 = 1000;
/// Scale bounds in a `NUMERIC(p, s)` type modifier (PostgreSQL 15+).
pub const MIN_SCALE: i32 = -1000;
pub const MAX_SCALE: i32 = 1000;
/// Largest display scale chosen for computed results.
const MAX_DISPLAY_SCALE: i32 = 1000;
/// Division keeps at least this many significant digits.
const MIN_SIG_DIGITS: i32 = 16;
/// Largest storable display scale (14 bits of the header word).
pub const DSCALE_MAX: i32 = 0x3FFF;

const SIGN_POS: u16 = 0x0000;
const SIGN_NEG: u16 = 0x4000;
const SIGN_NAN: u16 = 0xC000;
const SIGN_PINF: u16 = 0xD000;
const SIGN_NINF: u16 = 0xF000;
const SIGN_MASK: u16 = 0xC000;
const SPECIAL_MASK: u16 = 0xF000;
const DSCALE_MASK: u16 = 0x3FFF;

/// Errors from NUMERIC operations. Messages match PostgreSQL's.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NumericError {
    #[error("invalid input syntax for type numeric: \"{0}\"")]
    InvalidSyntax(String),

    /// Weight or display scale outside the storage format (22003).
    #[error("value overflows numeric format")]
    Overflow,

    /// The value does not fit `NUMERIC(precision, scale)` (22003).
    #[error("numeric field overflow")]
    FieldOverflow { precision: i32, scale: i32 },

    /// An infinity assigned to a `NUMERIC(p, s)` column (22003).
    #[error("numeric field overflow")]
    FieldInfinity { precision: i32, scale: i32 },

    #[error("division by zero")]
    DivisionByZero,

    #[error("corrupt numeric value: {0}")]
    Corrupt(&'static str),
}

impl NumericError {
    /// PostgreSQL's DETAIL line, where it has one.
    pub fn detail(&self) -> Option<String> {
        match *self {
            NumericError::FieldOverflow { precision, scale } => {
                let max = precision - scale;
                Some(format!(
                    "A field with precision {precision}, scale {scale} must round to an absolute value less than {}.",
                    if max == 0 {
                        "1".to_owned()
                    } else {
                        format!("10^{max}")
                    }
                ))
            }
            NumericError::FieldInfinity { precision, scale } => Some(format!(
                "A field with precision {precision}, scale {scale} cannot hold an infinite value."
            )),
            _ => None,
        }
    }
}

/// Why a NUMERIC could not be converted to an integer type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToIntError {
    NaN,
    Infinity,
    OutOfRange,
}

/// Result alias for this module.
pub type Result<T> = std::result::Result<T, NumericError>;

/// A NUMERIC value.
#[derive(Debug, Clone)]
pub enum Numeric {
    NaN,
    PosInf,
    NegInf,
    Finite(Finite),
}

/// A finite NUMERIC: `±0.digits × 10000^(weight + 1)`, shown with `dscale`
/// digits after the decimal point. Zero has no digits, weight 0 and is
/// never negative.
#[derive(Debug, Clone)]
pub struct Finite {
    neg: bool,
    weight: i32,
    dscale: i32,
    digits: Vec<u16>,
}

impl Numeric {
    /// Zero with display scale 0.
    pub fn zero() -> Numeric {
        Numeric::Finite(Finite {
            neg: false,
            weight: 0,
            dscale: 0,
            digits: Vec::new(),
        })
    }

    pub fn is_nan(&self) -> bool {
        matches!(self, Numeric::NaN)
    }

    pub fn is_finite(&self) -> bool {
        matches!(self, Numeric::Finite(_))
    }

    /// Display scale (0 for the special values).
    pub fn dscale(&self) -> i32 {
        match self {
            Numeric::Finite(f) => f.dscale,
            _ => 0,
        }
    }

    /// -1, 0 or 1; NaN gives 0 (callers handle NaN first).
    fn sign(&self) -> i32 {
        match self {
            Numeric::NaN => 0,
            Numeric::PosInf => 1,
            Numeric::NegInf => -1,
            Numeric::Finite(f) if f.digits.is_empty() => 0,
            Numeric::Finite(f) if f.neg => -1,
            Numeric::Finite(_) => 1,
        }
    }

    // ----- conversions --------------------------------------------------

    pub fn from_i64(v: i64) -> Numeric {
        let mut mag = Big::from_u128(u128::from(v.unsigned_abs()));
        mag.trim();
        Dec {
            neg: v < 0,
            mag,
            exp: 0,
        }
        .into_numeric(0)
        .unwrap_or_else(|_| Numeric::zero()) // i64 always fits
    }

    /// Rounds to an integer (half away from zero) and returns it if it fits
    /// in an `i64`. Callers check narrower ranges themselves.
    pub fn to_i64(&self) -> std::result::Result<i64, ToIntError> {
        let f = match self {
            Numeric::NaN => return Err(ToIntError::NaN),
            Numeric::PosInf | Numeric::NegInf => return Err(ToIntError::Infinity),
            Numeric::Finite(f) => f,
        };
        let d = Dec::from_finite(f).round(0);
        if d.exp < 0 {
            return Err(ToIntError::OutOfRange);
        }
        // Bound the work: anything above 19 decimal digits is out of range.
        if d.mag.limbs.len() * 4 + d.exp as usize > 20 {
            return Err(ToIntError::OutOfRange);
        }
        let mut m = d.mag.to_u128();
        for _ in 0..d.exp {
            m *= 10;
        }
        let v = if d.neg { 0i128 - m as i128 } else { m as i128 };
        i64::try_from(v).map_err(|_| ToIntError::OutOfRange)
    }

    /// float8 → numeric as PostgreSQL does it: print with 15 significant
    /// digits (`%.15g`), then parse.
    pub fn from_f64(v: f64) -> Result<Numeric> {
        if v.is_nan() {
            return Ok(Numeric::NaN);
        }
        if v.is_infinite() {
            return Ok(if v > 0.0 {
                Numeric::PosInf
            } else {
                Numeric::NegInf
            });
        }
        // `{:.14e}` gives 15 significant digits, rounded like printf.
        let s = format!("{v:.14e}");
        let (mant, exp) = s
            .split_once('e')
            .ok_or(NumericError::Corrupt("float formatting"))?;
        // %g drops trailing zeros of the mantissa; that changes dscale.
        let mant = if mant.contains('.') {
            mant.trim_end_matches('0').trim_end_matches('.')
        } else {
            mant
        };
        Numeric::parse(&format!("{mant}e{exp}"))
    }

    /// numeric → float8: the text form read back (correctly rounded).
    pub fn to_f64(&self) -> f64 {
        match self {
            Numeric::NaN => f64::NAN,
            Numeric::PosInf => f64::INFINITY,
            Numeric::NegInf => f64::NEG_INFINITY,
            Numeric::Finite(_) => self.to_string().parse().unwrap_or(f64::NAN),
        }
    }

    // ----- text input ---------------------------------------------------

    /// Parses PostgreSQL's numeric input syntax: optional whitespace and
    /// sign, digits with an optional point and `_` separators between
    /// digits, an optional exponent; or NaN / [+-]Infinity / [+-]inf (any
    /// case).
    pub fn parse(input: &str) -> Result<Numeric> {
        let bad = || NumericError::InvalidSyntax(input.to_owned());
        let s = input.trim_matches(|c: char| c.is_ascii_whitespace());
        let (neg, body) = match s.as_bytes().first() {
            Some(b'-') => (true, &s[1..]),
            Some(b'+') => (false, &s[1..]),
            _ => (false, s),
        };
        if s.eq_ignore_ascii_case("nan") {
            return Ok(Numeric::NaN);
        }
        if body.eq_ignore_ascii_case("infinity") || body.eq_ignore_ascii_case("inf") {
            return Ok(if neg {
                Numeric::NegInf
            } else {
                Numeric::PosInf
            });
        }

        let b = body.as_bytes();
        let mut i = 0;
        let mut have_dp = false;
        if b.first() == Some(&b'.') {
            have_dp = true;
            i = 1;
        }
        if !b.get(i).is_some_and(u8::is_ascii_digit) {
            return Err(bad());
        }
        let mut digits: Vec<u8> = Vec::new();
        let mut frac: i64 = 0;
        while let Some(&c) = b.get(i) {
            if c.is_ascii_digit() {
                digits.push(c - b'0');
                if have_dp {
                    frac += 1;
                }
                i += 1;
            } else if c == b'.' {
                if have_dp || b.get(i + 1) == Some(&b'_') {
                    return Err(bad());
                }
                have_dp = true;
                i += 1;
            } else if c == b'_' {
                if !b.get(i + 1).is_some_and(u8::is_ascii_digit) {
                    return Err(bad());
                }
                i += 1;
            } else {
                break;
            }
        }
        let mut exponent: i64 = 0;
        if matches!(b.get(i), Some(b'e' | b'E')) {
            i += 1;
            let eneg = match b.get(i) {
                Some(b'+') => {
                    i += 1;
                    false
                }
                Some(b'-') => {
                    i += 1;
                    true
                }
                _ => false,
            };
            if !b.get(i).is_some_and(u8::is_ascii_digit) {
                return Err(bad());
            }
            while let Some(&c) = b.get(i) {
                if c.is_ascii_digit() {
                    exponent = exponent * 10 + i64::from(c - b'0');
                    if exponent > i64::from(i32::MAX / 2) {
                        return Err(NumericError::Overflow);
                    }
                    i += 1;
                } else if c == b'_' {
                    if !b.get(i + 1).is_some_and(u8::is_ascii_digit) {
                        return Err(bad());
                    }
                    i += 1;
                } else {
                    break;
                }
            }
            if eneg {
                exponent = -exponent;
            }
        }
        if i != b.len() {
            return Err(bad());
        }

        let dscale = (frac - exponent).max(0);
        if dscale > i64::from(DSCALE_MAX) {
            return Err(NumericError::Overflow);
        }
        let exp = exponent - frac;
        let digit_count = i64::try_from(digits.len()).map_err(|_| NumericError::Overflow)?;
        // Reject before building huge magnitudes: weight must fit i16.
        if exp + digit_count > i64::from(i16::MAX) * 4 + 4 + 4 {
            // Only an error if the value is non-zero.
            if digits.iter().any(|&d| d != 0) {
                return Err(NumericError::Overflow);
            }
        }
        let exp = i32::try_from(exp).map_err(|_| NumericError::Overflow)?;
        let mag = Big::from_decimal_digits(&digits);
        Dec { neg, mag, exp }.into_numeric(dscale as i32)
    }

    // ----- arithmetic ---------------------------------------------------

    pub fn neg(&self) -> Numeric {
        match self {
            Numeric::NaN => Numeric::NaN,
            Numeric::PosInf => Numeric::NegInf,
            Numeric::NegInf => Numeric::PosInf,
            Numeric::Finite(f) => {
                let mut f = f.clone();
                f.neg = !f.neg && !f.digits.is_empty();
                Numeric::Finite(f)
            }
        }
    }

    pub fn abs(&self) -> Numeric {
        match self {
            Numeric::NegInf => Numeric::PosInf,
            Numeric::Finite(f) => {
                let mut f = f.clone();
                f.neg = false;
                Numeric::Finite(f)
            }
            other => other.clone(),
        }
    }

    pub fn add(&self, other: &Numeric) -> Result<Numeric> {
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                let d = Dec::from_finite(a).add(&Dec::from_finite(b));
                d.into_numeric(a.dscale.max(b.dscale))
            }
            (Numeric::NaN, _) | (_, Numeric::NaN) => Ok(Numeric::NaN),
            (Numeric::PosInf, Numeric::NegInf) | (Numeric::NegInf, Numeric::PosInf) => {
                Ok(Numeric::NaN)
            }
            (Numeric::PosInf | Numeric::NegInf, _) => Ok(self.clone()),
            (_, inf) => Ok(inf.clone()),
        }
    }

    pub fn sub(&self, other: &Numeric) -> Result<Numeric> {
        self.add(&other.neg())
    }

    pub fn mul(&self, other: &Numeric) -> Result<Numeric> {
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                let x = Dec::from_finite(a);
                let y = Dec::from_finite(b);
                let p = Dec {
                    neg: x.neg != y.neg,
                    mag: x.mag.mul(&y.mag),
                    exp: x.exp + y.exp,
                };
                let rscale = (a.dscale + b.dscale).min(DSCALE_MAX);
                p.round(rscale).into_numeric(rscale)
            }
            (Numeric::NaN, _) | (_, Numeric::NaN) => Ok(Numeric::NaN),
            _ => Ok(match self.sign() * other.sign() {
                0 => Numeric::NaN,
                1 => Numeric::PosInf,
                _ => Numeric::NegInf,
            }),
        }
    }

    pub fn div(&self, other: &Numeric) -> Result<Numeric> {
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                if b.digits.is_empty() {
                    return Err(NumericError::DivisionByZero);
                }
                let rscale = select_div_scale(a, b);
                let q = Dec::from_finite(a).div_round(&Dec::from_finite(b), rscale);
                q.into_numeric(rscale)
            }
            (Numeric::NaN, _) | (_, Numeric::NaN) => Ok(Numeric::NaN),
            (Numeric::PosInf | Numeric::NegInf, Numeric::Finite(_)) => match other.sign() {
                0 => Err(NumericError::DivisionByZero),
                s if s == self.sign() => Ok(Numeric::PosInf),
                _ => Ok(Numeric::NegInf),
            },
            (Numeric::PosInf | Numeric::NegInf, _) => Ok(Numeric::NaN),
            // finite / ±Infinity
            _ => Ok(Numeric::zero()),
        }
    }

    /// Remainder with the sign of the dividend (`x - trunc(x / y) * y`).
    pub fn rem(&self, other: &Numeric) -> Result<Numeric> {
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                if b.digits.is_empty() {
                    return Err(NumericError::DivisionByZero);
                }
                let x = Dec::from_finite(a);
                let y = Dec::from_finite(b);
                let q = x.div_trunc(&y, 0);
                let qy = Dec {
                    neg: q.neg != y.neg,
                    mag: q.mag.mul(&y.mag),
                    exp: q.exp + y.exp,
                };
                x.add(&qy.negated()).into_numeric(a.dscale.max(b.dscale))
            }
            (Numeric::NaN, _) | (_, Numeric::NaN) => Ok(Numeric::NaN),
            (Numeric::PosInf | Numeric::NegInf, _) => {
                if other.sign() == 0 {
                    Err(NumericError::DivisionByZero)
                } else {
                    Ok(Numeric::NaN)
                }
            }
            // finite % ±Infinity is the dividend.
            _ => Ok(self.clone()),
        }
    }

    /// Rounds to `scale` decimal places (half away from zero); negative
    /// scales round to tens, hundreds, ... The display scale becomes
    /// `max(scale, 0)`. PostgreSQL's `round(numeric, int)`.
    pub fn round(&self, scale: i32) -> Result<Numeric> {
        let scale = scale.clamp(-DSCALE_MAX, DSCALE_MAX);
        match self {
            Numeric::Finite(f) => Dec::from_finite(f).round(scale).into_numeric(scale.max(0)),
            other => Ok(other.clone()),
        }
    }

    /// Truncates toward zero to `scale` decimal places. `trunc(numeric, int)`.
    pub fn trunc(&self, scale: i32) -> Result<Numeric> {
        let scale = scale.clamp(-DSCALE_MAX, DSCALE_MAX);
        match self {
            Numeric::Finite(f) => Dec::from_finite(f).trunc(scale).into_numeric(scale.max(0)),
            other => Ok(other.clone()),
        }
    }

    /// Coerces to `NUMERIC(precision, scale)`: rounds to the scale and
    /// checks the integer digits (PostgreSQL's `apply_typmod`).
    pub fn apply_typmod(&self, precision: i32, scale: i32) -> Result<Numeric> {
        let f = match self {
            Numeric::NaN => return Ok(Numeric::NaN),
            Numeric::PosInf | Numeric::NegInf => {
                return Err(NumericError::FieldInfinity { precision, scale });
            }
            Numeric::Finite(f) => f,
        };
        let r = Dec::from_finite(f)
            .round(scale)
            .into_numeric(scale.max(0))?;
        if let Numeric::Finite(rf) = &r
            && let Some(&first) = rf.digits.first()
        {
            let lead = match first {
                0..=9 => 3,
                10..=99 => 2,
                100..=999 => 1,
                _ => 0,
            };
            let int_digits = (rf.weight + 1) * DEC_DIGITS - lead;
            if int_digits > precision - scale {
                return Err(NumericError::FieldOverflow { precision, scale });
            }
        }
        Ok(r)
    }

    // ----- comparison ---------------------------------------------------

    /// Total order: -Infinity < finite values < Infinity < NaN, and NaN
    /// equals NaN (PostgreSQL's btree order).
    pub fn total_cmp(&self, other: &Numeric) -> Ordering {
        fn rank(n: &Numeric) -> u8 {
            match n {
                Numeric::NegInf => 0,
                Numeric::Finite(_) => 1,
                Numeric::PosInf => 2,
                Numeric::NaN => 3,
            }
        }
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                let (sa, sb) = (self.sign(), other.sign());
                if sa != sb {
                    return sa.cmp(&sb);
                }
                let mag = a
                    .weight
                    .cmp(&b.weight)
                    .then_with(|| a.digits.cmp(&b.digits));
                if sa < 0 { mag.reverse() } else { mag }
            }
            _ => rank(self).cmp(&rank(other)),
        }
    }

    // ----- storage ------------------------------------------------------

    /// Appends the on-disk payload (PostgreSQL's long format).
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Numeric::NaN => out.extend_from_slice(&SIGN_NAN.to_le_bytes()),
            Numeric::PosInf => out.extend_from_slice(&SIGN_PINF.to_le_bytes()),
            Numeric::NegInf => out.extend_from_slice(&SIGN_NINF.to_le_bytes()),
            Numeric::Finite(f) => {
                let sign = if f.neg { SIGN_NEG } else { SIGN_POS };
                // dscale and weight were range-checked at construction.
                let head = sign | (f.dscale as u16 & DSCALE_MASK);
                out.extend_from_slice(&head.to_le_bytes());
                out.extend_from_slice(&(f.weight as i16).to_le_bytes());
                for d in &f.digits {
                    out.extend_from_slice(&d.to_le_bytes());
                }
            }
        }
    }

    /// Size of [`Numeric::encode`]'s output.
    pub fn encoded_len(&self) -> usize {
        match self {
            Numeric::Finite(f) => 4 + 2 * f.digits.len(),
            _ => 2,
        }
    }

    /// Decodes a whole payload written by [`Numeric::encode`].
    pub fn decode(buf: &[u8]) -> Result<Numeric> {
        let corrupt = NumericError::Corrupt;
        let head = u16::from_le_bytes(
            buf.get(..2)
                .and_then(|b| b.try_into().ok())
                .ok_or(corrupt("short header"))?,
        );
        match head & SPECIAL_MASK {
            SIGN_NAN | SIGN_PINF | SIGN_NINF if buf.len() != 2 || head & 0x0FFF != 0 => {
                return Err(corrupt("special value with payload"));
            }
            SIGN_NAN => return Ok(Numeric::NaN),
            SIGN_PINF => return Ok(Numeric::PosInf),
            SIGN_NINF => return Ok(Numeric::NegInf),
            _ => {}
        }
        let neg = match head & SIGN_MASK {
            SIGN_POS => false,
            SIGN_NEG => true,
            _ => return Err(corrupt("sign bits")),
        };
        let weight = i16::from_le_bytes(
            buf.get(2..4)
                .and_then(|b| b.try_into().ok())
                .ok_or(corrupt("short header"))?,
        );
        let rest = &buf[4..];
        if !rest.len().is_multiple_of(2) {
            return Err(corrupt("odd digit bytes"));
        }
        let digits: Vec<u16> = rest
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes(*c))
            .collect();
        if digits.iter().any(|&d| u32::from(d) >= NBASE)
            || digits.first() == Some(&0)
            || digits.last() == Some(&0)
            || (digits.is_empty() && (neg || weight != 0))
        {
            return Err(corrupt("digits not normalized"));
        }
        Ok(Numeric::Finite(Finite {
            neg,
            weight: i32::from(weight),
            dscale: i32::from(head & DSCALE_MASK),
            digits,
        }))
    }

    /// PostgreSQL's binary send format (`numeric_send`): big-endian i16
    /// ndigits, i16 weight, u16 sign, i16 dscale, then i16 digits.
    pub fn to_binary(&self) -> Vec<u8> {
        let (sign, weight, dscale, digits): (u16, i32, i32, &[u16]) = match self {
            Numeric::NaN => (SIGN_NAN, 0, 0, &[]),
            Numeric::PosInf => (SIGN_PINF, 0, 0, &[]),
            Numeric::NegInf => (SIGN_NINF, 0, 0, &[]),
            Numeric::Finite(f) => (
                if f.neg { SIGN_NEG } else { SIGN_POS },
                f.weight,
                f.dscale,
                &f.digits,
            ),
        };
        let mut out = Vec::with_capacity(8 + 2 * digits.len());
        // Lengths, weight and dscale are range-checked at construction.
        out.extend_from_slice(&(digits.len() as u16).to_be_bytes());
        out.extend_from_slice(&(weight as i16).to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&(dscale as u16).to_be_bytes());
        for d in digits {
            out.extend_from_slice(&d.to_be_bytes());
        }
        out
    }

    /// Reads PostgreSQL's binary format (`numeric_recv`). Digits need not
    /// be normalized; `None` for malformed input.
    pub fn from_binary(b: &[u8]) -> Option<Numeric> {
        let word = |i: usize| b.get(i..i + 2).map(|w| u16::from_be_bytes([w[0], w[1]]));
        let ndigits = usize::from(word(0)?);
        let weight = i32::from(word(2)? as i16);
        let sign = word(4)?;
        let dscale = i32::from(word(6)?);
        if b.len() != 8 + 2 * ndigits {
            return None;
        }
        match sign {
            SIGN_NAN => return Some(Numeric::NaN),
            SIGN_PINF => return Some(Numeric::PosInf),
            SIGN_NINF => return Some(Numeric::NegInf),
            SIGN_POS | SIGN_NEG => {}
            _ => return None,
        }
        if dscale > DSCALE_MAX {
            return None;
        }
        let mut limbs = Vec::with_capacity(ndigits);
        for i in (0..ndigits).rev() {
            let d = word(8 + 2 * i)?;
            if u32::from(d) >= NBASE {
                return None;
            }
            limbs.push(u32::from(d));
        }
        let ndigits = i32::try_from(ndigits).ok()?;
        let d = Dec {
            neg: sign == SIGN_NEG,
            mag: Big { limbs },
            exp: (weight - ndigits + 1) * DEC_DIGITS,
        };
        // PostgreSQL rounds to dscale here (digits beyond it are dropped).
        d.round(dscale).into_numeric(dscale).ok()
    }

    /// Sign, weight and normalized digits of a finite value (for the index
    /// key encoding); `None` for the special values.
    pub fn parts(&self) -> Option<(bool, i32, &[u16])> {
        match self {
            Numeric::Finite(f) => Some((f.neg, f.weight, &f.digits)),
            _ => None,
        }
    }

    /// Builds a finite value from parts, as [`Numeric::parts`] returns them
    /// (digits normalized), with display scale `dscale`.
    pub fn from_parts(neg: bool, weight: i32, digits: Vec<u16>, dscale: i32) -> Result<Numeric> {
        if i16::try_from(weight).is_err() || !(0..=DSCALE_MAX).contains(&dscale) {
            return Err(NumericError::Overflow);
        }
        if digits.iter().any(|&d| u32::from(d) >= NBASE)
            || digits.first() == Some(&0)
            || digits.last() == Some(&0)
            || (digits.is_empty() && (neg || weight != 0))
        {
            return Err(NumericError::Corrupt("digits not normalized"));
        }
        Ok(Numeric::Finite(Finite {
            neg,
            weight,
            dscale,
            digits,
        }))
    }

    /// The smallest display scale that shows every digit (for values whose
    /// stored scale is lost, like index keys).
    pub fn natural_dscale(&self) -> i32 {
        match self {
            Numeric::Finite(f) if !f.digits.is_empty() => {
                let last_weight = f.weight - (f.digits.len() as i32 - 1);
                if last_weight >= 0 {
                    return 0;
                }
                let mut last = f.digits[f.digits.len() - 1];
                let mut zeros = 0;
                while last % 10 == 0 {
                    last /= 10;
                    zeros += 1;
                }
                -last_weight * DEC_DIGITS - zeros
            }
            _ => 0,
        }
    }
}

impl PartialEq for Numeric {
    fn eq(&self, other: &Numeric) -> bool {
        self.total_cmp(other) == Ordering::Equal
    }
}

impl Eq for Numeric {}

impl PartialOrd for Numeric {
    fn partial_cmp(&self, other: &Numeric) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Numeric {
    fn cmp(&self, other: &Numeric) -> Ordering {
        self.total_cmp(other)
    }
}

impl Hash for Numeric {
    /// Equal values hash alike regardless of display scale.
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Numeric::NaN => 0u8.hash(state),
            Numeric::PosInf => 1u8.hash(state),
            Numeric::NegInf => 2u8.hash(state),
            Numeric::Finite(f) => {
                3u8.hash(state);
                f.neg.hash(state);
                f.weight.hash(state);
                f.digits.hash(state);
            }
        }
    }
}

impl fmt::Display for Numeric {
    /// PostgreSQL's `numeric_out`: plain notation with `dscale` fraction
    /// digits.
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let f = match self {
            Numeric::NaN => return out.write_str("NaN"),
            Numeric::PosInf => return out.write_str("Infinity"),
            Numeric::NegInf => return out.write_str("-Infinity"),
            Numeric::Finite(f) => f,
        };
        let digit = |w: i32| -> u16 {
            let i = f.weight - w;
            if i < 0 {
                0
            } else {
                f.digits.get(i as usize).copied().unwrap_or(0)
            }
        };
        let mut s = String::new();
        if f.neg {
            s.push('-');
        }
        if f.weight < 0 || f.digits.is_empty() {
            s.push('0');
        } else {
            s.push_str(&digit(f.weight).to_string());
            for w in (0..f.weight).rev() {
                s.push_str(&format!("{:04}", digit(w)));
            }
        }
        if f.dscale > 0 {
            s.push('.');
            let mut frac = String::new();
            let mut w = -1;
            while (frac.len() as i32) < f.dscale {
                frac.push_str(&format!("{:04}", digit(w)));
                w -= 1;
            }
            frac.truncate(f.dscale as usize);
            s.push_str(&frac);
        }
        out.write_str(&s)
    }
}

/// atttypmod of `NUMERIC(precision, scale)` (PostgreSQL's encoding).
pub fn typmod_encode(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | (scale & 0x7ff)) + 4
}

/// (precision, scale) of an atttypmod; `None` for an unconstrained type.
pub fn typmod_decode(typmod: i32) -> Option<(i32, i32)> {
    if typmod < 4 {
        return None;
    }
    let t = typmod - 4;
    Some(((t >> 16) & 0xffff, ((t & 0x7ff) ^ 1024) - 1024))
}

/// PostgreSQL's `select_div_scale`: at least 16 significant digits and no
/// less than either input's display scale.
fn select_div_scale(a: &Finite, b: &Finite) -> i32 {
    let (w1, d1) = a.digits.first().map_or((0, 0), |&d| (a.weight, d));
    let (w2, d2) = b.digits.first().map_or((0, 0), |&d| (b.weight, d));
    let mut qweight = w1 - w2;
    if d1 <= d2 {
        qweight -= 1;
    }
    (MIN_SIG_DIGITS - qweight * DEC_DIGITS)
        .max(a.dscale)
        .max(b.dscale)
        .clamp(0, MAX_DISPLAY_SCALE)
}

// ----- internal arithmetic form ------------------------------------------

/// `±mag × 10^exp`.
#[derive(Debug, Clone)]
struct Dec {
    neg: bool,
    mag: Big,
    exp: i32,
}

impl Dec {
    fn from_finite(f: &Finite) -> Dec {
        let limbs: Vec<u32> = f.digits.iter().rev().map(|&d| u32::from(d)).collect();
        Dec {
            neg: f.neg,
            mag: Big { limbs },
            exp: (f.weight - f.digits.len() as i32 + 1) * DEC_DIGITS,
        }
    }

    fn negated(mut self) -> Dec {
        self.neg = !self.neg;
        self
    }

    /// Rescales to exponent `exp` (must not exceed the current one).
    fn mag_at(&self, exp: i32) -> Big {
        self.mag.mul_pow10((self.exp - exp) as u32)
    }

    fn add(&self, other: &Dec) -> Dec {
        let exp = self.exp.min(other.exp);
        let a = self.mag_at(exp);
        let b = other.mag_at(exp);
        if self.neg == other.neg {
            return Dec {
                neg: self.neg,
                mag: a.add(&b),
                exp,
            };
        }
        match a.cmp(&b) {
            Ordering::Less => Dec {
                neg: other.neg,
                mag: b.sub(&a),
                exp,
            },
            _ => Dec {
                neg: self.neg,
                mag: a.sub(&b),
                exp,
            },
        }
    }

    /// Splits the magnitude at `scale` decimal places: (kept part at
    /// exponent `-scale`, dropped remainder, 10^k divisor), or `None` when
    /// nothing is dropped.
    fn split_at_scale(&self, scale: i32) -> Option<(Big, Big, Big)> {
        if self.exp >= -scale {
            return None;
        }
        let k = (-scale - self.exp) as u32;
        let div = Big::pow10(k);
        let (q, r) = self.mag.divmod(&div);
        Some((q, r, div))
    }

    fn round(self, scale: i32) -> Dec {
        match self.split_at_scale(scale) {
            None => self,
            Some((mut q, r, div)) => {
                if r.add(&r).cmp(&div) != Ordering::Less {
                    q = q.add(&Big::from_u128(1));
                }
                Dec {
                    neg: self.neg,
                    mag: q,
                    exp: -scale,
                }
            }
        }
    }

    fn trunc(self, scale: i32) -> Dec {
        match self.split_at_scale(scale) {
            None => self,
            Some((q, _, _)) => Dec {
                neg: self.neg,
                mag: q,
                exp: -scale,
            },
        }
    }

    /// `trunc(self / other)` to `scale` decimal places. `other` is non-zero.
    fn div_trunc(&self, other: &Dec, scale: i32) -> Dec {
        // q = self.mag * 10^(self.exp - other.exp + scale) / other.mag
        let shift = self.exp - other.exp + scale;
        let (num, den) = if shift >= 0 {
            (self.mag.mul_pow10(shift as u32), other.mag.clone())
        } else {
            (self.mag.clone(), other.mag.mul_pow10((-shift) as u32))
        };
        let (q, _) = num.divmod(&den);
        Dec {
            neg: self.neg != other.neg,
            mag: q,
            exp: -scale,
        }
    }

    /// `self / other` rounded half away from zero to `scale` places.
    fn div_round(&self, other: &Dec, scale: i32) -> Dec {
        self.div_trunc(other, scale + 1).round(scale)
    }

    /// Normalizes into a NUMERIC with display scale `dscale`.
    fn into_numeric(self, dscale: i32) -> Result<Numeric> {
        let mut mag = self.mag;
        let mut exp = self.exp;
        let r = exp.rem_euclid(DEC_DIGITS);
        if r != 0 {
            mag = mag.mul_pow10(r as u32);
            exp -= r;
        }
        mag.trim();
        if mag.limbs.is_empty() {
            if !(0..=DSCALE_MAX).contains(&dscale) {
                return Err(NumericError::Overflow);
            }
            return Ok(Numeric::Finite(Finite {
                neg: false,
                weight: 0,
                dscale,
                digits: Vec::new(),
            }));
        }
        let low_zeros = mag.limbs.iter().take_while(|&&l| l == 0).count();
        let digits: Vec<u16> = mag.limbs[low_zeros..]
            .iter()
            .rev()
            .map(|&l| l as u16) // limbs are < 10000
            .collect();
        let low_weight = exp / DEC_DIGITS + low_zeros as i32;
        let weight = low_weight + digits.len() as i32 - 1;
        if i16::try_from(weight).is_err() || !(0..=DSCALE_MAX).contains(&dscale) {
            return Err(NumericError::Overflow);
        }
        Ok(Numeric::Finite(Finite {
            neg: self.neg,
            weight,
            dscale,
            digits,
        }))
    }
}

/// Unsigned big integer: little-endian base-10000 limbs, no high zero
/// limbs after `trim`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Big {
    limbs: Vec<u32>,
}

impl Big {
    fn from_u128(mut v: u128) -> Big {
        let mut limbs = Vec::new();
        while v > 0 {
            limbs.push((v % u128::from(NBASE)) as u32);
            v /= u128::from(NBASE);
        }
        Big { limbs }
    }

    /// Value of at most 39 decimal digits (callers bound the size).
    fn to_u128(&self) -> u128 {
        self.limbs
            .iter()
            .rev()
            .fold(0u128, |acc, &l| acc * u128::from(NBASE) + u128::from(l))
    }

    /// Big-endian decimal digits (0..=9).
    fn from_decimal_digits(digits: &[u8]) -> Big {
        let mut limbs = Vec::with_capacity(digits.len() / 4 + 1);
        for chunk in digits.rchunks(4) {
            limbs.push(chunk.iter().fold(0u32, |a, &d| a * 10 + u32::from(d)));
        }
        let mut b = Big { limbs };
        b.trim();
        b
    }

    fn pow10(k: u32) -> Big {
        let mut limbs = vec![0u32; (k / 4) as usize];
        limbs.push(10u32.pow(k % 4));
        Big { limbs }
    }

    fn trim(&mut self) {
        while self.limbs.last() == Some(&0) {
            self.limbs.pop();
        }
    }

    fn is_zero(&self) -> bool {
        self.limbs.iter().all(|&l| l == 0)
    }

    fn cmp(&self, other: &Big) -> Ordering {
        let len = |b: &Big| b.limbs.iter().rposition(|&l| l != 0).map_or(0, |i| i + 1);
        let (la, lb) = (len(self), len(other));
        la.cmp(&lb).then_with(|| {
            self.limbs[..la]
                .iter()
                .rev()
                .cmp(other.limbs[..lb].iter().rev())
        })
    }

    fn add(&self, other: &Big) -> Big {
        let n = self.limbs.len().max(other.limbs.len());
        let mut limbs = Vec::with_capacity(n + 1);
        let mut carry = 0;
        for i in 0..n {
            let s = self.limbs.get(i).copied().unwrap_or(0)
                + other.limbs.get(i).copied().unwrap_or(0)
                + carry;
            limbs.push(s % NBASE);
            carry = s / NBASE;
        }
        if carry > 0 {
            limbs.push(carry);
        }
        let mut b = Big { limbs };
        b.trim();
        b
    }

    /// `self - other`; requires `self >= other`.
    fn sub(&self, other: &Big) -> Big {
        let mut limbs = Vec::with_capacity(self.limbs.len());
        let mut borrow = 0i64;
        for (i, &l) in self.limbs.iter().enumerate() {
            let mut d = i64::from(l) - i64::from(other.limbs.get(i).copied().unwrap_or(0)) - borrow;
            borrow = 0;
            if d < 0 {
                d += i64::from(NBASE);
                borrow = 1;
            }
            limbs.push(d as u32);
        }
        let mut b = Big { limbs };
        b.trim();
        b
    }

    fn mul_small(&self, m: u32) -> Big {
        let mut limbs = Vec::with_capacity(self.limbs.len() + 1);
        let mut carry = 0u64;
        for &l in &self.limbs {
            let p = u64::from(l) * u64::from(m) + carry;
            limbs.push((p % u64::from(NBASE)) as u32);
            carry = p / u64::from(NBASE);
        }
        while carry > 0 {
            limbs.push((carry % u64::from(NBASE)) as u32);
            carry /= u64::from(NBASE);
        }
        let mut b = Big { limbs };
        b.trim();
        b
    }

    fn mul_pow10(&self, k: u32) -> Big {
        if self.is_zero() {
            return Big { limbs: Vec::new() };
        }
        let mut limbs = vec![0u32; (k / 4) as usize];
        limbs.extend_from_slice(&self.limbs);
        Big { limbs }.mul_small(10u32.pow(k % 4))
    }

    fn mul(&self, other: &Big) -> Big {
        if self.is_zero() || other.is_zero() {
            return Big { limbs: Vec::new() };
        }
        let mut acc = vec![0u64; self.limbs.len() + other.limbs.len() + 1];
        for (i, &a) in self.limbs.iter().enumerate() {
            let mut carry = 0u64;
            for (j, &b) in other.limbs.iter().enumerate() {
                let t = acc[i + j] + u64::from(a) * u64::from(b) + carry;
                acc[i + j] = t % u64::from(NBASE);
                carry = t / u64::from(NBASE);
            }
            let mut k = i + other.limbs.len();
            while carry > 0 {
                let t = acc[k] + carry;
                acc[k] = t % u64::from(NBASE);
                carry = t / u64::from(NBASE);
                k += 1;
            }
        }
        let mut b = Big {
            limbs: acc.into_iter().map(|l| l as u32).collect(),
        };
        b.trim();
        b
    }

    /// Long division; `other` must be non-zero.
    fn divmod(&self, other: &Big) -> (Big, Big) {
        let mut q = vec![0u32; self.limbs.len()];
        let mut r = Big { limbs: Vec::new() };
        for i in (0..self.limbs.len()).rev() {
            // r = r * NBASE + limb
            r.limbs.insert(0, self.limbs[i]);
            r.trim();
            if r.cmp(other) == Ordering::Less {
                continue;
            }
            // Largest d with other * d <= r, by binary search.
            let (mut lo, mut hi) = (1u32, NBASE - 1);
            while lo < hi {
                let mid = (lo + hi).div_ceil(2);
                if other.mul_small(mid).cmp(&r) == Ordering::Greater {
                    hi = mid - 1;
                } else {
                    lo = mid;
                }
            }
            q[i] = lo;
            r = r.sub(&other.mul_small(lo));
        }
        let mut q = Big { limbs: q };
        q.trim();
        (q, r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn n(s: &str) -> Numeric {
        Numeric::parse(s).unwrap()
    }

    fn show(r: Result<Numeric>) -> String {
        match r {
            Ok(v) => v.to_string(),
            Err(e) => format!("ERROR: {e}"),
        }
    }

    #[test]
    fn parse_and_print() {
        // Expected outputs from PostgreSQL 18 (`SELECT 'x'::numeric`).
        let cases = [
            ("0", "0"),
            ("-0", "0"),
            ("-0.00", "0.00"),
            ("1.50", "1.50"),
            ("  +12.3400  ", "12.3400"),
            (".5", "0.5"),
            ("5.", "5"),
            ("1e3", "1000"),
            ("1.5e-3", "0.0015"),
            ("1.50e2", "150"),
            (
                "12345678901234567890.123456789",
                "12345678901234567890.123456789",
            ),
            ("0.000012345", "0.000012345"),
            ("1_000_000.000_1", "1000000.0001"),
            ("1E+2", "100"),
            ("00012", "12"),
            ("nan", "NaN"),
            ("-Infinity", "-Infinity"),
            ("+inf", "Infinity"),
            ("10000", "10000"),
            ("9999.9999", "9999.9999"),
        ];
        for (input, want) in cases {
            assert_eq!(n(input).to_string(), want, "{input}");
        }
        for bad in [
            "", "abc", "1.2.3", "1e", "_1", "1_", "1._5", "1__2", ".", "- 1", "1 2", "-nan",
        ] {
            assert!(
                matches!(Numeric::parse(bad), Err(NumericError::InvalidSyntax(_))),
                "{bad}"
            );
        }
        assert_eq!(Numeric::parse("1e200000"), Err(NumericError::Overflow),);
        assert_eq!(n("0e200000").to_string(), "0");
        assert_eq!(n("1e-16383").dscale(), 16383);
        assert_eq!(Numeric::parse("1e-16384"), Err(NumericError::Overflow));
    }

    #[test]
    fn arithmetic_matches_postgres() {
        // (a, op, b, PostgreSQL 18 result)
        let cases = [
            ("1.5", "+", "2.25", "3.75"),
            ("1.50", "-", "1.5", "0.00"),
            ("-3", "+", "1.000", "-2.000"),
            ("99999999", "+", "1", "100000000"),
            ("0.0001", "-", "0.00011", "-0.00001"),
            ("1.5", "*", "2.25", "3.375"),
            ("-1.10", "*", "3", "-3.30"),
            (
                "123456789012345678",
                "*",
                "987654321098765432",
                "121932631137021794322511812221002896",
            ),
            ("1", "/", "3", "0.33333333333333333333"),
            ("2", "/", "3", "0.66666666666666666667"),
            ("10", "/", "4", "2.5000000000000000"),
            ("1", "/", "7.0000", "0.14285714285714285714"),
            ("100000", "/", "3", "33333.333333333333"),
            ("1", "/", "30000", "0.000033333333333333333333"),
            ("-7", "/", "2", "-3.5000000000000000"),
            (
                "1.0000000000000000000000001",
                "/",
                "1",
                "1.0000000000000000000000001",
            ),
            ("123456789", "/", "0.001", "123456789000.00000000"),
            ("7", "%", "3", "1"),
            ("-7", "%", "3", "-1"),
            ("7.5", "%", "2", "1.5"),
            ("7", "%", "-2.5", "2.0"),
            ("0.75", "%", "0.2", "0.15"),
            ("1", "/", "0", "ERROR: division by zero"),
            ("1", "%", "0.0", "ERROR: division by zero"),
            ("Infinity", "+", "-Infinity", "NaN"),
            ("Infinity", "-", "1", "Infinity"),
            ("-Infinity", "*", "-2", "Infinity"),
            ("0", "*", "Infinity", "NaN"),
            ("1", "/", "Infinity", "0"),
            ("Infinity", "/", "-3", "-Infinity"),
            ("Infinity", "/", "0", "ERROR: division by zero"),
            ("Infinity", "/", "Infinity", "NaN"),
            ("Infinity", "%", "3", "NaN"),
            ("5.5", "%", "-Infinity", "5.5"),
            ("NaN", "+", "1", "NaN"),
        ];
        for (a, op, b, want) in cases {
            let (a, b) = (n(a), n(b));
            let got = match op {
                "+" => a.add(&b),
                "-" => a.sub(&b),
                "*" => a.mul(&b),
                "/" => a.div(&b),
                _ => a.rem(&b),
            };
            assert_eq!(show(got), want, "{a} {op} {b}");
        }
    }

    #[test]
    fn rounding_and_typmod() {
        assert_eq!(show(n("2.5").round(0)), "3");
        assert_eq!(show(n("-2.5").round(0)), "-3");
        assert_eq!(show(n("1234.5678").round(2)), "1234.57");
        assert_eq!(show(n("1234.5678").round(-2)), "1200");
        assert_eq!(show(n("1.5").round(3)), "1.500");
        assert_eq!(show(n("-1234.5678").trunc(1)), "-1234.5");
        assert_eq!(
            show(n("99.995").apply_typmod(4, 2)),
            "ERROR: numeric field overflow"
        );
        assert_eq!(show(n("9.994").apply_typmod(4, 2)), "9.99");
        assert_eq!(show(n("9.995").apply_typmod(4, 2)), "10.00");
        assert_eq!(show(n("-0.004").apply_typmod(4, 2)), "0.00");
        assert_eq!(show(n("123.4").apply_typmod(5, -2)), "100");
        assert_eq!(show(n("0.0012").apply_typmod(3, 5)), "0.00120");
        assert_eq!(
            show(n("0.012").apply_typmod(3, 5)),
            "ERROR: numeric field overflow"
        );
        assert_eq!(show(n("NaN").apply_typmod(3, 1)), "NaN");
        let e = n("Infinity").apply_typmod(3, 1).unwrap_err();
        assert_eq!(
            e.detail().unwrap(),
            "A field with precision 3, scale 1 cannot hold an infinite value."
        );
        let e = n("100").apply_typmod(4, 2).unwrap_err();
        assert_eq!(
            e.detail().unwrap(),
            "A field with precision 4, scale 2 must round to an absolute value less than 10^2."
        );
    }

    #[test]
    fn conversions() {
        assert_eq!(
            Numeric::from_i64(i64::MIN).to_string(),
            "-9223372036854775808"
        );
        assert_eq!(n("-9223372036854775808.4").to_i64(), Ok(i64::MIN));
        assert_eq!(
            n("-9223372036854775808.5").to_i64(),
            Err(ToIntError::OutOfRange)
        );
        assert_eq!(n("2.5").to_i64(), Ok(3));
        assert_eq!(n("-0.5").to_i64(), Ok(-1));
        assert_eq!(n("1e30").to_i64(), Err(ToIntError::OutOfRange));
        assert_eq!(n("NaN").to_i64(), Err(ToIntError::NaN));
        assert_eq!(n("-inf").to_i64(), Err(ToIntError::Infinity));
        // float8 -> numeric keeps 15 significant digits (PostgreSQL 18).
        let f = |x: f64| Numeric::from_f64(x).unwrap().to_string();
        assert_eq!(f(0.1), "0.1");
        assert_eq!(f(1.0 / 3.0), "0.333333333333333");
        assert_eq!(f(1.5), "1.5");
        assert_eq!(f(-2.0), "-2");
        assert_eq!(f(1e20), "100000000000000000000");
        assert_eq!(f(1.234e-7), "0.0000001234");
        assert_eq!(f(123_456_789.123_456_79), "123456789.123457");
        assert_eq!(f(0.0), "0");
        assert_eq!(f(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(n("0.1").to_f64(), 0.1);
        assert_eq!(n("1e400").to_f64(), f64::INFINITY);
        assert!(n("NaN").to_f64().is_nan());
    }

    #[test]
    fn order_and_equality_ignore_scale() {
        let sorted = [
            "-Infinity",
            "-10",
            "-1.5",
            "-0.0001",
            "0",
            "0.00001",
            "1",
            "1.0001",
            "9999",
            "10000",
            "Infinity",
            "NaN",
        ];
        for (i, a) in sorted.iter().enumerate() {
            for (j, b) in sorted.iter().enumerate() {
                assert_eq!(n(a).cmp(&n(b)), i.cmp(&j), "{a} vs {b}");
            }
        }
        assert_eq!(n("1.0"), n("1.000"));
        use std::collections::hash_map::DefaultHasher;
        let h = |v: &Numeric| {
            let mut s = DefaultHasher::new();
            v.hash(&mut s);
            s.finish()
        };
        assert_eq!(h(&n("1.0")), h(&n("1.000")));
        assert_eq!(n("NaN"), n("NaN"));
    }

    #[test]
    fn storage_roundtrip_and_corruption() {
        for s in [
            "0",
            "0.000",
            "-1.5",
            "12345678.9",
            "1e-20",
            "NaN",
            "Infinity",
            "-Infinity",
        ] {
            let v = n(s);
            let mut buf = Vec::new();
            v.encode(&mut buf);
            assert_eq!(buf.len(), v.encoded_len());
            let back = Numeric::decode(&buf).unwrap();
            assert_eq!(back.to_string(), v.to_string());
        }
        assert!(Numeric::decode(&[]).is_err());
        assert!(Numeric::decode(&[0x00, 0xC0, 1]).is_err()); // NaN with payload
        assert!(Numeric::decode(&[0, 0, 0, 0, 0x10, 0x27]).is_err()); // digit 10000
        assert!(Numeric::decode(&[0, 0, 0, 0, 0, 0]).is_err()); // leading zero digit
        assert!(Numeric::decode(&[0, 0x40, 0, 0]).is_err()); // negative zero
        assert!(Numeric::decode(&[0, 0x80, 0, 0]).is_err()); // bad sign bits
    }

    #[test]
    fn binary_format_and_typmod() {
        for s in [
            "0",
            "0.00",
            "-1234.5678",
            "1e-20",
            "123456789012",
            "NaN",
            "-Infinity",
        ] {
            let v = n(s);
            let b = v.to_binary();
            assert_eq!(Numeric::from_binary(&b).unwrap().to_string(), v.to_string());
        }
        // numeric_send of -1234.5678: ndigits 2, weight 0, sign 0x4000, dscale 4.
        assert_eq!(
            n("-1234.5678").to_binary(),
            [0, 2, 0, 0, 0x40, 0, 0, 4, 0x04, 0xD2, 0x16, 0x2E]
        );
        // Non-normalized digits (leading and trailing zero digits) are accepted.
        let b = [0, 3, 0, 1, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0];
        assert_eq!(Numeric::from_binary(&b).unwrap().to_string(), "7");
        assert!(Numeric::from_binary(&[0, 1, 0, 0, 0, 0, 0, 0]).is_none()); // short
        assert!(Numeric::from_binary(&[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10]).is_none()); // 10000
        assert!(Numeric::from_binary(&[0, 0, 0, 0, 0x80, 0, 0, 0]).is_none()); // sign
        for (p, sc) in [(10, 2), (5, -2), (3, 5), (1000, 1000), (1, -1000)] {
            assert_eq!(typmod_decode(typmod_encode(p, sc)), Some((p, sc)));
        }
        assert_eq!(typmod_encode(10, 2), 655366); // SELECT atttypmod ... numeric(10,2)
        assert_eq!(typmod_decode(-1), None);
    }

    #[test]
    fn natural_dscale() {
        for (s, d) in [
            ("1.500", 1),
            ("12", 0),
            ("0.0001", 4),
            ("0.00010", 4),
            ("1e8", 0),
            ("0", 0),
        ] {
            assert_eq!(n(s).natural_dscale(), d, "{s}");
        }
    }

    fn finite_str() -> impl Strategy<Value = String> {
        (any::<bool>(), "[0-9]{1,30}", "[0-9]{0,30}")
            .prop_map(|(neg, i, f)| format!("{}{i}.{f}", if neg { "-" } else { "" }))
    }

    proptest! {
        #[test]
        fn text_roundtrip(s in finite_str()) {
            let v = n(&s);
            prop_assert_eq!(n(&v.to_string()).to_string(), v.to_string());
        }

        #[test]
        fn add_sub_inverse(a in finite_str(), b in finite_str()) {
            let (a, b) = (n(&a), n(&b));
            let s = a.add(&b).unwrap();
            prop_assert_eq!(s.sub(&b).unwrap(), a.clone());
            prop_assert_eq!(a.add(&b).unwrap(), b.add(&a).unwrap());
        }

        #[test]
        fn div_mod_identity(a in finite_str(), b in finite_str()) {
            let (a, b) = (n(&a), n(&b));
            prop_assume!(b.sign() != 0);
            // a = trunc(a / b) * b + a % b, and |a % b| < |b|.
            let r = a.rem(&b).unwrap();
            prop_assert!(r.abs() < b.abs());
            let q = Dec::from_finite(match &a { Numeric::Finite(f) => f, _ => unreachable!() })
                .div_trunc(&Dec::from_finite(match &b { Numeric::Finite(f) => f, _ => unreachable!() }), 0)
                .into_numeric(0).unwrap();
            prop_assert_eq!(q.mul(&b).unwrap().add(&r).unwrap(), a);
        }

        #[test]
        fn small_values_match_i128(x in -10_000_000_000i64..10_000_000_000, y in -10_000_000_000i64..10_000_000_000) {
            let (a, b) = (Numeric::from_i64(x), Numeric::from_i64(y));
            let mul = i128::from(x) * i128::from(y);
            prop_assert_eq!(a.mul(&b).unwrap().to_string(), mul.to_string());
            prop_assert_eq!(a.add(&b).unwrap().to_i64(), Ok(x + y));
            prop_assert_eq!(a.cmp(&b), x.cmp(&y));
            if y != 0 {
                prop_assert_eq!(a.rem(&b).unwrap().to_i64(), Ok(x % y));
            }
        }
    }
}
