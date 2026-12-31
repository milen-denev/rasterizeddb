//! PostgreSQL's `numeric` past what an `i128` holds.
//!
//! [`PgNum`] is the fast form: an `i128` at up to 38 places. PostgreSQL's
//! `numeric` goes on to 131072 digits before the point and 16383 after it,
//! and its functions answer there (`exp(-83.0)` has 52 places, a sum of them
//! as many). [`WideNum`] is the same value-and-display-scale arithmetic over
//! a [`BigInt`], by the same rules (numeric.c), and [`AnyNum`] is either: an
//! operation runs on the fast form and is redone wide when it does not fit.
//!
//! One form per value: a value a [`PgNum`] holds is always held as one, so a
//! cell's bytes still key a group, a DISTINCT or a join as they did. Only a
//! value past it is written in the wide cell ([`WideNum::to_cell`]).

use std::cmp::Ordering;

use num_bigint::{BigInt, Sign};
use num_traits::{Signed, ToPrimitive, Zero};

use super::pg_numeric::{DIVISION_BY_ZERO, MAX_SCALE, PgNum};

/// PostgreSQL's error for a value past `numeric`'s range (22003).
pub(crate) const OVERFLOW: &str = "value overflows numeric format";

/// `NUMERIC_DSCALE_MAX`: the most places a `numeric` keeps.
pub(crate) const MAX_DSCALE: u32 = 16383;
/// The most digits before the point (`NUMERIC_WEIGHT_MAX` base-10000 digits).
const MAX_INT_DIGITS: usize = 131072;
/// `NUMERIC_MIN_SIG_DIGITS`.
const MIN_SIG_DIGITS: i64 = 16;
/// `NUMERIC_MAX_DISPLAY_SCALE`.
const MAX_DISPLAY_SCALE: i64 = 1000;

/// The last byte of a wide cell. A NUMERIC cell is 16 bytes (at its column's
/// scale), 17 (its own scale in the last byte, at most 38), or a wide one:
/// `[|m| little endian, zero-padded to at least 16 bytes][sign: 0 or 1]
/// [scale: u16 little endian][WIDE_MARK]`, at least 20 bytes.
pub(crate) const WIDE_MARK: u8 = 0xA5;

pub(crate) fn pow10(n: u32) -> BigInt {
    num_traits::pow(BigInt::from(10u32), n as usize)
}

/// Counts a step whose time grows with the product of two numbers' sizes in
/// bits (`cancel::worked`): about a nanosecond for two words of 64.
fn worked(a: u64, b: u64) {
    crate::core::cancel::worked(64 + ((a / 64 + 1).saturating_mul(b / 64 + 1)) as usize);
}

/// `a / b` rounded half away from zero; `b` is not zero.
fn div_round(a: &BigInt, b: &BigInt) -> BigInt {
    worked(a.bits(), b.bits());
    let (a, b) = if b.is_negative() { (-a, -b) } else { (a.clone(), b.clone()) };
    let (q, r) = (&a / &b, &a % &b);
    if r.abs() * 2u32 >= b { q + a.signum() } else { q }
}

/// The number of decimal digits of `|m|` (one for zero).
fn digit_count(m: &BigInt) -> usize {
    if m.is_zero() {
        return 1;
    }
    // A first guess from the bits, corrected: exact without printing.
    let bits = m.bits();
    let mut d = ((bits.saturating_sub(1)) as f64 * std::f64::consts::LOG10_2) as usize + 1;
    let a = m.abs();
    while pow10(d as u32) <= a {
        d += 1;
    }
    while d > 1 && pow10(d as u32 - 1) > a {
        d -= 1;
    }
    d
}

/// Set once a NUMERIC past 38 digits has been stored in a column in this
/// process, or a database that holds one has been opened
/// (`incompat::NUMERIC_WIDE_V1`): from then on row reads resolve a slot that
/// points at a value in its row's tail (`row_pointer::WIDE_NUMERIC_ESCAPE`),
/// and the column-cell scan leaves such columns to them.
pub(crate) static STORED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Marks `location` (a database directory, `None` in memory) as holding
/// stored wide NUMERICs, before the first such row is written there.
pub(crate) fn note_stored(location: Option<String>) -> std::io::Result<()> {
    use std::sync::atomic::Ordering;
    static MARKED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    if let Some(dir) = location.filter(|d| std::path::Path::new(d).is_dir()) {
        let mut marked = MARKED.lock().unwrap_or_else(|e| e.into_inner());
        if !marked.contains(&dir) {
            crate::core::database::incompat::require(
                std::path::Path::new(&dir),
                crate::core::database::incompat::NUMERIC_WIDE_V1,
            )?;
            marked.push(dir);
        }
    }
    STORED.store(true, Ordering::Relaxed);
    Ok(())
}

/// A `numeric` of any size: `m × 10^-s`, `s` the display scale.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WideNum {
    pub m: BigInt,
    pub s: u32,
}

impl From<PgNum> for WideNum {
    fn from(v: PgNum) -> Self {
        WideNum { m: BigInt::from(v.m), s: v.s }
    }
}

impl WideNum {
    pub(crate) fn int(v: BigInt) -> Self {
        WideNum { m: v, s: 0 }
    }

    /// `Err` past `numeric`'s range: more than 131072 digits before the
    /// point, or more than 16383 places.
    fn checked(self) -> Result<Self, String> {
        if self.s > MAX_DSCALE {
            return Err(OVERFLOW.to_string());
        }
        let digits = digit_count(&self.m);
        if digits > self.s as usize && digits - self.s as usize > MAX_INT_DIGITS {
            return Err(OVERFLOW.to_string());
        }
        Ok(self)
    }

    /// The unscaled integer at `s >= self.s` places.
    fn at(&self, s: u32) -> BigInt {
        if s == self.s { self.m.clone() } else { &self.m * pow10(s - self.s) }
    }

    /// The value as a [`PgNum`] when one holds it.
    pub(crate) fn narrow(&self) -> Option<PgNum> {
        PgNum::new(self.m.to_i128()?, self.s)
    }

    pub(crate) fn is_zero(&self) -> bool {
        self.m.is_zero()
    }

    pub(crate) fn is_negative(&self) -> bool {
        self.m.is_negative()
    }

    pub(crate) fn add(&self, other: &Self) -> Result<Self, String> {
        let s = self.s.max(other.s);
        WideNum { m: self.at(s) + other.at(s), s }.checked()
    }

    pub(crate) fn sub(&self, other: &Self) -> Result<Self, String> {
        let s = self.s.max(other.s);
        WideNum { m: self.at(s) - other.at(s), s }.checked()
    }

    /// Exact, at the sum of the scales; rounded to 16383 places past them,
    /// as `numeric_mul` does.
    pub(crate) fn mul(&self, other: &Self) -> Result<Self, String> {
        worked(self.m.bits(), other.m.bits());
        let v = WideNum { m: &self.m * &other.m, s: self.s + other.s };
        if v.s > MAX_DSCALE {
            return v.round_to(MAX_DSCALE).checked();
        }
        v.checked()
    }

    pub(crate) fn neg(&self) -> Self {
        WideNum { m: -&self.m, s: self.s }
    }

    pub(crate) fn abs(&self) -> Self {
        WideNum { m: self.m.abs(), s: self.s }
    }

    /// `numeric_div`: rounded at [`select_div_scale`]'s places.
    pub(crate) fn div(&self, other: &Self) -> Result<Self, String> {
        if other.m.is_zero() {
            return Err(DIVISION_BY_ZERO.to_string());
        }
        let rscale = select_div_scale(self, other);
        self.div_at(other, rscale)
    }

    /// `self / other` rounded half away from zero at `rscale` places.
    pub(crate) fn div_at(&self, other: &Self, rscale: u32) -> Result<Self, String> {
        if other.m.is_zero() {
            return Err(DIVISION_BY_ZERO.to_string());
        }
        // q = a.m · 10^(rscale + b.s − a.s) / b.m
        let k = rscale as i64 + other.s as i64 - self.s as i64;
        let (num, den) = if k >= 0 {
            (&self.m * pow10(k as u32), other.m.clone())
        } else {
            (self.m.clone(), &other.m * pow10((-k) as u32))
        };
        WideNum { m: div_round(&num, &den), s: rscale }.checked()
    }

    /// `numeric_mod`: the remainder of truncating division, at the larger
    /// scale, with the dividend's sign.
    pub(crate) fn rem(&self, other: &Self) -> Result<Self, String> {
        if other.m.is_zero() {
            return Err(DIVISION_BY_ZERO.to_string());
        }
        let s = self.s.max(other.s);
        Ok(WideNum { m: self.at(s) % other.at(s), s })
    }

    /// Numeric order; the display scale takes no part.
    pub(crate) fn cmp_value(&self, other: &Self) -> Ordering {
        let s = self.s.max(other.s);
        self.at(s).cmp(&other.at(s))
    }

    /// Rounded half away from zero, or extended, to `s` places.
    pub(crate) fn round_to(&self, s: u32) -> Self {
        if s >= self.s {
            return WideNum { m: self.at(s), s };
        }
        WideNum { m: div_round(&self.m, &pow10(self.s - s)), s }
    }

    /// `round(x, places)`; a negative `places` rounds to tens, hundreds, …
    /// at scale 0, in one step.
    pub(crate) fn round_places(&self, places: i32) -> Result<Self, String> {
        if places >= 0 {
            return self.round_to(places as u32).checked();
        }
        let k = places.unsigned_abs();
        let q = div_round(&self.m, &pow10(self.s + k));
        WideNum { m: q * pow10(k), s: 0 }.checked()
    }

    /// `trunc(x, places)`: toward zero.
    pub(crate) fn trunc_places(&self, places: i32) -> Result<Self, String> {
        if places >= 0 {
            let s = places as u32;
            if s >= self.s {
                return WideNum { m: self.at(s), s }.checked();
            }
            return Ok(WideNum { m: &self.m / pow10(self.s - s), s });
        }
        let k = places.unsigned_abs();
        let q = &self.m / pow10(self.s + k);
        WideNum { m: q * pow10(k), s: 0 }.checked()
    }

    /// `floor` and `ceil`: at scale 0.
    pub(crate) fn floor(&self) -> Self {
        let d = pow10(self.s);
        let (q, r) = (&self.m / &d, &self.m % &d);
        WideNum { m: if r.is_negative() { q - 1 } else { q }, s: 0 }
    }

    pub(crate) fn ceil(&self) -> Self {
        let d = pow10(self.s);
        let (q, r) = (&self.m / &d, &self.m % &d);
        WideNum { m: if r.is_positive() { q + 1 } else { q }, s: 0 }
    }

    /// The square root at `rscale` places, rounded half away from zero;
    /// `None` for a negative value.
    pub(crate) fn sqrt_at(&self, rscale: u32) -> Option<Self> {
        if self.m.is_negative() {
            return None;
        }
        // floor(sqrt(m · 10^(2(rscale + 1) − s))) is the root at one place
        // more; then rounded on that digit.
        let k = 2 * (rscale as i64 + 1) - self.s as i64;
        let target = if k >= 0 { &self.m * pow10(k as u32) } else { &self.m / pow10((-k) as u32) };
        let root = target.sqrt();
        let ten = BigInt::from(10u32);
        let rounded = &root / &ten + if &root % &ten >= BigInt::from(5u32) { 1 } else { 0 };
        Some(WideNum { m: rounded, s: rscale })
    }

    /// PostgreSQL's text: every place of the display scale.
    pub(crate) fn to_text(&self) -> String {
        worked(self.m.bits(), self.m.bits());
        let digits = self.m.abs().to_str_radix(10);
        let s = self.s as usize;
        let mut out = String::with_capacity(digits.len() + s + 3);
        if self.m.is_negative() {
            out.push('-');
        }
        if s == 0 {
            out.push_str(&digits);
        } else if digits.len() > s {
            out.push_str(&digits[..digits.len() - s]);
            out.push('.');
            out.push_str(&digits[digits.len() - s..]);
        } else {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', s - digits.len()));
            out.push_str(&digits);
        }
        out
    }

    /// The wide cell ([`WIDE_MARK`]).
    pub(crate) fn to_cell(&self) -> Vec<u8> {
        let (sign, mag) = self.m.to_bytes_le();
        let mut out = Vec::with_capacity(mag.len().max(16) + 4);
        out.extend_from_slice(&mag);
        out.resize(mag.len().max(16), 0);
        out.push(u8::from(sign == Sign::Minus));
        out.extend_from_slice(&(self.s.min(u16::MAX as u32) as u16).to_le_bytes());
        out.push(WIDE_MARK);
        out
    }

    /// A wide cell's value; `None` for any other bytes.
    pub(crate) fn from_wide_cell(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 20 || bytes[bytes.len() - 1] != WIDE_MARK {
            return None;
        }
        let n = bytes.len() - 4;
        let sign = match bytes[n] {
            0 => Sign::Plus,
            1 => Sign::Minus,
            _ => return None,
        };
        let s = u16::from_le_bytes([bytes[n + 1], bytes[n + 2]]) as u32;
        let m = BigInt::from_bytes_le(sign, &bytes[..n]);
        Some(WideNum { m, s })
    }

    /// PostgreSQL's binary `numeric` (`numeric_send`): base-10000 digits,
    /// the weight of the first, the sign and the display scale.
    pub(crate) fn to_pg_binary(&self) -> Vec<u8> {
        let s = self.s as usize;
        let pad = (4 - s % 4) % 4;
        let digits = (self.m.abs() * pow10(pad as u32)).to_str_radix(10);
        let frac = s + pad;
        // The integer part's digits, then the fraction's, both whole groups.
        let (int, fr) = if digits.len() > frac {
            (digits[..digits.len() - frac].to_string(), digits[digits.len() - frac..].to_string())
        } else {
            (String::new(), "0".repeat(frac - digits.len()) + &digits)
        };
        let int = "0".repeat((4 - int.len() % 4) % 4) + &int;
        let groups = |t: &str| -> Vec<i16> { t.as_bytes().chunks(4).map(|g| g.iter().fold(0i16, |n, d| n * 10 + i16::from(d - b'0'))).collect() };
        let mut all = groups(&int);
        let int_groups = all.len() as i32;
        all.extend(groups(&fr));
        let mut weight = int_groups - 1;
        let lead = all.iter().take_while(|g| **g == 0).count();
        all.drain(..lead);
        weight -= lead as i32;
        while all.last() == Some(&0) {
            all.pop();
        }
        if all.is_empty() {
            weight = 0;
        }
        let mut out = Vec::with_capacity(8 + 2 * all.len());
        out.extend_from_slice(&(all.len() as i16).to_be_bytes());
        out.extend_from_slice(&(weight as i16).to_be_bytes());
        out.extend_from_slice(&(if self.m.is_negative() && !all.is_empty() { 0x4000u16 } else { 0 }).to_be_bytes());
        out.extend_from_slice(&(self.s.min(u16::MAX as u32) as u16).to_be_bytes());
        for g in all {
            out.extend_from_slice(&g.to_be_bytes());
        }
        out
    }

    /// The nearest `f64` (`numeric_float8`: its text, read).
    pub(crate) fn to_f64(&self) -> f64 {
        self.to_text().parse().unwrap_or(f64::NAN)
    }

    /// The decimal exponent of the leading digit; zero for zero.
    pub(crate) fn leading_exponent(&self) -> i64 {
        if self.m.is_zero() {
            return 0;
        }
        digit_count(&self.m) as i64 - 1 - self.s as i64
    }
}

/// PostgreSQL's base-10000 weight and first digit of `m × 10^-s`.
fn weight_and_first_digit(v: &WideNum) -> (i64, u32) {
    if v.m.is_zero() {
        return (0, 0);
    }
    let digits = v.m.abs().to_str_radix(10);
    let p = digits.len() as i64 - 1 - v.s as i64;
    let weight = p.div_euclid(4);
    // The first base-10000 digit covers decimal exponents 4·weight ..
    // 4·weight + 3: the digits from the leading one down to 4·weight.
    let take = (p - 4 * weight + 1) as usize;
    let first: u32 = digits.as_bytes().iter().take(take).fold(0u32, |n, d| n * 10 + u32::from(d - b'0'));
    // Fewer digits than the group has: the rest are zeros.
    let first = first * 10u32.pow(take.saturating_sub(digits.len()) as u32);
    (weight, first)
}

/// `select_div_scale` (numeric.c): the result scale of `a / b`.
pub(crate) fn select_div_scale(a: &WideNum, b: &WideNum) -> u32 {
    let (w1, f1) = weight_and_first_digit(a);
    let (w2, f2) = weight_and_first_digit(b);
    let mut qweight = w1 - w2;
    if f1 <= f2 {
        qweight -= 1;
    }
    (MIN_SIG_DIGITS - qweight * 4).max(a.s as i64).max(b.s as i64).clamp(0, MAX_DISPLAY_SCALE) as u32
}

/// A written number as `numeric_in` reads it, of any length: `1.50` is two
/// places, `1.5e3` none, `1e-60` sixty. `None` for anything else.
pub(crate) fn parse_text(text: &str) -> Option<WideNum> {
    let t = text.trim();
    let (negative, t) = match t.as_bytes().first()? {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let (mantissa, exponent) = match t.find(['e', 'E']) {
        Some(i) => (&t[..i], t[i + 1..].parse::<i64>().ok()?),
        None => (t, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int.is_empty() && frac.is_empty() || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit() || b == b'_') {
        return None;
    }
    // One `_` at a time, and between two digits.
    if [int, frac].iter().any(|d| d.starts_with('_') || d.ends_with('_') || d.contains("__")) {
        return None;
    }
    let digits: String = int.chars().chain(frac.chars()).filter(|c| *c != '_').collect();
    // Read a word at a time into a number that grows; four bits a digit.
    worked(digits.len() as u64 * 4, digits.len() as u64 * 4);
    let m: BigInt = digits.parse().ok()?;
    let m = if negative { -m } else { m };
    let places = frac.chars().filter(|c| *c != '_').count() as i64 - exponent;
    if places >= 0 {
        if places > MAX_DSCALE as i64 {
            return None;
        }
        Some(WideNum { m, s: places as u32 })
    } else {
        if -places > MAX_INT_DIGITS as i64 {
            return None;
        }
        Some(WideNum { m: m * pow10((-places) as u32), s: 0 })
    }
}

/// A `numeric` in whichever form holds it: the fast one when it can.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AnyNum {
    N(PgNum),
    W(WideNum),
}

impl From<PgNum> for AnyNum {
    fn from(v: PgNum) -> Self {
        AnyNum::N(v)
    }
}

impl From<WideNum> for AnyNum {
    fn from(v: WideNum) -> Self {
        match v.narrow() {
            Some(n) => AnyNum::N(n),
            None => AnyNum::W(v),
        }
    }
}

impl AnyNum {
    pub(crate) fn wide(&self) -> WideNum {
        match self {
            AnyNum::N(n) => WideNum::from(*n),
            AnyNum::W(w) => w.clone(),
        }
    }

    pub(crate) fn scale(&self) -> u32 {
        match self {
            AnyNum::N(n) => n.s,
            AnyNum::W(w) => w.s,
        }
    }

    /// The cell: 17 bytes for the fast form, the wide cell past it.
    pub(crate) fn to_cell(&self) -> Vec<u8> {
        match self {
            AnyNum::N(n) => n.to_cell(),
            AnyNum::W(w) => w.to_cell(),
        }
    }

    pub(crate) fn to_text(&self) -> String {
        match self {
            AnyNum::N(n) => n.to_text(),
            AnyNum::W(w) => w.to_text(),
        }
    }

    pub(crate) fn add(&self, o: &Self) -> Result<Self, String> {
        if let (AnyNum::N(a), AnyNum::N(b)) = (self, o)
            && let Some(v) = a.add(*b)
        {
            return Ok(AnyNum::N(v));
        }
        Ok(self.wide().add(&o.wide())?.into())
    }

    pub(crate) fn sub(&self, o: &Self) -> Result<Self, String> {
        if let (AnyNum::N(a), AnyNum::N(b)) = (self, o)
            && let Some(v) = a.sub(*b)
        {
            return Ok(AnyNum::N(v));
        }
        Ok(self.wide().sub(&o.wide())?.into())
    }

    /// Exact: the fast form only when it keeps every place (PgNum's `mul`
    /// drops places past 38, which the wide form keeps).
    pub(crate) fn mul(&self, o: &Self) -> Result<Self, String> {
        if let (AnyNum::N(a), AnyNum::N(b)) = (self, o)
            && a.s + b.s <= MAX_SCALE
            && let Some(m) = a.m.checked_mul(b.m)
        {
            return Ok(AnyNum::N(PgNum { m, s: a.s + b.s }));
        }
        Ok(self.wide().mul(&o.wide())?.into())
    }

    pub(crate) fn div(&self, o: &Self) -> Result<Self, String> {
        if let (AnyNum::N(a), AnyNum::N(b)) = (self, o) {
            match a.div(*b) {
                Err(e) => return Err(e.to_string()),
                // (Past 38 places PgNum answers only an exact quotient, at
                // 38, where PostgreSQL shows more: the wide form decides.)
                Ok(Some(v)) if super::pg_numeric::select_div_scale(*a, *b) <= MAX_SCALE => return Ok(AnyNum::N(v)),
                Ok(_) => {}
            }
        }
        Ok(self.wide().div(&o.wide())?.into())
    }

    pub(crate) fn rem(&self, o: &Self) -> Result<Self, String> {
        if let (AnyNum::N(a), AnyNum::N(b)) = (self, o) {
            match a.rem(*b) {
                Err(e) => return Err(e.to_string()),
                Ok(Some(v)) => return Ok(AnyNum::N(v)),
                Ok(None) => {}
            }
        }
        Ok(self.wide().rem(&o.wide())?.into())
    }

    pub(crate) fn cmp_value(&self, o: &Self) -> Ordering {
        match (self, o) {
            (AnyNum::N(a), AnyNum::N(b)) => a.cmp_value(*b),
            _ => self.wide().cmp_value(&o.wide()),
        }
    }

    pub(crate) fn neg(&self) -> Self {
        match self {
            AnyNum::N(n) if n.m != i128::MIN => AnyNum::N(PgNum { m: -n.m, s: n.s }),
            _ => self.wide().neg().into(),
        }
    }

    pub(crate) fn abs(&self) -> Self {
        match self {
            AnyNum::N(n) if n.m != i128::MIN => AnyNum::N(PgNum { m: n.m.abs(), s: n.s }),
            _ => self.wide().abs().into(),
        }
    }

    /// Rounded half away from zero, or extended, to `s` places.
    pub(crate) fn round_to(&self, s: u32) -> Self {
        if let AnyNum::N(n) = self
            && let Some(v) = n.round_to(s)
        {
            return AnyNum::N(v);
        }
        self.wide().round_to(s).into()
    }

    pub(crate) fn round_places(&self, places: i32) -> Result<Self, String> {
        if let AnyNum::N(n) = self
            && let Some(v) = n.round_places(places)
        {
            return Ok(AnyNum::N(v));
        }
        Ok(self.wide().round_places(places)?.into())
    }

    pub(crate) fn trunc_places(&self, places: i32) -> Result<Self, String> {
        if let AnyNum::N(n) = self
            && let Some(v) = n.trunc_places(places)
        {
            return Ok(AnyNum::N(v));
        }
        Ok(self.wide().trunc_places(places)?.into())
    }

    pub(crate) fn is_negative(&self) -> bool {
        match self {
            AnyNum::N(n) => n.m < 0,
            AnyNum::W(w) => w.is_negative(),
        }
    }

    pub(crate) fn is_zero(&self) -> bool {
        match self {
            AnyNum::N(n) => n.m == 0,
            AnyNum::W(w) => w.is_zero(),
        }
    }

    pub(crate) fn to_f64(&self) -> f64 {
        match self {
            AnyNum::N(n) => n.to_text().parse().unwrap_or(f64::NAN),
            AnyNum::W(w) => w.to_f64(),
        }
    }
}

/// `NUMERIC(precision, scale)`'s check of a value already at `scale`:
/// PostgreSQL's 22003 for one past `10^(precision - scale)`.
pub(crate) fn check_precision(v: &AnyNum, precision: u32, scale: u32) -> Result<(), String> {
    match v {
        AnyNum::N(n) if precision <= 38 && scale <= precision => crate::core::value_codec::check_numeric_precision(n.m, precision, scale),
        _ => {
            if precision == 0 {
                return Ok(());
            }
            if v.wide().m.abs() >= pow10(precision) {
                return Err(format!(
                    "numeric field overflow: a field with precision {precision}, scale {scale} must round to an \
                     absolute value less than 10^{}",
                    i64::from(precision) - i64::from(scale)
                ));
            }
            Ok(())
        }
    }
}

/// A NUMERIC cell of any form as a value: sixteen bytes at `column_scale`
/// (the engine's nine for a result), seventeen at their own, or wide.
pub(crate) fn read_cell(bytes: &[u8], column_scale: Option<u32>) -> Option<AnyNum> {
    match bytes.len() {
        16 | 17 => {
            let (m, own) = crate::core::value_codec::split_decimal_cell(bytes)?;
            let n = match own {
                Some(s) => PgNum::new(m, s)?,
                None => match column_scale {
                    Some(s) => PgNum::new(m, s)?,
                    None => PgNum::trimmed(m, crate::core::value_codec::DECIMAL_SCALE),
                },
            };
            Some(AnyNum::N(n))
        }
        _ => WideNum::from_wide_cell(bytes).map(AnyNum::W),
    }
}

/// Whether `bytes` is a wide cell.
#[inline]
pub(crate) fn is_wide_cell(bytes: &[u8]) -> bool {
    bytes.len() >= 20 && bytes[bytes.len() - 1] == WIDE_MARK
}

/// A wide cell with the zeros at the end of its fraction dropped, in the
/// one form [`crate::core::value_codec::canonical_numeric_cell`] keys by: a
/// seventeen-byte cell when what is left fits one.
pub(crate) fn canonical_wide_cell(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut w = WideNum::from_wide_cell(bytes)?;
    let ten = BigInt::from(10u32);
    while w.s > 0 && !w.m.is_zero() && (&w.m % &ten).is_zero() {
        w.m /= &ten;
        w.s -= 1;
    }
    if w.m.is_zero() {
        w.s = 0;
    }
    Some(AnyNum::from(w).to_cell())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w(t: &str) -> WideNum {
        parse_text(t).unwrap()
    }

    #[test]
    fn text_and_cells_round_trip() {
        for t in ["0", "1.50", "-0.000000000000000000000000000000000000000000000000001", "123456789012345678901234567890123456789012345.6789", "-7", "0.00"] {
            let v = w(t);
            assert_eq!(v.to_text(), t);
            assert_eq!(WideNum::from_wide_cell(&v.to_cell()).unwrap(), v);
        }
        assert_eq!(w("1.5e3").to_text(), "1500");
        assert_eq!(w("1e-60").s, 60);
        assert_eq!(w("1_000.2_5").to_text(), "1000.25");
        for t in ["1__0", "_1", "1_", "1_.5", "1._5", "1.5_"] {
            assert!(parse_text(t).is_none(), "{t}");
        }
    }

    #[test]
    fn arithmetic_agrees_with_postgres() {
        // PostgreSQL 18.
        let big = w("123456789012345678901234567890.123456789");
        assert_eq!(big.mul(&big).unwrap().to_text(), "15241578753238836750495351562566681945005334557625361987875.019051998750190521");
        assert_eq!(w("1e40").div(&w("3")).unwrap().to_text(), "3333333333333333333333333333333333333333");
        assert_eq!(w("1e50").sqrt_at(0).unwrap().to_text(), "10000000000000000000000000");
        assert_eq!(w("1").div(&w("3")).unwrap().to_text(), "0.33333333333333333333");
        assert_eq!(w("1e-30").div(&w("7")).unwrap().to_text(), "0.000000000000000000000000000000142857142857142857");
        assert_eq!(w("-7.5").rem(&w("2")).unwrap().to_text(), "-1.5");
        assert_eq!(w("2.5").round_places(0).unwrap().to_text(), "3");
        assert_eq!(w("-2.5").round_places(0).unwrap().to_text(), "-3");
        assert_eq!(w("1250").round_places(-2).unwrap().to_text(), "1300");
        assert_eq!(w("-1.5").floor().to_text(), "-2");
        assert_eq!(w("-1.5").ceil().to_text(), "-1");
        assert_eq!(w("2").sqrt_at(16).unwrap().to_text(), "1.4142135623730950");
    }

    #[test]
    fn binary_is_numeric_send() {
        // 1.50: one digit 1, then 5000; weight 0, dscale 2.
        assert_eq!(w("1.50").to_pg_binary(), vec![0, 2, 0, 0, 0, 0, 0, 2, 0, 1, 0x13, 0x88]);
        // -0.0001: digit 1 at weight -1, scale 4.
        assert_eq!(w("-0.0001").to_pg_binary(), vec![0, 1, 0xff, 0xff, 0x40, 0, 0, 4, 0, 1]);
        assert_eq!(w("0.00").to_pg_binary(), vec![0, 0, 0, 0, 0, 0, 0, 2]);
        assert_eq!(w("10000").to_pg_binary(), vec![0, 1, 0, 1, 0, 0, 0, 0, 0, 1]);
    }

    #[test]
    fn a_value_that_fits_is_the_fast_form() {
        let v: AnyNum = w("12.5").into();
        assert!(matches!(v, AnyNum::N(_)));
        let big: AnyNum = w("1e40").into();
        assert!(matches!(big, AnyNum::W(_)));
        let back = big.sub(&AnyNum::from(w("1e40"))).unwrap();
        assert!(matches!(back, AnyNum::N(_)));
        assert_eq!(canonical_wide_cell(&w("1.50000000000000000000000000000000000000000000").to_cell()).unwrap(), PgNum { m: 15, s: 1 }.to_cell());
    }
}
