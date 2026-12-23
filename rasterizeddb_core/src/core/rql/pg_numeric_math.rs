//! PostgreSQL's `numeric` `exp`, `ln`, `log` and `power`, result scale and all.
//!
//! Each function picks its result's display scale the way numeric.c does —
//! enough places for sixteen significant digits (`NUMERIC_MIN_SIG_DIGITS`),
//! never fewer than an argument's display scale — from an *estimate* of the
//! result's decimal weight that numeric.c makes in double precision or from the
//! argument's leading base-10000 digits. The estimate is reproduced exactly,
//! truncations included, because it decides how many places are shown: `exp(1.0)`
//! is `2.7182818284590452`, sixteen places, and `exp(100.0)` one.
//!
//! The value is then computed in fixed point at that scale plus guard digits
//! (`GUARD`) and rounded half away from zero, as `round_var` does. The guard
//! digits make the result the correctly rounded one except where the true
//! value lies within `10^-GUARD` units of a rounding boundary.
//!
//! Arguments and results are [`WideNum`]s: a result past what a [`PgNum`]
//! holds (`exp(-100.0)` has 59 places, `exp(100.0)` 45 digits) is answered
//! whole, as PostgreSQL answers it.

use num_bigint::BigInt;
use num_traits::{One, Signed, ToPrimitive, Zero};

use super::wide_numeric::{AnyNum, WideNum};

/// `NUMERIC_MIN_SIG_DIGITS`.
const MIN_SIG_DIGITS: i64 = 16;
/// `NUMERIC_MAX_DISPLAY_SCALE`.
const MAX_DISPLAY_SCALE: i64 = 1000;
/// `NUMERIC_MAX_RESULT_SCALE`.
const MAX_RESULT_SCALE: f64 = 2000.0;
/// `NUMERIC_WEIGHT_MAX`: the largest base-10000 weight a `numeric` has.
const WEIGHT_MAX: f64 = 32767.0;
/// Decimal digits computed past the result's scale.
const GUARD: i64 = 16;
/// An exponent this large or smaller is raised exactly, as a power of the
/// argument's integer; past it, through `exp(n · ln(x))` at a working
/// precision wide enough for the result.
const EXACT_POWER_DIGITS: u64 = 4000;
/// The same for a result of thousands of digits, where the series over as
/// many take minutes and the power itself milliseconds: `10 ^ 100000`.
const EXACT_LONG_POWER_DIGITS: u64 = 400_000;

pub(crate) const LOG_OF_ZERO: &str = "cannot take logarithm of zero";
pub(crate) const LOG_OF_NEGATIVE: &str = "cannot take logarithm of a negative number";
pub(crate) const ZERO_TO_NEGATIVE: &str = "zero raised to a negative power is undefined";
pub(crate) const NEGATIVE_TO_FRACTION: &str =
    "a negative number raised to a non-integer power yields a complex result";
pub(crate) const OVERFLOW: &str = "value overflows numeric format";
const DIVISION_BY_ZERO: &str = "division by zero";

fn pow10(n: i64) -> BigInt {
    BigInt::from(10u32).pow(u32::try_from(n).expect("a working scale is positive and small"))
}

/// `a / b` rounded half away from zero; `b` must not be zero.
fn div_round(a: &BigInt, b: &BigInt) -> BigInt {
    let (a, b) = if b.is_negative() { (-a, -b) } else { (a.clone(), b.clone()) };
    let (q, r) = (&a / &b, &a % &b);
    if r.abs() * 2u32 >= b {
        q + a.signum()
    } else {
        q
    }
}

/// `x` as an unscaled integer at `w` places; exact when `w >= x.s`, which every
/// caller arranges.
fn fixed(x: &WideNum, w: i64) -> BigInt {
    let s = i64::from(x.s);
    if w >= s { &x.m * pow10(w - s) } else { div_round(&x.m, &pow10(s - w)) }
}

/// `x` as numeric.c's `numericvar_to_double_no_overflow` reads it: its text,
/// parsed.
fn to_f64(x: &WideNum) -> f64 {
    x.to_text().parse().unwrap_or(0.0)
}

/// A value at `w` places, rounded to `rscale`.
fn finish(v: &BigInt, w: i64, rscale: i64) -> Result<AnyNum, String> {
    let m = div_round(v, &pow10(w - rscale));
    let v = WideNum { m, s: rscale as u32 };
    // numeric.c's own range: past 131072 digits before the point.
    if v.leading_exponent() >= 131072 {
        return Err(OVERFLOW.to_string());
    }
    Ok(v.into())
}

/// Zero at `scale` places: numeric.c's answer for a result below what any
/// displayed place reaches.
fn zero_at(scale: i64) -> AnyNum {
    WideNum { m: BigInt::zero(), s: scale as u32 }.into()
}

/// A result scale clamped as every numeric.c function clamps it.
fn result_scale(rscale: i64) -> i64 {
    rscale.clamp(0, MAX_DISPLAY_SCALE)
}

/// The base-10000 digits a `NumericVar` holds for `x`: its weight (the power
/// of 10000 of the first digit) and its digits, leading and trailing zero
/// digits stripped (`strip_var`). Zero has no digits and weight 0.
struct Digits {
    weight: i64,
    digits: Vec<u32>,
}

fn digits(x: &WideNum) -> Digits {
    let s = x.s as usize;
    let mut text = x.m.abs().to_str_radix(10);
    if text.len() <= s {
        text = "0".repeat(s + 1 - text.len()) + &text;
    }
    let (int, frac) = text.split_at(text.len() - s);
    let int = "0".repeat((4 - int.len() % 4) % 4) + int;
    let frac = frac.to_string() + &"0".repeat((4 - frac.len() % 4) % 4);
    let mut weight = (int.len() / 4) as i64 - 1;
    let mut groups: Vec<u32> = (int + &frac)
        .as_bytes()
        .chunks(4)
        .map(|g| g.iter().fold(0u32, |n, d| n * 10 + u32::from(d - b'0')))
        .collect();
    let leading = groups.iter().take_while(|g| **g == 0).count();
    groups.drain(..leading);
    weight -= leading as i64;
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    Digits { weight, digits: groups }
}

/// `estimate_ln_dweight`: numeric.c's estimate of `ln(x)`'s decimal weight.
fn estimate_ln_dweight(x: &WideNum) -> i64 {
    if !x.m.is_positive() {
        return 0;
    }
    let s = i64::from(x.s);
    let scaled = |n: u32| BigInt::from(n) * pow10(s);
    // 0.9 <= x <= 1.1: ln(x) is about x - 1, whose weight it takes.
    if &x.m * 10u32 >= scaled(9) && &x.m * 10u32 <= scaled(11) {
        let d = WideNum { m: &x.m - pow10(s), s: x.s };
        return if d.m.is_zero() { 0 } else { d.leading_exponent() };
    }
    let v = digits(x);
    let mut leading = f64::from(v.digits[0]);
    let mut dweight = v.weight * 4;
    if v.digits.len() > 1 {
        leading = leading * 10000.0 + f64::from(v.digits[1]);
        dweight -= 4;
    }
    let ln = leading.ln() + dweight as f64 * 2.302585092994046;
    ln.abs().log10() as i64
}

/// `ln(2)` at `w` places: `2·atanh(1/3)`.
fn ln2(w: i64) -> Result<BigInt, String> {
    let f = pow10(w);
    let mut term = &f / 3u32;
    let mut sum = term.clone();
    let mut k = 1u32;
    loop {
        look(w, k)?;
        term /= 9u32;
        if term.is_zero() {
            break;
        }
        sum += &term / (2 * k + 1);
        k += 1;
    }
    Ok(sum * 2u32)
}

/// Whether the statement may go on, asked in the loops of a value of `w`
/// digits: each turn of a long one, whose step takes milliseconds, and
/// now and then of a short one.
fn look(w: i64, turn: u32) -> Result<(), String> {
    // A turn divides or multiplies numbers of `w` digits.
    let w = w.max(0) as usize;
    if w > 2000 || turn % 256 == 0 { crate::core::cancel::turn(1 << 16) } else { crate::core::cancel::turn(256 + w * 8 + w * w / 64) }
}

/// `ln(x)` at `w` places, for `x > 0` at `w` places: `x = 2^j · y` with `y`
/// within a third of one, and `ln(y) = 2·atanh((y-1)/(y+1))`.
fn ln_fixed(x: &BigInt, w: i64) -> Result<BigInt, String> {
    let f = pow10(w);
    let shifted = |j: i64| if j >= 0 { x >> (j as usize) } else { x << ((-j) as usize) };
    let mut j = x.bits() as i64 - f.bits() as i64;
    let mut y = shifted(j);
    let (low, high) = (&f * 2u32 / 3u32, &f * 4u32 / 3u32);
    while y > high {
        j += 1;
        y = shifted(j);
    }
    while y < low {
        j -= 1;
        y = shifted(j);
    }
    let z = div_round(&((&y - &f) * &f), &(&y + &f));
    let z2 = div_round(&(&z * &z), &f);
    let mut term = z.clone();
    let mut sum = z;
    let mut k = 1u32;
    loop {
        look(w, k)?;
        term = div_round(&(&term * &z2), &f);
        if term.is_zero() {
            break;
        }
        sum += &term / (2 * k + 1);
        k += 1;
    }
    Ok(sum * 2u32 + ln2(w)? * j)
}

/// `e^x` at `w` places, for `x` at `w` places: `x = n·ln(2) + r`, `e^r` by its
/// series over `r / 2^10` squared back ten times, shifted by `n`.
fn exp_fixed(x: &BigInt, w: i64) -> Result<BigInt, String> {
    const HALVINGS: usize = 10;
    let f = pow10(w);
    let l2 = ln2(w)?;
    let n = div_round(x, &l2);
    let r = div_round(&(x - &n * &l2), &(BigInt::one() << HALVINGS));
    let mut sum = f.clone();
    let mut term = f.clone();
    let mut i = 1u32;
    loop {
        look(w, i)?;
        term = div_round(&(&term * &r), &(&f * i));
        if term.is_zero() {
            break;
        }
        sum += &term;
        i += 1;
    }
    for _ in 0..HALVINGS {
        look(w, 1)?;
        sum = div_round(&(&sum * &sum), &f);
    }
    let n = n.to_i64().expect("|x| is bounded by the callers' overflow tests");
    Ok(if n >= 0 {
        sum << (n as usize)
    } else {
        div_round(&sum, &(BigInt::one() << ((-n) as usize)))
    })
}

/// `exp(numeric)`.
pub(crate) fn exp(x: &WideNum) -> Result<AnyNum, String> {
    let val = to_f64(x);
    let weight = (val * 0.434294481903252).clamp(-MAX_RESULT_SCALE, MAX_RESULT_SCALE);
    let rscale = result_scale((MIN_SIG_DIGITS - weight as i64).max(i64::from(x.s)));
    if val.abs() > MAX_RESULT_SCALE * 3.0 {
        // numeric.c answers a large negative argument with zero.
        return if val > 0.0 { Err(OVERFLOW.to_string()) } else { Ok(zero_at(rscale)) };
    }
    let w = rscale + GUARD + weight.max(0.0) as i64 + 4;
    finish(&exp_fixed(&fixed(x, w), w)?, w, rscale)
}

fn check_log_argument(x: &WideNum) -> Result<(), String> {
    match x.m.sign() {
        num_bigint::Sign::NoSign => Err(LOG_OF_ZERO.to_string()),
        num_bigint::Sign::Minus => Err(LOG_OF_NEGATIVE.to_string()),
        _ => Ok(()),
    }
}

/// `ln(numeric)`.
pub(crate) fn ln(x: &WideNum) -> Result<AnyNum, String> {
    check_log_argument(x)?;
    let rscale = result_scale((MIN_SIG_DIGITS - estimate_ln_dweight(x)).max(i64::from(x.s)));
    let w = rscale + GUARD + 4;
    finish(&ln_fixed(&fixed(x, w), w)?, w, rscale)
}

/// `log(base, x)`: `log_var`. `log(x)` and `log10(x)` are `log(10, x)`.
pub(crate) fn log(base: &WideNum, x: &WideNum) -> Result<AnyNum, String> {
    check_log_argument(base)?;
    check_log_argument(x)?;
    let (base_weight, x_weight) = (estimate_ln_dweight(base), estimate_ln_dweight(x));
    let rscale = result_scale((MIN_SIG_DIGITS - (x_weight - base_weight)).max(i64::from(base.s)).max(i64::from(x.s)));
    if base.m == pow10(i64::from(base.s)) {
        return Err(DIVISION_BY_ZERO.to_string());
    }
    // A base near one has a tiny logarithm, which magnifies the error in the
    // dividend's; and a large quotient needs places for its integer digits.
    let w = rscale + GUARD + 4 + (-base_weight).max(0) + (x_weight - base_weight).max(0);
    let (lb, lx) = (ln_fixed(&fixed(base, w), w)?, ln_fixed(&fixed(x, w), w)?);
    finish(&div_round(&(lx * pow10(w)), &lb), w, rscale)
}

/// Whether `x` is a whole number, as `power_var` asks it of the exponent.
fn is_integral(x: &WideNum) -> bool {
    let v = digits(x);
    v.digits.is_empty() || v.digits.len() as i64 <= v.weight + 1
}

/// `power(numeric, numeric)` and `numeric ^ numeric`.
pub(crate) fn power(base: &WideNum, exponent: &WideNum) -> Result<AnyNum, String> {
    if base.m.is_zero() && exponent.m.is_negative() {
        return Err(ZERO_TO_NEGATIVE.to_string());
    }
    if is_integral(exponent) {
        let whole = &exponent.m / pow10(i64::from(exponent.s));
        if let Some(n) = whole.to_i32() {
            return power_int(base, n, i64::from(exponent.s));
        }
    }
    if base.m.is_zero() {
        // `power_var`: zero to a non-integer power is zero, shown at sixteen
        // places.
        return Ok(zero_at(MIN_SIG_DIGITS));
    }
    let negative = if base.m.is_negative() {
        if !is_integral(exponent) {
            return Err(NEGATIVE_TO_FRACTION.to_string());
        }
        // An integer too large for an int: odd if its units digit is.
        let v = digits(exponent);
        v.digits.len() as i64 == v.weight + 1 && v.digits.last().is_some_and(|d| d & 1 == 1)
    } else {
        false
    };
    let base = base.abs();

    // The estimate of the result's weight that decides its scale, made as
    // `power_var` makes it: ln(base) to about eight significant digits, the
    // product with the exponent rounded at the same scale, then read as a
    // double.
    let ln_weight = estimate_ln_dweight(&base);
    let low = (8 - ln_weight).max(0);
    let lw = low + GUARD;
    let ln_low = div_round(&ln_fixed(&fixed(&base, lw), lw)?, &pow10(GUARD));
    let product = div_round(&(ln_low * &exponent.m), &pow10(i64::from(exponent.s)));
    let val = product.to_f64().unwrap_or(f64::INFINITY) / 10f64.powi(low as i32);
    if val.abs() > MAX_RESULT_SCALE * 3.01 {
        return if val > 0.0 { Err(OVERFLOW.to_string()) } else { Ok(zero_at(MAX_DISPLAY_SCALE)) };
    }
    let weight = val * 0.434294481903252;
    let rscale = result_scale((MIN_SIG_DIGITS - weight as i64).max(i64::from(base.s)).max(i64::from(exponent.s)));
    let exponent_digits = exponent.m.abs().to_str_radix(10).len() as i64 - i64::from(exponent.s);
    let w = rscale + GUARD + 4 + weight.max(0.0) as i64 + exponent_digits.max(0) + (-ln_weight).max(0);
    let ln_base = ln_fixed(&fixed(&base, w), w)?;
    let scaled = div_round(&(ln_base * fixed(exponent, w)), &pow10(w));
    let v = exp_fixed(&scaled, w)?;
    let v = if negative { -v } else { v };
    finish(&v, w, rscale)
}

/// `power_var_int`: a base raised to an exponent that fits an `int`, at the
/// scale numeric.c picks from a double-precision estimate of the result's
/// weight.
fn power_int(base: &WideNum, n: i32, exponent_scale: i64) -> Result<AnyNum, String> {
    let v = digits(base);
    let f = if v.digits.is_empty() {
        0.0
    } else {
        let mut f = f64::from(v.digits[0]);
        let mut p = v.weight * 4;
        for d in v.digits.iter().skip(1).take(3) {
            f = f * 10000.0 + f64::from(*d);
            p -= 4;
        }
        f64::from(n) * (f.abs().log10() + p as f64)
    };
    if f > (WEIGHT_MAX + 1.0) * 4.0 * 1.01 {
        return Err(OVERFLOW.to_string());
    }
    if f + 1.0 < -(MAX_DISPLAY_SCALE as f64) * 1.01 {
        return Ok(zero_at(MAX_DISPLAY_SCALE));
    }
    let rscale = result_scale((MIN_SIG_DIGITS - f as i64).max(i64::from(base.s)).max(exponent_scale));
    let s = i64::from(base.s);
    let m = base.m.clone();
    let rs = pow10(rscale);
    let digits_of_base = base.m.abs().to_str_radix(10).len() as u64;
    let value = match n {
        // 0 ^ 0 is 1, as SQL:2003 has it.
        0 => rs,
        1 => div_round(&(m * rs), &pow10(s)),
        _ if base.m.is_zero() => {
            if n < 0 {
                return Err(DIVISION_BY_ZERO.to_string());
            }
            BigInt::zero()
        }
        _ if u64::from(n.unsigned_abs()) * digits_of_base
            <= if f > 1000.0 { EXACT_LONG_POWER_DIGITS } else { EXACT_POWER_DIGITS } =>
        {
            let k = n.unsigned_abs();
            let num = m.pow(k);
            let den = pow10(s * i64::from(k));
            if n > 0 { div_round(&(num * rs), &den) } else { div_round(&(den * rs), &num) }
        }
        _ => {
            // Too many digits to raise exactly: through ln and exp, wide
            // enough for the result's integer digits and the exponent's.
            let magnitude = base.abs();
            let w = rscale + GUARD + 4 + f.max(0.0) as i64 + 10 + (-estimate_ln_dweight(&magnitude)).max(0);
            let ln_base = ln_fixed(&fixed(&magnitude, w), w)?;
            let v = exp_fixed(&(ln_base * n), w)?;
            let v = if base.m.is_negative() && n % 2 != 0 { -v } else { v };
            return finish(&v, w, rscale);
        }
    };
    finish(&value, rscale, rscale)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::wide_numeric::parse_text;

    fn n(text: &str) -> WideNum {
        parse_text(text).unwrap()
    }

    fn show(r: Result<AnyNum, String>) -> String {
        match r {
            Ok(v) => v.to_text(),
            Err(e) => format!("ERROR: {e}"),
        }
    }

    /// Every figure here is PostgreSQL 17's own answer, digits and places.
    #[test]
    fn exp_and_ln_agree_with_postgres() {
        for (arg, want) in [
            ("1.0", "2.7182818284590452"),
            ("1.50", "4.4816890703380648"),
            ("0", "1.0000000000000000"),
            ("88.0", "165163625499400185552832979626485876707.0"),
            ("1.123456789012345678901234567890", "3.075467090314884708969442161416"),
        ] {
            assert_eq!(show(exp(&n(arg))), want, "exp({arg})");
        }
        for (arg, want) in [
            ("2.0", "0.6931471805599453"),
            ("1", "0.0000000000000000"),
            ("1e-30", "-69.077552789821370520539743640531"),
            ("1.0000001", "0.00000009999999500000033"),
        ] {
            assert_eq!(show(ln(&n(arg))), want, "ln({arg})");
        }
        assert_eq!(show(ln(&n("0"))), format!("ERROR: {LOG_OF_ZERO}"));
        assert_eq!(show(ln(&n("-1.5"))), format!("ERROR: {LOG_OF_NEGATIVE}"));
        // Past an i128, as PostgreSQL 18 answers them.
        assert_eq!(show(exp(&n("-83.0"))), "0.0000000000000000000000000000000000008985825944049381");
        assert_eq!(show(exp(&n("100.0"))), "26881171418161354484126255515800135873611118.8");
        let tiny = show(exp(&n("-700.0")));
        assert_eq!(tiny.len(), 322, "{tiny}");
        assert_eq!(show(ln(&n("1e60"))), "138.15510557964274");
        assert_eq!(show(power(&n("2.0"), &n("200"))), "1606938044258990275541962092341162602522202993782792835301376.0");
        assert_eq!(show(exp(&n("7000"))), format!("ERROR: {OVERFLOW}"));
    }

    #[test]
    fn log_agrees_with_postgres() {
        for (base, arg, want) in [
            ("10", "100.0", "2.0000000000000000"),
            ("2.0", "8.0", "3.0000000000000000"),
            ("2", "8", "3.0000000000000000"),
            ("10", "0.001", "-3.0000000000000000"),
        ] {
            assert_eq!(show(log(&n(base), &n(arg))), want, "log({base}, {arg})");
        }
        assert_eq!(show(log(&n("1"), &n("10.0"))), "ERROR: division by zero");
        assert_eq!(show(log(&n("0"), &n("10.0"))), format!("ERROR: {LOG_OF_ZERO}"));
        assert_eq!(show(log(&n("10"), &n("-1"))), format!("ERROR: {LOG_OF_NEGATIVE}"));
    }

    #[test]
    fn power_agrees_with_postgres() {
        for (base, e, want) in [
            ("2.0", "10", "1024.0000000000000"),
            ("2", "0.5", "1.4142135623730950"),
            ("10.0", "-3", "0.0010000000000000000"),
            ("0.0", "0", "1.0000000000000000"),
            ("1.5", "2.5", "2.7556759606310754"),
            ("-2.0", "3", "-8.0000000000000000"),
            ("-2.0", "3.0", "-8.0000000000000000"),
            ("2.00", "100", "1267650600228229401496703205376.00"),
            ("1.0001", "10000", "2.7181459268252249"),
        ] {
            assert_eq!(show(power(&n(base), &n(e))), want, "power({base}, {e})");
        }
        // A hundred thousand digits, at once; and past the exact power's
        // reach, stopped when the statement is.
        assert_eq!(show(power(&n("10"), &n("100000"))), format!("1{}", "0".repeat(100_000)));
        assert_eq!(show(power(&n("0.0"), &n("-1"))), format!("ERROR: {ZERO_TO_NEGATIVE}"));
        assert_eq!(show(power(&n("-8"), &n("0.3333"))), format!("ERROR: {NEGATIVE_TO_FRACTION}"));
    }

    /// `1.5001 ^ 700000` has 123,000 digits and takes minutes: a statement
    /// cancelled, or past its time, ends at the next turn.
    #[tokio::test]
    async fn a_long_power_ends_with_its_statement() {
        let cancel = std::sync::Arc::new(crate::core::cancel::StatementCancel::new(Some(
            std::time::Instant::now() + std::time::Duration::from_millis(50),
        )));
        let e = crate::core::cancel::STATEMENT_CANCEL
            .scope(cancel, async { show(power(&n("1.5001"), &n("700000"))) })
            .await;
        assert_eq!(e, "ERROR: canceling statement due to statement timeout");
    }

    /// The base-10000 digits estimate_ln_dweight and power_var_int read.
    #[test]
    fn digits_are_numeric_cs() {
        let v = digits(&n("12345.6789"));
        assert_eq!((v.weight, v.digits), (1, vec![1, 2345, 6789]));
        let v = digits(&n("0.00012"));
        assert_eq!((v.weight, v.digits), (-1, vec![1, 2000]));
        let v = digits(&n("10000"));
        assert_eq!((v.weight, v.digits), (1, vec![1]));
        assert!(digits(&n("0.000")).digits.is_empty());
    }
}
