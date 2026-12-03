//! The escrow's private key, split among several holders.
//!
//! The escrow key opens everything: with it and a backup of the store, every
//! software key comes back (`recover`). Kept as one file, whoever holds that
//! file holds all of it. Split (`escrow-split`), it is `n` share files of
//! which any `t` put the key back together and any `t - 1` say nothing about
//! it at all (Shamir's scheme over GF(2⁸), a polynomial of degree `t - 1`
//! per byte of the key, its constant term the byte).
//!
//! A share file is text:
//!
//! ```text
//! rdb-kms-escrow-share v1
//! escrow 0123456789abcdef      the escrow public key's fingerprint
//! threshold 3
//! share 2                      this share's number (the polynomial's x)
//! data <192 hex characters>
//! sum <16 hex characters>      SHA-256 of the lines above: a typing error shows
//! ```
//!
//! `recover --escrow-share <file>` (given `t` times) combines them in locked
//! memory; the key is checked against the fingerprint the shares name, and
//! never written anywhere.

use zeroize::Zeroizing;

/// The escrow key file's content in bytes: ML-KEM's two seeds and X25519's
/// secret.
pub const SECRET_LEN: usize = 96;

const HEAD: &str = "rdb-kms-escrow-share v1";

/// Multiplication in GF(2⁸), the AES polynomial x⁸ + x⁴ + x³ + x + 1.
/// Constant time in its operands: no table, no branch on a secret bit.
fn mul(a: u8, b: u8) -> u8 {
    let (mut a, mut b, mut p) = (a, b, 0u8);
    for _ in 0..8 {
        p ^= a & 0u8.wrapping_sub(b & 1);
        let carry = 0u8.wrapping_sub(a >> 7);
        a = (a << 1) ^ (0x1b & carry);
        b >>= 1;
    }
    p
}

/// `a`'s inverse: a²⁵⁴ (the group has 255 elements). `a` is never 0 here.
fn inv(a: u8) -> u8 {
    let mut r = 1u8;
    let mut base = a;
    let mut e = 254u8;
    while e > 0 {
        if e & 1 == 1 {
            r = mul(r, base);
        }
        base = mul(base, base);
        e >>= 1;
    }
    r
}

#[derive(Clone)]
pub struct Share {
    /// The escrow public key's fingerprint.
    pub escrow: String,
    pub threshold: u8,
    /// 1 to 255.
    pub index: u8,
    pub data: Zeroizing<Vec<u8>>,
}

fn hex(bytes: &[u8]) -> Zeroizing<String> {
    Zeroizing::new(crate::crypto::hex(bytes))
}

/// `secret` as `shares` shares, any `threshold` of which give it back.
pub fn split(secret: &[u8], escrow: &str, shares: u8, threshold: u8) -> Result<Vec<Share>, String> {
    if threshold < 2 {
        return Err("a threshold of 1 is no split: every share would be the key".to_string());
    }
    if shares < threshold {
        return Err(format!("{shares} share(s) cannot meet a threshold of {threshold}"));
    }
    let mut out: Vec<Share> =
        (1..=shares).map(|x| Share { escrow: escrow.to_string(), threshold, index: x, data: Zeroizing::new(vec![0u8; secret.len()]) }).collect();
    let mut coeff = Zeroizing::new(vec![0u8; threshold as usize - 1]);
    for (i, byte) in secret.iter().enumerate() {
        rasterizeddb_enterprise::crypto::fill_random(&mut coeff[..])?;
        for s in out.iter_mut() {
            // Horner, from the highest coefficient down to the secret byte.
            let mut y = 0u8;
            for c in coeff.iter().rev() {
                y = mul(y, s.index) ^ c;
            }
            s.data[i] = mul(y, s.index) ^ byte;
        }
    }
    Ok(out)
}

/// The secret from `shares` (at least their threshold, of one split).
pub fn combine(shares: &[Share]) -> Result<Zeroizing<Vec<u8>>, String> {
    let first = shares.first().ok_or("no shares")?;
    let t = first.threshold as usize;
    if shares.len() < t {
        return Err(format!("{} share(s) given; this key needs {t}", shares.len()));
    }
    for s in shares {
        if s.escrow != first.escrow || s.threshold != first.threshold || s.data.len() != first.data.len() {
            return Err(format!("share {} is not of the same split as share {}", s.index, first.index));
        }
    }
    let used = &shares[..t];
    for (i, a) in used.iter().enumerate() {
        if a.index == 0 || used[..i].iter().any(|b| b.index == a.index) {
            return Err(format!("share {} is given twice (or is not a share number)", a.index));
        }
    }
    // Lagrange's basis at x = 0: ∏ x_j / (x_j − x_i), and subtraction is XOR.
    let basis: Vec<u8> = used
        .iter()
        .map(|a| {
            let mut num = 1u8;
            let mut den = 1u8;
            for b in used.iter().filter(|b| b.index != a.index) {
                num = mul(num, b.index);
                den = mul(den, b.index ^ a.index);
            }
            mul(num, inv(den))
        })
        .collect();
    let mut secret = Zeroizing::new(vec![0u8; first.data.len()]);
    for (i, out) in secret.iter_mut().enumerate() {
        for (s, l) in used.iter().zip(&basis) {
            *out ^= mul(s.data[i], *l);
        }
    }
    Ok(secret)
}

impl Share {
    fn body(&self) -> Zeroizing<String> {
        Zeroizing::new(format!(
            "{HEAD}\nescrow {}\nthreshold {}\nshare {}\ndata {}\n",
            self.escrow,
            self.threshold,
            self.index,
            hex(&self.data).as_str()
        ))
    }

    pub fn to_text(&self) -> Zeroizing<String> {
        let body = self.body();
        let sum = &crate::crypto::sha256_hex(body.as_bytes())[..16];
        Zeroizing::new(format!("{}sum {sum}\n", body.as_str()))
    }

    pub fn parse(text: &str, source: &str) -> Result<Share, String> {
        let bad = |what: &str| format!("{source}: {what}");
        let mut lines = text.lines().map(str::trim).filter(|l| !l.is_empty());
        if lines.next() != Some(HEAD) {
            return Err(bad("not an escrow share (its first line is 'rdb-kms-escrow-share v1')"));
        }
        let mut field = |name: &str| -> Result<String, String> {
            let line = lines.next().ok_or_else(|| bad(&format!("the {name} line is missing")))?;
            line.strip_prefix(name).and_then(|v| v.strip_prefix(' ')).map(|v| v.trim().to_string()).ok_or_else(|| bad(&format!("expected '{name} …'")))
        };
        let escrow = field("escrow")?;
        let threshold = field("threshold")?.parse::<u8>().map_err(|_| bad("a bad threshold"))?;
        let index = field("share")?.parse::<u8>().map_err(|_| bad("a bad share number"))?;
        let data_hex = Zeroizing::new(field("data")?);
        let sum = field("sum")?;
        let data = Zeroizing::new(crate::crypto::unhex(&data_hex).ok_or_else(|| bad("the data is not hex"))?);
        if threshold < 2 || index == 0 || data.is_empty() {
            return Err(bad("a bad threshold, share number or data"));
        }
        let share = Share { escrow, threshold, index, data };
        if crate::crypto::sha256_hex(share.body().as_bytes())[..16] != sum.to_ascii_lowercase() {
            return Err(bad("its checksum does not match: the file was changed or mistyped"));
        }
        Ok(share)
    }

    pub fn read(path: &std::path::Path) -> Result<Share, String> {
        let text = Zeroizing::new(std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?);
        Share::parse(&text, &path.display().to_string())
    }
}

/// The escrow key from share files: checked against the fingerprint they
/// name before it is returned.
pub fn key_from_shares(paths: &[std::path::PathBuf]) -> Result<rasterizeddb_enterprise::crypto::pqc::MlKemKey, String> {
    Ok(open_shares(paths)?.0)
}

/// The escrow key's 96 bytes from share files, checked the same way: for
/// splitting it again among other holders, in memory.
pub fn secret_from_shares(paths: &[std::path::PathBuf]) -> Result<Zeroizing<Vec<u8>>, String> {
    Ok(open_shares(paths)?.1)
}

fn open_shares(paths: &[std::path::PathBuf]) -> Result<(rasterizeddb_enterprise::crypto::pqc::MlKemKey, Zeroizing<Vec<u8>>), String> {
    use rasterizeddb_enterprise::crypto::pqc::{MlKemKey, MlKemPublic};
    let shares = paths.iter().map(|p| Share::read(p)).collect::<Result<Vec<_>, _>>()?;
    let secret = combine(&shares)?;
    if secret.len() != SECRET_LEN {
        return Err("the shares are not of an escrow key".to_string());
    }
    let key = MlKemKey::from_hex(&hex(&secret), "the escrow shares")?;
    let fp = MlKemPublic::from_hex(&key.public_hex(), "the escrow shares")?.fingerprint();
    if fp != shares[0].escrow {
        return Err(format!(
            "the shares combine to a key with fingerprint {fp}, not {}: a share is wrong, or they are of different splits",
            shares[0].escrow
        ));
    }
    Ok((key, secret))
}

/// The escrow key file's 96 bytes.
pub fn read_key_file(path: &std::path::Path) -> Result<Zeroizing<Vec<u8>>, String> {
    let text = Zeroizing::new(std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?);
    let bytes = Zeroizing::new(crate::crypto::unhex(text.trim()).ok_or_else(|| format!("{}: not hex", path.display()))?);
    if bytes.len() != SECRET_LEN {
        return Err(format!("{}: an escrow key file holds 192 hex characters", path.display()));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_field_is_a_field() {
        // The AES specification's own example: {57} · {83} = {c1}.
        assert_eq!(mul(0x57, 0x83), 0xc1);
        for a in 1..=255u8 {
            assert_eq!(mul(a, inv(a)), 1, "{a}");
            assert_eq!(mul(a, 1), a);
            assert_eq!(mul(a, 0), 0);
        }
    }

    #[test]
    fn any_threshold_of_shares_gives_the_secret_and_fewer_do_not() {
        let secret: Vec<u8> = (0..SECRET_LEN as u8).map(|i| i.wrapping_mul(37) ^ 0x5c).collect();
        let shares = split(&secret, "fp", 5, 3).unwrap();
        // Every 3 of the 5, in every order of choice.
        for a in 0..5 {
            for b in 0..5 {
                for c in 0..5 {
                    if a == b || b == c || a == c {
                        continue;
                    }
                    let got = combine(&[shares[a].clone(), shares[b].clone(), shares[c].clone()]).unwrap();
                    assert_eq!(&got[..], &secret[..], "{a} {b} {c}");
                }
            }
        }
        // More than the threshold: the first three are used.
        assert_eq!(&combine(&shares).unwrap()[..], &secret[..]);
        // Two are not enough, and say so.
        assert!(combine(&shares[..2]).unwrap_err().contains("needs 3"));
        // Two shares interpolated as if the threshold were 2 give something else.
        let mut two = vec![shares[0].clone(), shares[1].clone()];
        two.iter_mut().for_each(|s| s.threshold = 2);
        assert_ne!(&combine(&two).unwrap()[..], &secret[..]);
        // The same share twice is refused.
        assert!(combine(&[shares[0].clone(), shares[0].clone(), shares[1].clone()]).is_err());
        // No share is the secret.
        assert!(shares.iter().all(|s| s.data[..] != secret[..]));
    }

    #[test]
    fn a_share_file_round_trips_and_a_changed_one_is_refused() {
        let shares = split(&[9u8; SECRET_LEN], "0123456789abcdef", 3, 2).unwrap();
        let text = shares[1].to_text();
        let back = Share::parse(&text, "t").unwrap();
        assert_eq!((back.index, back.threshold, back.escrow.as_str()), (2, 2, "0123456789abcdef"));
        assert_eq!(back.data[..], shares[1].data[..]);
        let changed = text.replacen("share 2", "share 3", 1);
        assert!(Share::parse(&changed, "t").err().unwrap().contains("checksum"));
        assert!(Share::parse("hello", "t").is_err());
        assert!(split(&[1u8; 4], "x", 3, 1).is_err());
        assert!(split(&[1u8; 4], "x", 2, 3).is_err());
    }
}
