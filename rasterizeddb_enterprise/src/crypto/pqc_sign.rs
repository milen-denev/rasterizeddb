//! ML-DSA-65 (FIPS 204), AWS-LC's, with a key's 32-byte material as the seed
//! (FIPS 204's ξ): `VAULT … SIGN KEY` on a key of type `mldsa65`, and the
//! ledger's anchor signatures. The signing key is derived on each use and
//! dropped after; it is never stored or returned.
//!
//! Keys and signatures are the standard's, so what the `ml-dsa` crate
//! signed before AWS-LC still verifies, and a seed gives the same key.

use aws_lc_rs::signature::{ML_DSA_65, ML_DSA_65_SIGNING, PqdsaKeyPair, UnparsedPublicKey};

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len() / 2).map(|i| u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()).collect()
}

/// The key pair `seed` gives.
pub fn key(seed: &[u8; 32]) -> PqdsaKeyPair {
    PqdsaKeyPair::from_seed(&ML_DSA_65_SIGNING, seed).expect("any 32 bytes are an ML-DSA-65 seed")
}

/// `key`'s signature over `msg`, in bytes.
pub fn sign_bytes(key: &PqdsaKeyPair, msg: &[u8]) -> Vec<u8> {
    let mut sig = vec![0u8; ML_DSA_65_SIGNING.signature_len()];
    let n = key.sign(msg, &mut sig).expect("ML-DSA-65 signing");
    sig.truncate(n);
    sig
}

/// `key`'s verifying key, in bytes.
pub fn public_bytes(key: &PqdsaKeyPair) -> Vec<u8> {
    use aws_lc_rs::signature::KeyPair;
    key.public_key().as_ref().to_vec()
}

/// Whether `sig` is `public`'s signature over `msg`.
pub fn verify_bytes(public: &[u8], msg: &[u8], sig: &[u8]) -> bool {
    UnparsedPublicKey::new(&ML_DSA_65, public).verify(msg, sig).is_ok()
}

/// The signature, hex.
pub fn sign(seed: &[u8; 32], msg: &[u8]) -> String {
    hex(&sign_bytes(&key(seed), msg))
}

/// Whether `sig_hex` signs `msg`.
pub fn verify(seed: &[u8; 32], msg: &[u8], sig_hex: &str) -> bool {
    let Some(sig) = unhex(sig_hex) else { return false };
    verify_bytes(&public_bytes(&key(seed)), msg, &sig)
}

/// The verifying key, hex: what anyone checks signatures with.
pub fn public(seed: &[u8; 32]) -> String {
    hex(&public_bytes(&key(seed)))
}

#[cfg(test)]
mod tests {
    #[test]
    fn signs_and_verifies() {
        let seed = [7u8; 32];
        let s = super::sign(&seed, b"msg");
        assert!(super::verify(&seed, b"msg", &s));
        assert!(!super::verify(&seed, b"other", &s));
        assert!(!super::public(&seed).is_empty());
    }

    /// The `ml-dsa` crate (what signed before AWS-LC) and AWS-LC give the
    /// same key from a seed, and each verifies the other's signatures.
    #[test]
    fn signatures_made_before_aws_lc_still_verify() {
        use ml_dsa::{KeyExport, Keypair, MlDsa65, Signature, SignatureEncoding, Signer, SigningKey, Verifier};
        let seed = [42u8; 32];
        let old = SigningKey::<MlDsa65>::from_seed(&seed.into());
        assert_eq!(old.verifying_key().to_bytes().as_slice(), super::public_bytes(&super::key(&seed)).as_slice());
        let old_sig: Signature<MlDsa65> = old.sign(b"an anchor");
        assert!(super::verify_bytes(&super::public_bytes(&super::key(&seed)), b"an anchor", old_sig.to_bytes().as_slice()));
        let new_sig = super::sign_bytes(&super::key(&seed), b"an anchor");
        let parsed = Signature::<MlDsa65>::try_from(new_sig.as_slice()).unwrap();
        assert!(old.verifying_key().verify(b"an anchor", &parsed).is_ok());
    }
}
