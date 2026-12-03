//! The service's own CA: it signs the client certificates (from a CSR, so a
//! client's private key never leaves its host) and, unless a public CA's
//! certificate is configured, the service's own server certificate.
//!
//! The CA's private key lives in the store's vault (`ca/key`, sealed under
//! the master key) and, while the service runs, in locked pages here
//! (PKCS#8). It is parsed into a signing key only for the moment a
//! certificate is signed, and that copy is wiped when it is dropped (the
//! process's allocator wipes every freed block). It is made at the first
//! start.

use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, SanType, SerialNumber,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use zeroize::Zeroizing;

pub struct Ca {
    pub cert_der: Vec<u8>,
    key: rasterizeddb_enterprise::crypto::secure::SecretBuf,
}

fn serial() -> SerialNumber {
    let mut b = [0u8; 16];
    rasterizeddb_enterprise::crypto::fill_random(&mut b).expect("the OS random source");
    b[0] &= 0x7f;
    SerialNumber::from_slice(&b)
}

fn days_from_now(days: u32) -> (time::OffsetDateTime, time::OffsetDateTime) {
    let now = time::OffsetDateTime::now_utc();
    // A little slack backwards for a caller whose clock is behind.
    (now - time::Duration::minutes(5), now + time::Duration::days(days as i64))
}

pub struct Issued {
    pub pem: String,
    pub fingerprint: String,
    pub subject: String,
    pub serial: String,
    /// Microseconds since the epoch.
    pub not_after: i64,
}

impl Ca {
    /// A new CA: ECDSA P-256, ten years.
    pub fn create() -> Result<(Ca, Zeroizing<Vec<u8>>), String> {
        let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).map_err(|e| e.to_string())?;
        let mut params = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::OrganizationName, "RasterizedDB");
        dn.push(DnType::CommonName, "RasterizedDB Key Service CA");
        params.distinguished_name = dn;
        params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign, KeyUsagePurpose::DigitalSignature];
        params.serial_number = Some(serial());
        (params.not_before, params.not_after) = days_from_now(3653);
        let cert = params.self_signed(&key).map_err(|e| e.to_string())?;
        let pkcs8 = Zeroizing::new(key.serialize_der());
        let held = rasterizeddb_enterprise::crypto::secure::SecretBuf::from_slice(&pkcs8)?;
        Ok((Ca { cert_der: cert.der().to_vec(), key: held }, pkcs8))
    }

    pub fn open(cert_der: Vec<u8>, key_pkcs8: &[u8]) -> Result<Ca, String> {
        let key = KeyPair::try_from(key_pkcs8).map_err(|e| format!("the CA key: {e}"))?;
        Issuer::from_ca_cert_der(&CertificateDer::from(cert_der.clone()), &key).map_err(|e| format!("the CA certificate: {e}"))?;
        drop(key);
        Ok(Ca { cert_der, key: rasterizeddb_enterprise::crypto::secure::SecretBuf::from_slice(key_pkcs8)? })
    }

    /// SHA-256 of the certificate (DER), hex: how a CA is named in records.
    pub fn fingerprint(&self) -> String {
        crate::crypto::sha256_hex(&self.cert_der)
    }

    /// The CA's key (PKCS#8), for its recovery copy.
    pub fn pkcs8(&self) -> &[u8] {
        self.key.as_slice()
    }

    pub fn pem(&self) -> String {
        pem_of("CERTIFICATE", &self.cert_der)
    }

    /// The signing key, for one signature.
    fn signing_key(&self) -> Result<KeyPair, String> {
        KeyPair::try_from(self.key.as_slice()).map_err(|e| format!("the CA key: {e}"))
    }

    /// A client certificate for `identity` from `csr_pem`: the CSR's
    /// signature is checked (it proves the key), its public key is taken and
    /// nothing else of it. Subject `CN=<identity>`, client authentication
    /// only, `days` long.
    pub fn issue_client(&self, csr_pem: &str, identity: &str, days: u32) -> Result<Issued, String> {
        let csr = CertificateSigningRequestParams::from_pem(csr_pem).map_err(|e| format!("the CSR: {e}"))?;
        let mut params = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::OrganizationName, "RasterizedDB Key Service");
        dn.push(DnType::CommonName, identity);
        params.distinguished_name = dn;
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.use_authority_key_identifier_extension = true;
        let sn = serial();
        let serial_hex = crate::crypto::hex(&sn.to_bytes());
        params.serial_number = Some(sn);
        (params.not_before, params.not_after) = days_from_now(days);
        let not_after = (params.not_after.unix_timestamp_nanos() / 1000) as i64;
        let ca_key = self.signing_key()?;
        let issuer = Issuer::from_ca_cert_der(&CertificateDer::from(self.cert_der.clone()), &ca_key).map_err(|e| e.to_string())?;
        let cert = params.signed_by(&csr.public_key, &issuer).map_err(|e| e.to_string())?;
        drop(issuer);
        drop(ca_key);
        let der = cert.der().to_vec();
        Ok(Issued {
            fingerprint: crate::crypto::sha256_hex(&der),
            subject: subject_of(&der).unwrap_or_default(),
            pem: cert.pem(),
            serial: serial_hex,
            not_after,
        })
    }

    /// A server certificate for `names` (DNS names or IP addresses) and its
    /// key, made in memory: the key is never written anywhere.
    pub fn issue_server(&self, names: &[String], days: u32) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
        let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).map_err(|e| e.to_string())?;
        let mut params = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::OrganizationName, "RasterizedDB Key Service");
        dn.push(DnType::CommonName, names.first().map(String::as_str).unwrap_or("rasterizeddb-kms"));
        params.distinguished_name = dn;
        params.subject_alt_names = names
            .iter()
            .map(|n| match n.trim_matches(|c| c == '[' || c == ']').parse::<std::net::IpAddr>() {
                Ok(ip) => Ok(SanType::IpAddress(ip)),
                Err(_) => n.clone().try_into().map(SanType::DnsName).map_err(|e| format!("server_name {n}: {e}")),
            })
            .collect::<Result<_, String>>()?;
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.use_authority_key_identifier_extension = true;
        params.serial_number = Some(serial());
        (params.not_before, params.not_after) = days_from_now(days);
        let ca_key = self.signing_key()?;
        let issuer = Issuer::from_ca_cert_der(&CertificateDer::from(self.cert_der.clone()), &ca_key).map_err(|e| e.to_string())?;
        let cert = params.signed_by(&key, &issuer).map_err(|e| e.to_string())?;
        drop(issuer);
        drop(ca_key);
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
        Ok((vec![cert.der().clone(), CertificateDer::from(self.cert_der.clone())], key_der))
    }
}

/// The subject of a certificate, as text (`O=…, CN=…`).
pub fn subject_of(der: &[u8]) -> Option<String> {
    let (_, cert) = x509_parser::parse_x509_certificate(der).ok()?;
    Some(cert.tbs_certificate.subject.to_string())
}

/// When a certificate ends, in microseconds since the epoch.
pub fn not_after_micros(der: &[u8]) -> Option<i64> {
    let (_, cert) = x509_parser::parse_x509_certificate(der).ok()?;
    Some(cert.validity().not_after.timestamp().saturating_mul(1_000_000))
}

pub fn pem_of(label: &str, der: &[u8]) -> String {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD.encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).expect("base64"));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

/// A key pair and its CSR, made on the client's host (`rasterizeddb_kms
/// csr`): the key stays there, the CSR goes to the service's admin.
pub fn make_csr(name: &str) -> Result<(Zeroizing<String>, String), String> {
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).map_err(|e| e.to_string())?;
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, name);
    params.distinguished_name = dn;
    let csr = params.serialize_request(&key).map_err(|e| e.to_string())?;
    Ok((Zeroizing::new(key.serialize_pem()), csr.pem().map_err(|e| e.to_string())?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ca_issues_from_a_csr_and_reopens() {
        let (ca, pkcs8) = Ca::create().unwrap();
        let (_key, csr) = make_csr("whatever").unwrap();
        let issued = ca.issue_client(&csr, "app-1", 30).unwrap();
        assert!(issued.subject.contains("CN=app-1"), "{}", issued.subject);
        assert_eq!(issued.fingerprint.len(), 64);
        let again = Ca::open(ca.cert_der.clone(), &pkcs8).unwrap();
        let (chain, _) = again.issue_server(&["localhost".into(), "::1".into(), "127.0.0.1".into()], 30).unwrap();
        assert_eq!(chain.len(), 2);
        assert!(ca.issue_client("-----BEGIN CERTIFICATE REQUEST-----\nAAAA\n-----END CERTIFICATE REQUEST-----\n", "x", 1).is_err());
        // Ten years, and named by its certificate's hash.
        let end = not_after_micros(&ca.cert_der).unwrap();
        let years = (end - crate::state::now_micros()) / crate::state::DAY_US / 365;
        assert!((9..=10).contains(&years), "{years}");
        assert_eq!(ca.fingerprint(), crate::crypto::sha256_hex(&ca.cert_der));
    }
}
