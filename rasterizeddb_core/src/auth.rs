//! PostgreSQL authentication.
//!
//! Implements the methods a real client negotiates: SCRAM-SHA-256 (RFC 5802 and
//! RFC 7677), which every modern driver prefers, plus `md5` and cleartext for
//! older ones. Stored secrets use PostgreSQL's own verifier formats, so a
//! password hash can be moved between the two systems unchanged.
//!
//! # Why the password never reaches the server
//!
//! Under SCRAM the client proves it knows the password without sending it, and
//! the server stores only values derived from it. A stolen verifier cannot be
//! replayed as a password, which is the property `md5` and cleartext lack —
//! both are offered only because clients that speak nothing else still exist.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use md5::Digest;
use subtle::ConstantTimeEq;


/// Iteration count for new verifiers. PostgreSQL's own default.
pub const SCRAM_DEFAULT_ITERATIONS: u32 = 4096;

pub(crate) const SCRAM_SALT_LEN: usize = 16;
const SCRAM_NONCE_LEN: usize = 18;

/// How a connection is expected to authenticate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMethod {
    /// No verification. Every connection is accepted.
    Trust,
    /// The password crosses the wire as-is. Only safe under TLS.
    Password,
    /// Salted MD5. Legacy, and offered only for clients that speak nothing else.
    Md5,
    /// SCRAM-SHA-256. The default, and what modern drivers negotiate.
    ScramSha256,
    /// The caller is whoever the kernel says is at the other end of a unix
    /// socket: a role may log in without a password if its name is the name
    /// of the operating-system user connecting. Offered only on a unix
    /// socket, where that answer comes from the kernel rather than from the
    /// caller. A password, if a role has one, is stored as for SCRAM.
    Peer,
    /// The caller is whoever its TLS client certificate says, verified
    /// against `--pg-client-ca`: a role may log in without a password if its
    /// name is the certificate's subject common name, or the role
    /// `--pg-cert-map` gives the certificate's SHA-256 fingerprint. Only over
    /// TLS, and only with a certificate the CA signed.
    Cert,
}

impl AuthMethod {
    pub fn parse(text: &str) -> Option<Self> {
        Some(
            match text.trim().to_ascii_lowercase().replace('-', "").as_str() {
                "trust" => AuthMethod::Trust,
                "password" | "cleartext" => AuthMethod::Password,
                "md5" => AuthMethod::Md5,
                "scram" | "scramsha256" => AuthMethod::ScramSha256,
                "peer" => AuthMethod::Peer,
                "cert" | "certificate" => AuthMethod::Cert,
                _ => return None,
            },
        )
    }

    pub fn name(&self) -> &'static str {
        match self {
            AuthMethod::Trust => "trust",
            AuthMethod::Password => "password",
            AuthMethod::Md5 => "md5",
            AuthMethod::ScramSha256 => "scram-sha-256",
            AuthMethod::Peer => "peer",
            AuthMethod::Cert => "cert",
        }
    }
}

/// A stored secret, in one of PostgreSQL's verifier formats.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verifier {
    /// `SCRAM-SHA-256$<iterations>:<salt>$<stored key>:<server key>`
    Scram {
        iterations: u32,
        salt: Vec<u8>,
        stored_key: Vec<u8>,
        server_key: Vec<u8>,
    },
    /// `md5<hex>`, where the hex is `md5(password || username)`.
    Md5 { hex: String },
    /// A password stored as written. Accepted on input so an operator can set
    /// one directly, and upgraded to SCRAM whenever a verifier is built.
    Plain(String),
}

impl Verifier {
    /// Parses a stored secret, recognising PostgreSQL's formats.
    pub fn parse(stored: &str) -> Verifier {
        if let Some(rest) = stored.strip_prefix("SCRAM-SHA-256$") {
            if let Some(v) = parse_scram_verifier(rest) {
                return v;
            }
        }
        if let Some(hex) = stored.strip_prefix("md5") {
            if hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Verifier::Md5 {
                    hex: hex.to_ascii_lowercase(),
                };
            }
        }
        Verifier::Plain(stored.to_string())
    }

    /// Renders back to the stored form.
    pub fn to_stored(&self) -> String {
        match self {
            Verifier::Scram {
                iterations,
                salt,
                stored_key,
                server_key,
            } => format!(
                "SCRAM-SHA-256${}:{}${}:{}",
                iterations,
                BASE64.encode(salt),
                BASE64.encode(stored_key),
                BASE64.encode(server_key)
            ),
            Verifier::Md5 { hex } => format!("md5{}", hex),
            Verifier::Plain(p) => p.clone(),
        }
    }
}

fn parse_scram_verifier(rest: &str) -> Option<Verifier> {
    let (params, keys) = rest.split_once('$')?;
    let (iterations, salt) = params.split_once(':')?;
    let (stored_key, server_key) = keys.split_once(':')?;

    Some(Verifier::Scram {
        iterations: iterations.parse().ok()?,
        salt: BASE64.decode(salt).ok()?,
        stored_key: BASE64.decode(stored_key).ok()?,
        server_key: BASE64.decode(server_key).ok()?,
    })
}

// Through `core::fips`: the AWS-LC FIPS module in a `fips` build.
fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    crate::core::fips::hmac_sha256(key, data).to_vec()
}

fn sha256(data: &[u8]) -> Vec<u8> {
    crate::core::fips::sha256(data).to_vec()
}

/// Derives the SCRAM keys from a password and salt.
pub fn scram_keys(password: &str, salt: &[u8], iterations: u32) -> (Vec<u8>, Vec<u8>) {
    let mut salted = [0u8; 32];
    crate::core::fips::pbkdf2_sha256(password.as_bytes(), salt, iterations, &mut salted);

    let client_key = hmac(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let server_key = hmac(&salted, b"Server Key");
    (stored_key, server_key)
}

/// Builds a SCRAM verifier for a new password, with a fresh random salt.
pub fn build_scram_verifier(password: &str) -> Verifier {
    let mut salt = vec![0u8; SCRAM_SALT_LEN];
    fill_random(&mut salt);
    let (stored_key, server_key) = scram_keys(password, &salt, SCRAM_DEFAULT_ITERATIONS);
    Verifier::Scram {
        iterations: SCRAM_DEFAULT_ITERATIONS,
        salt,
        stored_key,
        server_key,
    }
}

/// The `md5(password || username)` hex PostgreSQL stores.
pub fn md5_verifier(user: &str, password: &str) -> Verifier {
    use md5::Md5;
    let mut hasher = Md5::new();
    hasher.update(password.as_bytes());
    hasher.update(user.as_bytes());
    Verifier::Md5 {
        hex: hex_lower(&hasher.finalize()),
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from_digit(u32::from(b >> 4), 16).unwrap());
        out.push(char::from_digit(u32::from(b & 0x0f), 16).unwrap());
    }
    out
}

/// Random bytes for salts and nonces.
///
/// From AWS-LC's generator (its CTR-DRBG, seeded from the OS; the validated
/// module's in a `fips` build). `fastrand` is a wyrand PRNG whose state is
/// recoverable from its output, so a client that saw a few nonces could
/// predict the next salt.
pub(crate) fn fill_random(out: &mut [u8]) {
    aws_lc_rs::rand::fill(out).expect("AWS-LC's random generator failed");
}

/// Seeds the generator behind [`fill_random`] on a thread of its own. AWS-LC
/// gathers the seed when the first random byte is asked for, 30 to 80 ms once
/// per process, and that was the first login's to wait for.
pub fn seed_random_early() {
    let started = std::thread::Builder::new().name("random-seed".to_string()).spawn(|| fill_random(&mut [0u8; 32]));
    if let Err(e) = started {
        log::debug!("The random generator is seeded at its first use: {e}");
    }
}

/// A nonce built from the printable ASCII SCRAM allows, excluding `,`.
fn make_nonce() -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    // 62 symbols: bytes at or above 248 (4 × 62) are dropped, so every
    // symbol is equally likely.
    let mut out = String::with_capacity(SCRAM_NONCE_LEN);
    let mut buf = [0u8; 64];
    while out.len() < SCRAM_NONCE_LEN {
        fill_random(&mut buf);
        for &b in &buf {
            if b < 248 && out.len() < SCRAM_NONCE_LEN {
                out.push(ALPHABET[usize::from(b) % ALPHABET.len()] as char);
            }
        }
    }
    out
}

/// Verifies the response to an `md5` challenge.
///
/// The client sends `md5(md5(password || username) || salt)`, so the server can
/// check it holding only the inner hash.
pub fn verify_md5(verifier: &Verifier, user: &str, salt: &[u8; 4], response: &str) -> bool {
    use md5::Md5;

    let inner = match verifier {
        Verifier::Md5 { hex } => hex.clone(),
        Verifier::Plain(password) => match md5_verifier(user, password) {
            Verifier::Md5 { hex } => hex,
            _ => unreachable!("md5_verifier returns Md5"),
        },
        // A SCRAM verifier stores no MD5-compatible secret; PostgreSQL cannot
        // answer an md5 challenge from one either.
        Verifier::Scram { .. } => return false,
    };

    let mut hasher = Md5::new();
    hasher.update(inner.as_bytes());
    hasher.update(salt);
    let expected = format!("md5{}", hex_lower(&hasher.finalize()));

    expected.as_bytes().ct_eq(response.as_bytes()).into()
}

/// Verifies a cleartext password.
pub fn verify_password(verifier: &Verifier, user: &str, password: &str) -> bool {
    match verifier {
        Verifier::Plain(stored) => stored.as_bytes().ct_eq(password.as_bytes()).into(),
        Verifier::Md5 { .. } => {
            let candidate = md5_verifier(user, password);
            candidate == *verifier
        }
        Verifier::Scram {
            iterations,
            salt,
            stored_key,
            ..
        } => {
            let (candidate, _) = scram_keys(password, salt, *iterations);
            candidate.ct_eq(stored_key).into()
        }
    }
}

/// The most PBKDF2 iterations a verifier may ask for where customers share
/// the server: the server derives with it at every login that sends the
/// password itself, and a role's owner chooses it.
pub const SCRAM_MAX_ITERATIONS: u32 = 100_000;

impl Verifier {
    /// Whether this server derives with it: `false` past
    /// [`SCRAM_MAX_ITERATIONS`] under a tenancy policy.
    pub fn is_affordable(&self) -> bool {
        self.within(SCRAM_MAX_ITERATIONS) || !crate::core::policy_hooks::installed()
    }

    fn within(&self, most: u32) -> bool {
        !matches!(self, Verifier::Scram { iterations, .. } if *iterations > most)
    }
}

/// Whether `password` is the one `verifier` was made from. A role that does
/// not exist or has no password (`None`) matches nothing, the empty password
/// included, and costs the same key derivation as one that has: how long a
/// refusal takes must not say which roles and databases there are. So does
/// one whose verifier is not [affordable](Verifier::is_affordable).
pub(crate) fn password_matches(verifier: Option<&Verifier>, user: &str, password: &str) -> bool {
    static STAND_IN: std::sync::OnceLock<Verifier> = std::sync::OnceLock::new();
    let verifier = verifier.filter(|v| v.is_affordable());
    if !matches!(verifier, Some(Verifier::Scram { .. })) {
        let stand_in = STAND_IN.get_or_init(|| build_scram_verifier("stand-in"));
        std::hint::black_box(verify_password(stand_in, user, password));
    }
    verifier.is_some_and(|v| verify_password(v, user, password))
}

/// Passwords checked at a time for one database and address, and the fewest
/// for all. The rest wait their turn, each no longer than its connection has
/// to log in.
const CHECKS_AT_ONCE: usize = 4;

/// The turns of logins from `address` to the database called `database`, by
/// the name they gave: one that does not exist has its own as one that does,
/// so how long a login waits does not say which it is. By address too, so
/// that nobody stands in line before another's logins.
fn password_turns(database: &str, address: Option<std::net::IpAddr>) -> std::sync::Arc<tokio::sync::Semaphore> {
    static KEYS: std::sync::LazyLock<std::hash::RandomState> = std::sync::LazyLock::new(Default::default);
    let key = std::hash::BuildHasher::hash_one(&*KEYS, (database, address));
    static TURNS: std::sync::Mutex<std::collections::BTreeMap<u64, std::sync::Arc<tokio::sync::Semaphore>>> =
        std::sync::Mutex::new(std::collections::BTreeMap::new());
    let mut all = TURNS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if all.len() > 256 {
        all.retain(|_, turns| std::sync::Arc::strong_count(turns) > 1);
    }
    all.entry(key).or_insert_with(|| std::sync::Arc::new(tokio::sync::Semaphore::new(CHECKS_AT_ONCE))).clone()
}

/// The turns of all of them together: half the processors, so that logins to
/// many made-up names leave the rest to the statements.
fn all_password_turns() -> std::sync::Arc<tokio::sync::Semaphore> {
    static ALL: std::sync::LazyLock<std::sync::Arc<tokio::sync::Semaphore>> = std::sync::LazyLock::new(|| {
        let half = std::thread::available_parallelism().map_or(1, |n| n.get()) / 2;
        std::sync::Arc::new(tokio::sync::Semaphore::new(half.max(CHECKS_AT_ONCE)))
    });
    ALL.clone()
}

/// [`password_matches`] on `runtime`'s blocking threads, [`CHECKS_AT_ONCE`]
/// for the `database` the client named and its address at a time: deriving a
/// key is milliseconds of a CPU, and anyone may ask for it. A check that
/// began ends even if its client left, and holds its turn until then.
pub(crate) async fn check_password(
    runtime: &tokio::runtime::Handle,
    database: &str,
    verifier: Option<Verifier>,
    user: &str,
    password: &str,
) -> bool {
    let turns = password_turns(database, crate::core::arrivals::from());
    let Ok(turn) = turns.acquire_owned().await else { return false };
    let Ok(of_all) = all_password_turns().acquire_owned().await else { return false };
    let (user, password) = (user.to_string(), password.to_string());
    runtime
        .spawn_blocking(move || {
            let _turns = (turn, of_all);
            password_matches(verifier.as_ref(), &user, &password)
        })
        .await
        .unwrap_or(false)
}

/// What an exchange is tied to, so that it cannot be relayed elsewhere.
///
/// A SCRAM exchange over TLS proves the caller knows the password. On its own
/// it does not prove the caller is speaking on *this* connection: an attacker
/// who can intercept — which, against a server whose certificate is not
/// verified, means anyone in the network path — can open its own connection to
/// the real server and pass the messages through in both directions. The proof
/// verifies, the attacker is logged in, and the client is talking to the
/// attacker.
///
/// Channel binding closes that. Both ends mix a value derived from their own
/// TLS connection into what is signed. A relay sits on two different
/// connections with two different values, so whichever one it forwards is wrong
/// at the other end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChannelBinding {
    /// Not bound. What PostgreSQL's plain `SCRAM-SHA-256` does, and all a
    /// client that speaks only that can do.
    None,
    /// RFC 9266 `tls-exporter`, exported from a TLS 1.3 connection.
    TlsExporter(Vec<u8>),
}

impl ChannelBinding {
    /// The GS2 channel-binding name, as it appears in `p=<name>`.
    pub fn name(&self) -> Option<&'static str> {
        match self {
            ChannelBinding::None => None,
            ChannelBinding::TlsExporter(_) => Some("tls-exporter"),
        }
    }

    fn data(&self) -> &[u8] {
        match self {
            ChannelBinding::None => &[],
            ChannelBinding::TlsExporter(data) => data,
        }
    }
}

/// The `c=` value that goes with a GS2 header: base64 of the header, followed
/// by the binding data when the header asked for binding.
fn cbind_input(gs2_header: &str, binding: &ChannelBinding) -> String {
    let mut input = gs2_header.as_bytes().to_vec();
    if gs2_header.starts_with("p=") {
        input.extend_from_slice(binding.data());
    }
    BASE64.encode(input)
}

/// Server side of a SCRAM-SHA-256 exchange.
#[derive(Debug)]
pub struct ScramServer {
    verifier: Verifier,
    client_first_bare: String,
    server_first: String,
    nonce: String,
    /// What the client's `c=` must be. Checked in [`ScramServer::finish`], so a
    /// GS2 header rewritten in flight — the downgrade that would strip channel
    /// binding — does not verify.
    expected_cbind: String,
}

impl ScramServer {
    /// Consumes the client's first message and produces the server's.
    ///
    /// `client_first` is the whole message including its GS2 header. The
    /// exchange is unbound: a client asking for channel binding is refused
    /// rather than silently served without it.
    pub fn start(verifier: Verifier, client_first: &str) -> Result<(Self, String), String> {
        Self::start_bound(verifier, client_first, &ChannelBinding::None)
    }

    /// As [`ScramServer::start`], bound to this connection.
    ///
    /// With a binding other than [`ChannelBinding::None`], binding is
    /// *mandatory*: a client that does not ask for it is refused. Anything else
    /// would let an attacker strip the protection by rewriting one header.
    pub fn start_bound(
        verifier: Verifier,
        client_first: &str,
        binding: &ChannelBinding,
    ) -> Result<(Self, String), String> {
        // GS2 header: `n,,` (client does not support binding), `y,,` (client
        // supports it but believes the server does not), or `p=<name>,,`
        // (bound).
        let comma = client_first
            .find(",,")
            .ok_or_else(|| "malformed SCRAM client-first message".to_string())?;
        let gs2_header = &client_first[..comma + 2];
        let bare = &client_first[comma + 2..];

        match (gs2_header.strip_prefix("p="), binding) {
            (Some(_), ChannelBinding::None) => {
                // Accepting `p=` and not binding would defeat the protection
                // the client asked for.
                return Err("channel binding is not supported".to_string());
            }
            (Some(name), _) => {
                let name = name.trim_end_matches(',');
                if Some(name) != binding.name() {
                    return Err(format!("unsupported channel binding: {}", name));
                }
            }
            (None, ChannelBinding::None) => {}
            (None, _) => {
                // The server supports binding, so a client that declined it is
                // either old or being downgraded. This protocol is spoken only
                // by clients that can bind, so it is the latter.
                return Err("this server requires channel binding".to_string());
            }
        }

        let client_nonce =
            field(bare, 'r').ok_or_else(|| "SCRAM client-first has no nonce".to_string())?;
        if client_nonce.is_empty() {
            return Err("SCRAM client-first has an empty nonce".to_string());
        }

        let (iterations, salt) = match &verifier {
            Verifier::Scram {
                iterations, salt, ..
            } => (*iterations, salt.clone()),
            // Only a SCRAM verifier can answer a SCRAM exchange. A fabricated
            // salt would let an attacker distinguish a missing user from a
            // wrong password, so one is derived deterministically instead.
            other => {
                let salt = decoy_salt(other);
                (SCRAM_DEFAULT_ITERATIONS, salt)
            }
        };

        let nonce = format!("{}{}", client_nonce, make_nonce());
        let server_first = format!("r={},s={},i={}", nonce, BASE64.encode(&salt), iterations);

        Ok((
            ScramServer {
                verifier,
                client_first_bare: bare.to_string(),
                server_first: server_first.clone(),
                nonce,
                expected_cbind: cbind_input(gs2_header, binding),
            },
            server_first,
        ))
    }

    /// Verifies the client's final message and produces the server's.
    pub fn finish(&self, client_final: &str) -> Result<String, String> {
        let nonce = field(client_final, 'r')
            .ok_or_else(|| "SCRAM client-final has no nonce".to_string())?;
        if nonce != self.nonce {
            return Err("SCRAM nonce does not match".to_string());
        }

        // `c=` repeats the GS2 header inside the signed message. Checking it
        // here is what makes a rewritten header — the way channel binding would
        // be stripped in flight — fail rather than pass unnoticed.
        let cbind = field(client_final, 'c')
            .ok_or_else(|| "SCRAM client-final has no channel-binding field".to_string())?;
        if !bool::from(cbind.as_bytes().ct_eq(self.expected_cbind.as_bytes())) {
            return Err("SCRAM channel binding does not match".to_string());
        }

        let proof_b64 = field(client_final, 'p')
            .ok_or_else(|| "SCRAM client-final has no proof".to_string())?;
        let proof = BASE64
            .decode(proof_b64)
            .map_err(|_| "SCRAM proof is not valid base64".to_string())?;

        let without_proof = client_final
            .rfind(",p=")
            .map(|at| &client_final[..at])
            .ok_or_else(|| "SCRAM client-final has no proof".to_string())?;

        let Verifier::Scram {
            stored_key,
            server_key,
            ..
        } = &self.verifier
        else {
            // The exchange ran with a decoy salt: the client's proof cannot
            // match, and it learns nothing beyond "authentication failed".
            return Err("authentication failed".to_string());
        };

        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, without_proof
        );

        let client_signature = hmac(stored_key, auth_message.as_bytes());
        if proof.len() != client_signature.len() {
            return Err("authentication failed".to_string());
        }
        let client_key: Vec<u8> = proof
            .iter()
            .zip(client_signature.iter())
            .map(|(p, s)| p ^ s)
            .collect();

        let candidate = sha256(&client_key);
        let matches: bool = candidate.ct_eq(stored_key).into();
        if !matches {
            return Err("authentication failed".to_string());
        }

        let server_signature = hmac(server_key, auth_message.as_bytes());
        Ok(format!("v={}", BASE64.encode(server_signature)))
    }
}

/// Client side of a SCRAM-SHA-256 exchange.
///
/// The counterpart to [`ScramServer`], and the reason a client can prove it
/// knows the password without ever sending it. It also *checks the server*:
/// [`ScramClient::verify`] fails unless the server proves it holds the stored
/// verifier, which a server that merely intercepted the exchange cannot do.
/// Skipping that check would leave a client happy to be talking to anyone.
#[derive(Debug)]
pub struct ScramClient {
    password: String,
    binding: ChannelBinding,
    gs2_header: String,
    client_first_bare: String,
    client_nonce: String,
    /// Set by [`ScramClient::respond`], checked by [`ScramClient::verify`].
    server_signature: Option<Vec<u8>>,
}

/// Iteration counts below this are refused.
///
/// The salt and iteration count come from the server, so a hostile or
/// downgraded one could ask for `i=1` and make a captured exchange cheap to
/// attack offline. PostgreSQL's own default is the floor.
const SCRAM_MIN_ITERATIONS: u32 = SCRAM_DEFAULT_ITERATIONS;

impl ScramClient {
    /// Begins an exchange, returning the client-first message to send.
    pub fn start(user: &str, password: &str, binding: ChannelBinding) -> (Self, String) {
        let gs2_header = match binding.name() {
            Some(name) => format!("p={},,", name),
            None => "n,,".to_string(),
        };
        let client_nonce = make_nonce();
        let client_first_bare = format!("n={},r={}", saslname(user), client_nonce);
        let client_first = format!("{}{}", gs2_header, client_first_bare);

        (
            ScramClient {
                password: password.to_string(),
                binding,
                gs2_header,
                client_first_bare,
                client_nonce,
                server_signature: None,
            },
            client_first,
        )
    }

    /// Answers the server's first message with the client's final one.
    pub fn respond(&mut self, server_first: &str) -> Result<String, String> {
        let nonce = field(server_first, 'r')
            .ok_or_else(|| "SCRAM server-first has no nonce".to_string())?;
        // The server's nonce must extend the client's. Without this check a
        // replayed server-first from an earlier exchange would be accepted.
        if !nonce.starts_with(&self.client_nonce) || nonce.len() == self.client_nonce.len() {
            return Err("SCRAM server-first does not extend the client nonce".to_string());
        }

        let salt = BASE64
            .decode(
                field(server_first, 's')
                    .ok_or_else(|| "SCRAM server-first has no salt".to_string())?,
            )
            .map_err(|_| "SCRAM salt is not valid base64".to_string())?;
        let iterations: u32 = field(server_first, 'i')
            .ok_or_else(|| "SCRAM server-first has no iteration count".to_string())?
            .parse()
            .map_err(|_| "SCRAM iteration count is not a number".to_string())?;
        if iterations < SCRAM_MIN_ITERATIONS {
            return Err(format!(
                "SCRAM iteration count {} is below the {} this client accepts",
                iterations, SCRAM_MIN_ITERATIONS
            ));
        }

        let mut salted = [0u8; 32];
        crate::core::fips::pbkdf2_sha256(self.password.as_bytes(), &salt, iterations, &mut salted);
        let client_key = hmac(&salted, b"Client Key");
        let stored_key = sha256(&client_key);
        let server_key = hmac(&salted, b"Server Key");

        let without_proof = format!(
            "c={},r={}",
            cbind_input(&self.gs2_header, &self.binding),
            nonce
        );
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, server_first, without_proof
        );

        let client_signature = hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(client_signature.iter())
            .map(|(k, s)| k ^ s)
            .collect();

        self.server_signature = Some(hmac(&server_key, auth_message.as_bytes()));

        Ok(format!("{},p={}", without_proof, BASE64.encode(proof)))
    }

    /// Checks the server's final message, which proves the server knew the
    /// verifier rather than merely having relayed the exchange.
    pub fn verify(&self, server_final: &str) -> Result<(), String> {
        let expected = self
            .server_signature
            .as_ref()
            .ok_or_else(|| "the exchange has not reached the server-final message".to_string())?;

        let signature = BASE64
            .decode(
                field(server_final, 'v')
                    .ok_or_else(|| "SCRAM server-final has no signature".to_string())?,
            )
            .map_err(|_| "SCRAM server signature is not valid base64".to_string())?;

        if bool::from(signature.ct_eq(expected)) {
            Ok(())
        } else {
            Err("the server did not prove it knows this password".to_string())
        }
    }
}

/// Escapes a user name for the `n=` field, where `,` and `=` are structural.
fn saslname(user: &str) -> String {
    user.replace('=', "=3D").replace(',', "=2C")
}

/// A salt for a user with no SCRAM verifier.
///
/// Derived from the stored secret rather than randomly, so repeated attempts
/// against the same unknown user return the same salt — a random one would tell
/// an attacker the user does not exist.
fn decoy_salt(verifier: &Verifier) -> Vec<u8> {
    let seed = match verifier {
        Verifier::Plain(p) => p.clone(),
        Verifier::Md5 { hex } => hex.clone(),
        Verifier::Scram { .. } => String::new(),
    };
    sha256(seed.as_bytes())[..SCRAM_SALT_LEN].to_vec()
}

/// Reads a `key=value` field out of a comma-separated SCRAM message.
fn field(message: &str, key: char) -> Option<&str> {
    message.split(',').find_map(|part| {
        let mut chars = part.chars();
        if chars.next() == Some(key) && chars.next() == Some('=') {
            Some(&part[2..])
        } else {
            None
        }
    })
}

// ------------------------------------------------------- role catalogue

/// Name of the table roles are stored in.
///
/// An ordinary table, so roles are queried, written and persisted by the same
/// machinery as anything else, and survive a restart without a second format.
pub const ROLE_TABLE: &str = "rdb_roles";

/// DDL for the role catalogue.
pub const ROLE_TABLE_DDL: &str = "CREATE TABLE rdb_roles (\
     name TEXT NOT NULL, \
     password TEXT, \
     can_login BOOL NOT NULL, \
     is_superuser BOOL NOT NULL)";

/// A role as stored.
#[derive(Debug, Clone)]
pub struct Role {
    pub name: String,
    pub verifier: Option<Verifier>,
    pub can_login: bool,
    pub is_superuser: bool,
}

impl Role {
    /// A digest of the role's credentials and attributes, never 0; `None`
    /// without a SCRAM verifier. Each verifier has a random salt of its own,
    /// so a role of a dropped database is told from the role of the same name
    /// in the database that has the name now, while one in a branch that was
    /// reset or promoted is the same. For this process only.
    pub(crate) fn login_identity(&self) -> Option<u64> {
        use std::hash::{Hash, Hasher};
        let Some(Verifier::Scram { iterations, salt, stored_key, server_key }) = &self.verifier else {
            return None;
        };
        let mut digest = std::hash::DefaultHasher::new();
        (iterations, salt, stored_key, server_key, self.can_login, self.is_superuser).hash(&mut digest);
        Some(digest.finish().max(1))
    }

    /// The `INSERT` that stores this role.
    pub fn insert_statement(&self) -> String {
        format!(
            "INSERT INTO {} (name, password, can_login, is_superuser) VALUES ({}, {}, {}, {})",
            ROLE_TABLE,
            quote(&self.name),
            match &self.verifier {
                Some(v) => quote(&v.to_stored()),
                None => "NULL".to_string(),
            },
            u8::from(self.can_login),
            u8::from(self.is_superuser),
        )
    }
}

/// Single-quotes a value, doubling any quote inside it.
pub fn quote(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for c in value.chars() {
        if c == '\'' {
            out.push('\'');
        }
        out.push(c);
    }
    out.push('\'');
    out
}

/// Creates the role catalogue if it does not exist, and seeds it with the
/// bootstrap superuser.
///
/// Without a first role no one could connect to create one, so the credentials
/// come from configuration. Nothing is seeded when the catalogue already has
/// rows, so a restart does not resurrect a deleted account or reset a password.
pub async fn ensure_role_catalogue(
    database: &rclite::Arc<crate::core::database::Database>,
    bootstrap_user: &str,
    bootstrap_password: Option<&str>,
    method: AuthMethod,
) -> Result<(), String> {
    let work = Box::pin(make_role_catalogue(database, bootstrap_user, bootstrap_password, method));
    crate::core::cancel::locks_at_most(START_LOCK_WAIT, work).await
}

/// The longest a write of a database's start waits for a lock. It runs before
/// a client can connect, and what holds the lock may be a prepared
/// transaction, which only a client ends.
const START_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// [`ensure_role_catalogue`], whatever its waits.
async fn make_role_catalogue(
    database: &rclite::Arc<crate::core::database::Database>,
    bootstrap_user: &str,
    bootstrap_password: Option<&str>,
    method: AuthMethod,
) -> Result<(), String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};

    async fn run(
        database: &rclite::Arc<crate::core::database::Database>,
        sql: &str,
    ) -> Result<Vec<u8>, String> {
        let purpose =
            recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {}", sql))?;
        let response = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await;
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    }

    // The catalogue and its first role are each node's own to make: not
    // replicated, or every node's would arrive at every other.
    if !database.has_table(ROLE_TABLE) {
        crate::replication::Replication::local_only(run(database, ROLE_TABLE_DDL)).await?;
    }

    let existing = run(database, &format!("SELECT name FROM {}", ROLE_TABLE)).await?;
    let has_roles = existing.first() == Some(&2) && existing.len() > 1;
    if has_roles {
        prepare_owners(database, bootstrap_user).await;
        return Ok(());
    }

    let role = Role {
        name: bootstrap_user.to_string(),
        // A bootstrap user with no password can only be reached under `trust`,
        // which is the point: it is not silently a passwordless superuser on a
        // password-protected server.
        //
        // The verifier has to be one the configured method can actually answer.
        // A SCRAM verifier stores nothing an `md5` challenge can be checked
        // against — PostgreSQL refuses that combination too — so the method
        // chooses the format, the way `password_encryption` does there.
        verifier: bootstrap_password.map(|password| match method {
            AuthMethod::Md5 => md5_verifier(bootstrap_user, password),
            _ => build_scram_verifier(password),
        }),
        can_login: true,
        is_superuser: true,
    };
    crate::replication::Replication::local_only(run(database, &role.insert_statement())).await?;
    // A database whose first role this is starts as PostgreSQL 15 makes
    // one: PUBLIC may not create in `public` (the bootstrap role is a
    // superuser and needs no grant). Each node's own, as the role is.
    if let Err(e) = crate::replication::Replication::local_only(
        crate::core::rql::privileges::start_public_schema_closed(database, &[], bootstrap_user),
    )
    .await
    {
        log::warn!(
            "Database \"{}\": its public schema could not be closed to PUBLIC's CREATE ({e}); every role may create in \
             it until REVOKE CREATE ON SCHEMA public FROM PUBLIC",
            database.name
        );
    }

    log::info!(
        "Created role catalogue with bootstrap role \"{}\"",
        bootstrap_user
    );
    prepare_owners(database, bootstrap_user).await;
    Ok(())
}

/// The role that owns `database`: its first superuser by name, or
/// `fallback` (the bootstrap role) when it has none.
pub async fn database_owner(database: &rclite::Arc<crate::core::database::Database>, fallback: &str) -> String {
    let mut superusers: Vec<String> = all_roles(database).await.into_iter().filter(|r| r.is_superuser).map(|r| r.name).collect();
    superusers.sort();
    if superusers.iter().any(|n| n == fallback) {
        return fallback.to_string();
    }
    superusers.into_iter().next().unwrap_or_else(|| fallback.to_string())
}

/// Every role `database` holds; empty without a catalogue.
pub async fn all_roles(database: &rclite::Arc<crate::core::database::Database>) -> Vec<Role> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    if !database.has_table(ROLE_TABLE) {
        return Vec::new();
    }
    let sql = format!("SELECT name, password, can_login, is_superuser FROM {}", ROLE_TABLE);
    let Some(purpose) = recognize_query_purpose(&sql) else {
        return Vec::new();
    };
    let response = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await;
    if response.first() != Some(&2) {
        return Vec::new();
    }
    let Ok(rows) = crate::core::row::row::vec_into_rows(&response[1..]) else {
        return Vec::new();
    };
    rows.iter()
        .filter_map(|row| {
            let text = |index: usize| -> Option<String> {
                let column = row.columns.get(index)?;
                if column.column_type == crate::core::db_type::DbType::NULL {
                    return None;
                }
                std::str::from_utf8(column.data.into_slice()).ok().map(str::to_string)
            };
            let flag = |index: usize| row.columns.get(index).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0);
            Some(Role {
                name: text(0)?,
                verifier: text(1).map(|stored| Verifier::parse(&stored)),
                can_login: flag(2),
                is_superuser: flag(3),
            })
        })
        .collect()
}

/// The name of every role transaction `tx` sees, and whether it is a
/// superuser; `None` when the catalogue could not be read.
pub(crate) fn roles_in(
    database: &rclite::Arc<crate::core::database::Database>,
    tx: Option<crate::core::mvcc::TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<std::collections::HashMap<String, bool>>> + Send>> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    Box::pin(async move {
        if !database.has_table(ROLE_TABLE) {
            return None;
        }
        let purpose = recognize_query_purpose(&format!("SELECT name, is_superuser FROM {ROLE_TABLE}"))?;
        let response = match tx {
            Some(tx) => executor::execute_in_txn(purpose, database, tx).await,
            None => executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database).await,
        };
        if response.first() != Some(&2) {
            return None;
        }
        let rows = crate::core::row::row::vec_into_rows(&response[1..]).ok()?;
        let roles = rows.iter().filter_map(|row| {
            let name = std::str::from_utf8(row.columns.first()?.data.into_slice()).ok()?.to_string();
            Some((name, row.columns.get(1).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0)))
        });
        Some(roles.collect())
    })
}

/// What every login with an md5 verifier is told and logged (RD3): md5 is
/// still accepted where it is configured, but a stolen verifier logs in as
/// the role (it is the password's equivalent), and SCRAM is the default for
/// a new password.
pub fn md5_login_warning(user: &str) -> String {
    format!(
        "role \"{user}\" logged in with an md5 password verifier, which is deprecated: whoever holds the \
         verifier can log in as the role. Set its password again under scram-sha-256 (ALTER ROLE … PASSWORD)"
    )
}

/// Logs [`md5_login_warning`] for a login of `user` to `database` over
/// `protocol`, when `verifier` is md5.
pub fn warn_if_md5_login(verifier: Option<&Verifier>, user: &str, database: &str, protocol: &str) -> bool {
    if !matches!(verifier, Some(Verifier::Md5 { .. })) {
        return false;
    }
    log::warn!("{} ({protocol}, database \"{database}\")", md5_login_warning(user));
    true
}

/// What a login that proves nothing (`trust`, a native listener asking for
/// no credential) is in `database`: `Ok(true)` for an administrator,
/// `Ok(false)` for an ordinary role, or why it is refused (28000).
///
/// The role it names decides, with that role's attributes, as PostgreSQL's
/// `trust` authenticates as the named role. It is never an administrator by
/// itself: only a database with no roles at all, where there is no account
/// to be yet and the first has to be created, and the bootstrap role
/// (`bootstrap_user`) when the catalogue has none of that name, as
/// PostgreSQL's initdb user. Any other name with no role is refused.
pub async fn trust_login(
    database: &rclite::Arc<crate::core::database::Database>,
    user: &str,
    bootstrap_user: Option<&str>,
) -> Result<bool, String> {
    if let Some(role) = lookup_role(database, user).await {
        if !role.can_login {
            return Err(format!("role \"{user}\" is not permitted to log in"));
        }
        return Ok(role.is_superuser);
    }
    // The operator's bootstrap role is never let into a customer-controlled
    // database it is not a role of (docs/customer-keys.md §3).
    #[cfg(feature = "tde")]
    let customer = database
        .storage
        .root()
        .is_some_and(|dir| crate::core::tde::is_customer_controlled_dir(std::path::Path::new(dir)));
    #[cfg(not(feature = "tde"))]
    let customer = false;
    if customer {
        return Err(format!("role \"{user}\" does not exist"));
    }
    note_trust(database.id, bootstrap_user);
    if all_roles(database).await.is_empty() {
        return Ok(true);
    }
    if bootstrap_user.is_some_and(|b| b == user) {
        return Ok(true);
    }
    Err(format!("role \"{user}\" does not exist"))
}

/// The databases, by `Database::id`, that names without a role have logged
/// in to under `trust`, each with the bootstrap role's name where the
/// listener has one.
static TRUSTED: std::sync::LazyLock<parking_lot::RwLock<std::collections::HashMap<u64, Option<String>>>> =
    std::sync::LazyLock::new(Default::default);

fn note_trust(database: u64, bootstrap_user: Option<&str>) {
    let known = |kept: Option<&Option<String>>| kept.is_some_and(|b| b.is_some() || bootstrap_user.is_none());
    if !known(TRUSTED.read().get(&database)) {
        TRUSTED.write().insert(database, bootstrap_user.map(str::to_string));
    }
}

/// Whether `name`, the owner of an object, is a superuser: its role is one
/// or, where names log in without a role, it is what [`trust_login`] makes an
/// administrator of. Any other name with no role is not, a dropped role's
/// too, nor is any when the roles cannot be read.
pub async fn is_superuser(
    database: &rclite::Arc<crate::core::database::Database>,
    name: &str,
    tx: Option<crate::core::mvcc::TxId>,
) -> bool {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    if let Some(role) = lookup_role_in(database, name, tx).await {
        return role.is_superuser;
    }
    let Some(bootstrap) = TRUSTED.read().get(&database.id).cloned() else { return false };
    if !database.has_table(ROLE_TABLE) {
        return true;
    }
    // Read again, all of them: a lookup that failed found nobody either.
    let Some(purpose) = recognize_query_purpose(&format!("SELECT name FROM {ROLE_TABLE}")) else { return false };
    let response = match tx {
        Some(tx) => executor::execute_in_txn(purpose, database.clone(), tx).await,
        None => executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await,
    };
    if response.first() != Some(&2) {
        return false;
    }
    let Ok(rows) = crate::core::row::row::vec_into_rows(&response[1..]) else { return false };
    let is_named = |row: &crate::core::row::row::Row| row.columns.first().is_some_and(|c| c.data.into_slice() == name.as_bytes());
    rows.is_empty() || (bootstrap.as_deref() == Some(name) && !rows.iter().any(is_named))
}

/// Before the first `CREATE ROLE` of a `trust` server: makes the name the
/// session logged in as a real `SUPERUSER LOGIN` role. Until a database has
/// a role every name logs in as a superuser ([`trust_login`]); from its
/// first role on, only roles do, so the name the first role was created
/// from (`postgres`, as a client connects by default) was locked out at its
/// next login: "role \"postgres\" does not exist". PostgreSQL has that
/// role from `initdb` on. Nothing for another statement, another method
/// (a password server's bootstrap login is its own), a database with roles,
/// or a statement creating that name itself.
pub async fn keep_session_user_on_first_role(
    database: &rclite::Arc<crate::core::database::Database>,
    statement: &RoleStatement,
    session_user: &str,
    method: AuthMethod,
    tx: Option<crate::core::mvcc::TxId>,
) -> Result<(), String> {
    let RoleStatement::Create { name, .. } = statement else { return Ok(()) };
    if method != AuthMethod::Trust || session_user.is_empty() || name == session_user {
        return Ok(());
    }
    if !all_roles(database).await.is_empty() {
        return Ok(());
    }
    // An open block's earlier CREATE ROLE has kept it already, in rows only
    // the block sees: the second one answered "role \"postgres\" already
    // exists" for a role nobody was creating.
    if tx.is_some() && lookup_role_in(database, session_user, tx).await.is_some() {
        return Ok(());
    }
    let sql = format!("CREATE ROLE {} SUPERUSER LOGIN", crate::core::rql::views::quote_ident(session_user));
    let Some(Ok(create)) = parse_role_statement(&sql) else {
        return Err(format!("role \"{session_user}\" cannot be kept as the first superuser: its name does not parse"));
    };
    log::info!("first role of database \"{}\": keeping \"{session_user}\", the name it was created from, as a superuser", database.name);
    execute_role_statement_in(database, create, method, tx).await
}

/// Takes `names` out of `database` (the operator's roles, when it becomes
/// customer-controlled): each dropped as `DROP ROLE IF EXISTS` would, its
/// privileges with it. A name it does not hold is skipped.
pub async fn remove_roles(
    database: &rclite::Arc<crate::core::database::Database>,
    names: &[&str],
    method: AuthMethod,
) -> Result<(), String> {
    for name in names {
        if lookup_role(database, name).await.is_none() {
            continue;
        }
        execute_role_statement(database, RoleStatement::Drop { names: vec![name.to_string()], if_exists: true }, method).await?;
    }
    Ok(())
}

/// Gives `database`'s relations without an owner its owner
/// (`privileges::assign_owners`). The rows are keyed by relation, grantee and
/// privilege, so two nodes that each run this write the same rows. A failure
/// is logged, not a reason not to start: the relations stay unowned, which
/// refuses every role but a superuser (fails closed).
pub async fn prepare_owners(database: &rclite::Arc<crate::core::database::Database>, bootstrap_user: &str) {
    // Certified replication: every node derives these rows for itself, as
    // statement replication's peers converge on them; proposed, each node's
    // copy would conflict with the others'.
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::certified::enabled() && !crate::core::shard::certified::is_uncaptured() {
        let database = database.clone();
        let bootstrap_user = bootstrap_user.to_string();
        return Box::pin(crate::core::shard::certified::uncaptured(async move {
            prepare_owners(&database, &bootstrap_user).await
        }))
        .await;
    }
    let work = Box::pin(give_owners(database, bootstrap_user));
    crate::core::cancel::locks_at_most(START_LOCK_WAIT, work).await
}

/// [`prepare_owners`], whatever its waits.
async fn give_owners(database: &rclite::Arc<crate::core::database::Database>, bootstrap_user: &str) {
    let owner = database_owner(database, bootstrap_user).await;
    if let Err(e) = crate::core::rql::privileges::assign_owners(database, &owner).await {
        log::warn!(
            "Database \"{}\": its relations could not be given an owner ({e}); until they are, only a superuser \
             can use one that has none",
            database.name
        );
    }
    // The broker's built-in exchanges: the owner's, usable by PUBLIC.
    #[cfg(feature = "broker")]
    if let Err(e) = crate::core::broker::acl::prepare_owners(database, &owner).await {
        log::warn!(
            "Database \"{}\": the broker's built-in exchanges could not be given an owner ({e}); until they are, \
             only a superuser can publish through them or bind to them",
            database.name
        );
    }
}

/// Looks a role up by name, or `None` when there is none.
pub async fn lookup_role(
    database: &rclite::Arc<crate::core::database::Database>,
    name: &str,
) -> Option<Role> {
    lookup_role_in(database, name, None).await
}

/// [`lookup_role`] as transaction `tx` sees the catalogue (a block's own
/// role statements included), or as a statement of its own for `None`.
pub async fn lookup_role_in(
    database: &rclite::Arc<crate::core::database::Database>,
    name: &str,
    tx: Option<crate::core::mvcc::TxId>,
) -> Option<Role> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};

    if !database.has_table(ROLE_TABLE) {
        return None;
    }

    let sql = format!(
        "SELECT name, password, can_login, is_superuser FROM {} WHERE name = {} LIMIT 1",
        ROLE_TABLE,
        quote(name)
    );
    let purpose = recognize_query_purpose(&sql)?;
    let response = match tx {
        Some(tx) => executor::execute_in_txn(purpose, database.clone(), tx).await,
        None => executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await,
    };
    if response.first() != Some(&2) {
        return None;
    }

    let rows = crate::core::row::row::vec_into_rows(&response[1..]).ok()?;
    let row = rows.first()?;

    let text = |index: usize| -> Option<String> {
        let column = row.columns.get(index)?;
        if column.column_type == crate::core::db_type::DbType::NULL {
            return None;
        }
        std::str::from_utf8(column.data.into_slice())
            .ok()
            .map(str::to_string)
    };
    let flag = |index: usize| -> bool {
        row.columns
            .get(index)
            .map(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0)
            .unwrap_or(false)
    };

    Some(Role {
        name: text(0).unwrap_or_else(|| name.to_string()),
        verifier: text(1).map(|stored| Verifier::parse(&stored)),
        can_login: flag(2),
        is_superuser: flag(3),
    })
}

/// Copies every role from one database into another.
///
/// Roles are per database — a database resolves its own `rdb_roles` and
/// authenticates a connection against that, which is why a database name has
/// to be resolved before its connection can be authenticated. What was missing
/// is the other half: nothing gave a *newly created* database any roles, so
/// `CREATE DATABASE` and `IMPORT … INTO` both produced a database that no
/// account could log in to. The name resolved, the password was correct, and
/// the answer was "password authentication failed" — a database you could
/// create and then never open.
///
/// A new database therefore starts with the roles of the one it was created
/// from, which is what an operator expects: the account that could create it
/// can open it. Divergence afterwards is still possible and still per database.
///
/// Verifiers are copied as stored, so no password is re-derived and none has to
/// be known here.
pub async fn copy_role_catalogue(
    from: &rclite::Arc<crate::core::database::Database>,
    to: &rclite::Arc<crate::core::database::Database>,
) -> Result<(), String> {
    copy_roles(from, to, None).await
}

/// Whether `CREATE DATABASE` gives the new database every role of the
/// default one (`roles.create_database_roles = all`, the behaviour before
/// RD1), rather than only its creator and its `OWNER` (`owner`, the
/// default).
static CREATE_DATABASE_COPIES_ALL_ROLES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// `roles.create_database_roles`, as `SHOW CONFIG` shows it.
pub fn create_database_roles() -> &'static str {
    if CREATE_DATABASE_COPIES_ALL_ROLES.load(std::sync::atomic::Ordering::Relaxed) { "all" } else { "owner" }
}

/// Sets `roles.create_database_roles`: `owner` or `all`.
pub fn set_create_database_roles(value: &str) -> Result<(), String> {
    let all = match value.trim().trim_matches(|c| c == '\'' || c == '"').to_ascii_lowercase().as_str() {
        "owner" => false,
        "all" => true,
        other => return Err(format!("`{other}` is not a value for roles.create_database_roles (use owner or all)")),
    };
    CREATE_DATABASE_COPIES_ALL_ROLES.store(all, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

/// [`copy_role_catalogue`], copying only the roles `keep` names when it is
/// given (RD1: a new database's creator and owner). A name with no role in
/// `from` is skipped.
pub async fn copy_roles(
    from: &rclite::Arc<crate::core::database::Database>,
    to: &rclite::Arc<crate::core::database::Database>,
    keep: Option<&[String]>,
) -> Result<(), String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};

    if !from.has_table(ROLE_TABLE) {
        // Trust authentication keeps no catalogue, so there is nothing to carry
        // and nothing to refuse.
        return Ok(());
    }
    if to.has_table(ROLE_TABLE) {
        return Ok(());
    }

    let run = |database: rclite::Arc<crate::core::database::Database>, sql: String| async move {
        let purpose =
            recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {}", sql))?;
        let response = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database).await;
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok::<Vec<u8>, String>(response)
    };

    let response = run(
        from.clone(),
        format!(
            "SELECT name, password, can_login, is_superuser FROM {}",
            ROLE_TABLE
        ),
    )
    .await?;
    if response.first() != Some(&2) {
        return Ok(());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..])
        .map_err(|e| format!("could not read the role catalogue: {}", e))?;

    run(to.clone(), ROLE_TABLE_DDL.to_string()).await?;

    let mut copied: Vec<String> = Vec::new();
    for row in &rows {
        let text = |index: usize| -> Option<String> {
            let column = row.columns.get(index)?;
            if column.column_type == crate::core::db_type::DbType::NULL {
                return None;
            }
            std::str::from_utf8(column.data.into_slice())
                .ok()
                .map(str::to_string)
        };
        let flag = |index: usize| -> bool {
            row.columns
                .get(index)
                .map(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0)
                .unwrap_or(false)
        };
        let Some(name) = text(0) else { continue };
        if keep.is_some_and(|keep| !keep.iter().any(|k| *k == name)) {
            continue;
        }
        let password = match text(1) {
            Some(stored) => quote(&stored),
            None => "NULL".to_string(),
        };
        run(
            to.clone(),
            format!(
                "INSERT INTO {} (name, password, can_login, is_superuser) VALUES ({}, {}, {}, {})",
                ROLE_TABLE,
                quote(&name),
                password,
                u8::from(flag(2)),
                u8::from(flag(3)),
            ),
        )
        .await?;
        copied.push(name);
    }

    // Each copied role comes across as the role it is: its attributes
    // (CREATEDB, CREATEROLE, CONNECTION LIMIT, VALID UNTIL, BYPASSRLS) are
    // ACL rows beside `rdb_roles`, and went missing with only the row
    // copied, so an OWNER made CREATEROLE could not manage its own
    // database's roles. Nothing else of the ACL is copied: grants on the
    // source's objects mean nothing in the new database.
    let attrs: Vec<_> = crate::core::rql::privileges::load(from, None)
        .await?
        .into_iter()
        .filter(|r| r.relation == ROLE_ATTR_RELATION && copied.iter().any(|c| *c == r.grantee))
        .collect();
    for r in attrs {
        crate::core::rql::privileges::set_role_attr(to, &r.grantee, &r.privilege, Some(r.grantor), None).await?;
    }

    Ok(())
}

/// Whether any role could actually log in: one that may, and has a password.
///
/// What decides whether a listener that was given no bootstrap password should
/// still demand one. A database where someone has created an account with a
/// password is a database that expects to be locked; a fresh one is not, and
/// refusing every connection on it would only teach operators to pass
/// `--rdb-auth trust`.
pub async fn has_login_role(database: &rclite::Arc<crate::core::database::Database>) -> bool {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};

    if !database.has_table(ROLE_TABLE) {
        return false;
    }

    let sql = format!(
        "SELECT name, password, can_login, is_superuser FROM {}",
        ROLE_TABLE
    );
    let Some(purpose) = recognize_query_purpose(&sql) else {
        return false;
    };
    let response = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await;
    if response.first() != Some(&2) {
        return false;
    }

    let Ok(rows) = crate::core::row::row::vec_into_rows(&response[1..]) else {
        return false;
    };

    rows.iter().any(|row| {
        let has_password = row
            .columns
            .get(1)
            .map(|c| c.column_type != crate::core::db_type::DbType::NULL)
            .unwrap_or(false);
        let can_login = row
            .columns
            .get(2)
            .map(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0)
            .unwrap_or(false);
        has_password && can_login
    })
}

/// A parsed `CREATE`/`ALTER`/`DROP` `ROLE`/`USER` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum RoleStatement {
    Create {
        name: String,
        password: Option<String>,
        can_login: bool,
        is_superuser: bool,
        attrs: RoleAttrs,
    },
    AlterPassword {
        name: String,
        password: Option<String>,
    },
    /// `ALTER ROLE` with anything besides a password alone.
    Alter {
        name: String,
        password: Option<Option<String>>,
        login: Option<bool>,
        superuser: Option<bool>,
        attrs: RoleAttrs,
    },
    /// `ALTER ROLE a RENAME TO b`.
    Rename {
        name: String,
        to: String,
    },
    /// `ALTER ROLE a SET p = v` (`value` Some), `RESET p` (None), `RESET
    /// ALL` (`param` "all", None).
    SetConfig {
        name: String,
        param: String,
        value: Option<String>,
    },
    /// `ALTER DATABASE d SET p = v`, `RESET p`, `RESET ALL`, as
    /// `SetConfig`: what every role's sessions in the database start with.
    /// `ALTER ROLE ALL SET …` (`name` None) says the same, since a role
    /// belongs to one database here.
    DatabaseConfig {
        name: Option<String>,
        param: String,
        value: Option<String>,
    },
    Drop {
        names: Vec<String>,
        if_exists: bool,
    },
}

/// The role attributes kept beside `rdb_roles`, as ACL rows (relation
/// [`ROLE_ATTR_RELATION`]): `None` leaves one as it is.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoleAttrs {
    pub create_db: Option<bool>,
    pub create_role: Option<bool>,
    /// `-1` is no limit.
    pub conn_limit: Option<i64>,
    /// `Some(None)` is `VALID UNTIL 'infinity'`.
    pub valid_until: Option<Option<String>>,
    /// BYPASSRLS: row-level security policies do not hold it (R3).
    pub bypass_rls: Option<bool>,
}

impl RoleStatement {
    /// The command tag it completes with.
    pub fn tag(&self) -> &'static str {
        match self {
            RoleStatement::Create { .. } => "CREATE ROLE",
            RoleStatement::AlterPassword { .. }
            | RoleStatement::Alter { .. }
            | RoleStatement::Rename { .. }
            | RoleStatement::SetConfig { .. }
            | RoleStatement::DatabaseConfig { name: None, .. } => "ALTER ROLE",
            RoleStatement::DatabaseConfig { .. } => "ALTER DATABASE",
            RoleStatement::Drop { .. } => "DROP ROLE",
        }
    }
}

/// The ACL relation role attributes are kept under: one row per attribute
/// set, `grantee` the role, `privilege` the attribute, `grantor` its value.
/// Kept out of `rdb_roles`, whose four columns every catalogue already has,
/// so no catalogue is migrated; `DROP ROLE` clears them with its grants.
pub const ROLE_ATTR_RELATION: &str = "@attr";

/// Who holds the `ALTER DATABASE … SET` rows of [`ROLE_ATTR_RELATION`], in
/// the place of a role.
pub const DATABASE_SETTINGS: &str = "@database";

/// One token of a role statement: a keyword or bare name (`Word`, as
/// written), a quoted name, a string literal's value, a number, or
/// punctuation.
#[derive(Debug, Clone, PartialEq)]
enum RoleTok {
    Word(String),
    Quoted(String),
    Str(String),
    Number(String),
    Punct(char),
}

/// The tokens of a role statement. Literals and quoted names are read whole,
/// so no word inside one is a keyword: a password `'x NOLOGIN SUPERUSER'`
/// and a role named `"in role superusers"` are values, nothing more.
fn role_tokens(sql: &str) -> Result<Vec<RoleTok>, String> {
    let mut out = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
        } else if c == '\'' || c == '"' {
            chars.next();
            // A doubled quote inside is one quote. Read as characters, so a
            // password's non-ASCII characters are kept whole.
            let mut text = String::new();
            loop {
                match chars.next() {
                    None => {
                        return Err(if c == '\'' {
                            "PASSWORD literal is not terminated".to_string()
                        } else {
                            "a quoted role name is not terminated".to_string()
                        });
                    }
                    Some(q) if q == c => {
                        if chars.peek() == Some(&c) {
                            chars.next();
                            text.push(c);
                        } else {
                            break;
                        }
                    }
                    Some(other) => text.push(other),
                }
            }
            out.push(if c == '\'' { RoleTok::Str(text) } else { RoleTok::Quoted(text) });
        } else if c == '-' && sql.contains("--") && {
            let mut probe = chars.clone();
            probe.next();
            probe.peek() == Some(&'-')
        } {
            // A comment runs to the end of its line.
            for n in chars.by_ref() {
                if matches!(n, '\n' | '\r') {
                    break;
                }
            }
        } else if c.is_ascii_digit() || (c == '-' && out.last().is_some_and(|t| matches!(t, RoleTok::Word(w) if w.eq_ignore_ascii_case("LIMIT")))) {
            let mut text = String::new();
            text.push(c);
            chars.next();
            while let Some(&d) = chars.peek() {
                if d.is_ascii_digit() {
                    text.push(d);
                    chars.next();
                } else {
                    break;
                }
            }
            out.push(RoleTok::Number(text));
        } else if c.is_alphanumeric() || c == '_' || c == '$' {
            let mut text = String::new();
            while let Some(&d) = chars.peek() {
                if d.is_alphanumeric() || d == '_' || d == '$' {
                    text.push(d);
                    chars.next();
                } else {
                    break;
                }
            }
            out.push(RoleTok::Word(text));
        } else {
            out.push(RoleTok::Punct(c));
            chars.next();
        }
    }
    while out.last() == Some(&RoleTok::Punct(';')) {
        out.pop();
    }
    Ok(out)
}

fn is_word(tok: Option<&RoleTok>, word: &str) -> bool {
    matches!(tok, Some(RoleTok::Word(w)) if w.eq_ignore_ascii_case(word))
}

/// A role's name: a bare word as written, or a quoted name's text.
fn role_name(tok: Option<&RoleTok>) -> Option<String> {
    match tok {
        Some(RoleTok::Word(w)) | Some(RoleTok::Quoted(w)) => Some(w.clone()),
        _ => None,
    }
}

/// What a role statement's options set. Options this engine does not model
/// yet (`CREATEDB`, `INHERIT`, `CONNECTION LIMIT`, `IN ROLE …`, …) are read
/// whole and kept nowhere, as before; each is a word of its own, so a name
/// in a list (`IN ROLE superusers`) is never taken for an option.
#[derive(Default)]
struct RoleOptions {
    password: Option<Option<String>>,
    login: Option<bool>,
    superuser: Option<bool>,
    attrs: RoleAttrs,
    /// Whether any option besides `PASSWORD` was given.
    others: bool,
}

/// Reads the options after a role's name, PostgreSQL's grammar for `CREATE
/// ROLE` and `ALTER ROLE`, as whole tokens. An option it does not know is
/// refused rather than skipped.
fn role_options(tokens: &[RoleTok]) -> Result<RoleOptions, String> {
    let mut options = RoleOptions::default();
    let mut at = 0;
    if is_word(tokens.first(), "WITH") {
        at = 1;
    }
    // A list of role names, `a, "b", c`.
    let names = |at: &mut usize| -> Result<(), String> {
        loop {
            if role_name(tokens.get(*at)).is_none() {
                return Err("a role name was expected in the role list".to_string());
            }
            *at += 1;
            if tokens.get(*at) == Some(&RoleTok::Punct(',')) {
                *at += 1;
                continue;
            }
            return Ok(());
        }
    };
    while at < tokens.len() {
        let RoleTok::Word(word) = &tokens[at] else {
            return Err(format!("syntax error in role options at {:?}", tokens[at]));
        };
        let upper = word.to_ascii_uppercase();
        at += 1;
        match upper.as_str() {
            "SUPERUSER" => options.superuser = Some(true),
            "NOSUPERUSER" => options.superuser = Some(false),
            "LOGIN" => options.login = Some(true),
            "NOLOGIN" => options.login = Some(false),
            "ENCRYPTED" | "UNENCRYPTED" | "PASSWORD" => {
                if upper != "PASSWORD" {
                    if !is_word(tokens.get(at), "PASSWORD") {
                        return Err(format!("{upper} must be followed by PASSWORD"));
                    }
                    at += 1;
                }
                match tokens.get(at) {
                    Some(RoleTok::Str(password)) => options.password = Some(Some(password.clone())),
                    Some(RoleTok::Word(w)) if w.eq_ignore_ascii_case("NULL") => options.password = Some(None),
                    _ => return Err("PASSWORD must be given as a quoted string".to_string()),
                }
                at += 1;
                continue;
            }
            "CREATEDB" => options.attrs.create_db = Some(true),
            "NOCREATEDB" => options.attrs.create_db = Some(false),
            // PostgreSQL's old `CREATEUSER` is `SUPERUSER`, not `CREATEROLE`.
            "CREATEUSER" => options.superuser = Some(true),
            "NOCREATEUSER" => options.superuser = Some(false),
            "CREATEROLE" => options.attrs.create_role = Some(true),
            "NOCREATEROLE" => options.attrs.create_role = Some(false),
            "BYPASSRLS" => options.attrs.bypass_rls = Some(true),
            "NOBYPASSRLS" => options.attrs.bypass_rls = Some(false),
            "INHERIT" | "NOINHERIT" | "REPLICATION" | "NOREPLICATION" => {}
            "CONNECTION" => {
                let Some(RoleTok::Number(n)) = tokens.get(at + 1).filter(|_| is_word(tokens.get(at), "LIMIT")) else {
                    return Err("CONNECTION LIMIT takes a number".to_string());
                };
                let n: i64 = n.parse().map_err(|_| format!("CONNECTION LIMIT {n} is out of range"))?;
                if n < -1 {
                    return Err(format!("invalid connection limit: {n}"));
                }
                options.attrs.conn_limit = Some(n);
                at += 2;
            }
            "VALID" => {
                let Some(RoleTok::Str(when)) = tokens.get(at + 1).filter(|_| is_word(tokens.get(at), "UNTIL")) else {
                    return Err("VALID UNTIL takes a quoted timestamp".to_string());
                };
                options.attrs.valid_until = Some(if when.trim().eq_ignore_ascii_case("infinity") {
                    None
                } else {
                    let us = crate::core::value_codec::parse_timestamp_us(when)
                        .ok_or_else(|| format!("invalid input syntax for type timestamp with time zone: \"{when}\""))?;
                    Some(us.to_string())
                });
                at += 2;
            }
            "SYSID" => {
                if !matches!(tokens.get(at), Some(RoleTok::Number(_))) {
                    return Err("SYSID takes a number".to_string());
                }
                at += 1;
            }
            "IN" => {
                if !is_word(tokens.get(at), "ROLE") && !is_word(tokens.get(at), "GROUP") {
                    return Err("IN must be followed by ROLE or GROUP".to_string());
                }
                at += 1;
                names(&mut at)?;
            }
            "ROLE" | "ADMIN" | "USER" => names(&mut at)?,
            _ => return Err(format!("unrecognized role option \"{word}\"")),
        }
        options.others = true;
    }
    Ok(options)
}

/// Recognises role management SQL, or `None` when the statement is something
/// else.
///
/// Read by tokens, every option a word of its own. Searched as substrings,
/// `IN ROLE superusers` made a superuser, a password holding `NOLOGIN` was an
/// option, and a role named `password_admin` was read as `PASSWORD`.
pub fn parse_role_statement(sql: &str) -> Option<Result<RoleStatement, String>> {
    let trimmed = sql.trim().trim_end_matches(';');
    // The first two words decide whether this is one at all, before a
    // tokenizer reads anything of a statement that is not.
    let mut words = trimmed.split_whitespace();
    let verb = words.next()?.to_ascii_uppercase();
    let noun = words.next()?.to_ascii_uppercase();
    if !matches!(verb.as_str(), "CREATE" | "ALTER" | "DROP") {
        return None;
    }
    if verb == "ALTER" && noun == "DATABASE" {
        return parse_database_settings(trimmed);
    }
    if !(noun == "ROLE" || noun == "USER") {
        return None;
    }
    let tokens = match role_tokens(trimmed) {
        Ok(tokens) => tokens,
        Err(e) => return Some(Err(e)),
    };
    // `verb noun`, as the two words above.
    let rest = &tokens[2.min(tokens.len())..];

    match verb.as_str() {
        "CREATE" => {
            let Some(name) = role_name(rest.first()) else {
                return Some(Err("CREATE ROLE names no role".to_string()));
            };
            let options = match role_options(&rest[1..]) {
                Ok(options) => options,
                Err(e) => return Some(Err(e)),
            };
            // PostgreSQL's `CREATE USER` implies LOGIN; `CREATE ROLE` does not.
            Some(Ok(RoleStatement::Create {
                name,
                password: options.password.flatten(),
                can_login: options.login.unwrap_or(noun == "USER"),
                is_superuser: options.superuser.unwrap_or(false),
                attrs: options.attrs,
            }))
        }
        "ALTER" => {
            let Some(name) = role_name(rest.first()) else {
                return Some(Err("ALTER ROLE names no role".to_string()));
            };
            if is_word(rest.get(1), "RENAME") && is_word(rest.get(2), "TO") {
                let Some(to) = role_name(rest.get(3)).filter(|_| rest.len() == 4) else {
                    return Some(Err("ALTER ROLE … RENAME TO names one role".to_string()));
                };
                return Some(Ok(RoleStatement::Rename { name, to }));
            }
            if is_word(rest.get(1), "IN") {
                return Some(Err(
                    "ALTER ROLE … IN DATABASE is not supported: roles belong to one database here, so set it without IN DATABASE"
                        .to_string(),
                ));
            }
            if is_word(rest.get(1), "SET") || is_word(rest.get(1), "RESET") {
                let set = role_set_config(name, &rest[1..]);
                if is_word(rest.first(), "ALL") {
                    return Some(set.map(|s| for_the_database(s, None)));
                }
                return Some(set);
            }
            let options = match role_options(&rest[1..]) {
                Ok(options) => options,
                Err(e) => return Some(Err(e)),
            };
            match options.password {
                Some(password) if !options.others => Some(Ok(RoleStatement::AlterPassword { name, password })),
                password => Some(Ok(RoleStatement::Alter {
                    name,
                    password,
                    login: options.login,
                    superuser: options.superuser,
                    attrs: options.attrs,
                })),
            }
        }
        _ => {
            let if_exists = is_word(rest.first(), "IF") && is_word(rest.get(1), "EXISTS");
            let at = if if_exists { 2 } else { 0 };
            let mut names = Vec::new();
            for (i, tok) in rest.iter().skip(at).enumerate() {
                match (i % 2, role_name(Some(tok))) {
                    (0, Some(name)) => names.push(name),
                    (1, None) if *tok == RoleTok::Punct(',') => {}
                    _ => return Some(Err("syntax error in DROP ROLE: a list of role names was expected".to_string())),
                }
            }
            if names.is_empty() || rest.last() == Some(&RoleTok::Punct(',')) {
                return Some(Err("DROP ROLE names no role".to_string()));
            }
            Some(Ok(RoleStatement::Drop { names, if_exists }))
        }
    }
}

/// Writes the attributes `attrs` sets for `role`: each one's row replaced,
/// or removed when it is back at its default.
async fn write_role_attrs(
    database: &rclite::Arc<crate::core::database::Database>,
    role: &str,
    attrs: &RoleAttrs,
    tx: Option<crate::core::mvcc::TxId>,
) -> Result<(), String> {
    let flag = |b: Option<bool>| b.map(|b| b.then(|| "true".to_string()));
    let limit = attrs.conn_limit.map(|n| (n >= 0).then(|| n.to_string()));
    for (attr, value) in [
        ("CREATEDB", flag(attrs.create_db)),
        ("CREATEROLE", flag(attrs.create_role)),
        ("BYPASSRLS", flag(attrs.bypass_rls)),
        ("CONNECTION LIMIT", limit),
        ("VALID UNTIL", attrs.valid_until.clone()),
    ] {
        let Some(value) = value else { continue };
        crate::core::rql::privileges::set_role_attr(database, role, attr, value, tx).await?;
    }
    Ok(())
}

/// A role's attributes as kept in the ACL: (CREATEDB, CREATEROLE,
/// CONNECTION LIMIT, VALID UNTIL in microseconds).
pub struct StoredAttrs {
    pub create_db: bool,
    pub create_role: bool,
    pub conn_limit: Option<u64>,
    pub valid_until_us: Option<i64>,
}

/// [`StoredAttrs`] of `role`, read through the ACL cache.
pub async fn role_attrs(
    database: &rclite::Arc<crate::core::database::Database>,
    role: &str,
    tx: Option<crate::core::mvcc::TxId>,
) -> StoredAttrs {
    let mut out = StoredAttrs { create_db: false, create_role: false, conn_limit: None, valid_until_us: None };
    if !database.has_table(crate::core::rql::privileges::ACL_TABLE) {
        return out;
    }
    let Ok(rows) = crate::core::rql::privileges::load_shared(database, tx).await else {
        return out;
    };
    for r in rows.iter().filter(|r| r.relation == ROLE_ATTR_RELATION && r.grantee == role) {
        match r.privilege.as_str() {
            "CREATEDB" => out.create_db = true,
            "CREATEROLE" => out.create_role = true,
            "CONNECTION LIMIT" => out.conn_limit = r.grantor.parse().ok(),
            "VALID UNTIL" => out.valid_until_us = r.grantor.parse().ok(),
            _ => {}
        }
    }
    out
}

/// `ALTER DATABASE d SET|RESET …` of a setting. `None` for every other
/// `ALTER DATABASE` (`SET TABLESPACE` among them), which is not ours.
fn parse_database_settings(sql: &str) -> Option<Result<RoleStatement, String>> {
    // One that names no such word is not read any further.
    if !sql.split_whitespace().any(|w| w.eq_ignore_ascii_case("SET") || w.eq_ignore_ascii_case("RESET")) {
        return None;
    }
    let tokens = role_tokens(sql).ok()?;
    let rest = tokens.get(2..)?;
    if !(is_word(rest.get(1), "SET") || is_word(rest.get(1), "RESET")) || is_word(rest.get(2), "TABLESPACE") {
        return None;
    }
    let name = match rest.first()? {
        RoleTok::Word(w) => w.to_ascii_lowercase(),
        RoleTok::Quoted(w) => w.clone(),
        _ => return None,
    };
    Some(role_set_config(name.clone(), &rest[1..]).map(|s| for_the_database(s, Some(name))))
}

/// A setting read as a role's, as the database's.
fn for_the_database(statement: RoleStatement, name: Option<String>) -> RoleStatement {
    match statement {
        RoleStatement::SetConfig { param, value, .. } => RoleStatement::DatabaseConfig { name, param, value },
        other => other,
    }
}

/// Whether `actor`, no superuser, may run `statement` (roles plan R2): a
/// role changes its own password; a CREATEROLE role creates, alters and
/// drops roles that are not superusers, and gives none SUPERUSER.
/// `Err` with the refusal otherwise.
pub async fn role_statement_permitted(
    database: &rclite::Arc<crate::core::database::Database>,
    actor: &str,
    statement: &RoleStatement,
    tx: Option<crate::core::mvcc::TxId>,
) -> Result<(), String> {
    if let RoleStatement::AlterPassword { name, .. } | RoleStatement::SetConfig { name, .. } = statement
        && name == actor
    {
        return Ok(());
    }
    let denied = || Err(format!("permission denied: {} requires superuser or CREATEROLE", statement.tag()));
    if !role_attrs(database, actor, tx).await.create_role {
        return denied();
    }
    let target = match statement {
        RoleStatement::Create { name, is_superuser, attrs, .. } => {
            if *is_superuser {
                return Err("permission denied: only a superuser can create a superuser".to_string());
            }
            if attrs.bypass_rls.is_some() {
                return Err("permission denied: only a superuser can give BYPASSRLS".to_string());
            }
            name
        }
        RoleStatement::Alter { name, superuser, attrs, .. } => {
            if superuser.is_some() {
                return Err("permission denied: only a superuser can change SUPERUSER".to_string());
            }
            if attrs.bypass_rls.is_some() {
                return Err("permission denied: only a superuser can change BYPASSRLS".to_string());
            }
            name
        }
        RoleStatement::AlterPassword { name, .. }
        | RoleStatement::Rename { name, .. }
        | RoleStatement::SetConfig { name, .. } => name,
        RoleStatement::Drop { names, .. } => {
            for target in names {
                if lookup_role_in(database, target, tx).await.is_some_and(|r| r.is_superuser) {
                    return Err(format!("permission denied: only a superuser can alter or drop the superuser \"{target}\""));
                }
            }
            return Ok(());
        }
        // Its owner's, who is CREATEROLE.
        RoleStatement::DatabaseConfig { .. } => return Ok(()),
    };
    if lookup_role_in(database, target, tx).await.is_some_and(|r| r.is_superuser) {
        return Err(format!("permission denied: only a superuser can alter or drop the superuser \"{target}\""));
    }
    Ok(())
}

/// One session's place under its role's `CONNECTION LIMIT`, given back when
/// the session ends.
pub struct RoleSlot(Option<(String, String)>);

static ROLE_SESSIONS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<(String, String), u64>>> =
    std::sync::LazyLock::new(Default::default);

impl Drop for RoleSlot {
    fn drop(&mut self) {
        if let Some(key) = self.0.take() {
            let mut map = ROLE_SESSIONS.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(n) = map.get_mut(&key) {
                *n -= 1;
                if *n == 0 {
                    map.remove(&key);
                }
            }
        }
    }
}

/// Whether `role`, which authenticated, may open a session in `database`:
/// refused without CONNECT on it (42501), and past its `VALID UNTIL` when a
/// password was proven (28P01, as PostgreSQL's). A superuser is held to
/// neither, as in PostgreSQL. Returned is its `CONNECTION LIMIT`.
pub async fn role_may_connect(
    database: &rclite::Arc<crate::core::database::Database>,
    role: &str,
    superuser: bool,
    by_password: bool,
) -> Result<Option<u64>, (&'static str, String)> {
    match superuser {
        true => Ok(None),
        false => Ok(may_open(database, role, by_password).await?.conn_limit),
    }
}

/// Admits a session that authenticated as `role` (roles plan R2): refused
/// as [`role_may_connect`] says, or beyond its `CONNECTION LIMIT` (53300). A
/// role with no limit counts nothing, so the common case takes no lock.
pub async fn admit_role_login(
    database: &rclite::Arc<crate::core::database::Database>,
    role: &str,
    superuser: bool,
    by_password: bool,
) -> Result<RoleSlot, (&'static str, String)> {
    let Some(limit) = role_may_connect(database, role, superuser, by_password).await? else {
        return Ok(RoleSlot(None));
    };
    let key = (database.name.clone(), role.to_string());
    let mut map = ROLE_SESSIONS.lock().unwrap_or_else(|e| e.into_inner());
    let n = map.entry(key.clone()).or_insert(0);
    if *n >= limit {
        return Err(("53300", format!("too many connections for role \"{role}\"")));
    }
    *n += 1;
    Ok(RoleSlot(Some(key)))
}

/// Whether `role`, no superuser, may open a session in `database` now: it has
/// CONNECT, and is within its `VALID UNTIL` when a password was proven. Its
/// attributes, or SQLSTATE and message.
pub(crate) async fn may_open(
    database: &rclite::Arc<crate::core::database::Database>,
    role: &str,
    by_password: bool,
) -> Result<StoredAttrs, (&'static str, String)> {
    // CONNECT on the database, PUBLIC's until `REVOKE CONNECT ON DATABASE …
    // FROM PUBLIC`. An ACL that cannot be read refuses, as every privilege
    // check here fails closed.
    match crate::core::rql::privileges::load_shared(database, None).await {
        Ok(rows) if crate::core::rql::privileges::may_use_database(&rows, role, "CONNECT") => {}
        Ok(_) => {
            return Err((
                "42501",
                format!("permission denied for database \"{}\": role \"{role}\" does not have CONNECT privilege", database.name),
            ));
        }
        Err(e) => return Err(("42501", format!("permission denied for database \"{}\": {e}", database.name))),
    }
    let attrs = role_attrs(database, role, None).await;
    if by_password
        && let Some(until) = attrs.valid_until_us
        && std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as i64) > until
    {
        return Err(("28P01", format!("password authentication failed for user \"{role}\"")));
    }
    Ok(attrs)
}

/// `SET p {TO|=} v`, `RESET p` or `RESET ALL` after `ALTER ROLE name`.
/// A dotted name (`rdb.shape_change`) and a value with a unit (`5s`) come
/// in several tokens, put back together here.
fn role_set_config(name: String, tokens: &[RoleTok]) -> Result<RoleStatement, String> {
    let set = is_word(tokens.first(), "SET");
    let mut at = 1;
    let mut param = String::new();
    // `SET TIME ZONE v`, which has no `TO`.
    let time_zone = set && is_word(tokens.get(1), "TIME") && is_word(tokens.get(2), "ZONE");
    if time_zone {
        param.push_str("timezone");
        at = 2;
    }
    while let Some(tok) = tokens.get(at).filter(|_| !time_zone) {
        match tok {
            RoleTok::Word(w) if set && (w.eq_ignore_ascii_case("TO")) => break,
            RoleTok::Punct('=') => break,
            RoleTok::Word(w) | RoleTok::Quoted(w) => param.push_str(&w.to_ascii_lowercase()),
            RoleTok::Punct('.') => param.push('.'),
            _ => return Err("ALTER ROLE … SET names a parameter".to_string()),
        }
        at += 1;
    }
    if param.is_empty() {
        return Err("ALTER ROLE … SET names a parameter".to_string());
    }
    if !set {
        if at != tokens.len() {
            return Err("ALTER ROLE … RESET takes a parameter name only".to_string());
        }
        return Ok(RoleStatement::SetConfig { name, param, value: None });
    }
    let value_tokens = tokens.get(at + 1..).unwrap_or_default();
    let value = match value_tokens {
        [RoleTok::Str(s)] => s.clone(),
        [RoleTok::Word(w)] if w.eq_ignore_ascii_case("DEFAULT") => {
            return Ok(RoleStatement::SetConfig { name, param, value: None });
        }
        [] => return Err(format!("ALTER ROLE … SET {param} needs a value")),
        many => many
            .iter()
            .map(|t| match t {
                RoleTok::Word(w) | RoleTok::Quoted(w) | RoleTok::Str(w) | RoleTok::Number(w) => w.clone(),
                RoleTok::Punct(c) => c.to_string(),
            })
            .collect(),
    };
    if !crate::pgwire::ROLE_SETTINGS.contains(&param.as_str()) {
        return Err(format!(
            "SET {param} is not supported here: a role or a database keeps only {}, which a session applies at its start",
            crate::pgwire::ROLE_SETTINGS.join(", ")
        ));
    }
    if !crate::pgwire::role_setting_valid(&param, &value) {
        return Err(format!("invalid value for parameter \"{}\": \"{value}\"", setting_shown(&param)));
    }
    Ok(RoleStatement::SetConfig { name, param, value: Some(value) })
}

/// A setting's name as PostgreSQL shows it.
pub(crate) fn setting_shown(param: &str) -> &str {
    if param == "timezone" { "TimeZone" } else { param }
}

/// The settings a session of `role` starts with, as (parameter, value): the
/// role's own (`ALTER ROLE … SET`), and the database's (`ALTER DATABASE …
/// SET`) for each parameter the role has none of.
pub async fn role_settings(database: &rclite::Arc<crate::core::database::Database>, role: &str) -> Vec<(String, String)> {
    if !database.has_table(crate::core::rql::privileges::ACL_TABLE) {
        return Vec::new();
    }
    let Ok(rows) = crate::core::rql::privileges::load_shared(database, None).await else {
        return Vec::new();
    };
    let kept = |holder: &str| -> Vec<(String, String)> {
        rows.iter()
            .filter(|r| r.relation == ROLE_ATTR_RELATION && r.grantee == holder)
            .filter_map(|r| r.privilege.strip_prefix("SET:").map(|p| (p.to_string(), r.grantor.clone())))
            .collect()
    };
    let mut settings = kept(role);
    // What a tenant sets for its database is not the operator's sessions'.
    if crate::core::policy_hooks::tenancy().is_operator_role(role) {
        return settings;
    }
    for (param, value) in kept(DATABASE_SETTINGS) {
        if !settings.iter().any(|(p, _)| *p == param) {
            settings.push((param, value));
        }
    }
    settings
}

/// Removes `name`'s rows from the ACL (`privileges::ACL_TABLE`): its grants,
/// its memberships and the memberships in it, and its default privileges.
/// A role that still owns a relation is refused (2BP01, as PostgreSQL's
/// `DROP ROLE` is): dropping it would leave the relation with no owner,
/// which only a superuser could reach.
///
/// A grant names a role folded as an identifier (`GRANT … TO Alice` is to
/// `alice`), while a role keeps the case it was created with, so the folded
/// name is cleared too, unless another role holds that name.
///
/// `asked`: only the refusal, nothing is removed.
async fn drop_role_privileges(
    database: &rclite::Arc<crate::core::database::Database>,
    name: &str,
    asked: bool,
    tx: Option<crate::core::mvcc::TxId>,
) -> Result<(), String> {
    use crate::core::rql::privileges;
    if !privileges::has_any(database) {
        return Ok(());
    }
    let mut names = vec![name.to_string()];
    let folded = name.to_ascii_lowercase();
    if folded != name && lookup_role_in(database, &folded, tx).await.is_none() {
        names.push(folded);
    }
    let rows = privileges::load(database, tx).await?;
    // (Of a function's overloads, each that has an owner of its own.)
    let named = crate::core::rql::routine_rights::by_name(&rows);
    let owned: Vec<&str> = named
        .iter()
        // Every object's OWNER row: a function's, a type's or a domain's
        // (`@kind:name`) too. Skipped, a role owning only a function was
        // dropped and left it owned by no one.
        .filter(|r| r.privilege == "OWNER" && names.contains(&r.grantee))
        .map(|r| r.relation.as_str())
        .collect();
    if !owned.is_empty() {
        let mut listed: Vec<String> = owned
            .iter()
            .take(10)
            .map(|o| match o.strip_prefix('@').and_then(|k| k.split_once(':')) {
                Some((kind, object)) => format!("{kind} {object}"),
                None => crate::core::rql::temp_views::shown_name(o).unwrap_or(o).to_string(),
            })
            .collect();
        listed.sort_unstable();
        return Err(format!(
            "role \"{name}\" cannot be dropped because some objects depend on it: it owns {}{}; \
             REASSIGN OWNED BY or ALTER … OWNER TO another role first",
            listed.join(", "),
            if owned.len() > listed.len() { ", …" } else { "" }
        ));
    }
    if asked {
        return Ok(());
    }
    for n in &names {
        let defaults: String = privileges::default_relations(n).iter().map(|d| format!(" OR relation = {}", quote(d))).collect();
        let filter = format!("grantee = {} OR relation = {}{defaults}", quote(n), quote(&format!("@role:{n}")));
        privileges::delete_where(database, &filter, tx).await?;
    }
    Ok(())
}

/// The SQLSTATE of a role statement's failure, read off its message:
/// 42704 for a missing role, 2BP01 for one other objects depend on, 22023
/// for a verifier that asks for too much work, 42710 otherwise (one that
/// exists already).
pub fn role_statement_sqlstate(message: &str) -> &'static str {
    if message.starts_with("ALTER DATABASE … SET ") {
        "0A000"
    } else if message.contains("does not exist") {
        "42704"
    } else if message.contains("cannot be dropped because some objects depend on it") {
        "2BP01"
    } else if message.starts_with("a SCRAM-SHA-256 verifier may have at most") {
        "22023"
    } else {
        "42710"
    }
}

/// Executes a role statement against the catalogue.
pub async fn execute_role_statement(
    database: &rclite::Arc<crate::core::database::Database>,
    statement: RoleStatement,
    method: AuthMethod,
) -> Result<(), String> {
    execute_role_statement_in(database, statement, method, None).await
}

/// The transactions role `from` prepared follow its new name `to`, or its
/// `DROP` (`None`), once that is committed: a block's when it commits
/// (`pgwire::commit_block`).
pub(crate) fn prepared_role_changed(database: &crate::core::database::Database, from: &str, to: Option<&str>) {
    #[cfg(feature = "sharding_2pc")]
    if let Err(e) = database.prepared_role_changed(from, to) {
        log::error!("the transactions role \"{from}\" prepared do not follow its change: {e}");
    }
    #[cfg(not(feature = "sharding_2pc"))]
    let _ = (database, from, to);
}

/// [`execute_role_statement`] as part of transaction `tx`, an open block's:
/// its write to the catalogue is the block's, so a `ROLLBACK` takes it back
/// as PostgreSQL's does. Run as a statement of its own, a role a rolled-back
/// block created could still log in. `None` runs it as its own statement.
pub async fn execute_role_statement_in(
    database: &rclite::Arc<crate::core::database::Database>,
    statement: RoleStatement,
    method: AuthMethod,
    tx: Option<crate::core::mvcc::TxId>,
) -> Result<(), String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};

    async fn run(
        database: &rclite::Arc<crate::core::database::Database>,
        sql: &str,
        tx: Option<crate::core::mvcc::TxId>,
    ) -> Result<(), String> {
        let purpose =
            recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {}", sql))?;
        let response = match tx {
            Some(tx) => executor::execute_in_txn(purpose, database.clone(), tx).await,
            None => executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await,
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(())
    }

    // The catalogue table itself is made as a statement of its own: an
    // empty catalogue outliving a rolled-back block grants nothing.
    if !database.has_table(ROLE_TABLE) {
        // A `trust` database's first role. Until now every login was a
        // superuser, so no role made anything; a database with nothing in
        // it yet starts as PostgreSQL 15's (PUBLIC may not create in
        // `public`), one that holds relations keeps the old default.
        let fresh = !database
            .relation_names()
            .iter()
            .any(|n| !n.starts_with("__") && !n.starts_with("rdb_") && !n.starts_with("pg_"));
        crate::core::rql::user_types::there_now(database, ROLE_TABLE, run(database, ROLE_TABLE_DDL, None).await)?;
        if fresh
            && let Err(e) = crate::core::rql::privileges::start_public_schema_closed(database, &[], "").await
        {
            log::warn!(
                "Database \"{}\": its public schema could not be closed to PUBLIC's CREATE ({e}); every role may \
                 create in it until REVOKE CREATE ON SCHEMA public FROM PUBLIC",
                database.name
            );
        }
    }

    // The verifier format follows the configured method, as
    // `password_encryption` does in PostgreSQL.
    // A password already in a verifier's form (`SCRAM-SHA-256$…`, `md5` and
    // 32 hex digits), as `pg_dumpall --roles-only` writes them, is stored as
    // given, as PostgreSQL stores it (R2): hashed again, no password would
    // match it and every restored role was locked out.
    let verifier_for = |name: &str, password: &str| match Verifier::parse(password) {
        given @ (Verifier::Scram { .. } | Verifier::Md5 { .. }) => given,
        Verifier::Plain(_) => match method {
            AuthMethod::Md5 => md5_verifier(name, password),
            _ => build_scram_verifier(password),
        },
    };
    let verifier_for = |name: &str, password: &str| {
        let verifier = verifier_for(name, password);
        match verifier.is_affordable() {
            true => Ok(verifier),
            false => Err(format!(
                "a SCRAM-SHA-256 verifier may have at most {SCRAM_MAX_ITERATIONS} iterations on this server"
            )),
        }
    };

    match statement {
        RoleStatement::Create {
            name,
            password,
            can_login,
            is_superuser,
            attrs,
        } => {
            if lookup_role_in(database, &name, tx).await.is_some() {
                return Err(format!("role \"{}\" already exists", name));
            }
            let role = Role {
                verifier: password.as_deref().map(|p| verifier_for(&name, p)).transpose()?,
                name,
                can_login,
                is_superuser,
            };
            run(database, &role.insert_statement(), tx).await?;
            write_role_attrs(database, &role.name, &attrs, tx).await
        }
        RoleStatement::Alter { name, password, login, superuser, attrs } => {
            if lookup_role_in(database, &name, tx).await.is_none() {
                return Err(format!("role \"{}\" does not exist", name));
            }
            let mut sets = Vec::new();
            if let Some(password) = password {
                sets.push(format!(
                    "password = {}",
                    match password.as_deref() {
                        Some(p) => quote(&verifier_for(&name, p)?.to_stored()),
                        None => "NULL".to_string(),
                    }
                ));
            }
            if let Some(login) = login {
                sets.push(format!("can_login = {}", u8::from(login)));
            }
            if let Some(superuser) = superuser {
                sets.push(format!("is_superuser = {}", u8::from(superuser)));
            }
            if !sets.is_empty() {
                run(
                    database,
                    &format!("UPDATE {} SET {} WHERE name = {}", ROLE_TABLE, sets.join(", "), quote(&name)),
                    tx,
                )
                .await?;
            }
            write_role_attrs(database, &name, &attrs, tx).await
        }
        RoleStatement::SetConfig { name, param, value } => {
            if lookup_role_in(database, &name, tx).await.is_none() {
                return Err(format!("role \"{}\" does not exist", name));
            }
            let params: Vec<&str> = if param == "all" { crate::pgwire::ROLE_SETTINGS.to_vec() } else { vec![param.as_str()] };
            for p in params {
                crate::core::rql::privileges::set_role_attr(database, &name, &format!("SET:{p}"), value.clone(), tx).await?;
            }
            Ok(())
        }
        RoleStatement::DatabaseConfig { name, param, value } => {
            if let Some(name) = name.filter(|n| *n != database.name) {
                return Err(format!(
                    "ALTER DATABASE … SET changes the database the session is in: connect to \"{name}\" and run it there"
                ));
            }
            let params: Vec<&str> = if param == "all" { crate::pgwire::ROLE_SETTINGS.to_vec() } else { vec![param.as_str()] };
            for p in params {
                crate::core::rql::privileges::set_role_attr(database, DATABASE_SETTINGS, &format!("SET:{p}"), value.clone(), tx).await?;
            }
            Ok(())
        }
        RoleStatement::Rename { name, to } => {
            let Some(role) = lookup_role_in(database, &name, tx).await else {
                return Err(format!("role \"{}\" does not exist", name));
            };
            if lookup_role_in(database, &to, tx).await.is_some() {
                return Err(format!("role \"{}\" already exists", to));
            }
            // An md5 verifier is salted with the name, so it cannot match
            // under the new one: cleared, as PostgreSQL clears it.
            let clear = matches!(role.verifier, Some(Verifier::Md5 { .. }));
            run(
                database,
                &format!(
                    "UPDATE {} SET name = {}{} WHERE name = {}",
                    ROLE_TABLE,
                    quote(&to),
                    if clear { ", password = NULL" } else { "" },
                    quote(&name)
                ),
                tx,
            )
            .await?;
            crate::core::rql::privileges::rename_role(database, &name, &to, tx).await?;
            // The row-level security policies that name it, too.
            crate::core::rql::policies::rename_role(database, &name, &to, tx).await?;
            // And the columns of `regrole` that hold it.
            crate::core::rql::reg_columns::renamed(database, &format!("@role:{name}"), &format!("@role:{to}"), tx).await?;
            if tx.is_none() {
                prepared_role_changed(database, &name, Some(&to));
            }
            Ok(())
        }
        RoleStatement::AlterPassword { name, password } => {
            if lookup_role_in(database, &name, tx).await.is_none() {
                return Err(format!("role \"{}\" does not exist", name));
            }
            let stored = match password.as_deref() {
                Some(p) => quote(&verifier_for(&name, p)?.to_stored()),
                None => "NULL".to_string(),
            };
            run(
                database,
                &format!(
                    "UPDATE {} SET password = {} WHERE name = {}",
                    ROLE_TABLE,
                    stored,
                    quote(&name)
                ),
                tx,
            )
            .await
        }
        RoleStatement::Drop { names, if_exists } => {
            // Every one is asked before the first goes: a list drops all or
            // none.
            let mut found: Vec<String> = Vec::new();
            for name in names {
                if lookup_role_in(database, &name, tx).await.is_none() {
                    if !if_exists {
                        return Err(format!("role \"{name}\" does not exist"));
                    }
                    crate::core::notice::push("NOTICE", "00000", format!("role \"{name}\" does not exist, skipping"));
                    continue;
                }
                // A policy that names it holds it back, as in PostgreSQL: left
                // naming nobody, it would hold whoever is given the name next.
                if let Some(policy) = crate::core::rql::policies::naming_role(database, &name, tx).await? {
                    return Err(format!(
                        "role \"{name}\" cannot be dropped because some objects depend on it: target of {policy}; \
                         DROP OWNED BY it, or DROP POLICY, first"
                    ));
                }
                drop_role_privileges(database, &name, true, tx).await?;
                if !found.contains(&name) {
                    found.push(name);
                }
            }
            for name in found {
                // Its rows in the ACL go with it, in the same transaction: kept,
                // a role created later under the name was given every grant,
                // membership and default the dropped one had.
                drop_role_privileges(database, &name, false, tx).await?;
                run(database, &format!("DELETE FROM {} WHERE name = {}", ROLE_TABLE, quote(&name)), tx).await?;
                if tx.is_none() {
                    prepared_role_changed(database, &name, None);
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn empty_database(tag: &str) -> rclite::Arc<crate::core::database::Database> {
        let dir = std::env::temp_dir().join(format!("rdb_first_role_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        rclite::Arc::new(crate::core::database::Database::new_with_backend(&dir.to_string_lossy(), true).await)
    }

    /// On a trust server, the first `CREATE ROLE` turned every login but a
    /// role's away, so the `postgres` a client connected as could not
    /// connect again ("role postgres does not exist"). The name the first
    /// role is created from is kept as a superuser; a later role, a
    /// password server, or a statement creating that name itself leave the
    /// catalogue as they found it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_first_role_keeps_the_session_user() {
        let db = empty_database("trust").await;
        let create = |sql: &str| parse_role_statement(sql).unwrap().unwrap();

        let first = create("CREATE ROLE app LOGIN PASSWORD 'x'");
        keep_session_user_on_first_role(&db, &first, "postgres", AuthMethod::Trust, None).await.unwrap();
        execute_role_statement(&db, first, AuthMethod::Trust).await.unwrap();
        let kept = lookup_role(&db, "postgres").await.expect("postgres is kept");
        assert!(kept.is_superuser && kept.can_login, "{kept:?}");

        // A second role: nothing more is added.
        let second = create("CREATE ROLE other");
        keep_session_user_on_first_role(&db, &second, "someone", AuthMethod::Trust, None).await.unwrap();
        assert!(lookup_role(&db, "someone").await.is_none());

        // A password server: its bootstrap login is its own.
        let db = empty_database("scram").await;
        let first = create("CREATE ROLE app LOGIN PASSWORD 'x'");
        keep_session_user_on_first_role(&db, &first, "postgres", AuthMethod::ScramSha256, None).await.unwrap();
        assert!(lookup_role(&db, "postgres").await.is_none());

        // Creating the session's own name: that statement decides it.
        let db = empty_database("self").await;
        let first = create("CREATE ROLE postgres LOGIN");
        keep_session_user_on_first_role(&db, &first, "postgres", AuthMethod::Trust, None).await.unwrap();
        assert!(lookup_role(&db, "postgres").await.is_none());
    }

    #[test]
    fn create_user_implies_login_and_reads_its_password() {
        let parsed = parse_role_statement("CREATE USER alice PASSWORD 's3cret'")
            .unwrap()
            .unwrap();
        assert_eq!(
            parsed,
            RoleStatement::Create {
                name: "alice".to_string(),
                password: Some("s3cret".to_string()),
                // `CREATE USER` implies LOGIN; `CREATE ROLE` does not.
                can_login: true,
                is_superuser: false,
                attrs: RoleAttrs::default(),
            }
        );
    }

    #[test]
    fn create_role_does_not_imply_login() {
        let parsed = parse_role_statement("CREATE ROLE reader").unwrap().unwrap();
        assert_eq!(
            parsed,
            RoleStatement::Create {
                name: "reader".to_string(),
                password: None,
                can_login: false,
                is_superuser: false,
                attrs: RoleAttrs::default(),
            }
        );

        let parsed = parse_role_statement("CREATE ROLE admin LOGIN SUPERUSER PASSWORD 'x'")
            .unwrap()
            .unwrap();
        assert!(matches!(
            parsed,
            RoleStatement::Create {
                can_login: true,
                is_superuser: true,
                ..
            }
        ));
    }

    #[test]
    fn a_password_cannot_set_flags() {
        // Each flag word inside the password was once read as the flag.
        let parsed = parse_role_statement("CREATE ROLE esc LOGIN PASSWORD 'pw NOLOGIN SUPERUSER'")
            .unwrap()
            .unwrap();
        assert_eq!(
            parsed,
            RoleStatement::Create {
                name: "esc".to_string(),
                password: Some("pw NOLOGIN SUPERUSER".to_string()),
                can_login: true,
                is_superuser: false,
                attrs: RoleAttrs::default(),
            }
        );
        let parsed = parse_role_statement("CREATE ROLE esc2 PASSWORD 'a LOGIN'").unwrap().unwrap();
        assert!(matches!(parsed, RoleStatement::Create { can_login: false, is_superuser: false, .. }));
        let parsed = parse_role_statement("DROP ROLE x").unwrap().unwrap();
        assert_eq!(parsed, RoleStatement::Drop { names: vec!["x".to_string()], if_exists: false });
        let parsed = parse_role_statement("DROP ROLE x, \"Y y\", z").unwrap().unwrap();
        assert_eq!(parsed, RoleStatement::Drop { names: vec!["x".to_string(), "Y y".to_string(), "z".to_string()], if_exists: false });
        assert!(parse_role_statement("DROP ROLE x y").unwrap().is_err());
        assert!(parse_role_statement("DROP ROLE x,").unwrap().is_err());
    }

    #[test]
    fn a_non_ascii_password_is_read_as_written() {
        let parsed = parse_role_statement("CREATE USER u PASSWORD 'пароль€😀''x'").unwrap().unwrap();
        match parsed {
            RoleStatement::Create { password, .. } => {
                assert_eq!(password.as_deref(), Some("пароль€😀'x"))
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_quote_inside_a_password_is_read_not_terminated_on() {
        let parsed = parse_role_statement("CREATE USER bob PASSWORD 'o''brien'")
            .unwrap()
            .unwrap();
        match parsed {
            RoleStatement::Create { password, .. } => {
                assert_eq!(password.as_deref(), Some("o'brien"))
            }
            other => panic!("{:?}", other),
        }
    }

    #[test]
    fn alter_and_drop_are_recognised() {
        assert_eq!(
            parse_role_statement("ALTER USER alice PASSWORD 'new'")
                .unwrap()
                .unwrap(),
            RoleStatement::AlterPassword {
                name: "alice".to_string(),
                password: Some("new".to_string())
            }
        );
        assert_eq!(
            parse_role_statement("ALTER USER alice PASSWORD NULL")
                .unwrap()
                .unwrap(),
            RoleStatement::AlterPassword {
                name: "alice".to_string(),
                password: None
            }
        );
        assert_eq!(
            parse_role_statement("DROP USER IF EXISTS alice")
                .unwrap()
                .unwrap(),
            RoleStatement::Drop {
                names: vec!["alice".to_string()],
                if_exists: true
            }
        );
    }

    #[test]
    fn r2r3_alter_role_reads_attributes_settings_and_renames() {
        let Some(Ok(RoleStatement::Alter { attrs, login, .. })) =
            parse_role_statement("ALTER ROLE w NOLOGIN CREATEDB CONNECTION LIMIT 5 VALID UNTIL 'infinity' BYPASSRLS")
        else {
            panic!()
        };
        assert_eq!(login, Some(false));
        assert_eq!(
            attrs,
            RoleAttrs { create_db: Some(true), create_role: None, conn_limit: Some(5), valid_until: Some(None), bypass_rls: Some(true) }
        );
        assert_eq!(
            parse_role_statement("ALTER ROLE w SET statement_timeout = 5s").unwrap().unwrap(),
            RoleStatement::SetConfig { name: "w".into(), param: "statement_timeout".into(), value: Some("5s".into()) }
        );
        assert_eq!(
            parse_role_statement("ALTER ROLE w RESET rdb.shape_change").unwrap().unwrap(),
            RoleStatement::SetConfig { name: "w".into(), param: "rdb.shape_change".into(), value: None }
        );
        assert!(parse_role_statement("ALTER ROLE w SET search_path = x").unwrap().is_err(), "only the applied settings");
        let zone = |sql: &str| parse_role_statement(sql).unwrap();
        let athens = Some("Europe/Athens".to_string());
        assert_eq!(
            zone("ALTER ROLE w SET TIME ZONE 'Europe/Athens'"),
            Ok(RoleStatement::SetConfig { name: "w".into(), param: "timezone".into(), value: athens.clone() })
        );
        assert_eq!(zone("ALTER ROLE w SET TimeZone TO 'Nowhere/X'"), Err("invalid value for parameter \"TimeZone\": \"Nowhere/X\"".into()));
        assert_eq!(
            zone("ALTER DATABASE Shop SET timezone = 'Europe/Athens'"),
            Ok(RoleStatement::DatabaseConfig { name: Some("shop".into()), param: "timezone".into(), value: athens.clone() })
        );
        assert_eq!(
            zone("ALTER ROLE ALL SET timezone TO 'Europe/Athens'"),
            Ok(RoleStatement::DatabaseConfig { name: None, param: "timezone".into(), value: athens })
        );
        assert_eq!(
            zone("ALTER DATABASE shop RESET ALL"),
            Ok(RoleStatement::DatabaseConfig { name: Some("shop".into()), param: "all".into(), value: None })
        );
        for other in ["ALTER DATABASE shop SET TABLESPACE fast", "ALTER DATABASE shop ENCRYPTION KEY 'file:/set'", "ALTER DATABASE set OWNER TO x"] {
            assert!(parse_role_statement(other).is_none(), "{other}");
        }
        assert!(parse_role_statement("ALTER ROLE w SET statement_timeout = 'soon'").unwrap().is_err());
        assert_eq!(
            parse_role_statement("ALTER USER a RENAME TO b").unwrap().unwrap(),
            RoleStatement::Rename { name: "a".into(), to: "b".into() }
        );
        // The old CREATEUSER is SUPERUSER, not CREATEROLE.
        assert!(matches!(parse_role_statement("CREATE ROLE x CREATEUSER").unwrap().unwrap(), RoleStatement::Create { is_superuser: true, .. }));
    }

    #[test]
    fn statements_that_are_not_about_roles_are_left_alone() {
        assert!(parse_role_statement("SELECT 1").is_none());
        assert!(parse_role_statement("CREATE TABLE users (id INT)").is_none());
        assert!(parse_role_statement("DROP TABLE users").is_none());
    }

    #[test]
    fn an_unquoted_password_is_refused_rather_than_guessed_at() {
        assert!(
            parse_role_statement("CREATE USER bob PASSWORD hunter2")
                .unwrap()
                .is_err()
        );
    }

    #[test]
    fn a_role_renders_an_insert_that_quotes_its_values() {
        let role = Role {
            name: "o'brien".to_string(),
            verifier: Some(Verifier::Plain("pw".to_string())),
            can_login: true,
            is_superuser: false,
        };
        let sql = role.insert_statement();
        assert!(
            sql.contains("'o''brien'"),
            "a quote in a name must not escape: {}",
            sql
        );
        assert!(sql.contains("'pw'"));
    }

    #[test]
    fn a_role_without_a_password_stores_null() {
        let role = Role {
            name: "nologin".to_string(),
            verifier: None,
            can_login: false,
            is_superuser: false,
        };
        assert!(role.insert_statement().contains("NULL"));
    }

    /// The worked example from RFC 7677 §3, which pins the whole derivation:
    /// PBKDF2, the key derivation, the auth message, and the signatures.
    #[test]
    fn matches_the_rfc_7677_test_vector() {
        let password = "pencil";
        let salt = BASE64.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let iterations = 4096;

        let (stored_key, server_key) = scram_keys(password, &salt, iterations);
        let verifier = Verifier::Scram {
            iterations,
            salt: salt.clone(),
            stored_key,
            server_key,
        };

        let client_first = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
        let nonce = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        let server_first = format!("r={},s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096", nonce);
        let client_final = format!(
            "c=biws,r={},p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
            nonce
        );

        // The server's own nonce is random, so the exchange is reconstructed
        // with the RFC's to check the cryptography rather than the randomness.
        let server = ScramServer {
            verifier,
            client_first_bare: client_first[3..].to_string(),
            server_first,
            nonce: nonce.to_string(),
            // base64("n,,"), which is what the RFC's client-final carries.
            expected_cbind: "biws".to_string(),
        };

        assert_eq!(
            server.finish(&client_final).unwrap(),
            "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
        );
    }

    #[test]
    fn a_verifier_round_trips_through_its_stored_form() {
        let verifier = build_scram_verifier("hunter2");
        let stored = verifier.to_stored();
        assert!(stored.starts_with("SCRAM-SHA-256$4096:"));
        assert_eq!(Verifier::parse(&stored), verifier);
    }

    #[test]
    fn postgres_verifier_formats_are_recognised() {
        assert!(matches!(
            Verifier::parse("md5d41d8cd98f00b204e9800998ecf8427e"),
            Verifier::Md5 { .. }
        ));
        // Not 32 hex digits, so it is a password that happens to start "md5".
        assert!(matches!(Verifier::parse("md5short"), Verifier::Plain(_)));
        assert!(matches!(Verifier::parse("plaintext"), Verifier::Plain(_)));
    }

    #[test]
    fn a_full_exchange_accepts_the_right_password() {
        let verifier = build_scram_verifier("correct horse");
        let client_first = "n,,n=,r=clientnonce123456";
        let (server, server_first) = ScramServer::start(verifier.clone(), client_first).unwrap();

        let nonce = field(&server_first, 'r').unwrap().to_string();
        let salt = BASE64.decode(field(&server_first, 's').unwrap()).unwrap();
        let iterations: u32 = field(&server_first, 'i').unwrap().parse().unwrap();

        let client_final = client_final_for(
            "correct horse",
            &salt,
            iterations,
            "n,,n=,r=clientnonce123456",
            &server_first,
            &nonce,
        );
        assert!(server.finish(&client_final).is_ok());
    }

    #[test]
    fn a_full_exchange_rejects_the_wrong_password() {
        let verifier = build_scram_verifier("correct horse");
        let client_first = "n,,n=,r=clientnonce123456";
        let (server, server_first) = ScramServer::start(verifier, client_first).unwrap();

        let nonce = field(&server_first, 'r').unwrap().to_string();
        let salt = BASE64.decode(field(&server_first, 's').unwrap()).unwrap();
        let iterations: u32 = field(&server_first, 'i').unwrap().parse().unwrap();

        let client_final = client_final_for(
            "wrong horse",
            &salt,
            iterations,
            "n,,n=,r=clientnonce123456",
            &server_first,
            &nonce,
        );
        assert!(server.finish(&client_final).is_err());
    }

    /// A replayed nonce is what a man-in-the-middle would send.
    #[test]
    fn a_mismatched_nonce_is_rejected() {
        let verifier = build_scram_verifier("pw");
        let (server, _) = ScramServer::start(verifier, "n,,n=,r=abc123").unwrap();
        assert!(server.finish("c=biws,r=somethingelse,p=AAAA").is_err());
    }

    /// Asking for channel binding and not getting it must fail, not silently
    /// proceed without the protection the client asked for.
    #[test]
    fn channel_binding_is_refused_rather_than_ignored() {
        let verifier = build_scram_verifier("pw");
        let err = ScramServer::start(verifier, "p=tls-server-end-point,,n=,r=abc").unwrap_err();
        assert!(err.contains("channel binding"), "{}", err);
    }

    /// An unknown user must not be distinguishable from a wrong password: the
    /// exchange runs to completion and fails at the proof.
    #[test]
    fn an_unknown_user_gets_a_stable_decoy_salt() {
        let missing = Verifier::Plain(String::new());
        let (_, first_a) = ScramServer::start(missing.clone(), "n,,n=,r=abc123").unwrap();
        let (_, first_b) = ScramServer::start(missing, "n,,n=,r=abc123").unwrap();
        assert_eq!(
            field(&first_a, 's'),
            field(&first_b, 's'),
            "a random salt would reveal that the user does not exist"
        );
    }

    #[test]
    fn md5_challenge_response_verifies() {
        let verifier = md5_verifier("alice", "s3cret");
        let salt = [0x01u8, 0x02, 0x03, 0x04];

        let response = {
            use md5::Md5;
            let Verifier::Md5 { hex } = &verifier else {
                unreachable!()
            };
            let mut hasher = Md5::new();
            hasher.update(hex.as_bytes());
            hasher.update(salt);
            format!("md5{}", hex_lower(&hasher.finalize()))
        };

        assert!(verify_md5(&verifier, "alice", &salt, &response));
        assert!(!verify_md5(
            &verifier,
            "alice",
            &salt,
            "md500000000000000000000000000000000"
        ));
    }

    /// A SCRAM verifier stores nothing an md5 challenge can be answered from.
    #[test]
    fn md5_cannot_be_answered_from_a_scram_verifier() {
        let verifier = build_scram_verifier("pw");
        assert!(!verify_md5(&verifier, "alice", &[0; 4], "md5whatever"));
    }

    #[test]
    fn cleartext_verifies_against_every_verifier_shape() {
        assert!(verify_password(&build_scram_verifier("pw"), "alice", "pw"));
        assert!(!verify_password(
            &build_scram_verifier("pw"),
            "alice",
            "nope"
        ));
        assert!(verify_password(&md5_verifier("alice", "pw"), "alice", "pw"));
        assert!(!verify_password(
            &md5_verifier("alice", "pw"),
            "alice",
            "nope"
        ));
        assert!(verify_password(
            &Verifier::Plain("pw".into()),
            "alice",
            "pw"
        ));
        assert!(!verify_password(
            &Verifier::Plain("pw".into()),
            "alice",
            "nope"
        ));
    }

    #[test]
    fn methods_parse_from_their_configuration_names() {
        assert_eq!(
            AuthMethod::parse("scram-sha-256"),
            Some(AuthMethod::ScramSha256)
        );
        assert_eq!(AuthMethod::parse("SCRAM"), Some(AuthMethod::ScramSha256));
        assert_eq!(AuthMethod::parse("md5"), Some(AuthMethod::Md5));
        assert_eq!(AuthMethod::parse("peer"), Some(AuthMethod::Peer));
        assert_eq!(AuthMethod::Peer.name(), "peer");
        assert_eq!(AuthMethod::parse("trust"), Some(AuthMethod::Trust));
        assert_eq!(AuthMethod::parse("nonsense"), None);
    }

    /// The two halves have to agree, or nothing authenticates. Driving the
    /// real client against the real server is the only test that checks that.
    #[test]
    fn the_client_and_server_halves_complete_an_exchange() {
        let verifier = build_scram_verifier("hunter2");
        let (mut client, client_first) =
            ScramClient::start("alice", "hunter2", ChannelBinding::None);
        let (server, server_first) = ScramServer::start(verifier, &client_first).unwrap();
        let client_final = client.respond(&server_first).unwrap();
        let server_final = server.finish(&client_final).unwrap();
        client.verify(&server_final).unwrap();
    }

    #[test]
    fn the_client_refuses_a_wrong_password_at_the_server() {
        let verifier = build_scram_verifier("hunter2");
        let (mut client, client_first) =
            ScramClient::start("alice", "not hunter2", ChannelBinding::None);
        let (server, server_first) = ScramServer::start(verifier, &client_first).unwrap();
        let client_final = client.respond(&server_first).unwrap();
        assert!(server.finish(&client_final).is_err());
    }

    /// The check that makes the client's half worth having: a server that does
    /// not know the verifier cannot produce the final message, so an
    /// impersonator is caught even after the client has sent its proof.
    #[test]
    fn the_client_refuses_a_server_that_cannot_prove_it_knows_the_verifier() {
        let (mut client, client_first) =
            ScramClient::start("alice", "hunter2", ChannelBinding::None);
        let (server, server_first) =
            ScramServer::start(build_scram_verifier("hunter2"), &client_first).unwrap();
        let _ = client.respond(&server_first).unwrap();
        let _ = server;

        assert!(
            client
                .verify("v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
                .is_err(),
            "a fabricated server signature must not be accepted"
        );
    }

    #[test]
    fn a_bound_exchange_completes_when_both_ends_see_the_same_connection() {
        let binding = ChannelBinding::TlsExporter(vec![7u8; 32]);
        let verifier = build_scram_verifier("hunter2");

        let (mut client, client_first) = ScramClient::start("alice", "hunter2", binding.clone());
        let (server, server_first) =
            ScramServer::start_bound(verifier, &client_first, &binding).unwrap();
        let client_final = client.respond(&server_first).unwrap();
        let server_final = server.finish(&client_final).unwrap();
        client.verify(&server_final).unwrap();
    }

    /// The attack channel binding exists to stop: the messages verify on the
    /// connection they were made for and nowhere else.
    #[test]
    fn a_bound_exchange_relayed_onto_another_connection_fails() {
        let clients_view = ChannelBinding::TlsExporter(vec![1u8; 32]);
        let servers_view = ChannelBinding::TlsExporter(vec![2u8; 32]);
        let verifier = build_scram_verifier("hunter2");

        let (mut client, client_first) = ScramClient::start("alice", "hunter2", clients_view);
        let (server, server_first) =
            ScramServer::start_bound(verifier, &client_first, &servers_view).unwrap();
        let client_final = client.respond(&server_first).unwrap();

        assert!(
            server.finish(&client_final).is_err(),
            "a proof made against one connection must not verify on another"
        );
    }

    /// Stripping the binding is the other half of the same attack.
    #[test]
    fn a_server_that_binds_refuses_a_client_that_does_not() {
        let binding = ChannelBinding::TlsExporter(vec![3u8; 32]);
        let (_, unbound_first) = ScramClient::start("alice", "pw", ChannelBinding::None);

        let err = ScramServer::start_bound(build_scram_verifier("pw"), &unbound_first, &binding)
            .unwrap_err();
        assert!(err.contains("requires channel binding"), "{}", err);
    }

    /// A rewritten GS2 header has to fail at the proof, not pass unnoticed.
    #[test]
    fn a_rewritten_channel_binding_field_is_rejected() {
        let verifier = build_scram_verifier("pw");
        let (mut client, client_first) = ScramClient::start("alice", "pw", ChannelBinding::None);
        let (server, server_first) = ScramServer::start(verifier, &client_first).unwrap();
        let client_final = client.respond(&server_first).unwrap();

        let tampered = client_final.replacen("c=biws", "c=eSws", 1);
        assert!(server.finish(&tampered).is_err());
    }

    /// A server that asks for a cheap iteration count is asking for a captured
    /// exchange to be cheap to attack offline.
    #[test]
    fn the_client_refuses_a_weak_iteration_count() {
        let (mut client, _) = ScramClient::start("alice", "pw", ChannelBinding::None);
        let server_first = format!(
            "r={}extra,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=1",
            client.client_nonce
        );
        let err = client.respond(&server_first).unwrap_err();
        assert!(err.contains("iteration count"), "{}", err);
    }

    /// A server-first that does not extend the client's nonce is a replay of
    /// some other exchange.
    #[test]
    fn the_client_refuses_a_nonce_that_is_not_its_own() {
        let (mut client, _) = ScramClient::start("alice", "pw", ChannelBinding::None);
        let server_first = "r=somebodyelsesnonce,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        assert!(client.respond(server_first).is_err());
    }

    #[test]
    fn a_user_name_with_structural_characters_is_escaped() {
        let (_, client_first) = ScramClient::start("a,b=c", "pw", ChannelBinding::None);
        assert!(client_first.contains("n=a=2Cb=3Dc"), "{}", client_first);
    }

    /// A role's owner chose the work of every login that sends the password:
    /// a verifier of two billion iterations held a worker for minutes.
    #[test]
    fn a_verifier_asks_for_so_much_work_and_no_more() {
        let of = |iterations| Verifier::Scram { iterations, salt: vec![1], stored_key: vec![2], server_key: vec![3] };
        assert!(of(SCRAM_MAX_ITERATIONS).within(SCRAM_MAX_ITERATIONS));
        assert!(!of(SCRAM_MAX_ITERATIONS + 1).within(SCRAM_MAX_ITERATIONS));
        assert!(build_scram_verifier("pw").is_affordable());
        assert!(md5_verifier("u", "pw").within(0), "md5 derives nothing");
        if !crate::core::policy_hooks::installed() {
            assert!(of(u32::MAX).is_affordable(), "a server of one owner takes any");
        }
        assert_eq!(role_statement_sqlstate("a SCRAM-SHA-256 verifier may have at most 5 iterations"), "22023");
    }

    /// Checks past the turns of a database and an address wait, another
    /// database's and another address's do not, whether or not there is such
    /// a database, and a check gives its turn back.
    #[tokio::test]
    async fn passwords_are_checked_a_few_at_a_time_per_database() {
        let runtime = tokio::runtime::Handle::current();
        let verifier = Some(build_scram_verifier("right"));
        let busy = "auth_turns_busy";
        let turns = password_turns(busy, None);
        let held = turns.clone().acquire_many_owned(CHECKS_AT_ONCE as u32).await.unwrap();
        let soon = std::time::Duration::from_millis(100);
        let waiting = check_password(&runtime, busy, verifier.clone(), "u", "right");
        assert!(tokio::time::timeout(soon, waiting).await.is_err(), "no turn is free");
        assert!(check_password(&runtime, "auth_turns_other", verifier.clone(), "u", "right").await);
        let elsewhere = Some("203.0.113.58".parse().unwrap());
        let check = check_password(&runtime, busy, verifier.clone(), "u", "right");
        assert!(crate::core::arrivals::FROM.scope(elsewhere, check).await, "another address has its own turns");
        drop(held);
        assert!(check_password(&runtime, busy, verifier.clone(), "u", "right").await);
        assert!(!check_password(&runtime, busy, verifier, "u", "wrong").await);
        assert!(!check_password(&runtime, busy, None, "u", "").await);
        assert_eq!(turns.available_permits(), CHECKS_AT_ONCE);
    }

    /// Reproduces what a client computes, so the exchange can be driven from
    /// both sides in a test.
    fn client_final_for(
        password: &str,
        salt: &[u8],
        iterations: u32,
        client_first: &str,
        server_first: &str,
        nonce: &str,
    ) -> String {
        let mut salted = [0u8; 32];
        crate::core::fips::pbkdf2_sha256(password.as_bytes(), salt, iterations, &mut salted);
        let client_key = hmac(&salted, b"Client Key");
        let stored_key = sha256(&client_key);

        let without_proof = format!("c=biws,r={}", nonce);
        let auth_message = format!("{},{},{}", &client_first[3..], server_first, without_proof);
        let client_signature = hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(client_signature.iter())
            .map(|(k, s)| k ^ s)
            .collect();

        format!("{},p={}", without_proof, BASE64.encode(proof))
    }
}
