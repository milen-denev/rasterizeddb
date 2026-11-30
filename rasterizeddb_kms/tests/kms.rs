//! The key service end to end: the real binary, its store (the real
//! enterprise server, on a unix socket), and core's real client
//! (`kek::provider("kms+https://…")`, what TDE and the vault use).
//!
//! The enterprise server binary is built first:
//!
//! ```text
//! cargo build -p rasterizeddb_server --bin rasterizeddb_core_enterprise
//! cargo test -p rasterizeddb_kms -- --test-threads=1
//! ```
//!
//! `RDB_KMS_TEST_SERVER` names another server binary.

#![cfg(unix)]

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine;
use rasterizeddb_core::core::tde::kek::{self, KekError};

// ---- processes --------------------------------------------------------------

fn server_bin() -> PathBuf {
    if let Ok(p) = std::env::var("RDB_KMS_TEST_SERVER") {
        return PathBuf::from(p);
    }
    let target = std::env::var("CARGO_TARGET_DIR").map(PathBuf::from).unwrap_or_else(|_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../target"));
    let p = target.join("debug/rasterizeddb_core_enterprise");
    assert!(p.exists(), "{} is not built: cargo build -p rasterizeddb_server --bin rasterizeddb_core_enterprise", p.display());
    p
}

fn kms_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rasterizeddb_kms")
}

fn os_user() -> String {
    let out = Command::new("id").arg("-un").output().unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn free_port(v6: bool) -> u16 {
    let l = std::net::TcpListener::bind(if v6 { "[::1]:0" } else { "127.0.0.1:0" }).unwrap();
    l.local_addr().unwrap().port()
}

fn wait_for(what: &str, child: &mut Child, log: &Path, mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(90) {
        if let Ok(Some(status)) = child.try_wait() {
            panic!("{what} exited ({status}) before it was ready:\n{}", std::fs::read_to_string(log).unwrap_or_default());
        }
        if ready() {
            // Ours, and still running (another process may hold the port).
            std::thread::sleep(Duration::from_millis(100));
            if let Ok(Some(status)) = child.try_wait() {
                panic!("{what} exited ({status}) after it answered:\n{}", std::fs::read_to_string(log).unwrap_or_default());
            }
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("{what} was not ready in 90 s:\n{}", std::fs::read_to_string(log).unwrap_or_default());
}

fn stop(child: &mut Option<Child>) {
    if let Some(mut c) = child.take() {
        unsafe { libc::kill(c.id() as i32, libc::SIGTERM) };
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(20) {
            if let Ok(Some(_)) = c.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = c.kill();
        let _ = c.wait();
    }
}

/// An enterprise server on a unix socket, peer login as this OS user.
struct Server {
    dir: PathBuf,
    name: &'static str,
    child: Option<Child>,
}

impl Server {
    fn socket(&self) -> PathBuf {
        self.dir.join(format!("{}.sock", self.name))
    }

    fn log(&self) -> PathBuf {
        self.dir.join(format!("{}.log", self.name))
    }

    fn start(&mut self) {
        let log = std::fs::OpenOptions::new().create(true).append(true).open(self.log()).unwrap();
        let mut child = Command::new(server_bin())
            .args(["--location"])
            .arg(self.dir.join(format!("{}-data", self.name)))
            .args(["--protocol", "rastcp", "--rdb-tcp", "off", "--rdb-socket"])
            .arg(self.socket())
            .args(["--rdb-socket-auth", "peer", "--rdb-user", &os_user(), "--log-level", "warn"])
            .env("RDB_VAULT_ALLOW_FILE_KEY", "1")
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let socket = self.socket();
        wait_for(self.name, &mut child, &self.log(), || std::os::unix::net::UnixStream::connect(&socket).is_ok());
        self.child = Some(child);
    }

    fn stop(&mut self) {
        stop(&mut self.child);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The key service and its store, in one short directory under /tmp (a unix
/// socket's path must fit in ~107 bytes).
struct Kms {
    _root: tempfile::TempDir,
    dir: PathBuf,
    store: Server,
    child: Option<Child>,
    port4: u16,
    port6: u16,
}

impl Kms {
    fn new() -> Kms {
        let root = tempfile::Builder::new().prefix("kms").tempdir_in("/tmp").unwrap();
        let dir = root.path().to_path_buf();
        let rootkey = dir.join("root.key");
        std::fs::write(&rootkey, "5a".repeat(32)).unwrap();
        std::fs::set_permissions(&rootkey, <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o600)).unwrap();
        std::fs::create_dir_all(dir.join("state")).unwrap();
        let (port4, port6) = (free_port(false), free_port(true));
        std::fs::write(
            dir.join("kms.conf"),
            format!(
                "store unix:{store}\nroot_key file:{root}\nlisten [::1]:{port6}\nlisten 127.0.0.1:{port4}\npath /v1\n\
                 server_name localhost\nserver_name 127.0.0.1\nserver_name ::1\nadmin_socket {admin}\nstate_dir {state}\n\
                 rate_per_sec 1000\nrate_burst 1000\n",
                store = dir.join("store.sock").display(),
                root = rootkey.display(),
                admin = dir.join("admin.sock").display(),
                state = dir.join("state").display(),
            ),
        )
        .unwrap();
        let mut kms = Kms { store: Server { dir: dir.clone(), name: "store", child: None }, _root: root, dir, child: None, port4, port6 };
        kms.store.start();
        kms.start();
        kms
    }

    fn log(&self) -> PathBuf {
        self.dir.join("kms.log")
    }

    fn start(&mut self) {
        let log = std::fs::OpenOptions::new().create(true).append(true).open(self.log()).unwrap();
        let mut child = Command::new(kms_bin())
            .args(["serve", "--config"])
            .arg(self.dir.join("kms.conf"))
            .env("RDB_VAULT_ALLOW_FILE_KEY", "1")
            .env("RUST_LOG", "warn,rasterizeddb_kms=debug")
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let (admin, port) = (self.dir.join("admin.sock"), self.port4);
        wait_for("rasterizeddb_kms", &mut child, &self.log(), || {
            std::os::unix::net::UnixStream::connect(&admin).is_ok() && std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
        });
        self.child = Some(child);
    }

    fn stop(&mut self) {
        stop(&mut self.child);
    }

    /// `rasterizeddb_kms admin …`: its JSON answer, or its error.
    fn admin(&self, args: &[&str]) -> Result<serde_json::Value, String> {
        let out = Command::new(kms_bin()).arg("admin").arg("--socket").arg(self.dir.join("admin.sock")).args(args).output().unwrap();
        if out.status.success() {
            Ok(serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{args:?}: {e}: {}", String::from_utf8_lossy(&out.stdout))))
        } else {
            Err(String::from_utf8_lossy(&out.stderr).into_owned())
        }
    }

    fn ok(&self, args: &[&str]) -> serde_json::Value {
        self.admin(args).unwrap_or_else(|e| panic!("admin {args:?}: {e}"))
    }

    fn ca(&self) -> PathBuf {
        self.dir.join("state/ca.pem")
    }

    /// An identity with a token (in `<name>.token`) and a client
    /// certificate (`<name>.pem`, its key made here by `rasterizeddb_kms csr`).
    fn identity(&self, name: &str) {
        self.ok(&["identity", "create", name]);
        let token = self.dir.join(format!("{name}.token"));
        self.ok(&["token", "issue", name, "--out", token.to_str().unwrap()]);
        let (key, csr, pem) = (self.dir.join(format!("{name}.key")), self.dir.join(format!("{name}.csr")), self.dir.join(format!("{name}.pem")));
        let out = Command::new(kms_bin())
            .args(["csr", "--name", name, "--key-out", key.to_str().unwrap(), "--csr-out", csr.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        self.ok(&["cert", "issue", name, "--csr", csr.to_str().unwrap(), "--out", pem.to_str().unwrap()]);
    }

    fn uri(&self, key: &str, who: &str, how: &str) -> String {
        let d = self.dir.display();
        let ca = self.ca();
        let cred = match how {
            "token" => format!("token-file={d}/{who}.token"),
            "cert" => format!("cert={d}/{who}.pem&cert-key={d}/{who}.key"),
            _ => format!("token-file={d}/{who}.token&cert={d}/{who}.pem&cert-key={d}/{who}.key"),
        };
        format!("kms+https://127.0.0.1:{}/v1?key={key}&{cred}&ca={}&timeout=5", self.port4, ca.display())
    }
}

impl Drop for Kms {
    fn drop(&mut self) {
        self.stop();
        self.store.stop();
    }
}

fn provider(uri: &str) -> Box<dyn kek::Kek> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    kek::provider(uri).unwrap_or_else(|e| panic!("{uri}: {e}"))
}

fn data_key(seed: u8) -> [u8; 32] {
    let mut k = [0u8; 32];
    for (i, b) in k.iter_mut().enumerate() {
        *b = seed.wrapping_mul(31).wrapping_add(i as u8 * 7) ^ 0xa5;
    }
    k
}

fn denied(r: Result<impl std::fmt::Debug, KekError>, what: &str) {
    match r {
        Err(KekError::Denied(_)) => {}
        other => panic!("{what}: expected Denied, got {other:?}"),
    }
}

fn unavailable(r: Result<impl std::fmt::Debug, KekError>, what: &str) {
    match r {
        Err(KekError::Unavailable(_)) => {}
        other => panic!("{what}: expected Unavailable, got {other:?}"),
    }
}

/// One raw HTTPS request (TLS 1.3, the service CA trusted, no client
/// certificate): its status, headers and body.
fn raw(kms: &Kms, request: &str) -> (u16, String, Vec<u8>) {
    use rustls::pki_types::pem::PemObject;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    for c in rustls::pki_types::CertificateDer::pem_file_iter(kms.ca()).unwrap() {
        roots.add(c.unwrap()).unwrap();
    }
    let config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    let conn = rustls::ClientConnection::new(std::sync::Arc::new(config), "localhost".try_into().unwrap()).unwrap();
    let tcp = std::net::TcpStream::connect(("127.0.0.1", kms.port4)).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, tcp);
    tls.write_all(request.as_bytes()).unwrap();
    let mut out = Vec::new();
    let _ = tls.read_to_end(&mut out);
    assert_eq!(tls.conn.protocol_version(), Some(rustls::ProtocolVersion::TLSv1_3));
    let split = out.windows(4).position(|w| w == b"\r\n\r\n").expect("a head");
    let head = String::from_utf8_lossy(&out[..split]).to_string();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, head, out[split + 4..].to_vec())
}

fn post(path: &str, body: &str, auth: Option<&str>) -> String {
    format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n{body}",
        body.len(),
        auth.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default()
    )
}

fn b64(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

fn hexs(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Files under `dir` holding `needle`.
fn files_with(dir: &Path, needle: &[u8]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if std::fs::read(&p).is_ok_and(|b| b.windows(needle.len()).any(|w| w == needle)) {
                found.push(p);
            }
        }
    }
    found
}

// ---- the service ------------------------------------------------------------

/// Compatibility (mTLS, token, both, IPv6), refusals, rotation, destruction
/// scheduling, a restart, the audit and its chain, and no secret anywhere.
#[test]
fn the_service_end_to_end() {
    let mut kms = Kms::new();
    kms.ok(&["key", "create", "k1", "--description", "test key"]);
    kms.ok(&["key", "create", "k2"]);
    for who in ["app", "wrapper", "nobody"] {
        kms.identity(who);
    }
    kms.ok(&["grant", "k1", "app"]);
    kms.ok(&["grant", "k2", "app"]);
    kms.ok(&["grant", "k1", "wrapper", "--ops", "wrap"]);
    assert!(kms.admin(&["grant", "k1", "ghost"]).is_err(), "a grant to an identity that does not exist");
    assert!(kms.admin(&["key", "create", "k1"]).is_err(), "a key that exists");
    assert!(kms.admin(&["key", "create", "bad/id"]).is_err());

    // --- compatibility: the real client, each credential, IPv4 and IPv6 ------
    let ctx = "rasterizeddb:db1";
    let dk = data_key(1);
    let mut made = Vec::new();
    for how in ["token", "cert", "both"] {
        let p = provider(&kms.uri("k1", "app", how));
        let c = p.wrap(&dk, ctx).unwrap_or_else(|e| panic!("{how}: {e}"));
        assert_eq!(c[0], 1, "the format byte");
        assert_eq!(&c[1..5], &1u32.to_be_bytes(), "version 1");
        assert_eq!(*p.unwrap(&c, ctx).unwrap(), dk, "{how}");
        made.push(c);
    }
    // One identity whichever credential it brings.
    assert_eq!(*provider(&kms.uri("k1", "app", "cert")).unwrap(&made[0], ctx).unwrap(), dk);
    let v6 = format!(
        "kms+https://[::1]:{}/v1?key=k1&token-file={}/app.token&ca={}",
        kms.port6,
        kms.dir.display(),
        kms.ca().display()
    );
    assert_eq!(*provider(&v6).unwrap(&made[1], ctx).unwrap(), dk, "over IPv6");
    let app = provider(&kms.uri("k1", "app", "token"));
    let c_old = made[0].clone();

    // --- refusals: Denied ----------------------------------------------------
    denied(app.unwrap(&c_old, "rasterizeddb:db2"), "another context");
    let mut flipped = c_old.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 1;
    denied(app.unwrap(&flipped, ctx), "an altered ciphertext");
    denied(provider(&kms.uri("k2", "app", "token")).unwrap(&c_old, ctx), "another key's ciphertext");
    denied(provider(&kms.uri("k1", "nobody", "token")).wrap(&dk, ctx), "an identity with no grant (token)");
    denied(provider(&kms.uri("k1", "nobody", "cert")).unwrap(&c_old, ctx), "an identity with no grant (cert)");
    let wrapper = provider(&kms.uri("k1", "wrapper", "token"));
    let by_wrapper = wrapper.wrap(&dk, ctx).expect("wrap is granted");
    denied(wrapper.unwrap(&by_wrapper, ctx), "unwrap not granted");
    assert_eq!(*app.unwrap(&by_wrapper, ctx).unwrap(), dk);
    denied(provider(&kms.uri("nope", "app", "token")).wrap(&dk, ctx), "an unknown key");
    // A certificate and a token of two identities.
    let d = kms.dir.display();
    let mixed = format!(
        "kms+https://127.0.0.1:{}/v1?key=k1&token-file={d}/app.token&cert={d}/nobody.pem&cert-key={d}/nobody.key&ca={}",
        kms.port4,
        kms.ca().display()
    );
    denied(provider(&mixed).wrap(&dk, ctx), "a certificate and a token of different identities");

    // Disabled, then enabled again.
    kms.ok(&["key", "disable", "k1"]);
    denied(app.unwrap(&c_old, ctx), "a disabled key");
    denied(app.wrap(&dk, ctx), "a disabled key (wrap)");
    kms.ok(&["key", "enable", "k1"]);
    assert_eq!(*app.unwrap(&c_old, ctx).unwrap(), dk);

    // A revoked token, a revoked certificate.
    kms.identity("temp");
    kms.ok(&["grant", "k1", "temp"]);
    let temp_tok = provider(&kms.uri("k1", "temp", "token"));
    let temp_cert = provider(&kms.uri("k1", "temp", "cert"));
    temp_tok.wrap(&dk, ctx).unwrap();
    temp_cert.wrap(&dk, ctx).unwrap();
    let ids = kms.ok(&["identity", "list"]);
    let temp = ids.as_array().unwrap().iter().find(|i| i["identity"] == "temp").unwrap().clone();
    kms.ok(&["token", "revoke", temp["tokens"][0]["token_id"].as_str().unwrap()]);
    kms.ok(&["cert", "revoke", temp["certificates"][0]["fingerprint"].as_str().unwrap()]);
    denied(temp_tok.wrap(&dk, ctx), "a revoked token");
    denied(temp_cert.wrap(&dk, ctx), "a revoked certificate");
    // Grants revoked.
    kms.ok(&["revoke", "k1", "wrapper"]);
    denied(wrapper.wrap(&dk, ctx), "a revoked grant");

    // --- refusals: Unavailable -----------------------------------------------
    // A request the service cannot read (a key id that cannot be one): 400.
    unavailable(provider(&kms.uri("bad%21id", "app", "token")).wrap(&dk, ctx), "a malformed request");
    let token = std::fs::read_to_string(kms.dir.join("app.token")).unwrap();
    let (status, head, body) = raw(&kms, &post("/v1/wrap", "{not json", Some(token.trim())));
    assert_eq!(status, 400, "{head}");
    let malformed_rid = head.lines().find_map(|l| l.strip_prefix("X-Request-Id: ")).expect("X-Request-Id").to_string();
    assert!(String::from_utf8_lossy(&body).contains("error"));
    let (status, _, _) = raw(&kms, &post("/v1/unwrap", r#"{"key_id":"k1","context":"x","ciphertext":"%%%"}"#, Some(token.trim())));
    assert_eq!(status, 400, "a ciphertext that is not base64");
    let (status, _, _) = raw(&kms, &post("/v1/wrap", r#"{"key_id":"k1","context":"x","plaintext":"AAAA"}"#, None));
    assert_eq!(status, 401, "no credential");
    let (status, _, _) = raw(&kms, &post("/v1/wrap", r#"{"key_id":"k1","context":"x","plaintext":"AAAA"}"#, Some("rdbkms_00")));
    assert_eq!(status, 401, "an unknown token");
    let (status, _, _) = raw(&kms, &post("/v2/wrap", "{}", Some(token.trim())));
    assert_eq!(status, 400, "a wrong path is not a 404: that would read as a revocation");
    let (status, _, _) = raw(&kms, "GET /v1/wrap HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    assert_eq!(status, 405);
    let big = "x".repeat(70 * 1024);
    let (status, _, _) = raw(&kms, &post("/v1/wrap", &big, Some(token.trim())));
    assert_eq!(status, 413, "a body over 64 KiB");
    // A well-formed request through the raw path, with a 4 KiB plaintext.
    let large = vec![7u8; 4096];
    let (status, _, body) = raw(&kms, &post("/v1/wrap", &format!(r#"{{"key_id":"k1","context":"c","plaintext":"{}","extra":1}}"#, b64(&large)), Some(token.trim())));
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let (status, _, _) = raw(&kms, &post("/v1/wrap", &format!(r#"{{"key_id":"k1","context":"c","plaintext":"{}"}}"#, b64(&vec![7u8; 4097])), Some(token.trim())));
    assert_eq!(status, 400, "a plaintext over 4 KiB");
    // Health: no credential, 200, an empty body, and the request id.
    let (status, head, body) = raw(&kms, "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    assert_eq!((status, body.len()), (200, 0), "{head}");
    assert!(head.contains("X-Request-Id: "));

    // --- rotation --------------------------------------------------------------
    let v = kms.ok(&["key", "rotate", "k1"]);
    assert_eq!(v["version"], 2);
    let c_new = app.wrap(&dk, ctx).unwrap();
    assert_eq!(&c_new[1..5], &2u32.to_be_bytes(), "a new wrap uses the new version");
    assert_eq!(*app.unwrap(&c_old, ctx).unwrap(), dk, "an old ciphertext still unwraps");
    assert_eq!(*app.unwrap(&c_new, ctx).unwrap(), dk);
    let keys = kms.ok(&["key", "list"]);
    let k1 = keys.as_array().unwrap().iter().find(|k| k["key"] == "k1").unwrap();
    assert_eq!(k1["latest_version"], 2);
    assert!(!keys.to_string().contains("material"), "a listing carries metadata only");

    // --- destruction: scheduled (refuses everything), cancelled ----------------
    let k2 = provider(&kms.uri("k2", "app", "token"));
    let c2 = k2.wrap(&data_key(2), ctx).unwrap();
    assert!(kms.admin(&["key", "schedule-destroy", "k2", "--days", "3"]).is_err(), "under 7 days");
    let s = kms.ok(&["key", "schedule-destroy", "k2"]);
    assert_eq!(s["state"], "pending_destruction");
    denied(k2.unwrap(&c2, ctx), "a key scheduled for destruction");
    assert!(kms.admin(&["key", "rotate", "k2"]).is_err());
    kms.ok(&["key", "cancel-destroy", "k2"]);
    denied(k2.unwrap(&c2, ctx), "a cancelled destruction leaves the key disabled");
    kms.ok(&["key", "enable", "k2"]);
    assert_eq!(*k2.unwrap(&c2, ctx).unwrap(), data_key(2));

    // --- a restart: keys, grants and the audit persist ---------------------------
    let before = kms.ok(&["audit", "--limit", "100000"]).as_array().unwrap().len();
    kms.stop();
    unavailable(app.wrap(&dk, ctx), "the service down");
    unavailable(app.unwrap(&c_old, ctx), "the service down (unwrap)");
    kms.store.stop();
    kms.store.start();
    kms.start();
    assert_eq!(*app.unwrap(&c_old, ctx).unwrap(), dk, "v1 after a restart");
    assert_eq!(*app.unwrap(&c_new, ctx).unwrap(), dk, "v2 after a restart");
    assert_eq!(&app.wrap(&dk, ctx).unwrap()[1..5], &2u32.to_be_bytes());
    assert_eq!(*k2.unwrap(&c2, ctx).unwrap(), data_key(2));
    denied(provider(&kms.uri("k1", "nobody", "token")).wrap(&dk, ctx), "still no grant after a restart");
    denied(temp_tok.wrap(&dk, ctx), "still revoked after a restart");
    denied(temp_cert.wrap(&dk, ctx), "still revoked after a restart (cert)");
    let rows = kms.ok(&["audit", "--limit", "100000"]);
    let rows = rows.as_array().unwrap();
    assert!(rows.len() > before, "{} rows after, {before} before", rows.len());

    // --- the audit -----------------------------------------------------------------
    let has = |op: &str, outcome: &str| rows.iter().any(|r| r["operation"] == op && r["outcome"] == outcome);
    for (op, outcome) in [
        ("start", "ok"),
        ("wrap", "ok"),
        ("unwrap", "ok"),
        ("unwrap", "denied"),
        ("wrap", "denied"),
        ("wrap", "not found"),
        ("wrap", "malformed"),
        ("wrap", "unauthenticated"),
        ("admin.key.create", "ok"),
        ("admin.key.create", "error"),
        ("admin.identity.create", "ok"),
        ("admin.token.issue", "ok"),
        ("admin.cert.issue", "ok"),
        ("admin.grant", "ok"),
        ("admin.revoke", "ok"),
        ("admin.key.disable", "ok"),
        ("admin.key.enable", "ok"),
        ("admin.key.rotate", "ok"),
        ("admin.key.schedule-destroy", "ok"),
        ("admin.key.cancel-destroy", "ok"),
        ("admin.token.revoke", "ok"),
        ("admin.cert.revoke", "ok"),
        ("admin.audit.read", "ok"),
    ] {
        assert!(has(op, outcome), "no audit row for {op} {outcome}");
    }
    for r in rows {
        assert!(!r["request_id"].as_str().unwrap().is_empty());
        assert!(!r["hash"].as_str().unwrap().is_empty());
    }
    assert!(rows.iter().any(|r| r["request_id"] == malformed_rid.as_str()), "the X-Request-Id is the audit row's");
    let unwrap_ok = rows.iter().find(|r| r["operation"] == "unwrap" && r["outcome"] == "ok").unwrap();
    assert_eq!(unwrap_ok["identity"], "app");
    assert_eq!(unwrap_ok["context"], ctx);
    assert_eq!(unwrap_ok["key_id"], "k1");
    assert!(unwrap_ok["credential"].as_str().unwrap().starts_with("token ") || unwrap_ok["credential"].as_str().unwrap().starts_with("cert sha256:"));
    assert!(rows.iter().any(|r| r["credential"].as_str().unwrap().starts_with("cert sha256:") && r["credential"].as_str().unwrap().contains("CN=app")));
    assert!(rows.iter().any(|r| r["operation"] == "wrap" && r["key_version"] == 2));
    let verified = kms.ok(&["audit-verify"]);
    assert_eq!(verified["chain"], "verified", "{verified}");
    assert!(verified["rows"].as_u64().unwrap() >= rows.len() as u64);
    eprintln!("VERIFY LEDGER kms_audit: {}", verified["ledger"]);
    assert!(!verified["ledger"].to_string().to_ascii_lowercase().contains("mismatch"), "{verified}");
    // The listener offers no admin endpoint.
    let (status, _, _) = raw(&kms, &post("/v1/admin", r#"{"op":"key.list"}"#, Some(token.trim())));
    assert_eq!(status, 400);

    // --- no secret in the audit, the logs, or on disk ---------------------------------
    let audit_text = serde_json::to_string(rows).unwrap();
    let kms_log = std::fs::read_to_string(kms.log()).unwrap();
    let store_log = std::fs::read_to_string(kms.store.log()).unwrap();
    assert!(kms_log.contains("request_id="), "one line per request:\n{kms_log}");
    assert!(kms_log.contains("op=unwrap status=200"));
    let mut secrets: Vec<String> = Vec::new();
    for k in [data_key(1), data_key(2)] {
        secrets.push(hexs(&k));
        secrets.push(b64(&k));
    }
    for who in ["app", "wrapper", "nobody", "temp"] {
        secrets.push(std::fs::read_to_string(kms.dir.join(format!("{who}.token"))).unwrap().trim().to_string());
    }
    secrets.push(b64(&c_old));
    secrets.push(b64(&c_new));
    for s in &secrets {
        assert!(!audit_text.contains(s.as_str()), "the audit holds a secret or a ciphertext");
        assert!(!kms_log.contains(s.as_str()), "the service's log holds a secret");
        assert!(!store_log.contains(s.as_str()), "the store's log holds a secret");
    }
    // Tokens and data keys are never stored; the store's files hold neither.
    for s in &secrets[..8] {
        let found = files_with(&kms.dir.join("store-data"), s.as_bytes());
        assert!(found.is_empty(), "a secret is on disk in {found:?}");
    }
}

// ---- the vault ----------------------------------------------------------------

async fn col(c: &rasterizeddb_client::Client, sql: &str) -> Vec<String> {
    let rows = c.run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.iter().map(|r| r.get_text(0).unwrap().to_string()).collect()
}

async fn connect(s: &Server) -> rasterizeddb_client::Client {
    let options = rasterizeddb_client::Options { login: rasterizeddb_client::Login::Peer, ..Default::default() };
    rasterizeddb_client::Client::connect(&format!("unix:{}", s.socket().display()), options).await.unwrap()
}

/// A vault whose key provider is the service: an encrypted column, a
/// restart, a read; then `ROTATE KEY TO` a file provider (the service no
/// longer needed) and back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vault_end_to_end() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut kms = Kms::new();
    kms.ok(&["key", "create", "vault-kek"]);
    kms.identity("cp-vault");
    kms.ok(&["grant", "vault-kek", "cp-vault"]);
    let token_uri = kms.uri("vault-kek", "cp-vault", "token");
    let cert_uri = kms.uri("vault-kek", "cp-vault", "cert");
    let file_key = kms.dir.join("vault-file.key");
    std::fs::write(&file_key, "3c".repeat(32)).unwrap();
    std::fs::set_permissions(&file_key, <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o600)).unwrap();

    let mut db = Server { dir: kms.dir.clone(), name: "customer", child: None };
    db.start();
    {
        let c = connect(&db).await;
        c.run(&format!("CREATE VAULT v KEY PROVIDER '{token_uri}'")).await.unwrap();
        col(&c, "VAULT v CREATE KEY 'pii' TYPE 'aes256-gcm'").await;
        c.run("CREATE TABLE people (id BIGINT, ssn TEXT ENCRYPTED WITH VAULT v KEY 'pii')").await.unwrap();
        c.run("INSERT INTO people (id, ssn) VALUES (1, '123-45-6789'), (2, '987-65-4321')").await.unwrap();
        col(&c, "VAULT v SET SECRET 'db-password' = 'hunter2-kms'").await;
        assert_eq!(col(&c, "SELECT ssn FROM people ORDER BY id").await, vec!["123-45-6789", "987-65-4321"]);
    }
    let read = |db: &Server| {
        let addr = format!("unix:{}", db.socket().display());
        async move {
            let options = rasterizeddb_client::Options { login: rasterizeddb_client::Login::Peer, ..Default::default() };
            let c = rasterizeddb_client::Client::connect(&addr, options).await.unwrap();
            (col(&c, "SELECT ssn FROM people ORDER BY id").await, col(&c, "VAULT v GET SECRET 'db-password'").await)
        }
    };
    let want = (vec!["123-45-6789".to_string(), "987-65-4321".to_string()], vec!["hunter2-kms".to_string()]);

    // A restart: the vault's keys come back through the service.
    db.stop();
    db.start();
    assert_eq!(read(&db).await, want, "after a restart, through kms+https");

    // ROTATE KEY TO a file provider; with the service stopped, a restart and a read.
    {
        let c = connect(&db).await;
        let lines = col(&c, &format!("VAULT v ROTATE KEY TO 'file:{}'", file_key.display())).await;
        assert!(lines.iter().any(|l| l.contains("rewrapped")), "{lines:?}");
    }
    kms.stop();
    db.stop();
    db.start();
    assert_eq!(read(&db).await, want, "after ROTATE KEY TO file:, the service down");

    // And back: to the service, over mTLS this time; a restart, a read.
    kms.start();
    {
        let c = connect(&db).await;
        let lines = col(&c, &format!("VAULT v ROTATE KEY TO '{cert_uri}'")).await;
        assert!(lines.iter().any(|l| l.contains("rewrapped")), "{lines:?}");
    }
    db.stop();
    db.start();
    assert_eq!(read(&db).await, want, "after ROTATE KEY TO kms+https:// (mTLS)");

    // With the key disabled, the vault cannot open its keys after a restart.
    kms.ok(&["key", "disable", "vault-kek"]);
    db.stop();
    db.start();
    {
        let c = connect(&db).await;
        let e = c.run("VAULT v GET SECRET 'db-password'").await.expect_err("a disabled KEK");
        assert!(e.to_string().contains("refused"), "{e}");
    }
    kms.ok(&["key", "enable", "vault-kek"]);
    assert_eq!(read(&db).await.1, want.1);

    // The service saw the vault's calls, under the vault's context.
    let rows = kms.ok(&["audit", "--key", "vault-kek", "--limit", "100000"]);
    let rows = rows.as_array().unwrap();
    assert!(rows.iter().any(|r| r["operation"] == "wrap" && r["outcome"] == "ok" && r["context"] == "rasterizeddb-vault"));
    assert!(rows.iter().any(|r| r["operation"] == "unwrap" && r["outcome"] == "ok" && r["identity"] == "cp-vault"));
    assert!(rows.iter().any(|r| r["operation"] == "unwrap" && r["outcome"] == "denied"));
    assert_eq!(kms.ok(&["audit-verify"])["chain"], "verified");
    let log = std::fs::read_to_string(kms.log()).unwrap();
    assert!(!log.contains("hunter2-kms") && !log.contains("123-45-6789"));
    db.stop();
}
