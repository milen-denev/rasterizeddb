//! `core::tde` on its own: the envelope, the record, the providers; and, on a
//! filesystem that can encrypt, the kernel side.
//!
//! The kernel tests need a directory on ext4 (or f2fs) made with `-O
//! encrypt`, named by `RDB_TDE_TEST_DIR`. Without it they say so and pass;
//! with `RDB_TDE_REQUIRE=1` too, they fail instead, which is how the harness
//! that provides such a directory runs them (`docker/tde/run-fscrypt-tests.sh`).

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use super::envelope::{self, Kind};
use super::kek::{self, KekError};
use super::*;

/// The errno a read of a file whose fscrypt key is gone fails with. fscrypt
/// is Linux's, and these tests skip elsewhere; the constant only has to
/// compile there.
#[cfg(target_os = "linux")]
pub(crate) const ENOKEY: i32 = libc::ENOKEY;
#[cfg(not(target_os = "linux"))]
pub(crate) const ENOKEY: i32 = 126;

fn key(byte: u8) -> [u8; 32] {
    [byte; 32]
}

#[test]
fn tde_envelope_round_trips_every_length_around_a_chunk() {
    let k = key(7);
    for len in [0, 1, 15, 16, envelope::CHUNK - 1, envelope::CHUNK, envelope::CHUNK + 1, 3 * envelope::CHUNK, 3 * envelope::CHUNK + 5] {
        let plain: Vec<u8> = (0..len).map(|i| (i * 31 + 7) as u8).collect();
        let sealed = envelope::seal(&k, Kind::LogBundle, "db|wal/1", &plain).unwrap();
        assert_eq!(sealed.len() as u64, envelope::sealed_len(len as u64), "len {len}");
        assert!(envelope::is_sealed(&sealed));
        assert_eq!(envelope::open(&k, Kind::LogBundle, "db|wal/1", &sealed).unwrap(), plain, "len {len}");
        // Streaming through a reader that hands out one byte at a time.
        struct Trickle<'a>(&'a [u8]);
        impl Read for Trickle<'_> {
            fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
                if self.0.is_empty() || out.is_empty() {
                    return Ok(0);
                }
                out[0] = self.0[0];
                self.0 = &self.0[1..];
                Ok(1)
            }
        }
        if len <= envelope::CHUNK + 1 {
            let mut back = Vec::new();
            envelope::OpenReader::new(Trickle(&sealed), &k, Kind::LogBundle, "db|wal/1")
                .unwrap()
                .read_to_end(&mut back)
                .unwrap();
            assert_eq!(back, plain);
        }
    }
}

#[test]
fn tde_envelope_never_seals_two_objects_alike() {
    let k = key(1);
    let a = envelope::seal(&k, Kind::LogBundle, "c", b"same bytes").unwrap();
    let b = envelope::seal(&k, Kind::LogBundle, "c", b"same bytes").unwrap();
    assert_ne!(a, b, "a fresh salt, so a fresh key, per object");
    assert!(!a.windows(10).any(|w| w == b"same bytes"));
}

#[test]
fn tde_envelope_refuses_every_alteration() {
    let k = key(3);
    let plain: Vec<u8> = (0..(2 * envelope::CHUNK + 100)).map(|i| i as u8).collect();
    let sealed = envelope::seal(&k, Kind::SnapshotEntry, "db|entry", &plain).unwrap();
    // A flipped bit anywhere: header, any chunk, any tag.
    for at in [0usize, 5, 9, envelope::HEADER_LEN, envelope::HEADER_LEN + envelope::CHUNK + 3, sealed.len() - 1] {
        let mut bad = sealed.clone();
        bad[at] ^= 0x40;
        assert!(envelope::open(&k, Kind::SnapshotEntry, "db|entry", &bad).is_err(), "flip at {at}");
    }
    // Cut at a chunk boundary, and anywhere else.
    for cut in [envelope::HEADER_LEN + envelope::CHUNK + 16, sealed.len() - 1, envelope::HEADER_LEN + 3] {
        assert!(envelope::open(&k, Kind::SnapshotEntry, "db|entry", &sealed[..cut]).is_err(), "cut at {cut}");
    }
    // Two chunks swapped.
    let c = envelope::CHUNK + 16;
    let h = envelope::HEADER_LEN;
    let mut swapped = sealed[..h].to_vec();
    swapped.extend_from_slice(&sealed[h + c..h + 2 * c]);
    swapped.extend_from_slice(&sealed[h..h + c]);
    swapped.extend_from_slice(&sealed[h + 2 * c..]);
    assert!(envelope::open(&k, Kind::SnapshotEntry, "db|entry", &swapped).is_err());
    // Another key, another context, another kind.
    assert!(envelope::open(&key(4), Kind::SnapshotEntry, "db|entry", &sealed).is_err());
    assert!(envelope::open(&k, Kind::SnapshotEntry, "other|entry", &sealed).is_err());
    assert!(envelope::open(&k, Kind::LogBundle, "db|entry", &sealed).is_err());
    assert_eq!(envelope::open(&k, Kind::SnapshotEntry, "db|entry", &sealed).unwrap(), plain);
}

#[test]
fn tde_envelope_streams_through_a_writer_in_pieces() {
    let k = key(9);
    let plain: Vec<u8> = (0..300_000).map(|i| (i % 251) as u8).collect();
    let mut out = Vec::new();
    let mut w = envelope::SealWriter::new(&mut out, &k, Kind::SnapshotEntry, "x").unwrap();
    for piece in plain.chunks(7_777) {
        w.write_all(piece).unwrap();
    }
    w.finish().unwrap();
    assert_eq!(envelope::open(&k, Kind::SnapshotEntry, "x", &out).unwrap(), plain);
}

#[test]
fn tde_record_round_trips_and_refuses_a_newer_one() {
    let r = Record { database: "shop".into(), provider: "file:/k".into(), identifier: [0xab; 16], wrapped: vec![1, 2, 3, 250] };
    assert_eq!(Record::parse(&r.to_text()).unwrap(), r);
    assert!(Record::parse("rasterizeddb customer-keys 2\n").unwrap_err().contains("newer"));
    assert!(Record::parse("garbage").is_err());
    assert!(Record::parse(&r.to_text().replace("identifier abab", "identifier zz")).is_err());
}

pub(crate) fn kek_file(dir: &Path) -> PathBuf {
    let path = dir.join("customer.kek");
    let mut k = [0u8; 32];
    fill_random(&mut k).unwrap();
    std::fs::write(&path, hex(&k)).unwrap();
    path
}

#[test]
fn tde_file_kek_wraps_binds_the_context_and_revokes_by_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let path = kek_file(dir.path());
    let uri = format!("file:{}", path.display());
    let p = kek::provider(&uri).unwrap();
    let dk = key(42);
    let wrapped = p.wrap(&dk, &context("a")).unwrap();
    assert_eq!(*p.unwrap(&wrapped, &context("a")).unwrap(), dk);
    assert!(matches!(p.unwrap(&wrapped, &context("b")), Err(KekError::Denied(_))));
    std::fs::remove_file(&path).unwrap();
    assert!(matches!(p.unwrap(&wrapped, &context("a")), Err(KekError::Denied(_))));
}

#[test]
fn tde_http_kek_wraps_unwraps_and_tells_revoked_from_unavailable() {
    let service = kek::test_service::start();
    let var = format!("RDB_TDE_TEST_TOKEN_{}", service.port);
    // SAFETY: a variable only this test reads.
    unsafe { std::env::set_var(&var, &service.token) };
    let uri = service.uri(&var);
    kek::check_uri(&uri).unwrap();
    let p = kek::provider(&uri).unwrap();
    let dk = key(17);
    let wrapped = p.wrap(&dk, &context("shop")).unwrap();
    assert!(!wrapped.windows(32).any(|w| w == dk), "the wrapped key is not the key");
    assert_eq!(*p.unwrap(&wrapped, &context("shop")).unwrap(), dk);
    assert!(matches!(p.unwrap(&wrapped, &context("other")), Err(KekError::Denied(_))));

    service.down.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(p.unwrap(&wrapped, &context("shop")), Err(KekError::Unavailable(_))));
    service.down.store(false, std::sync::atomic::Ordering::SeqCst);
    service.revoked.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(p.unwrap(&wrapped, &context("shop")), Err(KekError::Denied(_))));

    // A wrong token is a refusal too.
    let bad = format!("RDB_TDE_TEST_BAD_{}", service.port);
    unsafe { std::env::set_var(&bad, "not-the-token") };
    service.revoked.store(false, std::sync::atomic::Ordering::SeqCst);
    let p = kek::provider(&service.uri(&bad)).unwrap();
    assert!(matches!(p.unwrap(&wrapped, &context("shop")), Err(KekError::Denied(_))));

    // Nothing reachable at all.
    let p = kek::provider(&format!("kms+http://127.0.0.1:1/v1?key=k&token-env={var}")).unwrap();
    assert!(matches!(p.unwrap(&wrapped, &context("shop")), Err(KekError::Unavailable(_))));
}

#[test]
fn tde_http_kek_moves_to_the_next_host_only_when_one_is_unavailable() {
    let service = kek::test_service::start();
    let var = format!("RDB_TDE_TEST_TOKEN_{}", service.port);
    // SAFETY: a variable only this test reads.
    unsafe { std::env::set_var(&var, &service.token) };
    // A port nothing listens on, first.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let uri = format!("kms+http://127.0.0.1:{dead},127.0.0.1:{}/v1/keys?key=customer-1&token-env={var}", service.port);
    kek::check_uri(&uri).unwrap();
    let p = kek::provider(&uri).unwrap();
    assert!(p.describe().contains(&format!("127.0.0.1:{dead},127.0.0.1:{}", service.port)), "{}", p.describe());
    let dk = key(23);
    let wrapped = p.wrap(&dk, &context("shop")).unwrap();
    assert_eq!(*p.unwrap(&wrapped, &context("shop")).unwrap(), dk);
    // A refusal is final, not a reason to ask another host.
    service.revoked.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(p.unwrap(&wrapped, &context("shop")), Err(KekError::Denied(_))));
    service.revoked.store(false, std::sync::atomic::Ordering::SeqCst);
    // Every host unavailable: unavailable.
    service.down.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(p.unwrap(&wrapped, &context("shop")), Err(KekError::Unavailable(_))));
    // Plain HTTP stays on the host for every host named.
    assert!(kek::check_uri(&format!("kms+http://127.0.0.1:1,10.0.0.1:2/v1?key=k&token-env={var}")).is_err());
}

#[test]
fn tde_key_uris_carry_no_secret_and_plain_http_stays_on_the_host() {
    assert!(kek::check_uri("kms+https://kms.example/v1?key=k&token=abc").unwrap_err().contains("secret"));
    assert!(kek::check_uri("kms+http://10.0.0.5/v1?key=k&token-env=T").unwrap_err().contains("loopback"));
    assert!(kek::check_uri("kms+https://kms.example/v1?key=k").unwrap_err().contains("credential"));
    assert!(kek::check_uri("kms+https://kms.example/v1?token-env=T").unwrap_err().contains("names no key"));
    assert!(kek::check_uri("kms+https://kms.example:8443/v1?key=k&token-env=T").is_ok());
    assert!(kek::check_uri("kms+https://[::1]:8443/v1?key=k&token-env=T").is_ok());
    assert!(kek::check_uri("vault:thing").is_err());
}

#[test]
fn okms_uris_name_the_service_key_in_their_path() {
    let base = "okms+https://eu-west-lim.okms.ovh.net/api/0c1e/v1/servicekey";
    let p = kek::provider(&format!("{base}/k-9?cert=/c.pem&cert-key=/k.pem")).unwrap();
    assert_eq!(p.describe(), "okms+https://eu-west-lim.okms.ovh.net:443/api/0c1e/v1/servicekey/k-9 key k-9");
    assert!(kek::check_uri(&format!("{base}/k-9?token-env=T")).is_ok());
    assert!(kek::check_uri(&format!("{base}/k-9?key=other&token-env=T")).unwrap_err().contains("differs"));
    assert!(kek::check_uri("okms+https://eu-west-lim.okms.ovh.net/api/0c1e?token-env=T").unwrap_err().contains("servicekey"));
    assert!(kek::check_uri(&format!("{base}/k-9")).unwrap_err().contains("credential"));
    assert!(kek::check_uri(&format!("{base}/k-9?cert=/c.pem")).unwrap_err().contains("cert-key"));
}

// ---- the kernel side ------------------------------------------------------

/// A fresh directory on a filesystem that can encrypt, or `None` (after
/// saying why) when the environment has none.
pub(crate) fn fscrypt_root() -> Option<tempfile::TempDir> {
    let base = std::env::var_os("RDB_TDE_TEST_DIR");
    let required = std::env::var_os("RDB_TDE_REQUIRE").is_some();
    let Some(base) = base else {
        assert!(!required, "RDB_TDE_REQUIRE is set but RDB_TDE_TEST_DIR is not");
        eprintln!("skipped: set RDB_TDE_TEST_DIR to a directory on ext4 made with -O encrypt");
        return None;
    };
    let root = tempfile::tempdir_in(base).unwrap();
    if !fscrypt::supported(root.path()) {
        assert!(!required, "RDB_TDE_TEST_DIR is on a filesystem that cannot encrypt");
        eprintln!("skipped: RDB_TDE_TEST_DIR cannot encrypt");
        return None;
    }
    Some(root)
}

#[test]
fn tde_fscrypt_a_database_directory_is_unreadable_once_its_key_is_revoked() {
    let Some(root) = fscrypt_root() else { return };
    let keys = tempfile::tempdir().unwrap();
    let uri = format!("file:{}", kek_file(keys.path()).display());
    let dir = create_database_dir(root.path(), "shop", &uri).unwrap();
    std::fs::write(dir.join("rows.db"), b"CUSTOMER-SECRET-ROW").unwrap();
    assert_eq!(std::fs::read(dir.join("rows.db")).unwrap(), b"CUSTOMER-SECRET-ROW");
    assert!(matches!(fscrypt::policy(&dir).unwrap(), fscrypt::Policy::V2(_)));
    assert!(crate::core::database::incompat::flags(root.path()).unwrap().contains(&"customer_keys_v1".to_string()));

    assert!(lock(root.path(), "shop", "test"), "nothing open, so the key goes at once");
    let names: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert_eq!(names.len(), 1);
    assert_ne!(names[0], "rows.db", "the name is encrypted too");
    let err = std::fs::read(dir.join(&names[0])).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(ENOKEY), "{err}");

    // The key comes back through its provider...
    prepare_root(root.path()).unwrap();
    assert!(locked_reason(root.path(), "shop").is_none());
    assert_eq!(std::fs::read(dir.join("rows.db")).unwrap(), b"CUSTOMER-SECRET-ROW");
    // ...until the customer revokes it there.
    lock(root.path(), "shop", "test");
    std::fs::remove_file(uri.strip_prefix("file:").unwrap()).unwrap();
    prepare_root(root.path()).unwrap();
    let why = locked_reason(root.path(), "shop").expect("stays closed");
    assert!(why.contains("refused"), "{why}");
    assert!(std::fs::read(dir.join("rows.db")).is_err());
    forget(root.path(), "shop");
}

#[test]
fn tde_fscrypt_a_crashed_create_is_swept_or_finished() {
    let Some(root) = fscrypt_root() else { return };
    let keys = tempfile::tempdir().unwrap();
    let uri = format!("file:{}", kek_file(keys.path()).display());
    // Record, no directory: swept.
    create_database_dir(root.path(), "a", &uri).unwrap();
    lock(root.path(), "a", "test");
    std::fs::remove_dir(root.path().join("a")).unwrap();
    prepare_root(root.path()).unwrap();
    assert!(!is_customer_controlled(root.path(), "a"));
    // Record and an empty unencrypted directory: encrypted now.
    create_database_dir(root.path(), "b", &uri).unwrap();
    lock(root.path(), "b", "test");
    std::fs::remove_dir(root.path().join("b")).unwrap();
    std::fs::create_dir(root.path().join("b")).unwrap();
    prepare_root(root.path()).unwrap();
    assert!(matches!(fscrypt::policy(&root.path().join("b")).unwrap(), fscrypt::Policy::V2(_)));
    // Record and a directory of plaintext data: never adopted as encrypted.
    lock(root.path(), "b", "test");
    std::fs::remove_dir(root.path().join("b")).unwrap();
    std::fs::create_dir(root.path().join("b")).unwrap();
    std::fs::write(root.path().join("b/x"), b"plain").unwrap();
    prepare_root(root.path()).unwrap();
    assert!(locked_reason(root.path(), "b").unwrap().contains("not encrypted"));
    std::fs::remove_dir_all(root.path().join("b")).unwrap();
    forget(root.path(), "b");
}

#[test]
fn tde_fscrypt_an_aux_directory_takes_the_database_key() {
    let Some(root) = fscrypt_root() else { return };
    let keys = tempfile::tempdir().unwrap();
    let uri = format!("file:{}", kek_file(keys.path()).display());
    create_database_dir(root.path(), "shop", &uri).unwrap();
    let staged = root.path().join("wal_archive");
    std::fs::create_dir(&staged).unwrap();
    assert!(encrypt_dir(root.path(), "shop", &staged.join("shop")).unwrap());
    assert!(!encrypt_dir(root.path(), "plain", &staged.join("plain")).unwrap());
    let id = unlocked(root.path(), "shop").unwrap().identifier;
    assert_eq!(fscrypt::policy(&staged.join("shop")).unwrap(), fscrypt::Policy::V2(id));
    assert_eq!(fscrypt::policy(&staged.join("plain")).unwrap_or(fscrypt::Policy::None), fscrypt::Policy::None);
    // A directory with plaintext in it is refused, not adopted.
    std::fs::create_dir(staged.join("other")).unwrap();
    std::fs::write(staged.join("other/f"), b"x").unwrap();
    assert!(encrypt_dir_with(&staged.join("other"), &id).is_err());
    forget(root.path(), "shop");
}

#[test]
fn tde_fscrypt_rewrap_rotates_the_kek_and_keeps_the_data() {
    let Some(root) = fscrypt_root() else { return };
    let keys = tempfile::tempdir().unwrap();
    let old = format!("file:{}", kek_file(keys.path()).display());
    let dir = create_database_dir(root.path(), "shop", &old).unwrap();
    std::fs::write(dir.join("f"), b"kept").unwrap();
    let new_dir = tempfile::tempdir().unwrap();
    let new = format!("file:{}", kek_file(new_dir.path()).display());
    rewrap(root.path(), "shop", &new).unwrap();
    std::fs::remove_file(old.strip_prefix("file:").unwrap()).unwrap();
    lock(root.path(), "shop", "test");
    prepare_root(root.path()).unwrap();
    assert_eq!(std::fs::read(dir.join("f")).unwrap(), b"kept");
    assert_eq!(Record::read(root.path(), "shop").unwrap().unwrap().provider, new);
    forget(root.path(), "shop");
}

#[test]
fn tde_envelope_seal_reader_and_open_writer_agree_with_the_others() {
    let k = key(5);
    for len in [0usize, 1, envelope::CHUNK - 1, envelope::CHUNK, envelope::CHUNK + 1, 2 * envelope::CHUNK] {
        let plain: Vec<u8> = (0..len).map(|i| (i * 7) as u8).collect();
        let mut sealed = Vec::new();
        envelope::SealReader::new(&plain[..], len as u64, &k, Kind::SnapshotEntry, "e")
            .unwrap()
            .read_to_end(&mut sealed)
            .unwrap();
        assert_eq!(sealed.len() as u64, envelope::sealed_len(len as u64));
        assert_eq!(envelope::open(&k, Kind::SnapshotEntry, "e", &sealed).unwrap(), plain);
        for piece in [1usize, 1000, envelope::CHUNK + 16, 1 << 20] {
            let mut back = Vec::new();
            let mut w = envelope::OpenWriter::new(|b: &[u8]| { back.extend_from_slice(b); Ok(()) }, &k, Kind::SnapshotEntry, "e");
            for p in sealed.chunks(piece) {
                w.push(p).unwrap();
            }
            w.finish().unwrap();
            assert_eq!(back, plain, "len {len} piece {piece}");
        }
        // A short source is an error, never a short envelope.
        if len > 0 {
            let mut out = Vec::new();
            let r = envelope::SealReader::new(&plain[..len - 1], len as u64, &k, Kind::SnapshotEntry, "e")
                .unwrap()
                .read_to_end(&mut out);
            assert!(r.is_err());
        }
        // A cut envelope does not finish.
        let mut w = envelope::OpenWriter::new(|_: &[u8]| Ok(()), &k, Kind::SnapshotEntry, "e");
        w.push(&sealed[..sealed.len() - 1]).unwrap_or(());
        assert!(w.finish().is_err());
    }
}

/// A root with a key record and a directory for each `(database, provider)`,
/// each key wrapped by its provider: what the open finds, but for the
/// directories' encryption.
fn recorded_root(root: &Path, databases: &[(&str, &str)]) {
    for (name, uri) in databases {
        let wrapped = kek::provider(uri).unwrap().wrap(&key(5), &context(name)).unwrap();
        let record = Record { database: name.to_string(), provider: uri.to_string(), identifier: [9; 16], wrapped };
        store_record(root, &record).unwrap();
        std::fs::create_dir(root.join(name)).unwrap();
    }
}

/// The keys tried before a hand-over: a key service that is down, one that
/// revoked the key and a key file that is gone each say so, the others come,
/// and nothing of the root or of this process is changed by asking.
#[test]
fn tde_keys_are_tried_without_opening_anything() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    std::fs::create_dir(&root).unwrap();
    let service = kek::test_service::start();
    let var = format!("RDB_TDE_TEST_TOKEN_{}", service.port);
    // SAFETY: a variable only this test reads.
    unsafe { std::env::set_var(&var, &service.token) };
    let http = service.uri(&var);
    let file = kek_file(dir.path());
    let file_uri = format!("file:{}", file.display());
    recorded_root(&root, &[("alpha", http.as_str()), ("beta", file_uri.as_str()), ("gamma", http.as_str()), ("delta", file_uri.as_str())]);
    let within = std::time::Duration::from_secs(20);
    let failing = |trials: &[KeyTrial]| -> Vec<String> {
        trials.iter().filter(|t| t.result.is_err()).map(|t| t.database.clone()).collect()
    };
    let open: Vec<String> = ["alpha", "beta"].iter().map(|n| n.to_string()).collect();

    let trials = try_keys(&root, within);
    assert_eq!(trials.iter().map(|t| t.database.as_str()).collect::<Vec<_>>(), ["alpha", "beta", "delta", "gamma"]);
    assert_eq!(failing(&trials), Vec::<String>::new(), "{trials:?}");
    assert_eq!(replacement_refused(&trials, &open), None);

    // Down before the hand-over: it is refused, and says for which.
    service.down.store(true, std::sync::atomic::Ordering::SeqCst);
    let trials = try_keys(&root, within);
    assert_eq!(failing(&trials), ["alpha", "gamma"]);
    let why = replacement_refused(&trials, &open).expect("a hand-over over a key that cannot be had");
    assert!(why.contains("\"alpha\"") && why.contains("unavailable") && !why.contains("\"gamma\""), "{why}");
    // Only databases closed already are lost: nothing to refuse for.
    assert_eq!(replacement_refused(&trials, &open[1..]), None);
    service.down.store(false, std::sync::atomic::Ordering::SeqCst);

    service.revoked.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_file(&file).unwrap();
    assert_eq!(failing(&try_keys(&root, within)), ["alpha", "beta", "delta", "gamma"]);

    // One this server has open and the trial does not know is not let go.
    assert!(replacement_refused(&trials, &["other".to_string()]).is_some());

    // Nothing was registered, closed or removed.
    for name in ["alpha", "beta", "gamma", "delta"] {
        assert!(unlocked(&root, name).is_none() && locked_reason(&root, name).is_none(), "{name}");
        assert!(is_customer_controlled(&root, name), "{name}");
    }
    // A root without such databases asks nobody.
    assert!(try_keys(dir.path(), within).is_empty());
}

/// Ten services that never answer cost the time given, not ten timeouts.
#[test]
fn tde_a_key_service_that_does_not_answer_costs_its_time_once() {
    let dir = tempfile::tempdir().unwrap();
    // Connections are taken by the listener's queue and never answered.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let var = format!("RDB_TDE_TEST_TOKEN_{port}");
    // SAFETY: a variable only this test reads.
    unsafe { std::env::set_var(&var, "token") };
    let uri = format!("kms+http://127.0.0.1:{port}/v1/keys?key=customer-1&token-env={var}&timeout=5");
    for n in 0..10 {
        let name = format!("db{n}");
        let record = Record { database: name.clone(), provider: uri.clone(), identifier: [9; 16], wrapped: vec![1; 60] };
        store_record(dir.path(), &record).unwrap();
        std::fs::create_dir(dir.path().join(&name)).unwrap();
    }
    let started = std::time::Instant::now();
    let trials = try_keys(dir.path(), std::time::Duration::from_millis(300));
    assert!(started.elapsed() < std::time::Duration::from_secs(4), "{:?}", started.elapsed());
    assert_eq!(trials.len(), 10);
    assert!(trials.iter().all(|t| t.result.as_ref().is_err_and(|e| e.contains("did not answer"))), "{trials:?}");
}

/// The open asks for several keys at once and closes each database it cannot
/// have, with that database's own reason. (Without a filesystem that encrypts,
/// every directory reads as not encrypted under its key, which closes them
/// the same way.)
#[test]
fn tde_every_database_closed_at_the_start_has_its_reason() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    std::fs::create_dir(&root).unwrap();
    let file = kek_file(dir.path());
    let uri = format!("file:{}", file.display());
    let names: Vec<String> = (0..12).map(|n| format!("db{n:02}")).collect();
    let databases: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), uri.as_str())).collect();
    recorded_root(&root, &databases);
    for name in &names {
        // Not empty, so none of them is encrypted now.
        std::fs::write(root.join(name).join("file"), b"x").unwrap();
    }
    std::fs::write(record_path(&root, "db05"), "not a record").unwrap();
    // One whose directory is gone: its record goes.
    std::fs::remove_dir_all(root.join("db07")).unwrap();
    prepare_root(&root).unwrap();
    for name in &names {
        let why = locked_reason(&root, name);
        match name.as_str() {
            "db05" => assert!(why.as_ref().is_some_and(|w| w.contains("not a key record")), "{why:?}"),
            "db07" => assert!(why.is_none() && !is_customer_controlled(&root, name), "{why:?}"),
            _ => assert!(why.as_ref().is_some_and(|w| w.contains("encrypt")), "{name}: {why:?}"),
        }
    }
}
