//! A gateway hands over to a new process on SIGUSR2 and no connection is
//! refused or reset meanwhile (`rasterizeddb_gateway::handover`).

#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rasterizeddb_router::shard_map::{ShardInfo, ShardMap};

/// A port nothing listens on, below the range outgoing connections are given
/// theirs from: one of those could take it before the program under test does.
fn free_port() -> u16 {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    loop {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = 12_000 + (std::process::id().wrapping_mul(37).wrapping_add(n) % 20_000) as u16;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

fn signal(pid: u32, name: &str) {
    assert!(Command::new("kill").args([name, &pid.to_string()]).status().unwrap().success(), "kill {name} {pid}");
}

/// The admin endpoint's answer, or `None` while nothing answers.
fn admin(addr: SocketAddr) -> Option<String> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(1)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    s.write_all(b"GET / HTTP/1.0\r\n\r\n").ok()?;
    let mut out = String::new();
    s.read_to_string(&mut out).ok()?;
    Some(out)
}

#[test]
fn a_handover_refuses_no_connection() {
    hand_over(false);
}

/// With a configuration store, which only one process can open: the old
/// one closes it for the new one before that one starts serving.
#[test]
fn a_handover_passes_the_configuration_store() {
    hand_over(true);
}

fn hand_over(with_store: bool) {
    let dir = std::env::temp_dir().join(format!("rdb-gw-handover-it-{}-{with_store}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let map = ShardMap::initial(7, vec![ShardInfo { id: 0, addr: "127.0.0.1:1".into(), standbys: Vec::new() }]).unwrap();
    let map_file = dir.join("map");
    std::fs::write(&map_file, map.to_text()).unwrap();
    let (port, admin_port) = (free_port(), free_port());
    let listen: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    let mut old = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_gateway"))
        .args(["--listen", &listen.to_string(), "--map", map_file.to_str().unwrap(), "--workers", "2"])
        .args(["--admin", &admin_addr.to_string(), "--drain-secs", "5"])
        .args(if with_store { vec!["--config-dir".to_string(), dir.join("store").to_str().unwrap().to_string()] } else { Vec::new() })
        // As a unit with a private runtime directory has it.
        .env("RUNTIME_DIRECTORY", &dir)
        .env_remove("NOTIFY_SOCKET")
        .env_remove("INVOCATION_ID")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let old_pid = old.id();
    // Its log, kept: the new process's id is in it.
    let log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    // Not joined: the new process inherits the pipe, so it stays open.
    {
        let (log, err) = (log.clone(), old.stderr.take().unwrap());
        std::thread::spawn(move || {
            for line in BufReader::new(err).lines().map_while(Result::ok) {
                log.lock().unwrap().push(line);
            }
        });
    }
    let started = Instant::now();
    while admin(admin_addr).is_none() {
        assert!(started.elapsed() < Duration::from_secs(20), "the gateway did not start: {:?}", log.lock().unwrap());
        std::thread::sleep(Duration::from_millis(50));
    }

    // Clients that connect over and over, before, through and after.
    let (stop, made, failed) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let clients: Vec<_> = (0..4)
        .map(|_| {
            let (stop, made, failed) = (stop.clone(), made.clone(), failed.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match TcpStream::connect_timeout(&listen, Duration::from_secs(2)) {
                        Ok(_) => made.fetch_add(1, Ordering::Relaxed),
                        Err(_) => failed.fetch_add(1, Ordering::Relaxed),
                    };
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));

    signal(old_pid, "-USR2");
    let status = old.wait().unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let lines = log.lock().unwrap().clone();
    assert!(status.success(), "the old gateway exited {status}: {lines:?}");
    let new_pid: u32 = lines
        .iter()
        .find_map(|l| l.split("handover: process ").nth(1)?.split(' ').next()?.parse().ok())
        .unwrap_or_else(|| panic!("no handover in the old gateway's log: {lines:?}"));
    assert_ne!(new_pid, old_pid);

    // The new process serves both endpoints after the old one is gone.
    std::thread::sleep(Duration::from_millis(500));
    let answered = admin(admin_addr);
    stop.store(true, Ordering::Relaxed);
    for c in clients {
        c.join().unwrap();
    }
    signal(new_pid, "-TERM");
    let _ = std::fs::remove_dir_all(&dir);
    if with_store {
        assert!(
            lines.iter().any(|l| l.contains("setting(s) applied") || l.contains("taken over")),
            "the new process's start is not in the log: {lines:?}"
        );
        assert!(!lines.iter().any(|l| l.contains("configuration store") && l.contains("ERROR")), "{lines:?}");
    }
    assert!(answered.is_some(), "the new gateway's admin endpoint does not answer");
    assert!(made.load(Ordering::Relaxed) > 100, "too few connections to judge: {}", made.load(Ordering::Relaxed));
    assert_eq!(failed.load(Ordering::Relaxed), 0, "connections refused or reset during the handover ({} made)", made.load(Ordering::Relaxed));
}
