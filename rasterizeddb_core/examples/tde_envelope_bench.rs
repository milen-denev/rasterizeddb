//! What sealing a customer-controlled database's backups costs
//! (docs/customer-keys.md §7): the envelope's AES-256-GCM seal and open of a
//! 64 MiB object, beside the zstd level-3 pass every log bundle already
//! takes, on the same bytes (a log-shaped, half-compressible payload).
//!
//!   cargo run --profile profiling -p rasterizeddb_core --example tde_envelope_bench [MiB]

use std::time::Instant;

use rasterizeddb_core::core::tde::envelope::{self, Kind};

fn main() {
    let mib: usize = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(64);
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let plain: Vec<u8> = (0..mib << 20)
        .map(|i| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            // Half the bytes random, half a repeating record shape.
            if i % 64 < 32 { rng as u8 } else { (i % 61) as u8 }
        })
        .collect();
    let key = [7u8; 32];
    let gbps = |bytes: usize, secs: f64| bytes as f64 / secs / 1e9;
    for round in 0..3 {
        let t = Instant::now();
        let sealed = envelope::seal(&key, Kind::LogBundle, "db|bundle", &plain).unwrap();
        let seal = t.elapsed().as_secs_f64();
        let t = Instant::now();
        let opened = envelope::open(&key, Kind::LogBundle, "db|bundle", &sealed).unwrap();
        let open = t.elapsed().as_secs_f64();
        assert_eq!(opened.len(), plain.len());
        let t = Instant::now();
        let compressed = zstd::bulk::compress(&plain, 3).unwrap();
        let zstd = t.elapsed().as_secs_f64();
        println!(
            "round {round}: {mib} MiB  seal {:.2} GB/s  open {:.2} GB/s  zstd-3 {:.2} GB/s  (overhead {} bytes; zstd ratio {:.2})",
            gbps(plain.len(), seal),
            gbps(plain.len(), open),
            gbps(plain.len(), zstd),
            sealed.len() - plain.len(),
            plain.len() as f64 / compressed.len() as f64
        );
    }
}
