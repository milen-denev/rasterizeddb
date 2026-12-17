//! Times each kernel the columnar engine uses at every level this
//! processor runs: `cargo run --release -p rasterizeddb_asm --example levels`.
//! Nanoseconds per value, the best of many runs over a batch in cache.

use rasterizeddb_asm::select::Cmp;
use rasterizeddb_asm::{Simd, bytes::Strings, group, pack, probe, rank::Ranks, vec64};
use std::hint::black_box;
use std::time::Instant;

fn time(name: &str, values: usize, mut run: impl FnMut(Simd)) {
    print!("{name:<44}");
    for simd in Simd::runnable() {
        let mut best = f64::MAX;
        let began = Instant::now();
        while began.elapsed().as_millis() < 60 {
            let at = Instant::now();
            for _ in 0..16 {
                run(simd);
            }
            best = best.min(at.elapsed().as_nanos() as f64 / 16.0);
        }
        print!("{:>9.3}", best / values as f64);
    }
    println!();
}

fn main() {
    const N: usize = 4096;
    print!("{:<44}", "ns per value");
    Simd::runnable().iter().for_each(|s| print!("{:>9}", format!("{:?}{}", s.level(), if s.has_vbmi2() { "+" } else { "" })));
    println!();
    let mut seed = 7u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let noise: Vec<u8> = (0..N * 8 + 64).map(|_| next() as u8).collect();
    let (mut o64, mut o32, mut bits) = (vec![0i64; N], vec![0u32; N], vec![0u64; N / 64]);
    for w in [2u32, 6, 12, 17, 23, 34, 48, 52] {
        time(&format!("unpack to i64, {w} bits"), N, |s| pack::unpack_i64(s, black_box(&noise), w, 0, 5, &mut o64));
        time(&format!("compare packed, {w} bits"), N, |s| pack::compare(s, black_box(&noise), w, N, Cmp::Lt, 3, &mut bits));
    }
    time("unpack to u32, 2 bits", N, |s| pack::unpack_u32(s, black_box(&noise), 2, 0, &mut o32));
    let some: Vec<u32> = (0..N as u32).filter(|i| i % 5 == 0).collect();
    let mut taken = vec![0i64; some.len()];
    time("gather packed rows, 23 bits", some.len(), |s| pack::gather_i64(s, black_box(&noise), 23, N, 0, &some, &mut taken));
    let x: Vec<i64> = (0..N).map(|_| next() as i64 % 10_000_000).collect();
    let y: Vec<i64> = (0..N).map(|_| next() as i64 % 100).collect();
    time("x * y", N, |s| vec64::mul(s, black_box(&x), &y, &mut o64));
    time("100 - y", N, |s| vec64::scale_add(s, black_box(&y), -1, 100, &mut o64));
    time("largest magnitude", N, |s| { black_box(vec64::max_abs(s, black_box(&x))); });
    let mut sums = x.clone();
    time("running total", N, |s| pack::running_sum_i64(s, 1, black_box(&mut sums)));
    for (name, keep) in [("half", u64::MAX / 3), ("98%", !1u64)] {
        let words = vec![keep; N / 64];
        let mut out = Vec::with_capacity(N + 16);
        time(&format!("mask to rows, {name} kept"), N, |s| {
            out.clear();
            vec64::positions(s, black_box(&words), N, &mut out);
        });
    }
    let gid: Vec<u32> = (0..N).map(|_| next() as u32 % 4).collect();
    let mut masks = vec![0u64; 4 * N / 64];
    time("4 groups' masks", N, |s| group::masks(s, black_box(&gid), 4, &mut masks));
    group::masks(Simd::scalar(), &gid, 4, &mut masks);
    time("4 groups' sums", N, |s| {
        masks.chunks_exact(N / 64).for_each(|m| { black_box(group::sum_where(s, black_box(&x), m)); })
    });
    for (name, slots) in [("in L1", 4_000usize), ("in L2", 60_000), ("in L3", 1_500_000), ("in memory", 30_000_000)] {
        let heads: Vec<u32> = (0..slots as u32).map(|i| if i % 3 == 0 { probe::NONE } else { i }).collect();
        // Other keys each time, so the table's lines are not all warm.
        let keys: Vec<i64> = (0..N * 64).map(|_| (next() % slots as u64) as i64).collect();
        let mut at = 0;
        time(&format!("join lookup, table {name}"), N, |s| {
            at = (at + N) % keys.len();
            probe::lookup(s, &keys[at..at + N], 0, &heads, &mut o32)
        });
        let mut ranks = Ranks::over(0, slots as i64 - 1);
        (0..slots as i64).filter(|i| i % 3 != 0).for_each(|k| ranks.add(k));
        ranks.seal();
        time(&format!("join lookup by rank, keys {name}"), N, |s| {
            at = (at + N) % keys.len();
            ranks.lookup(s, &keys[at..at + N], &mut o32)
        });
        let mut set = vec![0u32; slots.div_ceil(32)];
        heads.iter().enumerate().filter(|(_, h)| **h != probe::NONE).for_each(|(i, _)| set[i / 32] |= 1 << (i % 32));
        time("    the same keys, a bit each", N, |s| {
            at = (at + N) % keys.len();
            probe::member(s, &keys[at..at + N], 0, &set, &mut bits)
        });
    }
    let heads: Vec<u32> = (0..N).map(|_| if next() % 3 == 0 { probe::NONE } else { 1 }).collect();
    let (mut r, mut f) = (Vec::new(), Vec::new());
    time("join hits to row pairs", N, |s| {
        r.clear();
        f.clear();
        probe::hits(s, black_box(&heads), &mut r, &mut f);
    });
    let text: Vec<u8> = (0..N * 49).map(|_| b"abcdefghijklmnopqrstuvwxyz ,."[next() as usize % 29]).collect();
    let ends: Vec<u32> = (1..=N as u32).map(|i| i * 49).collect();
    let cells = Strings::new(&text, &ends).unwrap();
    time("LIKE '%special%requests%', 49 bytes", N, |s| cells.contains_in_order(s, &[b"special", b"requests"], &mut bits));
    time("the same, a cell at a time", N, |s| cells.sweep(&mut bits, |c| rasterizeddb_asm::bytes::in_order(s, c, &[b"special", b"requests"])));
}
