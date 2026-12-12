// A two-bit lookup behind one Mutex vs the same bits in atomics.
// Build: rustc -O bitmap.rs ; run: ./bitmap 1 ; ./bitmap 8
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

const TXNS: usize = 1 << 20;
const LOOKUPS: usize = 20_000_000;

fn outcome(byte: u8, id: usize) -> u8 { (byte >> ((id % 4) * 2)) & 0b11 }

fn main() {
    let threads: usize = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(8);
    let locked = Arc::new(Mutex::new(vec![0b0101_0101u8; TXNS / 4]));
    let atomic: Arc<Vec<AtomicU8>> = Arc::new((0..TXNS / 4).map(|_| AtomicU8::new(0b0101_0101)).collect());

    let t = Instant::now();
    let hs: Vec<_> = (0..threads).map(|k| {
        let m = locked.clone();
        std::thread::spawn(move || {
            let mut sum = 0u64;
            let mut id = k * 7919;
            for _ in 0..LOOKUPS / threads {
                id = (id * 31 + 17) % TXNS;
                sum += outcome(m.lock().unwrap()[id / 4], id) as u64; // one lock per row
            }
            sum
        })
    }).collect();
    let s1: u64 = hs.into_iter().map(|h| h.join().unwrap()).sum();
    let locked_ms = t.elapsed().as_millis();

    let t = Instant::now();
    let hs: Vec<_> = (0..threads).map(|k| {
        let a = atomic.clone();
        std::thread::spawn(move || {
            let mut sum = 0u64;
            let mut id = k * 7919;
            for _ in 0..LOOKUPS / threads {
                id = (id * 31 + 17) % TXNS;
                sum += outcome(a[id / 4].load(Ordering::Acquire), id) as u64; // no lock
            }
            sum
        })
    }).collect();
    let s2: u64 = hs.into_iter().map(|h| h.join().unwrap()).sum();
    let atomic_ms = t.elapsed().as_millis();
    assert_eq!(s1, s2);
    println!("{threads} thread(s): mutex {locked_ms} ms, atomic {atomic_ms} ms");
}
