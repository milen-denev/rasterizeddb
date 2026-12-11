// What one durable 220-byte log record costs, three ways.
// Build: rustc -O fsync.rs
// Run:   ./fsync append  /var/tmp/wal-a      (the file grows with each record)
//        ./fsync zeros   /var/tmp/wal-b      (64 MiB of zeros written first)
//        fallocate -l 64M /var/tmp/wal-c && ./fsync existing /var/tmp/wal-c
// Put the file on a real disk: tmpfs makes every number here meaningless.
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::time::Instant;

fn main() {
    let mode = std::env::args().nth(1).expect("append | zeros | existing");
    let path = std::env::args().nth(2).expect("path");
    let record_len: usize = std::env::args().nth(3).and_then(|s| s.parse().ok()).unwrap_or(220);
    let n = 300;
    let mut f = OpenOptions::new().read(true).write(true).create(true).open(&path).unwrap();
    match mode.as_str() {
        "append" => { f.set_len(0).unwrap(); }
        "zeros" => {
            f.set_len(0).unwrap();
            f.write_all(&vec![0u8; 64 << 20]).unwrap();
            f.sync_all().unwrap();
        }
        "existing" => {}
        _ => panic!("append | zeros | existing"),
    }
    f.seek(SeekFrom::Start(0)).unwrap();
    let record = vec![0xABu8; record_len];
    let mut times = Vec::with_capacity(n);
    for _ in 0..n {
        let t = Instant::now();
        f.write_all(&record).unwrap();
        f.sync_data().unwrap(); // fdatasync
        times.push(t.elapsed().as_micros());
    }
    times.sort();
    println!("{mode:<9} {record_len} B/record: p50 {} us, p99 {} us",
        times[n / 2], times[n * 99 / 100]);
    drop(f);
    std::fs::remove_file(&path).ok();
}
