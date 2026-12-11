// A big buffer allocated and freed per query: where the time goes.
// Build: rustc -O pagefault.rs ; run: ./pagefault ; ./pagefault tune
use std::time::Instant;

unsafe extern "C" { fn mallopt(param: i32, value: i32) -> i32; }
const M_TRIM_THRESHOLD: i32 = -1;
const M_MMAP_THRESHOLD: i32 = -3;

fn minor_faults() -> u64 {
    // Field 10 of /proc/self/stat is minflt.
    let s = std::fs::read_to_string("/proc/self/stat").unwrap();
    let after = &s[s.rfind(')').unwrap() + 2..];
    after.split(' ').nth(7).unwrap().parse().unwrap()
}

#[derive(Clone)]
#[allow(dead_code)]
struct FatRow { cells: [u8; 1560] } // sized for 32 columns, whatever it holds

fn main() {
    if std::env::args().nth(1).as_deref() == Some("tune") {
        let gib = 1 << 30;
        let a = unsafe { mallopt(M_MMAP_THRESHOLD, gib) };
        let b = unsafe { mallopt(M_TRIM_THRESHOLD, gib) };
        println!("mallopt: mmap_threshold accepted={a} trim_threshold accepted={b}");
    }
    let rows = 100_000; // 156 MB to return what fits in about 10 MB
    for q in 0..5 {
        let f0 = minor_faults();
        let t = Instant::now();
        let mut result: Vec<FatRow> = Vec::with_capacity(rows);
        for i in 0..rows {
            let mut r = FatRow { cells: [0; 1560] };
            r.cells[0] = i as u8;
            result.push(r);
        }
        let sum: u64 = result.iter().map(|r| r.cells[0] as u64).sum();
        drop(result);
        println!("query {q}: {:>4} ms, {:>6} minor faults (checksum {sum})",
            t.elapsed().as_millis(), minor_faults() - f0);
    }
}
