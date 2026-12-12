// Bit-sliced fingerprint probe: scalar vs AVX2 vs AVX-512, against a
// row-at-a-time baseline. Build: rustc -O -C target-cpu=native bitslice.rs
use std::time::Instant;

const ZONE_ROWS: usize = 512;
const ZONE_WORDS: usize = ZONE_ROWS / 64; // 8 words = one cache line
const F: usize = 8; // fingerprint bits per row

fn fingerprint(v: u64) -> u32 {
    // Any decent mixer works for the demo.
    let h = v.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (h >> 40) as u32 & ((1 << F) - 1)
}

/// Row i's fingerprint is bit i of each of the F planes.
fn write_slot(planes: &mut [u64], row: usize, g: u32) {
    for j in 0..F {
        if (g >> j) & 1 == 1 {
            planes[j * ZONE_WORDS + row / 64] |= 1 << (row % 64);
        }
    }
}

fn probe_scalar(planes: &[u64], g: u32, out: &mut [u64; ZONE_WORDS]) {
    out.fill(u64::MAX);
    for j in 0..F {
        let sel = if (g >> j) & 1 == 1 { 0u64 } else { u64::MAX };
        for w in 0..ZONE_WORDS {
            out[w] &= planes[j * ZONE_WORDS + w] ^ sel;
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn probe_avx2(planes: &[u64], g: u32, out: &mut [u64; ZONE_WORDS]) {
    use std::arch::x86_64::*;
    assert_eq!(planes.len(), F * ZONE_WORDS);
    unsafe {
        let p = planes.as_ptr();
        let mut lo = _mm256_set1_epi64x(-1);
        let mut hi = _mm256_set1_epi64x(-1);
        for j in 0..F {
            let sel = _mm256_set1_epi64x(if (g >> j) & 1 == 1 { 0 } else { -1 });
            let a = _mm256_loadu_si256(p.add(j * ZONE_WORDS) as *const __m256i);
            let b = _mm256_loadu_si256(p.add(j * ZONE_WORDS + 4) as *const __m256i);
            lo = _mm256_and_si256(lo, _mm256_xor_si256(a, sel));
            hi = _mm256_and_si256(hi, _mm256_xor_si256(b, sel));
        }
        _mm256_storeu_si256(out.as_mut_ptr() as *mut __m256i, lo);
        _mm256_storeu_si256(out.as_mut_ptr().add(4) as *mut __m256i, hi);
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn probe_avx512(planes: &[u64], g: u32, out: &mut [u64; ZONE_WORDS]) {
    use std::arch::x86_64::*;
    assert_eq!(planes.len(), F * ZONE_WORDS);
    unsafe {
        let p = planes.as_ptr();
        let mut acc = _mm512_set1_epi64(-1);
        for j in 0..F {
            // 0 or -1 from bit j of g, without a branch.
            let want = _mm512_set1_epi64((((g >> j) & 1) as i64).wrapping_neg());
            let plane = _mm512_loadu_si512(p.add(j * ZONE_WORDS) as *const __m512i);
            // imm8 0x90 = A & (B XNOR C): keep a row only where the plane bit
            // equals the wanted bit.
            acc = _mm512_ternarylogic_epi64::<0x90>(acc, plane, want);
        }
        _mm512_storeu_si512(out.as_mut_ptr() as *mut __m512i, acc);
    }
}

fn main() {
    let zones = 2000; // 1,024,000 rows
    let rows = zones * ZONE_ROWS;
    let values: Vec<u64> = (0..rows as u64).map(|i| i.wrapping_mul(2654435761) % 50_000).collect();
    let mut planes = vec![0u64; zones * F * ZONE_WORDS];
    let mut prints = vec![0u8; rows]; // the row-at-a-time layout: one byte per row
    for (i, v) in values.iter().enumerate() {
        let g = fingerprint(*v);
        prints[i] = g as u8;
        let z = i / ZONE_ROWS;
        write_slot(&mut planes[z * F * ZONE_WORDS..(z + 1) * F * ZONE_WORDS], i % ZONE_ROWS, g);
    }
    let needle = 31_337u64;
    let g = fingerprint(needle);
    let truth = values.iter().filter(|v| **v == needle).count();
    let rounds = 200;

    let run = |name: &str, f: &dyn Fn(&[u64], &mut [u64; ZONE_WORDS])| {
        let mut out = [0u64; ZONE_WORDS];
        let mut candidates = 0u64;
        let t = Instant::now();
        for _ in 0..rounds {
            candidates = 0;
            for z in 0..zones {
                f(&planes[z * F * ZONE_WORDS..(z + 1) * F * ZONE_WORDS], &mut out);
                candidates += out.iter().map(|w| w.count_ones() as u64).sum::<u64>();
            }
        }
        let ns = t.elapsed().as_nanos() as f64 / (rounds * rows) as f64;
        println!("{name:<22} {ns:>7.4} ns/row   candidates {candidates} (true matches {truth})");
    };

    // Baseline: one fingerprint byte per row, compared one row at a time.
    let t = Instant::now();
    let mut c = 0u64;
    for _ in 0..rounds {
        c = 0;
        for p in &prints {
            // black_box stops the compiler from vectorizing the baseline away.
            if std::hint::black_box(*p) == g as u8 { c += 1; }
        }
    }
    println!("{:<22} {:>7.4} ns/row   candidates {c}", "row at a time",
        t.elapsed().as_nanos() as f64 / (rounds * rows) as f64);

    run("bit-sliced, scalar", &|p, o| probe_scalar(p, g, o));
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            run("bit-sliced, AVX2", &|p, o| unsafe { probe_avx2(p, g, o) });
        }
        if is_x86_feature_detected!("avx512f") {
            run("bit-sliced, AVX-512", &|p, o| unsafe { probe_avx512(p, g, o) });
        }
    }
}
