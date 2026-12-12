// "WHERE age > 44" over a column batch: one bit per row, eight rows per compare.
// Build: rustc -O -C target-cpu=x86-64-v3 compare.rs
use std::time::Instant;

fn gt_scalar(v: &[i32], k: i32, out: &mut [u64]) {
    for (i, x) in v.iter().enumerate() {
        if std::hint::black_box(*x) > k { out[i / 64] |= 1 << (i % 64); }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn gt_avx2(v: &[i32], k: i32, out: &mut [u64]) {
    use std::arch::x86_64::*;
    unsafe {
        let kk = _mm256_set1_epi32(k);
        let mut i = 0;
        while i + 64 <= v.len() {
            let mut word = 0u64;
            for lane in 0..8 {
                let x = _mm256_loadu_si256(v.as_ptr().add(i + lane * 8) as *const __m256i);
                let m = _mm256_cmpgt_epi32(x, kk);
                // One bit per 32-bit lane: reinterpret as floats, take the sign bits.
                let bits = _mm256_movemask_ps(_mm256_castsi256_ps(m)) as u32 as u64;
                word |= bits << (lane * 8);
            }
            out[i / 64] = word;
            i += 64;
        }
        for j in i..v.len() { if v[j] > k { out[j / 64] |= 1 << (j % 64); } }
    }
}

fn main() {
    let n = 1_000_000;
    let ages: Vec<i32> = (0..n).map(|i| ((i as u64 * 2654435761) % 70) as i32 + 18).collect();
    let mut a = vec![0u64; n / 64 + 1];
    let mut b = vec![0u64; n / 64 + 1];
    let rounds = 200;
    let t = Instant::now();
    for _ in 0..rounds { a.fill(0); gt_scalar(&ages, 44, &mut a); }
    let scalar = t.elapsed().as_nanos() as f64 / (rounds * n) as f64;
    let t = Instant::now();
    for _ in 0..rounds { b.fill(0); unsafe { gt_avx2(&ages, 44, &mut b) }; }
    let simd = t.elapsed().as_nanos() as f64 / (rounds * n) as f64;
    assert_eq!(a, b, "the kernel must agree with the scalar oracle, bit for bit");
    // COUNT(*) WHERE age > 44 is now a popcount: no row is ever read.
    let count: u32 = b.iter().map(|w| w.count_ones()).sum();
    println!("row at a time {scalar:.3} ns/row, AVX2 {simd:.3} ns/row, COUNT(*) = {count}");
}
