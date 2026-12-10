//! The embedding model's forward pass: a ModernBERT encoder read from its
//! `model.safetensors`, run on the CPU in `f32`.
//!
//! The shipped model is twelve pre-norm layers, 384 wide, with no biases:
//!
//! - the token's embedding row, normalised;
//! - per layer, attention over rotary-positioned queries and keys (every
//!   third layer sees the whole text, the others a window of
//!   [`Config::local_attention`] tokens), then a gated feed-forward;
//! - a last normalisation; the first token's row, scaled to length one, is
//!   the text's vector.
//!
//! The weights are stored as `bf16` and are read where they are: the file
//! is mapped, a token's row of the 180,000-row embedding table (two thirds
//! of the file) is widened when the token reads it, and a layer's weights
//! are widened eight at a time inside the product loop. So the model takes
//! no memory of the process's own beyond a few vectors: its pages are the
//! file's, shared with every process that maps it and given back to the
//! system when memory is short. Half the bytes also pass through the cache
//! for the same arithmetic.
//!
//! One text is one pass: nothing is padded, so a short query costs what its
//! own tokens cost. Callers run several texts on several threads.
//!
//! # The arithmetic
//!
//! Nearly all the time goes into `rows × weightᵀ` products against weights
//! that never change, so [`kernel`] has one loop written for that shape
//! instead of a general matrix library: it walks the weight in panels that
//! stay in the cache while every row of the text passes over them, four
//! rows at a time, and never copies ("packs") the weight, which a general
//! library does on every call and which cost more than the arithmetic for a
//! short query. With AVX2 and FMA (found at run time) the loop is written
//! in intrinsics; any other CPU runs the same loop in plain Rust.

use std::collections::HashMap;

/// What `config.json` says and this code depends on.
#[derive(serde::Deserialize, Debug, Clone)]
pub struct Config {
    pub model_type: String,
    pub hidden_size: usize,
    pub intermediate_size: usize,
    pub num_attention_heads: usize,
    pub num_hidden_layers: usize,
    pub vocab_size: usize,
    pub global_attn_every_n_layers: usize,
    pub local_attention: usize,
    pub global_rope_theta: f64,
    pub local_rope_theta: f64,
    pub norm_eps: f64,
    pub hidden_activation: String,
    pub classifier_pooling: String,
    pub max_position_embeddings: usize,
    #[serde(default)]
    pub norm_bias: bool,
    #[serde(default)]
    pub attention_bias: bool,
    #[serde(default)]
    pub mlp_bias: bool,
}

struct Layer {
    /// `None` in the first layer, whose input the embedding already normalised.
    attn_norm: Option<Vec<f32>>,
    /// Where each weight's `bf16` values are in the file.
    wqkv: std::ops::Range<usize>,
    attn_out: std::ops::Range<usize>,
    mlp_norm: Vec<f32>,
    mlp_in: std::ops::Range<usize>,
    mlp_out: std::ops::Range<usize>,
    global: bool,
    /// The four weights rounded to whole numbers (`Wqkv`, the attention's
    /// output, the feed-forward's two), unless the arithmetic is to be
    /// exact.
    rounded: Option<[kernel::Quantized; 4]>,
}

pub struct Encoder {
    config: Config,
    /// The mapped weights file; the embedding table is read from it.
    file: memmap2::Mmap,
    /// Where the embedding table's `bf16` values start in `file`.
    embeddings_at: usize,
    embedding_norm: Vec<f32>,
    layers: Vec<Layer>,
    final_norm: Vec<f32>,
    /// Rotary frequencies of one head, for whole-text and for windowed layers.
    global_frequencies: Vec<f32>,
    local_frequencies: Vec<f32>,
}

/// The buffers one pass needs, kept by a thread between passes.
#[derive(Default)]
pub struct Scratch {
    x: Vec<f32>,
    normed: Vec<f32>,
    qkv: Vec<f32>,
    scores: Vec<f32>,
    mixed: Vec<f32>,
    wide: Vec<f32>,
    gated: Vec<f32>,
    out: Vec<f32>,
    rotary: Vec<f32>,
    /// One head's queries, keys, values (turned on their side) and result.
    q: Vec<f32>,
    k: Vec<f32>,
    v: Vec<f32>,
    head_out: Vec<f32>,
}

#[derive(serde::Deserialize)]
struct TensorInfo {
    dtype: String,
    shape: Vec<usize>,
    data_offsets: (usize, usize),
}

#[inline]
fn bf16_to_f32(bits: u16) -> f32 {
    f32::from_bits((bits as u32) << 16)
}

/// The products and the two exponential loops, by CPU.
mod kernel {
    /// Bytes of weight one panel holds: it must stay in the second-level
    /// cache while the text's rows pass over it.
    const PANEL_BYTES: usize = 96 * 1024;

    #[cfg(target_arch = "x86_64")]
    fn fast() -> bool {
        std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma")
    }

    /// `out = a · wᵀ`: `rows` rows of `inputs` values against a weight
    /// stored `[outputs, inputs]`, as the file stores it.
    pub fn linear(a: &[f32], rows: usize, inputs: usize, w: &[f32], outputs: usize, out: &mut [f32]) {
        assert!(a.len() >= rows * inputs && w.len() >= outputs * inputs && out.len() >= rows * outputs);
        #[cfg(target_arch = "x86_64")]
        if fast() {
            // SAFETY: AVX2 and FMA were just found; the sizes are asserted.
            unsafe { x86::linear(a.as_ptr(), rows, inputs, w.as_ptr(), outputs, out.as_mut_ptr()) };
            return;
        }
        portable_linear(a, rows, inputs, w, outputs, out);
    }

    /// [`linear`] against a weight as the file holds it: `bf16`, two bytes a
    /// value, little-endian, at any address.
    pub fn linear_bf16(a: &[f32], rows: usize, inputs: usize, w: &[u8], outputs: usize, out: &mut [f32]) {
        assert!(a.len() >= rows * inputs && w.len() >= outputs * inputs * 2 && out.len() >= rows * outputs);
        #[cfg(target_arch = "x86_64")]
        if fast() {
            // SAFETY: AVX2 and FMA were just found; the sizes are asserted,
            // and every read of the weight is unaligned.
            unsafe { x86::linear_bf16(a.as_ptr(), rows, inputs, w.as_ptr() as *const u16, outputs, out.as_mut_ptr()) };
            return;
        }
        // One weight row at a time, widened, against every row of the text.
        let mut weight = vec![0.0f32; inputs];
        for j in 0..outputs {
            for (value, bytes) in weight.iter_mut().zip(w[j * inputs * 2..(j + 1) * inputs * 2].chunks_exact(2)) {
                *value = f32::from_bits((u16::from_le_bytes([bytes[0], bytes[1]]) as u32) << 16);
            }
            for (row, out) in a.chunks_exact(inputs).take(rows).zip(out.chunks_exact_mut(outputs)) {
                let mut sums = [0.0f32; 8];
                let (row8, weight8) = (row.chunks_exact(8), weight.chunks_exact(8));
                let tail: f32 = row8.remainder().iter().zip(weight8.remainder()).map(|(x, y)| x * y).sum();
                for (x, y) in row8.zip(weight8) {
                    for lane in 0..8 {
                        sums[lane] += x[lane] * y[lane];
                    }
                }
                out[j] = sums.iter().sum::<f32>() + tail;
            }
        }
    }

    fn portable_linear(a: &[f32], rows: usize, inputs: usize, w: &[f32], outputs: usize, out: &mut [f32]) {
        let panel = (PANEL_BYTES / 4 / inputs.max(1)).max(1);
        let mut first = 0;
        while first < outputs {
            let end = (first + panel).min(outputs);
            for (row, out) in a.chunks_exact(inputs).take(rows).zip(out.chunks_exact_mut(outputs)) {
                for j in first..end {
                    let weight = &w[j * inputs..(j + 1) * inputs];
                    // Eight sums side by side, which the compiler keeps in
                    // one vector register where the CPU has one.
                    let mut sums = [0.0f32; 8];
                    let (row8, weight8) = (row.chunks_exact(8), weight.chunks_exact(8));
                    let tail: f32 = row8.remainder().iter().zip(weight8.remainder()).map(|(x, y)| x * y).sum();
                    for (x, y) in row8.zip(weight8) {
                        for lane in 0..8 {
                            sums[lane] += x[lane] * y[lane];
                        }
                    }
                    out[j] = sums.iter().sum::<f32>() + tail;
                }
            }
            first = end;
        }
    }

    /// A weight rounded to whole numbers, for [`linear_q`].
    ///
    /// Each weight row is scaled so its largest value is 63 and rounded;
    /// each row of the text is scaled so its largest is 127, rounded and
    /// moved up by 128 into a byte. A product is then whole-number
    /// arithmetic, exact, over a quarter of the bytes, and two instructions
    /// do thirty-two of its multiply-adds where one did eight in `f32`.
    /// What is lost is the rounding: a text's vector stays within 0.997 of
    /// the `f32` one by cosine, and a similarity moves by under 0.01.
    ///
    /// The numbers are the same on every CPU: the sums are integers, and
    /// the scaling before and after is the same `f32` operations in the
    /// same order with or without AVX2.
    pub struct Quantized {
        /// Four weight rows at a time, thirty-two values of each in turn:
        /// the order the product reads them in, one stream.
        packed: Vec<i8>,
        /// What one step of a weight row is worth.
        scales: Vec<f32>,
        /// 128 times the sum of a weight row: what the move up by 128 adds.
        offsets: Vec<i32>,
        pub inputs: usize,
        pub outputs: usize,
    }

    /// The largest whole number a weight is rounded to: a byte of the text
    /// (up to 255) times two of them must stay inside sixteen bits.
    const WEIGHT_STEPS: f32 = 63.0;
    /// And a value of the text, either side of nothing.
    const TEXT_STEPS: f32 = 127.0;

    impl Quantized {
        /// Whether a weight of this shape can be: the loop reads thirty-two
        /// inputs and four outputs at a time.
        pub fn fits(inputs: usize, outputs: usize) -> bool {
            inputs != 0 && inputs % 32 == 0 && outputs % 4 == 0 && inputs <= 16 * 1024
        }

        /// From a weight as the file holds it: `bf16`, `[outputs, inputs]`.
        pub fn from_bf16(w: &[u8], inputs: usize, outputs: usize) -> Quantized {
            assert!(Self::fits(inputs, outputs) && w.len() >= outputs * inputs * 2);
            let mut packed = vec![0i8; outputs * inputs];
            let mut scales = Vec::with_capacity(outputs);
            let mut offsets = Vec::with_capacity(outputs);
            let mut row = vec![0f32; inputs];
            for j in 0..outputs {
                for (value, bytes) in row.iter_mut().zip(w[j * inputs * 2..(j + 1) * inputs * 2].chunks_exact(2)) {
                    *value = f32::from_bits((u16::from_le_bytes([bytes[0], bytes[1]]) as u32) << 16);
                }
                let largest = row.iter().fold(0f32, |m, v| m.max(v.abs()));
                let scale = if largest > 0.0 && largest.is_finite() { largest / WEIGHT_STEPS } else { 1.0 };
                let (group, place) = (j / 4, j % 4);
                let mut sum = 0i32;
                for (k, value) in row.iter().enumerate() {
                    let q = (value / scale).round_ties_even().clamp(-WEIGHT_STEPS, WEIGHT_STEPS) as i8;
                    sum += i32::from(q);
                    packed[group * 4 * inputs + (k / 32) * 128 + place * 32 + k % 32] = q;
                }
                scales.push(scale);
                offsets.push(sum * 128);
            }
            Quantized { packed, scales, offsets, inputs, outputs }
        }

        /// Bytes this holds.
        pub fn bytes(&self) -> usize {
            self.packed.len() + self.scales.len() * 4 + self.offsets.len() * 4
        }
    }

    thread_local! {
        /// The text's rows as bytes, and what one step of each is worth.
        static BYTES: std::cell::RefCell<(Vec<u8>, Vec<f32>)> = const { std::cell::RefCell::new((Vec::new(), Vec::new())) };
    }

    /// `out = a · wᵀ` against a rounded weight.
    pub fn linear_q(a: &[f32], rows: usize, w: &Quantized, out: &mut [f32]) {
        linear_q_with(a, rows, w, out, true);
    }

    /// [`linear_q`]; `fast` false keeps to plain Rust whatever the CPU has
    /// (a test compares the two).
    pub fn linear_q_with(a: &[f32], rows: usize, w: &Quantized, out: &mut [f32], fast_path: bool) {
        // Read only where there is a CPU path to choose.
        let _ = fast_path;
        let (inputs, outputs) = (w.inputs, w.outputs);
        assert!(a.len() >= rows * inputs && out.len() >= rows * outputs);
        BYTES.with(|held| {
            let mut held = held.borrow_mut();
            let (bytes, steps) = &mut *held;
            bytes.resize(rows * inputs, 0);
            steps.resize(rows, 0.0);
            for ((row, bytes), step) in a.chunks_exact(inputs).take(rows).zip(bytes.chunks_exact_mut(inputs)).zip(steps.iter_mut()) {
                let largest = row.iter().fold(0f32, |m, v| m.max(v.abs()));
                if !(largest > 0.0 && largest.is_finite()) {
                    // Nothing in the row (or nothing to scale by): its
                    // products are nothing.
                    *step = 0.0;
                    bytes.fill(128);
                    continue;
                }
                *step = largest / TEXT_STEPS;
                let per = TEXT_STEPS / largest;
                #[cfg(target_arch = "x86_64")]
                if fast_path && fast() {
                    // SAFETY: AVX2 was just found; both hold `inputs`.
                    unsafe { x86::to_bytes(row, per, bytes) };
                    continue;
                }
                for (b, v) in bytes.iter_mut().zip(row) {
                    *b = ((v * per).round_ties_even().clamp(-TEXT_STEPS, TEXT_STEPS) as i32 + 128) as u8;
                }
            }
            #[cfg(target_arch = "x86_64")]
            if fast_path && fast() {
                // SAFETY: AVX2 was just found; the sizes are asserted above
                // and by `Quantized`'s making.
                unsafe { x86::products_q(bytes.as_ptr(), steps, rows, w, out.as_mut_ptr()) };
                return;
            }
            for ((bytes, out), step) in bytes.chunks_exact(inputs).zip(out.chunks_exact_mut(outputs)).zip(steps.iter()) {
                for (group, packed) in w.packed.chunks_exact(4 * inputs).enumerate() {
                    let mut sums = [0i32; 4];
                    for (chunk, weights) in bytes.chunks_exact(32).zip(packed.chunks_exact(128)) {
                        for (sum, weights) in sums.iter_mut().zip(weights.chunks_exact(32)) {
                            for (b, q) in chunk.iter().zip(weights) {
                                *sum += i32::from(*b) * i32::from(*q);
                            }
                        }
                    }
                    for (place, sum) in sums.into_iter().enumerate() {
                        let j = group * 4 + place;
                        out[j] = (sum - w.offsets[j]) as f32 * (step * w.scales[j]);
                    }
                }
            }
        });
    }

    /// `values` to `exp(value - max)` and their sum scaled to one.
    pub fn softmax(values: &mut [f32]) {
        let max = values.iter().copied().fold(f32::NEG_INFINITY, f32::max);
        #[cfg(target_arch = "x86_64")]
        if fast() {
            // SAFETY: AVX2 and FMA were just found.
            unsafe { x86::softmax(values, max) };
            return;
        }
        let mut sum = 0.0;
        for value in values.iter_mut() {
            *value = (*value - max).exp();
            sum += *value;
        }
        let inverse = 1.0 / sum;
        for value in values.iter_mut() {
            *value *= inverse;
        }
    }

    /// `out[i] = silu(input[i]) × gate[i]`, where `silu(v) = v / (1 + e⁻ᵛ)`.
    pub fn gated_silu(input: &[f32], gate: &[f32], out: &mut [f32]) {
        assert!(input.len() == gate.len() && input.len() == out.len());
        #[cfg(target_arch = "x86_64")]
        if fast() {
            // SAFETY: AVX2 and FMA were just found; the lengths are equal.
            unsafe { x86::gated_silu(input, gate, out) };
            return;
        }
        for ((o, &v), &g) in out.iter_mut().zip(input).zip(gate) {
            *o = v / (1.0 + (-v).exp()) * g;
        }
    }

    #[cfg(target_arch = "x86_64")]
    mod x86 {
        use std::arch::x86_64::*;

        use super::PANEL_BYTES;

        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn sum8(v: __m256) -> f32 {
            let quad = _mm_add_ps(_mm256_castps256_ps128(v), _mm256_extractf128_ps(v, 1));
            let pair = _mm_add_ps(quad, _mm_movehl_ps(quad, quad));
            _mm_cvtss_f32(_mm_add_ss(pair, _mm_shuffle_ps(pair, pair, 1)))
        }

        /// Eight weights as `f32`, as they are stored and from `bf16` (the
        /// high half of the `f32` with the same value).
        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn wide_f32(w: *const f32) -> __m256 {
            unsafe { _mm256_loadu_ps(w) }
        }

        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn wide_bf16(w: *const u16) -> __m256 {
            unsafe { _mm256_castsi256_ps(_mm256_slli_epi32(_mm256_cvtepu16_epi32(_mm_loadu_si128(w as *const __m128i)), 16)) }
        }

        #[inline]
        unsafe fn one_f32(w: *const f32) -> f32 {
            unsafe { w.read_unaligned() }
        }

        #[inline]
        unsafe fn one_bf16(w: *const u16) -> f32 {
            f32::from_bits((unsafe { w.read_unaligned() } as u32) << 16)
        }

        /// The product loops over a weight of `$W`s read with `$wide` and
        /// `$one`.
        macro_rules! products {
            ($dot:ident, $linear:ident, $panel:ident, $W:ty, $wide:ident, $one:ident) => {
        /// One row against one weight row.
        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn $dot(x: *const f32, w: *const $W, n: usize) -> f32 {
            unsafe {
                let (mut s0, mut s1, mut s2, mut s3) = (_mm256_setzero_ps(), _mm256_setzero_ps(), _mm256_setzero_ps(), _mm256_setzero_ps());
                let mut k = 0;
                while k + 32 <= n {
                    s0 = _mm256_fmadd_ps(_mm256_loadu_ps(x.add(k)), $wide(w.add(k)), s0);
                    s1 = _mm256_fmadd_ps(_mm256_loadu_ps(x.add(k + 8)), $wide(w.add(k + 8)), s1);
                    s2 = _mm256_fmadd_ps(_mm256_loadu_ps(x.add(k + 16)), $wide(w.add(k + 16)), s2);
                    s3 = _mm256_fmadd_ps(_mm256_loadu_ps(x.add(k + 24)), $wide(w.add(k + 24)), s3);
                    k += 32;
                }
                while k + 8 <= n {
                    s0 = _mm256_fmadd_ps(_mm256_loadu_ps(x.add(k)), $wide(w.add(k)), s0);
                    k += 8;
                }
                let mut sum = sum8(_mm256_add_ps(_mm256_add_ps(s0, s1), _mm256_add_ps(s2, s3)));
                while k < n {
                    sum += *x.add(k) * $one(w.add(k));
                    k += 1;
                }
                sum
            }
        }

        #[target_feature(enable = "avx2,fma")]
        pub unsafe fn $linear(a: *const f32, rows: usize, inputs: usize, w: *const $W, outputs: usize, out: *mut f32) {
            unsafe {
                // Weight rows a panel holds: four at a time below.
                let panel = (PANEL_BYTES / std::mem::size_of::<$W>() / inputs.max(1)).max(4) & !3;
                let mut first = 0;
                while first < outputs {
                    let end = (first + panel).min(outputs);
                    $panel(a, rows, inputs, w, first, end, outputs, out);
                    first = end;
                }
            }
        }

        /// Every row against the weight rows `first..end`. `w` is where
        /// weight row 0 would be: a panel widened into a buffer of its own
        /// is passed as that buffer's start less `first` rows.
        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn $panel(a: *const f32, rows: usize, inputs: usize, w: *const $W, first: usize, end: usize, outputs: usize, out: *mut f32) {
            unsafe {
                let whole = inputs & !7;
                {
                    let mut i = 0;
                    // Three rows against four weight rows: twelve sums, each
                    // load of a row or a weight shared by three or four
                    // multiply-adds. Measured half again as fast as four
                    // rows against one weight row with two sums each.
                    while i + 3 <= rows {
                        let (x0, x1, x2) = (a.add(i * inputs), a.add((i + 1) * inputs), a.add((i + 2) * inputs));
                        let mut j = first;
                        while j + 4 <= end {
                            let (w0, w1, w2, w3) = (w.add(j * inputs), w.add((j + 1) * inputs), w.add((j + 2) * inputs), w.add((j + 3) * inputs));
                            let z = _mm256_setzero_ps();
                            let (mut s00, mut s01, mut s02, mut s03) = (z, z, z, z);
                            let (mut s10, mut s11, mut s12, mut s13) = (z, z, z, z);
                            let (mut s20, mut s21, mut s22, mut s23) = (z, z, z, z);
                            let mut k = 0;
                            while k < whole {
                                let v0 = _mm256_loadu_ps(x0.add(k));
                                let v1 = _mm256_loadu_ps(x1.add(k));
                                let v2 = _mm256_loadu_ps(x2.add(k));
                                let u0 = $wide(w0.add(k));
                                s00 = _mm256_fmadd_ps(v0, u0, s00);
                                s10 = _mm256_fmadd_ps(v1, u0, s10);
                                s20 = _mm256_fmadd_ps(v2, u0, s20);
                                let u1 = $wide(w1.add(k));
                                s01 = _mm256_fmadd_ps(v0, u1, s01);
                                s11 = _mm256_fmadd_ps(v1, u1, s11);
                                s21 = _mm256_fmadd_ps(v2, u1, s21);
                                let u2 = $wide(w2.add(k));
                                s02 = _mm256_fmadd_ps(v0, u2, s02);
                                s12 = _mm256_fmadd_ps(v1, u2, s12);
                                s22 = _mm256_fmadd_ps(v2, u2, s22);
                                let u3 = $wide(w3.add(k));
                                s03 = _mm256_fmadd_ps(v0, u3, s03);
                                s13 = _mm256_fmadd_ps(v1, u3, s13);
                                s23 = _mm256_fmadd_ps(v2, u3, s23);
                                k += 8;
                            }
                            let mut sums = [
                                [sum8(s00), sum8(s01), sum8(s02), sum8(s03)],
                                [sum8(s10), sum8(s11), sum8(s12), sum8(s13)],
                                [sum8(s20), sum8(s21), sum8(s22), sum8(s23)],
                            ];
                            while k < inputs {
                                let x = [*x0.add(k), *x1.add(k), *x2.add(k)];
                                let weight = [$one(w0.add(k)), $one(w1.add(k)), $one(w2.add(k)), $one(w3.add(k))];
                                for (row, x) in sums.iter_mut().zip(x) {
                                    for (sum, weight) in row.iter_mut().zip(weight) {
                                        *sum += x * weight;
                                    }
                                }
                                k += 1;
                            }
                            for (r, row) in sums.into_iter().enumerate() {
                                let to = out.add((i + r) * outputs + j);
                                for (c, sum) in row.into_iter().enumerate() {
                                    *to.add(c) = sum;
                                }
                            }
                            j += 4;
                        }
                        while j < end {
                            let wj = w.add(j * inputs);
                            *out.add(i * outputs + j) = $dot(x0, wj, inputs);
                            *out.add((i + 1) * outputs + j) = $dot(x1, wj, inputs);
                            *out.add((i + 2) * outputs + j) = $dot(x2, wj, inputs);
                            j += 1;
                        }
                        i += 3;
                    }
                    while i < rows {
                        let x = a.add(i * inputs);
                        for j in first..end {
                            *out.add(i * outputs + j) = $dot(x, w.add(j * inputs), inputs);
                        }
                        i += 1;
                    }
                }
            }
        }

            };
        }

        products!(dot, linear, panel, f32, wide_f32, one_f32);
        products!(dot_bf16, linear_bf16_direct, panel_bf16, u16, wide_bf16, one_bf16);

        thread_local! {
            /// One panel of a `bf16` weight, widened and laid out as the
            /// product loop reads it.
            static PACKED: std::cell::RefCell<Vec<f32>> = const { std::cell::RefCell::new(Vec::new()) };
        }

        /// Bytes of a packed panel: with the three rows passing over it, it
        /// stays in the first-level cache.
        const PACKED_BYTES: usize = 24 * 1024;

        /// Rows from which a panel is packed instead of read where it is:
        /// below it, the packing is more work than it saves.
        const PACK_FROM_ROWS: usize = 9;

        /// [`linear`] against a `bf16` weight, for a text of some length.
        ///
        /// The loop below reads four weight rows at once. Read where they
        /// are, that is four streams a few hundred bytes apart, which the
        /// cache's prefetcher does not follow: the loop waited for weights
        /// more than it multiplied. So each panel is first written out
        /// once, widened to `f32`, in the order the loop reads it (eight
        /// values of each of four rows, then the next eight), and every row
        /// of the text then passes over that one stream. The widening also
        /// leaves the loop: it was a shift on the two ports the
        /// multiply-adds need.
        #[target_feature(enable = "avx2,fma")]
        pub unsafe fn linear_bf16(a: *const f32, rows: usize, inputs: usize, w: *const u16, outputs: usize, out: *mut f32) {
            unsafe {
                if rows < PACK_FROM_ROWS || inputs % 8 != 0 || inputs == 0 {
                    return linear_bf16_direct(a, rows, inputs, w, outputs, out);
                }
                // Groups of four weight rows a panel holds.
                let groups_a_panel = (PACKED_BYTES / 16 / inputs).max(1);
                let whole = outputs / 4;
                PACKED.with(|buffer| {
                    let mut buffer = buffer.borrow_mut();
                    if buffer.len() < groups_a_panel * 4 * inputs {
                        buffer.resize(groups_a_panel * 4 * inputs, 0.0);
                    }
                    let packed = buffer.as_mut_ptr();
                    let mut first = 0;
                    while first < whole {
                        let groups = groups_a_panel.min(whole - first);
                        let mut to = packed;
                        for g in 0..groups {
                            let w0 = w.add((first + g) * 4 * inputs);
                            let (w1, w2, w3) = (w0.add(inputs), w0.add(2 * inputs), w0.add(3 * inputs));
                            let mut k = 0;
                            while k < inputs {
                                _mm256_storeu_ps(to, wide_bf16(w0.add(k)));
                                _mm256_storeu_ps(to.add(8), wide_bf16(w1.add(k)));
                                _mm256_storeu_ps(to.add(16), wide_bf16(w2.add(k)));
                                _mm256_storeu_ps(to.add(24), wide_bf16(w3.add(k)));
                                to = to.add(32);
                                k += 8;
                            }
                        }
                        packed_panel(a, rows, inputs, packed, first * 4, groups, outputs, out);
                        first += groups;
                    }
                });
                // Weight rows past the last whole group of four.
                if whole * 4 < outputs {
                    panel_bf16(a, rows, inputs, w, whole * 4, outputs, outputs, out);
                }
            }
        }

        /// Every row against `groups` packed groups of four weight rows,
        /// the first of them weight row `first`.
        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn packed_panel(a: *const f32, rows: usize, inputs: usize, packed: *const f32, first: usize, groups: usize, outputs: usize, out: *mut f32) {
            unsafe {
                let z = _mm256_setzero_ps();
                let mut i = 0;
                while i + 3 <= rows {
                    let (x0, x1, x2) = (a.add(i * inputs), a.add((i + 1) * inputs), a.add((i + 2) * inputs));
                    let mut p = packed;
                    for g in 0..groups {
                        let (mut s00, mut s01, mut s02, mut s03) = (z, z, z, z);
                        let (mut s10, mut s11, mut s12, mut s13) = (z, z, z, z);
                        let (mut s20, mut s21, mut s22, mut s23) = (z, z, z, z);
                        let mut k = 0;
                        while k < inputs {
                            let v0 = _mm256_loadu_ps(x0.add(k));
                            let v1 = _mm256_loadu_ps(x1.add(k));
                            let v2 = _mm256_loadu_ps(x2.add(k));
                            let u0 = _mm256_loadu_ps(p);
                            s00 = _mm256_fmadd_ps(v0, u0, s00);
                            s10 = _mm256_fmadd_ps(v1, u0, s10);
                            s20 = _mm256_fmadd_ps(v2, u0, s20);
                            let u1 = _mm256_loadu_ps(p.add(8));
                            s01 = _mm256_fmadd_ps(v0, u1, s01);
                            s11 = _mm256_fmadd_ps(v1, u1, s11);
                            s21 = _mm256_fmadd_ps(v2, u1, s21);
                            let u2 = _mm256_loadu_ps(p.add(16));
                            s02 = _mm256_fmadd_ps(v0, u2, s02);
                            s12 = _mm256_fmadd_ps(v1, u2, s12);
                            s22 = _mm256_fmadd_ps(v2, u2, s22);
                            let u3 = _mm256_loadu_ps(p.add(24));
                            s03 = _mm256_fmadd_ps(v0, u3, s03);
                            s13 = _mm256_fmadd_ps(v1, u3, s13);
                            s23 = _mm256_fmadd_ps(v2, u3, s23);
                            p = p.add(32);
                            k += 8;
                        }
                        let j = first + g * 4;
                        for (r, row) in [[s00, s01, s02, s03], [s10, s11, s12, s13], [s20, s21, s22, s23]].into_iter().enumerate() {
                            let to = out.add((i + r) * outputs + j);
                            for (c, sum) in row.into_iter().enumerate() {
                                *to.add(c) = sum8(sum);
                            }
                        }
                    }
                    i += 3;
                }
                while i < rows {
                    let x = a.add(i * inputs);
                    let mut p = packed;
                    for g in 0..groups {
                        let (mut s0, mut s1, mut s2, mut s3) = (z, z, z, z);
                        let mut k = 0;
                        while k < inputs {
                            let v = _mm256_loadu_ps(x.add(k));
                            s0 = _mm256_fmadd_ps(v, _mm256_loadu_ps(p), s0);
                            s1 = _mm256_fmadd_ps(v, _mm256_loadu_ps(p.add(8)), s1);
                            s2 = _mm256_fmadd_ps(v, _mm256_loadu_ps(p.add(16)), s2);
                            s3 = _mm256_fmadd_ps(v, _mm256_loadu_ps(p.add(24)), s3);
                            p = p.add(32);
                            k += 8;
                        }
                        let to = out.add(i * outputs + first + g * 4);
                        for (c, sum) in [s0, s1, s2, s3].into_iter().enumerate() {
                            *to.add(c) = sum8(sum);
                        }
                    }
                    i += 1;
                }
            }
        }

        /// A row of the text as bytes: each value times `per`, rounded to
        /// the nearest whole number (halves to the even one), plus 128.
        #[target_feature(enable = "avx2,fma")]
        pub unsafe fn to_bytes(row: &[f32], per: f32, bytes: &mut [u8]) {
            unsafe {
                let n = row.len();
                let scale = _mm256_set1_ps(per);
                let (low, high) = (_mm256_set1_ps(-127.0), _mm256_set1_ps(127.0));
                // The packs work within each half of a register; this puts
                // the eight fours back in order.
                let order = _mm256_setr_epi32(0, 4, 1, 5, 2, 6, 3, 7);
                let up = _mm256_set1_epi8(-128);
                let round = |at: usize| {
                    let v = _mm256_mul_ps(_mm256_loadu_ps(row.as_ptr().add(at)), scale);
                    _mm256_cvtps_epi32(_mm256_min_ps(_mm256_max_ps(v, low), high))
                };
                let mut k = 0;
                while k + 32 <= n {
                    let first = _mm256_packs_epi32(round(k), round(k + 8));
                    let second = _mm256_packs_epi32(round(k + 16), round(k + 24));
                    let all = _mm256_permutevar8x32_epi32(_mm256_packs_epi16(first, second), order);
                    _mm256_storeu_si256(bytes.as_mut_ptr().add(k) as *mut __m256i, _mm256_xor_si256(all, up));
                    k += 32;
                }
                while k < n {
                    *bytes.get_unchecked_mut(k) = ((row[k] * per).round_ties_even().clamp(-127.0, 127.0) as i32 + 128) as u8;
                    k += 1;
                }
            }
        }

        /// Four sums of eight, less their rows' offsets, times what a step
        /// of the text's row and of each weight row is worth, written to
        /// four outputs: the end of a group, four at once. A group is only
        /// twelve turns of the loop for the narrow weights, so what follows
        /// it is a real part of the work.
        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn finish4(sums: [__m256i; 4], offsets: *const i32, scales: *const f32, step: f32, to: *mut f32) {
            unsafe {
                let pairs = _mm256_hadd_epi32(_mm256_hadd_epi32(sums[0], sums[1]), _mm256_hadd_epi32(sums[2], sums[3]));
                let whole = _mm_add_epi32(_mm256_castsi256_si128(pairs), _mm256_extracti128_si256(pairs, 1));
                let less = _mm_sub_epi32(whole, _mm_loadu_si128(offsets as *const __m128i));
                _mm_storeu_ps(to, _mm_mul_ps(_mm_cvtepi32_ps(less), _mm_mul_ps(_mm_set1_ps(step), _mm_loadu_ps(scales))));
            }
        }

        /// Every row of bytes against every group of four rounded weight
        /// rows: two rows of the text at a time, eight sums. A byte times a
        /// weight is at most 255 × 63, and two of them fit in the sixteen
        /// bits the first instruction adds them into; the second widens
        /// those to thirty-two, where a whole row's sum fits many times.
        #[target_feature(enable = "avx2,fma")]
        pub unsafe fn products_q(bytes: *const u8, steps: &[f32], rows: usize, w: &super::Quantized, out: *mut f32) {
            unsafe {
                let (inputs, outputs) = (w.inputs, w.outputs);
                let groups = outputs / 4;
                // Groups a panel holds: it stays in the first-level cache
                // while every row passes over it.
                let groups_a_panel = (16 * 1024 / (4 * inputs)).max(1);
                let ones = _mm256_set1_epi16(1);
                let z = _mm256_setzero_si256();
                let mut first = 0;
                while first < groups {
                    let end = (first + groups_a_panel).min(groups);
                    let mut i = 0;
                    while i + 2 <= rows {
                        let (x0, x1) = (bytes.add(i * inputs), bytes.add((i + 1) * inputs));
                        for g in first..end {
                            let mut p = w.packed.as_ptr().add(g * 4 * inputs) as *const __m256i;
                            let (mut s00, mut s01, mut s02, mut s03) = (z, z, z, z);
                            let (mut s10, mut s11, mut s12, mut s13) = (z, z, z, z);
                            let mut k = 0;
                            while k < inputs {
                                let v0 = _mm256_loadu_si256(x0.add(k) as *const __m256i);
                                let v1 = _mm256_loadu_si256(x1.add(k) as *const __m256i);
                                let u0 = _mm256_loadu_si256(p);
                                s00 = _mm256_add_epi32(s00, _mm256_madd_epi16(_mm256_maddubs_epi16(v0, u0), ones));
                                s10 = _mm256_add_epi32(s10, _mm256_madd_epi16(_mm256_maddubs_epi16(v1, u0), ones));
                                let u1 = _mm256_loadu_si256(p.add(1));
                                s01 = _mm256_add_epi32(s01, _mm256_madd_epi16(_mm256_maddubs_epi16(v0, u1), ones));
                                s11 = _mm256_add_epi32(s11, _mm256_madd_epi16(_mm256_maddubs_epi16(v1, u1), ones));
                                let u2 = _mm256_loadu_si256(p.add(2));
                                s02 = _mm256_add_epi32(s02, _mm256_madd_epi16(_mm256_maddubs_epi16(v0, u2), ones));
                                s12 = _mm256_add_epi32(s12, _mm256_madd_epi16(_mm256_maddubs_epi16(v1, u2), ones));
                                let u3 = _mm256_loadu_si256(p.add(3));
                                s03 = _mm256_add_epi32(s03, _mm256_madd_epi16(_mm256_maddubs_epi16(v0, u3), ones));
                                s13 = _mm256_add_epi32(s13, _mm256_madd_epi16(_mm256_maddubs_epi16(v1, u3), ones));
                                p = p.add(4);
                                k += 32;
                            }
                            let j = g * 4;
                            let (offsets, scales) = (w.offsets.as_ptr().add(j), w.scales.as_ptr().add(j));
                            finish4([s00, s01, s02, s03], offsets, scales, *steps.get_unchecked(i), out.add(i * outputs + j));
                            finish4([s10, s11, s12, s13], offsets, scales, *steps.get_unchecked(i + 1), out.add((i + 1) * outputs + j));
                        }
                        i += 2;
                    }
                    if i < rows {
                        let x = bytes.add(i * inputs);
                        for g in first..end {
                            let mut p = w.packed.as_ptr().add(g * 4 * inputs) as *const __m256i;
                            let (mut s0, mut s1, mut s2, mut s3) = (z, z, z, z);
                            let mut k = 0;
                            while k < inputs {
                                let v = _mm256_loadu_si256(x.add(k) as *const __m256i);
                                s0 = _mm256_add_epi32(s0, _mm256_madd_epi16(_mm256_maddubs_epi16(v, _mm256_loadu_si256(p)), ones));
                                s1 = _mm256_add_epi32(s1, _mm256_madd_epi16(_mm256_maddubs_epi16(v, _mm256_loadu_si256(p.add(1))), ones));
                                s2 = _mm256_add_epi32(s2, _mm256_madd_epi16(_mm256_maddubs_epi16(v, _mm256_loadu_si256(p.add(2))), ones));
                                s3 = _mm256_add_epi32(s3, _mm256_madd_epi16(_mm256_maddubs_epi16(v, _mm256_loadu_si256(p.add(3))), ones));
                                p = p.add(4);
                                k += 32;
                            }
                            let j = g * 4;
                            finish4([s0, s1, s2, s3], w.offsets.as_ptr().add(j), w.scales.as_ptr().add(j), *steps.get_unchecked(i), out.add(i * outputs + j));
                        }
                    }
                    first = end;
                }
            }
        }

        /// `e^x` to about seven digits (a degree-five polynomial over the
        /// remainder of `x / ln 2`, as Cephes' `expf`), for `x` in the range
        /// a `f32` result has.
        #[inline]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn exp(x: __m256) -> __m256 {
            let x = _mm256_max_ps(_mm256_min_ps(x, _mm256_set1_ps(88.37)), _mm256_set1_ps(-87.33));
            let n = _mm256_round_ps(_mm256_mul_ps(x, _mm256_set1_ps(std::f32::consts::LOG2_E)), _MM_FROUND_TO_NEAREST_INT | _MM_FROUND_NO_EXC);
            let r = _mm256_fnmadd_ps(n, _mm256_set1_ps(0.693_359_4), x);
            let r = _mm256_fnmadd_ps(n, _mm256_set1_ps(-2.121_944_4e-4), r);
            let mut p = _mm256_set1_ps(1.987_569_1e-4);
            p = _mm256_fmadd_ps(p, r, _mm256_set1_ps(1.398_199_9e-3));
            p = _mm256_fmadd_ps(p, r, _mm256_set1_ps(8.333_452e-3));
            p = _mm256_fmadd_ps(p, r, _mm256_set1_ps(4.166_579_6e-2));
            p = _mm256_fmadd_ps(p, r, _mm256_set1_ps(1.666_666_5e-1));
            p = _mm256_fmadd_ps(p, r, _mm256_set1_ps(0.5));
            let y = _mm256_add_ps(_mm256_fmadd_ps(p, _mm256_mul_ps(r, r), r), _mm256_set1_ps(1.0));
            let power = _mm256_slli_epi32(_mm256_add_epi32(_mm256_cvtps_epi32(n), _mm256_set1_epi32(127)), 23);
            _mm256_mul_ps(y, _mm256_castsi256_ps(power))
        }

        #[target_feature(enable = "avx2,fma")]
        pub unsafe fn softmax(values: &mut [f32], max: f32) {
            unsafe {
                let top = _mm256_set1_ps(max);
                let mut total = _mm256_setzero_ps();
                let mut chunks = values.chunks_exact_mut(8);
                for chunk in &mut chunks {
                    let e = exp(_mm256_sub_ps(_mm256_loadu_ps(chunk.as_ptr()), top));
                    _mm256_storeu_ps(chunk.as_mut_ptr(), e);
                    total = _mm256_add_ps(total, e);
                }
                let mut sum = sum8(total);
                for value in chunks.into_remainder() {
                    *value = (*value - max).exp();
                    sum += *value;
                }
                let inverse = 1.0 / sum;
                let scale = _mm256_set1_ps(inverse);
                let mut chunks = values.chunks_exact_mut(8);
                for chunk in &mut chunks {
                    _mm256_storeu_ps(chunk.as_mut_ptr(), _mm256_mul_ps(_mm256_loadu_ps(chunk.as_ptr()), scale));
                }
                for value in chunks.into_remainder() {
                    *value *= inverse;
                }
            }
        }

        #[target_feature(enable = "avx2,fma")]
        pub unsafe fn gated_silu(input: &[f32], gate: &[f32], out: &mut [f32]) {
            unsafe {
                let n = input.len();
                let one = _mm256_set1_ps(1.0);
                let mut k = 0;
                while k + 8 <= n {
                    let v = _mm256_loadu_ps(input.as_ptr().add(k));
                    let e = exp(_mm256_sub_ps(_mm256_setzero_ps(), v));
                    let silu = _mm256_div_ps(v, _mm256_add_ps(one, e));
                    _mm256_storeu_ps(out.as_mut_ptr().add(k), _mm256_mul_ps(silu, _mm256_loadu_ps(gate.as_ptr().add(k))));
                    k += 8;
                }
                while k < n {
                    let v = input[k];
                    out[k] = v / (1.0 + (-v).exp()) * gate[k];
                    k += 1;
                }
            }
        }
    }
}

use kernel::{linear, linear_bf16};

/// Each row of `x` to mean zero and deviation one, times `weight`.
fn layer_norm(x: &[f32], width: usize, weight: &[f32], eps: f32, out: &mut [f32]) {
    for (row, out) in x.chunks_exact(width).zip(out.chunks_exact_mut(width)) {
        let mean = row.iter().sum::<f32>() / width as f32;
        let variance = row.iter().map(|v| (v - mean) * (v - mean)).sum::<f32>() / width as f32;
        let scale = 1.0 / (variance + eps).sqrt();
        for ((o, v), w) in out.iter_mut().zip(row).zip(weight) {
            *o = (v - mean) * scale * w;
        }
    }
}

impl Encoder {
    /// The model in `dir` (`config.json`, `model.safetensors`), with its
    /// products in whole numbers ([`kernel::Quantized`]).
    pub fn open(dir: &std::path::Path) -> Result<Encoder, String> {
        Self::open_with(dir, false)
    }

    /// [`Self::open`]; `exact` keeps every product in `f32`, as the
    /// weights are stored: about half as fast, and the vectors the model's
    /// card describes to the last digit.
    pub fn open_with(dir: &std::path::Path, exact: bool) -> Result<Encoder, String> {
        let config: Config = serde_json::from_slice(&std::fs::read(dir.join("config.json")).map_err(|e| format!("config.json: {e}"))?).map_err(|e| format!("config.json: {e}"))?;
        if config.model_type != "modernbert" || config.hidden_activation != "silu" || config.classifier_pooling != "cls" || config.norm_bias || config.attention_bias || config.mlp_bias {
            return Err("config.json: not the encoder this build runs".to_string());
        }
        if config.hidden_size % config.num_attention_heads != 0 || (config.hidden_size / config.num_attention_heads) % 2 != 0 {
            return Err("config.json: head width".to_string());
        }
        let handle = std::fs::File::open(dir.join("model.safetensors")).map_err(|e| format!("model.safetensors: {e}"))?;
        // SAFETY: the file is opened read-only and is not written while the
        // server runs; its hash was checked by the caller that named it.
        let file = unsafe { memmap2::Mmap::map(&handle) }.map_err(|e| format!("model.safetensors: {e}"))?;
        if file.len() < 8 {
            return Err("model.safetensors: too short".to_string());
        }
        let header_len = u64::from_le_bytes(file[..8].try_into().unwrap()) as usize;
        let data_at = 8usize.checked_add(header_len).filter(|&end| end <= file.len()).ok_or("model.safetensors: header length")?;
        let mut header: HashMap<String, serde_json::Value> = serde_json::from_slice(&file[8..data_at]).map_err(|e| format!("model.safetensors: {e}"))?;
        header.remove("__metadata__");
        let mut tensors: HashMap<String, TensorInfo> = HashMap::new();
        for (name, value) in header {
            tensors.insert(name, serde_json::from_value(value).map_err(|e| format!("model.safetensors: {e}"))?);
        }
        let locate = |name: &str, shape: &[usize]| -> Result<(usize, usize), String> {
            let info = tensors.get(name).ok_or_else(|| format!("model.safetensors: no tensor {name}"))?;
            let count: usize = shape.iter().product();
            let (from, to) = info.data_offsets;
            if info.dtype != "BF16" || info.shape != shape || to.checked_sub(from) != Some(count * 2) || data_at + to > file.len() {
                return Err(format!("model.safetensors: tensor {name} is not bf16 {shape:?}"));
            }
            Ok((data_at + from, count))
        };
        let load = |name: &str, shape: &[usize]| -> Result<Vec<f32>, String> {
            let (at, count) = locate(name, shape)?;
            Ok(file[at..at + count * 2].chunks_exact(2).map(|b| bf16_to_f32(u16::from_le_bytes([b[0], b[1]]))).collect())
        };
        let place = |name: &str, shape: &[usize]| -> Result<std::ops::Range<usize>, String> {
            let (at, count) = locate(name, shape)?;
            Ok(at..at + count * 2)
        };
        let (h, wide) = (config.hidden_size, config.intermediate_size);
        // Every weight has a shape the rounded product reads, or none is
        // rounded.
        let shapes = [(h, 3 * h), (h, h), (h, 2 * wide), (wide, h)];
        let round = !exact && shapes.iter().all(|&(inputs, outputs)| kernel::Quantized::fits(inputs, outputs));
        let mut layers = Vec::with_capacity(config.num_hidden_layers);
        for i in 0..config.num_hidden_layers {
            let wqkv = place(&format!("layers.{i}.attn.Wqkv.weight"), &[3 * h, h])?;
            let attn_out = place(&format!("layers.{i}.attn.Wo.weight"), &[h, h])?;
            let mlp_in = place(&format!("layers.{i}.mlp.Wi.weight"), &[2 * wide, h])?;
            let mlp_out = place(&format!("layers.{i}.mlp.Wo.weight"), &[h, wide])?;
            let rounded = round.then(|| {
                let places = [&wqkv, &attn_out, &mlp_in, &mlp_out];
                std::array::from_fn(|n| kernel::Quantized::from_bf16(&file[places[n].clone()], shapes[n].0, shapes[n].1))
            });
            layers.push(Layer {
                attn_norm: if i == 0 { None } else { Some(load(&format!("layers.{i}.attn_norm.weight"), &[h])?) },
                wqkv,
                attn_out,
                mlp_norm: load(&format!("layers.{i}.mlp_norm.weight"), &[h])?,
                mlp_in,
                mlp_out,
                global: i % config.global_attn_every_n_layers == 0,
                rounded,
            });
        }
        let head = h / config.num_attention_heads;
        let frequencies = |theta: f64| -> Vec<f32> { (0..head / 2).map(|i| (1.0 / theta.powf(2.0 * i as f64 / head as f64)) as f32).collect() };
        let (embeddings_at, _) = locate("embeddings.tok_embeddings.weight", &[config.vocab_size, h])?;
        Ok(Encoder {
            embedding_norm: load("embeddings.norm.weight", &[h])?,
            final_norm: load("final_norm.weight", &[h])?,
            global_frequencies: frequencies(config.global_rope_theta),
            local_frequencies: frequencies(config.local_rope_theta),
            layers,
            embeddings_at,
            file,
            config,
        })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Whether the products are in whole numbers, and the bytes their
    /// weights take.
    pub fn rounded(&self) -> Option<usize> {
        let bytes: usize = self.layers.iter().filter_map(|l| l.rounded.as_ref()).flat_map(|r| r.iter().map(kernel::Quantized::bytes)).sum();
        (bytes != 0).then_some(bytes)
    }

    /// `out = a · wᵀ` for weight `which` of `layer` (in the order of
    /// [`Layer::rounded`]), `place` where its `bf16` values are.
    fn product(&self, layer: &Layer, which: usize, place: &std::ops::Range<usize>, a: &[f32], rows: usize, inputs: usize, outputs: usize, out: &mut [f32]) {
        match &layer.rounded {
            Some(rounded) => kernel::linear_q(a, rows, &rounded[which], out),
            None => linear_bf16(a, rows, inputs, &self.file[place.clone()], outputs, out),
        }
    }

    /// The width of a vector this model makes.
    pub fn dimensions(&self) -> usize {
        self.config.hidden_size
    }

    /// The unit-length vector of the text whose token ids are `ids` (start
    /// and end tokens included).
    pub fn embed(&self, ids: &[u32], s: &mut Scratch) -> Result<Vec<f32>, String> {
        let h = self.config.hidden_size;
        let t = ids.len();
        if t == 0 || t > self.config.max_position_embeddings {
            return Err(format!("a text of {t} tokens cannot be embedded"));
        }
        let eps = self.config.norm_eps as f32;
        let heads = self.config.num_attention_heads;
        let head = h / heads;
        let wide = self.config.intermediate_size;

        s.x.resize(t * h, 0.0);
        s.normed.resize(t * h, 0.0);
        for (row, &id) in s.normed.chunks_exact_mut(h).zip(ids) {
            if id as usize >= self.config.vocab_size {
                return Err(format!("token id {id} is outside the model's vocabulary"));
            }
            let at = self.embeddings_at + id as usize * h * 2;
            for (o, b) in row.iter_mut().zip(self.file[at..at + h * 2].chunks_exact(2)) {
                *o = bf16_to_f32(u16::from_le_bytes([b[0], b[1]]));
            }
        }
        layer_norm(&s.normed, h, &self.embedding_norm, eps, &mut s.x);

        s.qkv.resize(t * 3 * h, 0.0);
        s.scores.resize(t * t, 0.0);
        s.mixed.resize(t * h, 0.0);
        s.out.resize(t * h, 0.0);
        s.wide.resize(t * 2 * wide, 0.0);
        s.gated.resize(t * wide, 0.0);
        s.rotary.resize(t * head, 0.0);
        s.q.resize(t * head, 0.0);
        s.k.resize(t * head, 0.0);
        s.v.resize(t * head, 0.0);
        s.head_out.resize(t * head, 0.0);
        let reach = self.config.local_attention / 2;
        // Rows each layer has to write. Only the first token's row leaves
        // the last layer; a windowed layer reads no further than `reach`
        // past the rows it writes, so the layer before it writes only
        // those, and so on back to a layer that sees the whole text.
        let mut wanted = vec![t; self.layers.len()];
        let mut rows_after = 1;
        for (index, layer) in self.layers.iter().enumerate().rev() {
            wanted[index] = rows_after;
            rows_after = if layer.global { t } else { (rows_after + reach).min(t) };
        }

        for (index, layer) in self.layers.iter().enumerate() {
            let rows = wanted[index];
            // The positions this layer's rows can attend to.
            let keys = if layer.global { t } else { (rows + reach).min(t) };

            // Attention.
            let input: &[f32] = match &layer.attn_norm {
                Some(weight) => {
                    layer_norm(&s.x[..keys * h], h, weight, eps, &mut s.normed[..keys * h]);
                    &s.normed
                }
                None => &s.x,
            };
            self.product(layer, 0, &layer.wqkv, input, keys, h, 3 * h, &mut s.qkv);
            // cos and sin of every position's angle, one head's worth.
            let frequencies = if layer.global { &self.global_frequencies } else { &self.local_frequencies };
            for (position, row) in s.rotary.chunks_exact_mut(head).take(keys).enumerate() {
                for (i, f) in frequencies.iter().enumerate() {
                    let (sin, cos) = (position as f32 * f).sin_cos();
                    row[i] = cos;
                    row[head / 2 + i] = sin;
                }
            }
            for (position, row) in s.qkv.chunks_exact_mut(3 * h).take(keys).enumerate() {
                let angles = &s.rotary[position * head..(position + 1) * head];
                // Queries and keys; values are not rotated.
                for part in row[..2 * h].chunks_exact_mut(head) {
                    let (first, second) = part.split_at_mut(head / 2);
                    for i in 0..head / 2 {
                        let (cos, sin) = (angles[i], angles[head / 2 + i]);
                        let (a, b) = (first[i], second[i]);
                        first[i] = a * cos - b * sin;
                        second[i] = b * cos + a * sin;
                    }
                }
            }
            let scale = 1.0 / (head as f32).sqrt();
            for hd in 0..heads {
                // This head's columns, side by side: queries scaled, keys as
                // they are, values turned so a row is one of the head's
                // `head` outputs across the text.
                for (position, row) in s.qkv.chunks_exact(3 * h).take(keys).enumerate() {
                    if position < rows {
                        for (to, from) in s.q[position * head..(position + 1) * head].iter_mut().zip(&row[hd * head..]) {
                            *to = from * scale;
                        }
                    }
                    s.k[position * head..(position + 1) * head].copy_from_slice(&row[h + hd * head..h + (hd + 1) * head]);
                    for (i, value) in row[2 * h + hd * head..2 * h + (hd + 1) * head].iter().enumerate() {
                        s.v[i * keys + position] = *value;
                    }
                }
                linear(&s.q, rows, head, &s.k, keys, &mut s.scores);
                for (i, row) in s.scores.chunks_exact_mut(keys).take(rows).enumerate() {
                    let (from, to) = if layer.global { (0, keys) } else { (i.saturating_sub(reach), (i + reach + 1).min(keys)) };
                    row[..from].fill(0.0);
                    row[to..].fill(0.0);
                    kernel::softmax(&mut row[from..to]);
                }
                linear(&s.scores, rows, keys, &s.v, head, &mut s.head_out);
                for (mixed, out) in s.mixed.chunks_exact_mut(h).zip(s.head_out.chunks_exact(head)).take(rows) {
                    mixed[hd * head..(hd + 1) * head].copy_from_slice(out);
                }
            }
            self.product(layer, 1, &layer.attn_out, &s.mixed, rows, h, h, &mut s.out);
            for (x, o) in s.x[..rows * h].iter_mut().zip(&s.out[..rows * h]) {
                *x += o;
            }

            // Feed-forward: one half of the wide layer gates the other.
            layer_norm(&s.x[..rows * h], h, &layer.mlp_norm, eps, &mut s.normed[..rows * h]);
            self.product(layer, 2, &layer.mlp_in, &s.normed, rows, h, 2 * wide, &mut s.wide);
            for (row, gated) in s.wide.chunks_exact(2 * wide).take(rows).zip(s.gated.chunks_exact_mut(wide)) {
                let (input, gate) = row.split_at(wide);
                kernel::gated_silu(input, gate, gated);
            }
            self.product(layer, 3, &layer.mlp_out, &s.gated, rows, wide, h, &mut s.out);
            for (x, o) in s.x[..rows * h].iter_mut().zip(&s.out[..rows * h]) {
                *x += o;
            }
        }

        let mut vector = vec![0.0f32; h];
        layer_norm(&s.x[..h], h, &self.final_norm, eps, &mut vector);
        let length = vector.iter().map(|v| v * v).sum::<f32>().sqrt();
        if length > 0.0 {
            for v in &mut vector {
                *v /= length;
            }
        }
        Ok(vector)
    }
}

#[cfg(test)]
mod tests {
    use super::kernel::{self, Quantized};

    /// Numbers in -1..1 that are the same on every run.
    fn numbers(count: usize, seed: u64) -> Vec<f32> {
        let mut state = seed;
        (0..count)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((state >> 40) as f32 / (1u64 << 23) as f32) - 1.0
            })
            .collect()
    }

    fn bf16(values: &[f32]) -> Vec<u8> {
        values.iter().flat_map(|v| ((v.to_bits() >> 16) as u16).to_le_bytes()).collect()
    }

    #[test]
    fn eight_bit_products_are_the_same_with_and_without_the_cpu_path() {
        for (rows, inputs, outputs) in [(1, 32, 4), (2, 64, 12), (5, 384, 20), (7, 96, 8)] {
            let w = Quantized::from_bf16(&bf16(&numbers(inputs * outputs, 7)), inputs, outputs);
            let a = numbers(rows * inputs, 11);
            let mut fast = vec![0f32; rows * outputs];
            let mut plain = vec![1f32; rows * outputs];
            kernel::linear_q_with(&a, rows, &w, &mut fast, true);
            kernel::linear_q_with(&a, rows, &w, &mut plain, false);
            assert_eq!(
                fast.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
                plain.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
                "{rows} rows of {inputs} into {outputs}"
            );
        }
    }

    #[test]
    fn eight_bit_products_are_close_to_the_exact_ones() {
        let (rows, inputs, outputs) = (5, 384, 20);
        let weights = bf16(&numbers(inputs * outputs, 3));
        let w = Quantized::from_bf16(&weights, inputs, outputs);
        let mut a = numbers(rows * inputs, 5);
        // A row of nothing gives nothing.
        a[2 * inputs..3 * inputs].fill(0.0);
        let mut rounded = vec![0f32; rows * outputs];
        let mut exact = vec![0f32; rows * outputs];
        kernel::linear_q(&a, rows, &w, &mut rounded);
        kernel::linear_bf16(&a, rows, inputs, &weights, outputs, &mut exact);
        assert!(rounded[2 * outputs..3 * outputs].iter().all(|v| *v == 0.0));
        let length = exact.iter().map(|v| v * v).sum::<f32>().sqrt();
        let apart = rounded.iter().zip(&exact).map(|(r, e)| (r - e) * (r - e)).sum::<f32>().sqrt();
        assert!(length > 1.0 && apart < length * 0.02, "{apart} apart on a length of {length}");
    }
}
