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
            ($dot:ident, $linear:ident, $W:ty, $wide:ident, $one:ident) => {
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
                let whole = inputs & !7;
                let mut first = 0;
                while first < outputs {
                    let end = (first + panel).min(outputs);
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
                    first = end;
                }
            }
        }

            };
        }

        products!(dot, linear, f32, wide_f32, one_f32);
        products!(dot_bf16, linear_bf16, u16, wide_bf16, one_bf16);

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
    /// The model in `dir` (`config.json`, `model.safetensors`).
    pub fn open(dir: &std::path::Path) -> Result<Encoder, String> {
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
        let mut layers = Vec::with_capacity(config.num_hidden_layers);
        for i in 0..config.num_hidden_layers {
            layers.push(Layer {
                attn_norm: if i == 0 { None } else { Some(load(&format!("layers.{i}.attn_norm.weight"), &[h])?) },
                wqkv: place(&format!("layers.{i}.attn.Wqkv.weight"), &[3 * h, h])?,
                attn_out: place(&format!("layers.{i}.attn.Wo.weight"), &[h, h])?,
                mlp_norm: load(&format!("layers.{i}.mlp_norm.weight"), &[h])?,
                mlp_in: place(&format!("layers.{i}.mlp.Wi.weight"), &[2 * wide, h])?,
                mlp_out: place(&format!("layers.{i}.mlp.Wo.weight"), &[h, wide])?,
                global: i % config.global_attn_every_n_layers == 0,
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
        let last = self.layers.len() - 1;

        for (index, layer) in self.layers.iter().enumerate() {
            // Only the first token's row leaves the last layer, so its
            // attention and feed-forward are computed for that row alone.
            let rows = if index == last { 1 } else { t };

            // Attention.
            let input: &[f32] = match &layer.attn_norm {
                Some(weight) => {
                    layer_norm(&s.x, h, weight, eps, &mut s.normed);
                    &s.normed
                }
                None => &s.x,
            };
            linear_bf16(input, t, h, &self.file[layer.wqkv.clone()], 3 * h, &mut s.qkv);
            // cos and sin of every position's angle, one head's worth.
            let frequencies = if layer.global { &self.global_frequencies } else { &self.local_frequencies };
            for (position, row) in s.rotary.chunks_exact_mut(head).enumerate() {
                for (i, f) in frequencies.iter().enumerate() {
                    let (sin, cos) = (position as f32 * f).sin_cos();
                    row[i] = cos;
                    row[head / 2 + i] = sin;
                }
            }
            for (position, row) in s.qkv.chunks_exact_mut(3 * h).enumerate() {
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
                for (position, row) in s.qkv.chunks_exact(3 * h).enumerate() {
                    for (to, from) in s.q[position * head..(position + 1) * head].iter_mut().zip(&row[hd * head..]) {
                        *to = from * scale;
                    }
                    s.k[position * head..(position + 1) * head].copy_from_slice(&row[h + hd * head..h + (hd + 1) * head]);
                    for (i, value) in row[2 * h + hd * head..2 * h + (hd + 1) * head].iter().enumerate() {
                        s.v[i * t + position] = *value;
                    }
                }
                linear(&s.q, rows, head, &s.k, t, &mut s.scores);
                for (i, row) in s.scores.chunks_exact_mut(t).take(rows).enumerate() {
                    let (from, to) = if layer.global { (0, t) } else { (i.saturating_sub(reach), (i + reach + 1).min(t)) };
                    row[..from].fill(0.0);
                    row[to..].fill(0.0);
                    kernel::softmax(&mut row[from..to]);
                }
                linear(&s.scores, rows, t, &s.v, head, &mut s.head_out);
                for (mixed, out) in s.mixed.chunks_exact_mut(h).zip(s.head_out.chunks_exact(head)).take(rows) {
                    mixed[hd * head..(hd + 1) * head].copy_from_slice(out);
                }
            }
            linear_bf16(&s.mixed, rows, h, &self.file[layer.attn_out.clone()], h, &mut s.out);
            for (x, o) in s.x[..rows * h].iter_mut().zip(&s.out[..rows * h]) {
                *x += o;
            }

            // Feed-forward: one half of the wide layer gates the other.
            layer_norm(&s.x[..rows * h], h, &layer.mlp_norm, eps, &mut s.normed[..rows * h]);
            linear_bf16(&s.normed, rows, h, &self.file[layer.mlp_in.clone()], 2 * wide, &mut s.wide);
            for (row, gated) in s.wide.chunks_exact(2 * wide).take(rows).zip(s.gated.chunks_exact_mut(wide)) {
                let (input, gate) = row.split_at(wide);
                kernel::gated_silu(input, gate, gated);
            }
            linear_bf16(&s.gated, rows, wide, &self.file[layer.mlp_out.clone()], h, &mut s.out);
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
