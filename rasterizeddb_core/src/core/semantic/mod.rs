//! The meaning of a text as a vector: what a `search_text` column declared
//! `semantic` is searched by (`core::search`).
//!
//! One model ships with the engine and is the only one it runs:
//! [`MODEL_ID`], an Apache-2.0 multilingual encoder of 97 million weights
//! that writes a text as [`DIMS`] numbers of length one. Two texts that mean
//! the same lie close (their dot product is near 1), in whichever of its
//! languages each is written. The engine reads the model's two files itself
//! ([`bpe`], [`encoder`]) and runs it on the CPU: no service, no other crate.
//!
//! # Where the files are
//!
//! `model.safetensors`, `tokenizer.json` and `config.json`, in the first of:
//! the directory given with `--semantic-model-dir` ([`set_model_dir`]), the
//! environment's `RDB_SEMANTIC_MODEL_DIR`, `share/rasterizeddb/model` beside
//! the binary's directory, `model` in it, `/usr/share/rasterizeddb/model`.
//! The files are checked against the hashes of the release's model
//! ([`MODEL_SHA256`], [`TOKENIZER_SHA256`]) before they are used: a vector
//! from other weights does not compare with the stored ones.
//!
//! Nothing is read until a statement needs a vector. A server without the
//! files runs as before, and a semantic column on it answers by its words.
//!
//! # Cost
//!
//! Loaded, the model's weights are the mapped file's own pages (195 MB of
//! file, of which the layers' 57 MB and the rows of the tokens seen are
//! resident, and which the system takes back when memory is short); the
//! tokenizer's tables are about 15 MB of the process's own. A text costs its
//! tokens, about 28 million multiply-adds each: measured on one AVX2 desktop
//! core, one to two milliseconds a token, so a query of eight tokens some
//! 10 ms (once: query vectors are kept) and a paragraph of 256 tokens about
//! half a second. At most [`threads`] texts are embedded at once; a text
//! longer than [`CHUNK_TOKENS`] is read in pieces whose vectors are
//! averaged, up to [`MAX_CHUNKS`] of them.

pub mod bpe;
pub mod encoder;
pub mod pending;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use parking_lot::{Condvar, Mutex, RwLock};

pub const MODEL_ID: &str = "granite-embedding-97m-multilingual-r2";
pub const DIMS: usize = 384;
pub const MODEL_SHA256: &str = "f3ea88b230492811046145513710e76b4cc8c2ad49e8708da0e7247e548903be";
pub const TOKENIZER_SHA256: &str = "4f2842d568e2724370aec203652a42ac783c7937f8347a1a2cc7506d71f1582f";

/// Tokens one pass reads, the model's start and end tokens among them.
pub const CHUNK_TOKENS: usize = 256;
/// Pieces of one text that are read; what is past them is not embedded
/// (its words are still indexed).
pub const MAX_CHUNKS: usize = 16;
/// Tokens of a query that are read.
pub const QUERY_TOKENS: usize = 128;

/// Query vectors kept.
const CACHED_QUERIES: usize = 512;

static ENABLED: AtomicBool = AtomicBool::new(true);
static THREADS: AtomicUsize = AtomicUsize::new(0);
static EXACT: AtomicBool = AtomicBool::new(false);
/// Texts embedded and the microseconds they took, for `SHOW`.
pub static EMBEDDED: AtomicU64 = AtomicU64::new(0);
pub static EMBED_MICROS: AtomicU64 = AtomicU64::new(0);

/// `semantic.enabled`: off, nothing is embedded (a write leaves the vector
/// NULL for later, a search answers by its words).
pub fn enabled() -> bool {
    cfg!(feature = "semantic") && ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
    if on {
        pending::wake();
    }
}

/// Texts embedded at once: `semantic.threads`, by default half the cores.
pub fn threads() -> usize {
    match THREADS.load(Ordering::Relaxed) {
        0 => (std::thread::available_parallelism().map_or(2, |n| n.get()) / 2).max(1),
        n => n,
    }
}

pub fn set_threads(n: usize) {
    THREADS.store(n, Ordering::Relaxed);
}

/// `semantic.exact`: every product of the model in `f32`, as the model was
/// published. Off (the default) the large products are made from eight-bit
/// numbers, which is nearly twice as fast and moves a vector by about a
/// thousandth of its length.
pub fn exact() -> bool {
    EXACT.load(Ordering::Relaxed)
}

/// Changing it drops the loaded model and the kept query vectors: the next
/// text loads the model the other way.
pub fn set_exact(on: bool) {
    if EXACT.swap(on, Ordering::Relaxed) != on {
        *loaded().lock() = None;
        queries().lock().clear();
        crate::core::search::query::vectors_changed();
    }
}

fn model_dir() -> &'static RwLock<Option<PathBuf>> {
    static DIR: RwLock<Option<PathBuf>> = RwLock::new(None);
    &DIR
}

/// `--semantic-model-dir`.
pub fn set_model_dir(dir: &Path) {
    *model_dir().write() = Some(dir.to_path_buf());
    // A load that failed for want of the files is tried again.
    *loaded().lock() = None;
}

fn candidates() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Some(dir) = model_dir().read().clone() {
        out.push(dir);
        return out;
    }
    if let Some(dir) = std::env::var_os("RDB_SEMANTIC_MODEL_DIR") {
        out.push(PathBuf::from(dir));
        return out;
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(bin) = exe.parent()
    {
        if let Some(prefix) = bin.parent() {
            out.push(prefix.join("share").join("rasterizeddb").join("model"));
        }
        out.push(bin.join("model"));
    }
    out.push(PathBuf::from("/usr/share/rasterizeddb/model"));
    out
}

struct Model {
    bpe: bpe::Bpe,
    encoder: encoder::Encoder,
}

type Loaded = Option<Result<Arc<Model>, String>>;

fn loaded() -> &'static Mutex<Loaded> {
    static MODEL: Mutex<Loaded> = Mutex::new(None);
    &MODEL
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn checked(path: &Path, expected: &str) -> Result<Vec<u8>, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("reading {}: {e}", path.display()))?;
    let found = hex(&crate::core::fips::sha256(&bytes));
    if found != expected {
        return Err(format!(
            "{} is not the file of the model this release runs ({MODEL_ID}): its SHA-256 is {found}, not {expected}",
            path.display()
        ));
    }
    Ok(bytes)
}

fn load() -> Result<Arc<Model>, String> {
    let tried = candidates();
    let Some(dir) = tried.iter().find(|d| d.join("model.safetensors").is_file()) else {
        let places: Vec<String> = tried.iter().map(|d| d.display().to_string()).collect();
        return Err(format!(
            "the semantic model's files were not found (looked in {}); install them or start the server with --semantic-model-dir",
            places.join(", ")
        ));
    };
    let started = std::time::Instant::now();
    let tokenizer = checked(&dir.join("tokenizer.json"), TOKENIZER_SHA256)?;
    // The weights are hashed from the file and then mapped by the encoder.
    {
        let path = dir.join("model.safetensors");
        let file = std::fs::File::open(&path).map_err(|e| format!("opening {}: {e}", path.display()))?;
        let map = unsafe { memmap2::Mmap::map(&file) }.map_err(|e| format!("mapping {}: {e}", path.display()))?;
        let found = hex(&crate::core::fips::sha256(&map));
        if found != MODEL_SHA256 {
            return Err(format!(
                "{} is not the file of the model this release runs ({MODEL_ID}): its SHA-256 is {found}, not {MODEL_SHA256}",
                path.display()
            ));
        }
    }
    let bpe = bpe::Bpe::from_json(&tokenizer)?;
    let exact = exact();
    let encoder = encoder::Encoder::open_with(dir, exact)?;
    if encoder.dimensions() != DIMS {
        return Err(format!("the model in {} writes {} numbers, not {DIMS}", dir.display(), encoder.dimensions()));
    }
    log::info!(
        "semantic model {MODEL_ID} loaded from {} in {:?} ({})",
        dir.display(),
        started.elapsed(),
        if exact { "exact products" } else { "eight-bit products" }
    );
    Ok(Arc::new(Model { bpe, encoder }))
}

fn model() -> Result<Arc<Model>, String> {
    if !enabled() {
        return Err("semantic search is turned off (semantic.enabled)".to_string());
    }
    let mut held = loaded().lock();
    if let Some(result) = held.as_ref() {
        return result.clone();
    }
    let result = load();
    if let Err(reason) = &result {
        log::warn!("semantic search is unavailable: {reason}");
    }
    *held = Some(result.clone());
    result
}

/// Whether a text can be embedded now: the feature is on and the model's
/// files load. The first call loads them.
pub fn available() -> bool {
    model().is_ok()
}

/// Why not, when [`available`] is false.
pub fn unavailable_reason() -> Option<String> {
    model().err()
}

/// Whether the model is in memory.
pub fn is_loaded() -> bool {
    matches!(loaded().lock().as_ref(), Some(Ok(_)))
}

/// At most [`threads`] passes at once.
struct Gate {
    running: Mutex<usize>,
    freed: Condvar,
}

fn gate() -> &'static Gate {
    static GATE: Gate = Gate { running: Mutex::new(0), freed: Condvar::new() };
    &GATE
}

struct Pass;

impl Pass {
    fn enter() -> Pass {
        let gate = gate();
        let mut running = gate.running.lock();
        while *running >= threads() {
            gate.freed.wait(&mut running);
        }
        *running += 1;
        Pass
    }
}

impl Drop for Pass {
    fn drop(&mut self) {
        *gate().running.lock() -= 1;
        gate().freed.notify_one();
    }
}

thread_local! {
    static SCRATCH: std::cell::RefCell<encoder::Scratch> = std::cell::RefCell::new(encoder::Scratch::default());
}

/// Runs `work`, telling a multi-threaded runtime that this thread is busy
/// for a while so its other tasks move to another.
fn heavy<T>(work: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => tokio::task::block_in_place(work),
        _ => work(),
    }
}

fn pass(model: &Model, ids: &[u32]) -> Result<Vec<f32>, String> {
    let _pass = Pass::enter();
    let started = std::time::Instant::now();
    let vector = SCRATCH.with(|scratch| model.encoder.embed(ids, &mut scratch.borrow_mut()))?;
    EMBEDDED.fetch_add(1, Ordering::Relaxed);
    EMBED_MICROS.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
    Ok(vector)
}

fn normalise(v: &mut [f32]) {
    let length = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if length > 0.0 {
        for x in v.iter_mut() {
            *x /= length;
        }
    }
}

type QueryCache = Mutex<Vec<(String, Arc<Vec<f32>>)>>;

fn queries() -> &'static QueryCache {
    static CACHE: QueryCache = Mutex::new(Vec::new());
    &CACHE
}

/// The vectors tests give texts of their own ([`give_query`]).
#[cfg(test)]
static GIVEN: Mutex<Vec<(String, Vec<f32>)>> = Mutex::new(Vec::new());

/// Makes `vector` the vector of `text`, for this process: a test of what a
/// search does with vectors needs no model to make them.
#[cfg(test)]
pub(crate) fn give_query(text: &str, vector: Vec<f32>) {
    let mut given = GIVEN.lock();
    given.retain(|(t, _)| t != text);
    given.push((text.to_string(), vector));
}

/// The vector of a search box's text. Kept: the next page and the next
/// keystroke's repeat ask again.
pub fn embed_query(text: &str) -> Result<Vec<f32>, String> {
    let text = text.trim();
    #[cfg(test)]
    if let Some((_, vector)) = GIVEN.lock().iter().find(|(t, _)| t == text) {
        return Ok(vector.clone());
    }
    {
        let mut cache = queries().lock();
        if let Some(at) = cache.iter().position(|(t, _)| t == text) {
            let entry = cache.remove(at);
            let hit = entry.1.clone();
            cache.push(entry);
            return Ok(hit.as_ref().clone());
        }
    }
    let model = model()?;
    let vector = heavy(|| pass(&model, &model.bpe.encode(text, QUERY_TOKENS)))?;
    let mut cache = queries().lock();
    if cache.len() >= CACHED_QUERIES {
        cache.remove(0);
    }
    cache.push((text.to_string(), Arc::new(vector.clone())));
    Ok(vector)
}

/// The vector of a stored text: of its one pass, or the mean of its
/// pieces', at length one. `None` for a text with nothing to read.
pub fn embed_document(text: &str) -> Result<Option<Vec<f32>>, String> {
    if text.trim().is_empty() {
        return Ok(None);
    }
    let model = model()?;
    heavy(|| {
        let ids = model.bpe.encode_plain(text);
        if ids.is_empty() {
            return Ok(None);
        }
        let body = CHUNK_TOKENS - 2;
        let mut sum = vec![0f32; DIMS];
        let mut framed = Vec::with_capacity(CHUNK_TOKENS);
        for chunk in ids.chunks(body).take(MAX_CHUNKS) {
            framed.clear();
            framed.push(model.bpe.start);
            framed.extend_from_slice(chunk);
            framed.push(model.bpe.end);
            let vector = pass(&model, &framed)?;
            for (s, x) in sum.iter_mut().zip(&vector) {
                *s += x;
            }
        }
        normalise(&mut sum);
        Ok(Some(sum))
    })
}

/// A vector as the `vector` type's text: `[0.1,0.2,…]`.
pub fn vector_text(vector: &[f32]) -> String {
    let mut out = String::with_capacity(vector.len() * 12 + 2);
    out.push('[');
    for (i, x) in vector.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&x.to_string());
    }
    out.push(']');
    out
}
