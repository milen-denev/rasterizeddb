//! Phase 0 of the search_text plan: does the engine's own forward pass
//! reproduce the model card's published similarities, and what does a text
//! cost on this CPU?
//!
//!     semantic_spike <model dir> [threads]

#[path = "../../../rasterizeddb_core/src/core/semantic/bpe.rs"]
mod bpe;
#[path = "../../../rasterizeddb_core/src/core/semantic/encoder.rs"]
mod encoder;

use std::time::Instant;

/// CPU seconds this thread has used: a busy box stretches wall time.
fn cpu() -> f64 {
    let mut t = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    t.tv_sec as f64 + t.tv_nsec as f64 * 1e-9
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn main() {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).expect("model dir"));
    let threads: usize = std::env::args().nth(2).map_or(1, |t| t.parse().unwrap());
    let started = Instant::now();
    let bpe = bpe::Bpe::from_json(&std::fs::read(dir.join("tokenizer.json")).unwrap()).unwrap();
    println!("tokenizer loaded in {:?}", started.elapsed());
    let started = Instant::now();
    // SPIKE_EXACT=1: every product in f32, as the weights are stored.
    let model = encoder::Encoder::open_with(&dir, std::env::var("SPIKE_EXACT").is_ok()).unwrap();
    println!("rounded weights: {:?} bytes", model.rounded());
    println!("model loaded in {:?}", started.elapsed());
    let mut scratch = encoder::Scratch::default();
    let embed = |text: &str, scratch: &mut encoder::Scratch| model.embed(&bpe.encode(text, 8192), scratch).unwrap();

    // The model card's example and the similarities it prints.
    let queries = ["What is the tallest mountain in Japan?", "Wer hat das Lied Achy Breaky Heart geschrieben?", "ドイツの首都はどこですか？"];
    let passages = [
        "富士山は、静岡県と山梨県にまたがる活火山で、標高3776.12 mで日本最高峰の独立峰である。",
        "Achy Breaky Heart is a country song written by Don Von Tress. Originally titled Don't Tell My Heart and performed by The Marcy Brothers in 1991.",
        "Berlin ist die Hauptstadt und ein Land der Bundesrepublik Deutschland. Die Stadt ist mit rund 3,7 Millionen Einwohnern die bevölkerungsreichste Kommune Deutschlands.",
    ];
    let expected = [[0.8869f32, 0.6658, 0.7213], [0.6792, 0.9577, 0.6420], [0.7534, 0.6771, 0.9112]];
    let q: Vec<_> = queries.iter().map(|t| embed(t, &mut scratch)).collect();
    let p: Vec<_> = passages.iter().map(|t| embed(t, &mut scratch)).collect();
    let mut worst = 0f32;
    for i in 0..3 {
        for j in 0..3 {
            let got = dot(&q[i], &p[j]);
            worst = worst.max((got - expected[i][j]).abs());
            print!("{got:.4} ({:.4})  ", expected[i][j]);
        }
        println!();
    }
    println!("largest difference from the model card: {worst:.4}");
    println!("token ids of query 0: {:?}", bpe.encode(queries[0], 8192));

    // Meaning without shared words.
    let documents = [
        "The Dark Knight: a vigilante in a cape fights organised crime in Gotham City.",
        "Chocolate cake recipe with butter, sugar, eggs and cocoa.",
        "Stainless steel vacuum flask, keeps drinks hot for twelve hours.",
        "Quarterly revenue grew eight percent on strong cloud sales.",
        "Лек автомобил с дизелов двигател и автоматична скоростна кутия.",
    ];
    let vectors: Vec<_> = documents.iter().map(|t| embed(t, &mut scratch)).collect();
    for query in ["batman movie", "something to keep coffee warm", "dessert baking", "car with automatic transmission", "company earnings"] {
        let v = embed(query, &mut scratch);
        let mut ranked: Vec<(f32, usize)> = vectors.iter().enumerate().map(|(i, d)| (dot(&v, d), i)).collect();
        ranked.sort_by(|a, b| b.0.total_cmp(&a.0));
        println!("{query:35} -> {:.3} {}   (next {:.3})", ranked[0].0, &documents[ranked[0].1].chars().take(40).collect::<String>(), ranked[1].0);
    }

    let word = "The quick brown fox jumps over the lazy dog near the river bank while seven wizards quietly judge. ";
    // Rounding experiment: the vectors of real-length texts, printed for a
    // second run to compare with.
    if let Ok(path) = std::env::var("VECTORS_OUT") {
        let mut texts: Vec<String> = documents.iter().map(|d| d.to_string()).collect();
        texts.extend(queries.iter().map(|q| q.to_string()));
        for n in [3usize, 9, 20] {
            texts.push(word.repeat(n));
            texts.push(format!("{} {}", passages[1].repeat(n), documents[n % 5]));
        }
        let mut out = String::new();
        for t in &texts {
            let ids = bpe.encode(t, 256);
            let v = model.embed(&ids, &mut scratch).unwrap();
            out.push_str(&v.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(" "));
            out.push('\n');
        }
        std::fs::write(path, out).unwrap();
        return;
    }

    // Cost by length.
    for tokens in [8usize, 16, 32, 64, 128, 256, 512] {
        let text: String = word.repeat(tokens / 8 + 2);
        let ids: Vec<u32> = bpe.encode(&text, tokens);
        assert_eq!(ids.len(), tokens);
        let runs = (2048 / tokens).clamp(3, 64);
        let started = Instant::now();
        let cpu_started = cpu();
        for _ in 0..runs {
            std::hint::black_box(model.embed(&ids, &mut scratch).unwrap());
        }
        let cpu_one = (cpu() - cpu_started) * 1000.0 / runs as f64;
        let one = started.elapsed().as_secs_f64() * 1000.0 / runs as f64;
        // The same work on `threads` threads at once.
        let started = Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    let mut scratch = encoder::Scratch::default();
                    for _ in 0..runs {
                        std::hint::black_box(model.embed(&ids, &mut scratch).unwrap());
                    }
                });
            }
        });
        let all = started.elapsed().as_secs_f64();
        println!("{tokens:5} tokens: {one:8.2} ms wall, {cpu_one:8.2} ms cpu on one thread; {threads} threads: {:8.1} texts/s", (threads * runs) as f64 / all);
    }
    let started = Instant::now();
    let long = word.repeat(2000);
    let n = bpe.encode_plain(&long).len();
    println!("tokenizer: {} tokens in {:?}", n, started.elapsed());
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines().filter(|l| l.starts_with("VmRSS") || l.starts_with("RssAnon") || l.starts_with("RssFile")) {
        println!("{line}");
    }
}
