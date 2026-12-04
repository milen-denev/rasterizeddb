//! A measurement, not a check: the recall and the time of the approximate
//! vector index against the exact scan, over clustered synthetic
//! embeddings. Run by hand, in release:
//!
//! `VEC_N=100000 VEC_D=128 cargo test --release -p rasterizeddb_core --lib
//!  vector_recall -- --ignored --nocapture`

use super::feature_round_tests::{column, db, ok};
use super::owner_tests::session;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn unit(&mut self) -> f64 {
        ((self.next() >> 11) as f64 + 1.0) / ((1u64 << 53) as f64 + 2.0)
    }
    fn gauss(&mut self) -> f32 {
        let (u, v) = (self.unit(), self.unit());
        ((-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()) as f32
    }
}

fn env(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn literal(v: &[f32]) -> String {
    let cells: Vec<String> = v.iter().map(|x| format!("{x}")).collect();
    format!("'[{}]'", cells.join(","))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: run by hand with --ignored --nocapture, in release"]
async fn vector_recall_measurement() {
    let (n, d, queries, k) = (env("VEC_N", 20_000), env("VEC_D", 64), env("VEC_Q", 40), env("VEC_K", 10));
    let normalise = env("VEC_NORMALISE", 1) == 1;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, &format!("CREATE TABLE emb (id INT PRIMARY KEY, v vector({d}))")).await;

    // A mixture: centres drawn wide, points close around one of them.
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let noise = env("VEC_NOISE", 35) as f32 / 100.0;
    let centres: Vec<Vec<f32>> = (0..env("VEC_CENTRES", (n / 100).max(8))).map(|_| (0..d).map(|_| rng.gauss()).collect()).collect();
    let point = |rng: &mut Rng| {
        let c = &centres[(rng.next() % centres.len() as u64) as usize];
        let mut v: Vec<f32> = c.iter().map(|x| x + noise * rng.gauss()).collect();
        if normalise {
            let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-9);
            v.iter_mut().for_each(|x| *x /= norm);
        }
        v
    };
    let started = std::time::Instant::now();
    let mut id = 0usize;
    while id < n {
        let batch: Vec<String> = (id..(id + 200).min(n)).map(|i| format!("({i}, {})", literal(&point(&mut rng)))).collect();
        id += batch.len();
        ok(&db, &mut s, &format!("INSERT INTO emb (id, v) VALUES {}", batch.join(", "))).await;
    }
    println!("loaded {n} x {d} ({} centres, noise {noise}) in {:.1?}", centres.len(), started.elapsed());
    let probes: Vec<Vec<f32>> = (0..queries).map(|_| point(&mut rng)).collect();

    for (op, class) in [("<->", "vector_l2_ops"), ("<=>", "vector_cosine_ops")] {
        let sql = |p: &Vec<f32>| format!("SELECT id FROM emb ORDER BY v {op} {} LIMIT {k}", literal(p));
        let at = std::time::Instant::now();
        let mut exact = Vec::new();
        for p in &probes {
            exact.push(column(&ok(&db, &mut s, &sql(p)).await));
        }
        let exact_ms = at.elapsed().as_secs_f64() * 1000.0 / queries as f64;

        let at = std::time::Instant::now();
        ok(&db, &mut s, &format!("CREATE INDEX emb_ann ON emb USING hnsw (v {class})")).await;
        // The build goes on behind the statement: wait for it.
        {
            let t = db.table_for_tests("emb").expect("the table");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
            while t.indexes().unwrap().is_some_and(|ix| !ix.is_ready()) {
                assert!(std::time::Instant::now() < deadline, "the index build never finished");
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        let _ = ok(&db, &mut s, &sql(&probes[0])).await;
        let build = at.elapsed();
        let at = std::time::Instant::now();
        let mut hits = 0usize;
        let mut first = 0usize;
        for (p, truth) in probes.iter().zip(&exact) {
            let got = column(&ok(&db, &mut s, &sql(p)).await);
            hits += got.iter().filter(|id| truth.contains(id)).count();
            first += usize::from(got.first() == truth.first());
        }
        let ann_ms = at.elapsed().as_secs_f64() * 1000.0 / queries as f64;
        println!(
            "{op}: recall@{k} {:.3}, nearest found {:.3}; exact {exact_ms:.1} ms/query, indexed {ann_ms:.1} ms/query; index built and first read in {build:.1?}",
            hits as f64 / (queries * k) as f64,
            first as f64 / queries as f64,
        );
        ok(&db, &mut s, "DROP INDEX emb_ann").await;
    }
}
