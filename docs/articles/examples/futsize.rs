// A future is as big as its biggest await. Build: rustc -O --edition 2024 futsize.rs
use std::mem::size_of_val;

async fn rare_ddl() -> u64 {
    let scratch = [0u8; 16 * 1024];          // a big local held across an await
    std::future::ready(()).await;
    scratch.iter().map(|b| *b as u64).sum()
}

async fn hot_point_read(key: u64) -> u64 {
    std::future::ready(()).await;
    key + 1
}

// Every statement pays for the rare branch: its future is stored inline.
async fn execute_inline(kind: u8, key: u64) -> u64 {
    match kind {
        0 => hot_point_read(key).await,
        _ => rare_ddl().await,
    }
}

// The rare branch lives on the heap, allocated only when it runs.
async fn execute_boxed(kind: u8, key: u64) -> u64 {
    match kind {
        0 => hot_point_read(key).await,
        _ => Box::pin(rare_ddl()).await,
    }
}

fn main() {
    println!("hot_point_read  {:>6} bytes", size_of_val(&hot_point_read(1)));
    println!("rare_ddl        {:>6} bytes", size_of_val(&rare_ddl()));
    println!("execute_inline  {:>6} bytes", size_of_val(&execute_inline(0, 1)));
    println!("execute_boxed   {:>6} bytes", size_of_val(&execute_boxed(0, 1)));
}
