// One syscall pair per request vs one per batch. Std only.
// Build: rustc -O echo.rs
// Run:   ./echo 1     (one request per write, wait for its reply)
//        ./echo 16    (16 requests per write)
//        ./echo 64
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Instant;

const FRAME: usize = 64;

fn serve(mut s: TcpStream) {
    s.set_nodelay(true).unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    let mut have = 0;
    loop {
        let n = match s.read(&mut buf[have..]) { Ok(0) | Err(_) => return, Ok(n) => n };
        have += n;
        // Answer every complete request already in the buffer with ONE write.
        let whole = have / FRAME * FRAME;
        if whole > 0 {
            if s.write_all(&buf[..whole]).is_err() { return; }
            buf.copy_within(whole..have, 0);
            have -= whole;
        }
    }
}

fn main() {
    let depth: usize = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(1);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || for s in listener.incoming() { let s = s.unwrap(); std::thread::spawn(|| serve(s)); });

    let mut c = TcpStream::connect(addr).unwrap();
    c.set_nodelay(true).unwrap();
    let batch = vec![7u8; FRAME * depth];
    let mut reply = vec![0u8; FRAME * depth];
    let total = 400_000 / depth * depth;
    let t = Instant::now();
    for _ in 0..total / depth {
        c.write_all(&batch).unwrap();   // depth requests, one write
        c.read_exact(&mut reply).unwrap();
    }
    let secs = t.elapsed().as_secs_f64();
    println!("depth {depth:>3}: {:>9.0} requests/s", total as f64 / secs);
}
