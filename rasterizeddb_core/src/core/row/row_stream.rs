//! A plain read's rows on their way to the client while the scan still runs.
//!
//! A result was gathered whole, joined into one buffer, and only then
//! encoded and sent: a client reading a 2 GB table waited for all of it, and
//! the server held it (twice, as it was joined). A scan whose rows need
//! nothing more done to them than each by itself (no sort, limit,
//! `DISTINCT`, window or lock) hands them over a chunk at a time instead. A
//! computed column is each row's own: the chunk's rows are finished
//! ([`Finish`]) by the worker that hands it over.
//!
//! The front end makes a [`RowStream`] for one statement, puts it in scope
//! around the executor's call, and sends what arrives. The executor claims
//! it for that statement's own read (never for one the statement makes on
//! the way) and arms it for the scan. What the scan does not hand over comes
//! back in the answer as before, so every result has the same rows whether
//! or not any of it was streamed.
//!
//! Nothing is handed over until the scan has gathered [`threshold`] bytes:
//! a smaller result goes out as it always did, and an error met before then
//! reaches the client with no rows ahead of it.
//!
//! A scan holds its table's compaction gate, and a compaction waiting for
//! the gate holds up every reader behind it, so a client reading slowly must
//! not keep a scan under way. A chunk the client has not made room for in
//! [`STALL`], or that a compaction is waiting behind, ends the streaming:
//! the rest goes to a file, sent when the scan is over ([`Rest`]), or is
//! gathered in memory, as all of it was before, where there is none. The
//! answer's rows are sent after those: once a chunk is kept for the answer,
//! all after it are.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::{RwLock, mpsc};

/// A worker hands its rows over once it holds this much.
pub(crate) const CHUNK: usize = 256 * 1024;

/// Chunks on their way at a time: what a streamed result holds in memory,
/// beside what each worker is filling.
const CHUNKS_AHEAD: usize = 8;

/// How long a chunk waits for the client before the scan stops waiting.
const STALL: Duration = Duration::from_secs(1);

/// How often a waiting chunk looks whether a compaction waits behind it.
const LOOK: Duration = Duration::from_millis(25);

static THRESHOLD: AtomicU64 = AtomicU64::new(4 * 1024 * 1024);

/// How many bytes of rows a scan gathers before it hands any over.
pub fn threshold() -> u64 {
    THRESHOLD.load(Ordering::Relaxed)
}

/// For tests.
pub fn set_threshold(bytes: u64) {
    THRESHOLD.store(bytes, Ordering::Relaxed);
}

/// Which read of the statement may take the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Statement {
    /// The one with this text.
    Text(String),
    /// The learned parse the statement runs from.
    Learned,
}

/// What became of a chunk ([`RowStream::offer`]).
pub(crate) enum Offered {
    Sent,
    /// Not taken: the scan keeps it, and its rows go in the answer.
    Kept(Vec<u8>),
    /// Nobody reads the result any more.
    Gone,
}

/// Makes a chunk of rows as scanned into the client's: computed columns in,
/// columns only the scan read out.
pub(crate) type Finish = Box<dyn Fn(&[u8]) -> Result<Vec<u8>, String> + Send + Sync>;

/// Takes a chunk the client is not waited for with; `false`, not this one.
pub(crate) type Rest = Box<dyn Fn(&[u8]) -> bool + Send + Sync>;

/// See the module docs.
pub struct RowStream {
    statement: Statement,
    claimed: AtomicBool,
    armed: AtomicBool,
    /// Its rows are the client's only as a shape leaves them
    /// (`row::shaped`): a scan with no shape in hand may not stream them.
    needs_shape: AtomicBool,
    /// The compaction gates its scans hold: one, or one for each partition
    /// being read.
    gates: Mutex<Vec<Arc<RwLock<()>>>>,
    /// What is left to do to each row. The rows a chunk is kept with, and
    /// those of the answer, are as scanned: the executor finishes them.
    finish: OnceLock<Finish>,
    /// Bytes of rows the scan's workers have made.
    gathered: AtomicU64,
    /// The client is waited for no more.
    gathering: AtomicBool,
    /// Where its chunks go then; to memory where this is not set.
    rest: OnceLock<Rest>,
    /// The scan has kept a chunk that is to come before any after it.
    keeps: AtomicBool,
    /// The error of a row [`Finish`] failed at: the scan ends there.
    failed: OnceLock<String>,
    out: Mutex<Option<mpsc::Sender<Vec<u8>>>>,
}

impl RowStream {
    /// A stream for `statement`, and where its chunks arrive: serialized
    /// rows, whole ones, as the executor's answer holds them.
    pub fn new(statement: Statement) -> (Arc<RowStream>, mpsc::Receiver<Vec<u8>>) {
        let (tx, rx) = mpsc::channel(CHUNKS_AHEAD);
        let stream = RowStream {
            statement,
            claimed: AtomicBool::new(false),
            armed: AtomicBool::new(false),
            needs_shape: AtomicBool::new(false),
            gates: Mutex::default(),
            finish: OnceLock::new(),
            gathered: AtomicU64::new(0),
            gathering: AtomicBool::new(false),
            rest: OnceLock::new(),
            keeps: AtomicBool::new(false),
            failed: OnceLock::new(),
            out: Mutex::new(Some(tx)),
        };
        (Arc::new(stream), rx)
    }

    /// Runs `fut` with this stream in scope. The chunks' receiver ends once
    /// it has returned.
    pub async fn over<F: Future>(self: Arc<Self>, fut: F) -> F::Output {
        let out = STREAM.scope(self.clone(), fut).await;
        self.out.lock().unwrap().take();
        out
    }

    pub(crate) fn arm(&self, needs_shape: bool) {
        self.needs_shape.store(needs_shape, Ordering::Relaxed);
        self.armed.store(true, Ordering::Relaxed);
    }

    /// Before [`Self::arm`]: what each chunk goes through on its way out.
    pub(crate) fn finish_with(&self, finish: Finish) {
        let _ = self.finish.set(finish);
    }

    /// Before the read: where the chunks go that the client is too slow for.
    pub(crate) fn rest_to(&self, rest: Rest) {
        let _ = self.rest.set(rest);
    }

    /// Puts `chunk` by for a scan of another stream that may not wait
    /// ([`Rest`]): once rows go out at all, and then those after it too.
    pub(crate) fn put_aside(&self, chunk: &[u8]) -> bool {
        let Some(rest) = self.rest.get().filter(|_| self.gathered(0) && !self.keeps.load(Ordering::Relaxed)) else {
            return false;
        };
        self.gathering.store(true, Ordering::Relaxed);
        let taken = rest(chunk);
        self.keeps.fetch_or(!taken, Ordering::Relaxed);
        taken
    }

    /// Whether a row failed on its way out: no row after it is wanted.
    pub(crate) fn has_failed(&self) -> bool {
        self.failed.get().is_some()
    }

    /// `chunk`, at a row of which the client's rows end. The executor meets
    /// the error in it again, gives the rows before that, and reports it.
    fn fails(&self, chunk: Vec<u8>, error: String) -> Offered {
        let _ = self.failed.set(error);
        self.keeps.store(true, Ordering::Relaxed);
        self.gathering.store(true, Ordering::Relaxed);
        Offered::Kept(chunk)
    }

    /// `answer`, that of the read this stream was in scope for. If a row
    /// failed and the executor did not meet that again (a volatile function
    /// gave another value), the rows are not all there: the error is the
    /// answer.
    pub(crate) fn settle(&self, answer: Vec<u8>) -> Vec<u8> {
        match self.failed.get() {
            Some(error) if answer.first() == Some(&2) && !super::late_error::met() => [&[3u8][..], error.as_bytes()].concat(),
            _ => answer,
        }
    }

    /// Every chunk goes to the [`Rest`] from the first on: nobody reads them
    /// while the scan runs.
    pub(crate) fn wait_no_more(&self) {
        self.gathering.store(true, Ordering::Relaxed);
    }

    /// `chunk`, which is not to wait for the client.
    fn put_by(&self, chunk: Vec<u8>) -> Offered {
        let Some(rest) = self.rest.get() else {
            return Offered::Kept(chunk);
        };
        if self.keeps.load(Ordering::Relaxed) {
            return Offered::Kept(chunk);
        }
        let taken = match self.finish.get().map(|finish| finish(&chunk)) {
            None => rest(&chunk),
            Some(Ok(finished)) => rest(&finished),
            Some(Err(e)) => return self.fails(chunk, e),
        };
        if taken {
            return Offered::Sent;
        }
        self.keeps.store(true, Ordering::Relaxed);
        Offered::Kept(chunk)
    }

    pub(crate) fn disarm(&self) {
        self.armed.store(false, Ordering::Relaxed);
    }

    /// A gate an armed scan holds while it runs.
    pub(crate) fn held_by(&self, gate: &Arc<RwLock<()>>) {
        self.gates.lock().unwrap().push(gate.clone());
    }

    /// Whether what [`Self::offer`] sends is finished on its way out, so
    /// that a scan may give more columns than the client is sent.
    pub(crate) fn finishes(&self) -> bool {
        self.finish.get().is_some()
    }

    /// Counts `bytes` more of rows made; whether there are enough to start
    /// handing them over.
    pub(crate) fn gathered(&self, bytes: u64) -> bool {
        self.gathered.fetch_add(bytes, Ordering::Relaxed) + bytes >= threshold()
    }

    /// Whether a writer waits for a gate a scan holds: it has taken the
    /// permits left, so not even a reader gets one.
    fn holds_up_a_compaction(&self) -> bool {
        self.gates.lock().unwrap().iter().any(|gate| gate.try_read().is_err())
    }

    /// Hands `chunk` to the client, waiting for room as the module docs say.
    pub(crate) async fn offer(&self, chunk: Vec<u8>) -> Offered {
        if self.gathering.load(Ordering::Relaxed) {
            return self.put_by(chunk);
        }
        let Some(out) = self.out.lock().unwrap().clone() else {
            return Offered::Kept(chunk);
        };
        let started = std::time::Instant::now();
        while !self.holds_up_a_compaction() && started.elapsed() < STALL && !self.gathering.load(Ordering::Relaxed) {
            match tokio::time::timeout(LOOK, out.reserve()).await {
                Ok(Ok(room)) => {
                    let chunk = match self.finish.get().map(|finish| finish(&chunk)) {
                        None => chunk,
                        Some(Ok(finished)) => finished,
                        Some(Err(e)) => return self.fails(chunk, e),
                    };
                    room.send(chunk);
                    STREAMED.fetch_add(1, Ordering::Relaxed);
                    return Offered::Sent;
                }
                Ok(Err(_)) => return Offered::Gone,
                Err(_) => {}
            }
        }
        self.gathering.store(true, Ordering::Relaxed);
        self.put_by(chunk)
    }
}

tokio::task_local! {
    static STREAM: Arc<RowStream>;
}

/// Claims the stream in scope for the read about to run, when it was made
/// for that one.
pub(crate) fn claim(statement: impl FnOnce(&Statement) -> bool) {
    let _ = STREAM.try_with(|s| {
        if statement(&s.statement) {
            s.claimed.store(true, Ordering::Relaxed);
        }
    });
}

/// The stream claimed for the read that asks, once.
pub(crate) fn take_claimed() -> Option<Arc<RowStream>> {
    STREAM.try_with(|s| s.claimed.swap(false, Ordering::Relaxed).then(|| s.clone())).ok().flatten()
}

/// The stream whose read's scan is under way, for that scan: `shaped`, that
/// it writes its rows shaped.
pub(crate) fn armed(shaped: bool) -> Option<Arc<RowStream>> {
    STREAM
        .try_with(|s| {
            (s.armed.load(Ordering::Relaxed) && (shaped || !s.needs_shape.load(Ordering::Relaxed))).then(|| s.clone())
        })
        .ok()
        .flatten()
}

/// Tells the stream in scope, if armed, which gate its scan holds, until
/// what is returned is dropped.
#[must_use]
pub(crate) fn scan_holds(gate: &Arc<RwLock<()>>) -> Option<Holds> {
    STREAM
        .try_with(|s| {
            s.armed.load(Ordering::Relaxed).then(|| {
                s.held_by(gate);
                Holds { stream: s.clone(), gate: gate.clone() }
            })
        })
        .ok()
        .flatten()
}

/// See [`scan_holds`].
pub(crate) struct Holds {
    stream: Arc<RowStream>,
    gate: Arc<RwLock<()>>,
}

impl Drop for Holds {
    fn drop(&mut self) {
        let mut gates = self.stream.gates.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(at) = gates.iter().position(|gate| Arc::ptr_eq(gate, &self.gate)) {
            gates.swap_remove(at);
        }
    }
}

/// The rows one of several scans ends with, given to the client when enough
/// have been made; what is returned stays in the answer.
pub(crate) async fn offer_rest(rows: Vec<u8>) -> Vec<u8> {
    let Some(stream) = armed(false).filter(|_| !rows.is_empty()) else { return rows };
    if !stream.gathered(rows.len() as u64) {
        return rows;
    }
    match stream.offer(rows).await {
        Offered::Kept(rows) => rows,
        // (Of one that is gone nobody reads the answer.)
        Offered::Sent | Offered::Gone => Vec::new(),
    }
}

static ON: OnceLock<AtomicBool> = OnceLock::new();

fn switch() -> &'static AtomicBool {
    ON.get_or_init(|| AtomicBool::new(std::env::var("RDB_RESULT_STREAMING").map_or(true, |v| v != "0")))
}

/// On unless `RDB_RESULT_STREAMING=0` at start or a test turns it off.
pub fn enabled() -> bool {
    switch().load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    switch().store(on, Ordering::Relaxed);
}

/// Chunks handed to clients. For tests and diagnostics.
pub static STREAMED: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(o: Offered) -> bool {
        matches!(o, Offered::Kept(_))
    }

    #[tokio::test]
    async fn a_client_that_stops_reading_ends_the_streaming() {
        let (s, mut rx) = RowStream::new(Statement::Learned);
        for _ in 0..CHUNKS_AHEAD {
            assert!(matches!(s.offer(vec![1]).await, Offered::Sent));
        }
        let started = std::time::Instant::now();
        assert!(kept(s.offer(vec![2]).await));
        assert!(started.elapsed() >= STALL);
        // And for good: room made since is not used, so no row goes twice
        // round the wait.
        assert!(rx.recv().await.is_some());
        let started = std::time::Instant::now();
        assert!(kept(s.offer(vec![3]).await));
        assert!(started.elapsed() < STALL);
    }

    /// What such a client was too slow for goes, finished, where it was said
    /// to; what is not taken there stays with the scan, as it was scanned.
    #[tokio::test]
    async fn the_rest_goes_where_there_is_a_place_for_it() {
        let (s, _rx) = RowStream::new(Statement::Learned);
        let taken = Arc::new(Mutex::new(Vec::new()));
        s.finish_with(Box::new(|chunk: &[u8]| Ok(vec![chunk[0] + 100])));
        s.rest_to(Box::new({
            let taken = taken.clone();
            move |chunk: &[u8]| {
                let mut taken = taken.lock().unwrap();
                taken.push(chunk.to_vec());
                taken.len() < 2
            }
        }));
        s.gathering.store(true, Ordering::Relaxed);
        assert!(matches!(s.offer(vec![1]).await, Offered::Sent));
        assert!(matches!(s.offer(vec![2]).await, Offered::Kept(chunk) if chunk == [2]));
        assert_eq!(*taken.lock().unwrap(), [[101], [102]]);
    }

    /// The answer's rows are sent after the rest: with a chunk kept for it,
    /// no later one goes before that. One kept at a row that failed ends the
    /// scan, and its error is not lost if the row does not fail again.
    #[tokio::test]
    async fn no_chunk_overtakes_one_that_was_kept() {
        for fails in [true, false] {
            let (s, _rx) = RowStream::new(Statement::Learned);
            s.gathered(threshold());
            let taken = Arc::new(Mutex::new(Vec::new()));
            s.finish_with(Box::new(move |chunk: &[u8]| match chunk {
                [2] if fails => Err("division by zero".to_string()),
                _ => Ok(chunk.to_vec()),
            }));
            s.rest_to(Box::new({
                let taken = taken.clone();
                move |chunk: &[u8]| {
                    let fits = chunk != [2];
                    if fits {
                        taken.lock().unwrap().push(chunk.to_vec());
                    }
                    fits
                }
            }));
            s.wait_no_more();
            assert!(matches!(s.offer(vec![1]).await, Offered::Sent));
            assert!(kept(s.offer(vec![2]).await));
            assert!(kept(s.offer(vec![3]).await));
            assert!(!s.put_aside(&[4]));
            assert_eq!(*taken.lock().unwrap(), [[1]]);
            assert_eq!(s.has_failed(), fails);
            let settled = s.settle(vec![2, 9]);
            assert_eq!(settled, if fails { [&[3u8][..], b"division by zero"].concat() } else { vec![2, 9] });
            let (settled, _) = super::super::late_error::watching(async {
                super::super::late_error::keep("division by zero");
                s.settle(vec![2, 9])
            })
            .await;
            assert_eq!(settled, [2, 9], "the rows before the error are the answer");
        }
    }

    #[tokio::test]
    async fn a_waiting_compaction_ends_the_streaming() {
        let (s, _rx) = RowStream::new(Statement::Learned);
        let gate = Arc::new(RwLock::new(()));
        s.held_by(&gate);
        let reading = gate.clone().read_owned().await;
        assert!(matches!(s.offer(vec![1]).await, Offered::Sent));
        let writer = tokio::spawn({
            let gate = gate.clone();
            async move { drop(gate.write().await) }
        });
        while gate.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
        assert!(kept(s.offer(vec![2]).await));
        drop(reading);
        writer.await.unwrap();
    }

    /// Of several scans under way each one's gate counts while it is held,
    /// and what the last rows of one are goes out once enough were made.
    #[tokio::test]
    async fn each_of_several_scans_has_its_gate_and_its_last_rows() {
        let (s, mut rx) = RowStream::new(Statement::Learned);
        let (one, other) = (Arc::new(RwLock::new(())), Arc::new(RwLock::new(())));
        s.clone()
            .over(async {
                assert!(scan_holds(&one).is_none(), "not armed");
                assert_eq!(offer_rest(vec![1]).await, [1]);
                s.arm(false);
                let first = scan_holds(&one);
                let second = scan_holds(&other);
                assert!(!s.holds_up_a_compaction());
                let writing = other.write().await;
                assert!(s.holds_up_a_compaction());
                drop(second);
                assert!(!s.holds_up_a_compaction());
                drop((writing, first));
                assert!(s.gathered(threshold()));
                assert!(offer_rest(vec![2]).await.is_empty());
            })
            .await;
        assert_eq!(rx.recv().await, Some(vec![2]));
        assert_eq!(rx.recv().await, None);
    }

    #[tokio::test]
    async fn a_client_gone_is_told_apart() {
        let (s, rx) = RowStream::new(Statement::Learned);
        drop(rx);
        assert!(matches!(s.offer(vec![1]).await, Offered::Gone));
    }

    #[tokio::test]
    async fn only_the_statements_own_read_takes_it() {
        let (s, mut rx) = RowStream::new(Statement::Text("SELECT a FROM t".into()));
        s.clone()
            .over(async {
                claim(|of| *of == Statement::Learned);
                assert!(take_claimed().is_none());
                claim(|of| *of == Statement::Text("SELECT a FROM t".into()));
                let taken = take_claimed().expect("claimed");
                assert!(take_claimed().is_none(), "taken once");
                assert!(armed(true).is_none(), "claimed is not armed");
                taken.arm(true);
                assert!(armed(false).is_none(), "its rows need a shape the scan does not have");
                assert!(armed(true).is_some());
                taken.disarm();
                assert!(armed(true).is_none());
            })
            .await;
        assert!(rx.recv().await.is_none(), "the chunks end with the read");
    }
}
