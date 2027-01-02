//! The writer lease and the disk cache.
//!
//! The lease's tests stop a holder at the worst moment by holding its request
//! back ([`Wire`]) rather than by sleeping: a paused server is one whose next
//! request arrives late, and that is all the store ever sees of it.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::disk_cache::{DiskCache, DiskCacheStore};
use super::leased::{LeaseView, LeasedStore};
use super::store::{BoxFuture, KvStore, LocalDirStore, MemoryKvStore, ObjectInfo, PutIf};
use super::{KvConfig, KvFamily, KvStorageProvider};
use crate::core::storage_providers::traits::StorageIO;

const TTL: Duration = Duration::from_millis(300);
/// Long enough that nothing in a test waits it out.
const LONG: Duration = Duration::from_secs(600);

/// One server's connection to a shared store: its requests can be held back,
/// lost, or answered with an error after they were carried out.
#[derive(Clone)]
struct Wire {
    store: Arc<dyn KvStore>,
    fault: Arc<Mutex<Option<Fault>>>,
    held: Arc<tokio::sync::Notify>,
    go: Arc<tokio::sync::Semaphore>,
    gets: Arc<AtomicUsize>,
}

#[derive(Clone)]
enum Fault {
    /// Stops the first PUT of a key holding this text before it is sent, until
    /// [`Wire::let_go`].
    HoldPut(&'static str),
    HoldDelete,
    /// Carries the PUT out and reports a failure.
    LoseAnswer(&'static str),
    /// Every request fails, nothing arrives.
    Down,
    /// Takes conditional PUTs and ignores the condition.
    IgnoreConditions,
}

impl Wire {
    fn new(store: &Arc<dyn KvStore>) -> Self {
        Self {
            store: store.clone(),
            fault: Default::default(),
            held: Default::default(),
            go: Arc::new(tokio::sync::Semaphore::new(0)),
            gets: Default::default(),
        }
    }

    fn set(&self, fault: Fault) {
        *self.fault.lock() = Some(fault);
    }

    fn clear(&self) {
        *self.fault.lock() = None;
    }

    fn let_go(&self) {
        self.go.add_permits(1);
    }

    fn take_if(&self, matches: impl Fn(&Fault) -> bool) -> Option<Fault> {
        let mut fault = self.fault.lock();
        if fault.as_ref().is_some_and(matches) { fault.take() } else { None }
    }

    fn up(&self) -> io::Result<()> {
        match &*self.fault.lock() {
            Some(Fault::Down) => Err(io::Error::new(io::ErrorKind::TimedOut, "the network is down")),
            _ => Ok(()),
        }
    }

    async fn hold(&self) {
        self.held.notify_one();
        self.go.acquire().await.unwrap().forget();
    }
}

impl KvStore for Wire {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            self.up()?;
            self.gets.fetch_add(1, Ordering::Relaxed);
            self.store.get(key).await
        })
    }

    fn get_range<'a>(&'a self, key: &'a str, offset: u64, len: usize) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            self.up()?;
            self.gets.fetch_add(1, Ordering::Relaxed);
            self.store.get_range(key, offset, len).await
        })
    }

    fn put<'a>(&'a self, key: &'a str, body: Vec<u8>) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            self.up()?;
            let fault = self.take_if(|f| matches!(f, Fault::HoldPut(part) | Fault::LoseAnswer(part) if key.contains(part)));
            if matches!(fault, Some(Fault::HoldPut(_))) {
                self.hold().await;
            }
            self.store.put(key, body).await?;
            if matches!(fault, Some(Fault::LoseAnswer(_))) {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "the answer was lost"));
            }
            Ok(())
        })
    }

    fn delete<'a>(&'a self, keys: Vec<String>) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            self.up()?;
            if self.take_if(|f| matches!(f, Fault::HoldDelete)).is_some() {
                self.hold().await;
            }
            self.store.delete(keys).await
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, io::Result<Vec<ObjectInfo>>> {
        Box::pin(async move {
            self.up()?;
            self.store.list(prefix).await
        })
    }

    fn get_tagged<'a>(&'a self, key: &'a str) -> BoxFuture<'a, io::Result<Option<(Vec<u8>, String)>>> {
        Box::pin(async move {
            self.up()?;
            self.store.get_tagged(key).await
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, body: Vec<u8>, condition: PutIf<'a>) -> BoxFuture<'a, io::Result<Option<String>>> {
        Box::pin(async move {
            self.up()?;
            if matches!(&*self.fault.lock(), Some(Fault::IgnoreConditions)) {
                return Box::pin(async move {
                    self.store.put(key, body).await?;
                    Ok(self.store.get_tagged(key).await?.map(|(_, tag)| tag))
                })
                .await;
            }
            self.store.put_if(key, body, condition).await
        })
    }

    fn describe(&self) -> String {
        self.store.describe()
    }
}

fn memory() -> Arc<dyn KvStore> {
    Arc::new(MemoryKvStore::new())
}

async fn take(wire: &Wire, ttl: Duration) -> LeasedStore {
    LeasedStore::acquire(Arc::new(wire.clone()), "r", ttl).await.unwrap()
}

/// Makes the lease look like another machine's, whose process nobody here can
/// ask after: what is left is its time-to-live.
async fn from_elsewhere(store: &Arc<dyn KvStore>, ttl: Duration) {
    let (bytes, tag) = store.get_tagged("r/_lease/lease").await.unwrap().unwrap();
    let mut lease: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    lease["process"] = "another-boot/pid:[1]/1/1".into();
    lease["host"] = "db-1 (process 1)".into();
    lease["ttl_ms"] = (ttl.as_millis() as u64).into();
    let body = serde_json::to_vec(&lease).unwrap();
    assert!(store.put_if("r/_lease/lease", body, PutIf::Tag(&tag)).await.unwrap().is_some());
}

async fn names(store: &dyn KvStore) -> Vec<String> {
    store.list("r/").await.unwrap().into_iter().map(|o| o.key).collect()
}

async fn text(store: &dyn KvStore, key: &str) -> Option<String> {
    store.get(key).await.unwrap().map(|b| String::from_utf8(b).unwrap())
}

#[tokio::test]
async fn a_leased_store_answers_like_a_plain_one_and_overwrites_nothing() {
    let shared = memory();
    let store = take(&Wire::new(&shared), LONG).await;
    assert_eq!(store.get("r/t/META").await.unwrap(), None);
    store.put("r/t/META", b"one".to_vec()).await.unwrap();
    store.put("r/t/META", b"second".to_vec()).await.unwrap();
    store.put("r/t/d/01", b"delta".to_vec()).await.unwrap();
    assert_eq!(text(&store, "r/t/META").await.unwrap(), "second");
    assert_eq!(store.get_range("r/t/META", 2, 3).await.unwrap().unwrap(), b"con");
    assert_eq!(names(&store).await, ["r/t/META", "r/t/d/01"]);
    assert_eq!(store.list("r/t/").await.unwrap()[0].size, 6);

    store.delete(vec!["r/t/META".into(), "r/t/absent".into()]).await.unwrap();
    assert_eq!(store.get("r/t/META").await.unwrap(), None);
    assert_eq!(names(&store).await, ["r/t/d/01"]);
    let left = names(shared.as_ref()).await;
    assert!(left.iter().all(|k| k.contains("_lease/") || k.contains("d/01@")), "{left:?}");
    assert!(!left.iter().any(|k| k.contains("tombstone") || k.contains("probe")), "{left:?}");
}

#[tokio::test]
async fn a_second_server_is_refused_while_the_first_renews() {
    let shared = memory();
    let first = take(&Wire::new(&shared), TTL).await;
    let started = Instant::now();
    let refused = LeasedStore::acquire(Arc::new(Wire::new(&shared)), "r", TTL).await.err().unwrap();
    assert_eq!(refused.kind(), io::ErrorKind::ResourceBusy);
    assert!(refused.to_string().contains("holds its writer lease"), "{refused}");
    assert!(started.elapsed() < TTL, "a holder that renews is known before its lease could run out");
    first.put("r/t/a", b"still mine".to_vec()).await.unwrap();
}

#[tokio::test]
async fn an_expired_lease_is_taken_after_its_time_to_live_and_the_old_holder_is_fenced() {
    let shared = memory();
    let old = take(&Wire::new(&shared), LONG).await;
    old.put("r/t/a", b"kept".to_vec()).await.unwrap();
    from_elsewhere(&shared, TTL).await;

    let started = Instant::now();
    let new = take(&Wire::new(&shared), LONG).await;
    assert!(started.elapsed() >= TTL, "taken over before the lease ran out");
    assert_eq!(text(&new, "r/t/a").await.unwrap(), "kept");

    // The paused server wakes. Its first write is refused, and so is the rest.
    let error = old.put("r/t/a", b"stale".to_vec()).await.unwrap_err();
    assert!(error.to_string().contains("took over its writer lease"), "{error}");
    assert!(old.delete(vec!["r/t/a".into()]).await.is_err());
    assert!(old.status().lost.is_some());
    assert_eq!(new.status().lost, None);
    assert_eq!(new.status().epoch, 2);

    assert_eq!(text(&new, "r/t/a").await.unwrap(), "kept");
    new.put("r/t/a", b"new".to_vec()).await.unwrap();
    // The refused write is an object in the store all the same; the next
    // server to open it must not take it for one.
    drop((old, new));
    let third = take(&Wire::new(&shared), LONG).await;
    assert_eq!(text(&third, "r/t/a").await.unwrap(), "new");
}

#[tokio::test]
async fn a_write_sent_before_a_takeover_that_lands_after_it_is_nothing() {
    let shared = memory();
    let wire = Wire::new(&shared);
    let old = Arc::new(take(&wire, LONG).await);
    old.put("r/t/a", b"first".to_vec()).await.unwrap();
    wire.set(Fault::HoldPut("r/t/a"));
    let paused = tokio::spawn({
        let old = old.clone();
        async move { old.put("r/t/a", b"late".to_vec()).await }
    });
    wire.held.notified().await;
    from_elsewhere(&shared, Duration::from_millis(20)).await;
    let new = take(&Wire::new(&shared), LONG).await;

    wire.let_go();
    assert!(paused.await.unwrap().is_err(), "a write nobody will read was acknowledged");
    assert_eq!(shared.list("r/t/").await.unwrap().len(), 2, "the late object did land");
    assert_eq!(text(&new, "r/t/a").await.unwrap(), "first");
    assert_eq!(text(&LeaseView::seen(&shared).await, "r/t/a").await.unwrap(), "first");
    drop(new);
    let third = take(&Wire::new(&shared), LONG).await;
    assert_eq!(text(&third, "r/t/a").await.unwrap(), "first");
    assert_eq!(names(&third).await, ["r/t/a"]);
}

impl LeaseView {
    async fn seen(store: &Arc<dyn KvStore>) -> Self {
        let view = LeaseView::new(store.clone(), "r");
        view.list("r/").await.unwrap();
        view
    }
}

#[tokio::test]
async fn a_paused_delete_does_not_take_what_the_successor_inherited() {
    let shared = memory();
    let wire = Wire::new(&shared);
    let old = Arc::new(take(&wire, LONG).await);
    old.put("r/t/a", b"inherited".to_vec()).await.unwrap();
    // Stopped before its tombstone is written.
    wire.set(Fault::HoldPut("tombstone"));
    let paused = tokio::spawn({
        let old = old.clone();
        async move { old.delete(vec!["r/t/a".into()]).await }
    });
    wire.held.notified().await;
    from_elsewhere(&shared, Duration::from_millis(20)).await;
    let new = take(&Wire::new(&shared), LONG).await;
    wire.let_go();
    assert!(paused.await.unwrap().is_err());
    assert_eq!(text(&new, "r/t/a").await.unwrap(), "inherited");
    drop(new);
    let third = take(&Wire::new(&shared), LONG).await;
    assert_eq!(text(&third, "r/t/a").await.unwrap(), "inherited", "a tombstone that came too late was honoured");
}

#[tokio::test]
async fn a_delete_cut_short_after_its_tombstone_stays_deleted() {
    let shared = memory();
    let wire = Wire::new(&shared);
    let old = Arc::new(take(&wire, LONG).await);
    old.put("r/t/a", b"gone".to_vec()).await.unwrap();
    old.put("r/t/b", b"kept".to_vec()).await.unwrap();
    wire.set(Fault::HoldDelete);
    let paused = tokio::spawn({
        let old = old.clone();
        async move { old.delete(vec!["r/t/a".into()]).await }
    });
    wire.held.notified().await;
    from_elsewhere(&shared, Duration::from_millis(20)).await;
    assert_eq!(names(&LeaseView::seen(&shared).await).await, ["r/t/b"]);
    let new = take(&Wire::new(&shared), LONG).await;
    assert_eq!(names(&new).await, ["r/t/b"]);
    wire.let_go();
    paused.await.unwrap().ok();
    assert_eq!(text(&new, "r/t/b").await.unwrap(), "kept");
}

#[tokio::test]
async fn a_write_whose_answer_was_lost_is_found_again() {
    let shared = memory();
    let wire = Wire::new(&shared);
    let store = take(&wire, LONG).await;
    store.put("r/t/d/01", b"old".to_vec()).await.unwrap();
    wire.set(Fault::LoseAnswer("d/01"));
    assert!(store.put("r/t/d/01", b"landed".to_vec()).await.is_err());
    // What the provider asks when a commit's PUT fails: did it land?
    assert_eq!(text(&store, "r/t/d/01").await.unwrap(), "landed");
    wire.set(Fault::Down);
    assert!(store.put("r/t/d/02", b"never".to_vec()).await.is_err());
    assert!(store.get("r/t/d/02").await.is_err(), "not knowing is an error, not an absence");
    wire.clear();
    assert_eq!(store.get("r/t/d/02").await.unwrap(), None);
    // An outage is no reason to be fenced.
    store.put("r/t/d/02", b"now".to_vec()).await.unwrap();
    assert_eq!(text(&store, "r/t/d/02").await.unwrap(), "now");
}

#[tokio::test]
async fn a_lease_let_go_or_left_by_this_process_is_taken_at_once() {
    let shared = memory();
    let first = take(&Wire::new(&shared), LONG).await;
    first.release().await.unwrap();
    assert!(first.put("r/t/a", Vec::new()).await.is_err(), "a lease let go still writes");
    let second = tokio::time::timeout(Duration::from_secs(5), take(&Wire::new(&shared), LONG)).await.unwrap();
    second.put("r/t/a", b"x".to_vec()).await.unwrap();
    // Dropped with no request getting out: a server that failed.
    let wire = Wire::new(&shared);
    drop(second);
    let third = tokio::time::timeout(Duration::from_secs(5), take(&wire, LONG)).await.unwrap();
    assert_eq!(text(&third, "r/t/a").await.unwrap(), "x");
    // Only Linux tells one process from another (`Process::here`).
    if cfg!(target_os = "linux") {
        wire.set(Fault::Down);
        drop(third);
        let fourth = tokio::time::timeout(Duration::from_secs(5), take(&Wire::new(&shared), LONG)).await.unwrap();
        assert_eq!(text(&fourth, "r/t/a").await.unwrap(), "x");
    }
}

#[tokio::test]
async fn two_servers_opening_at_once_leave_one_holder() {
    for _ in 0..20 {
        let shared = memory();
        let open = |shared: Arc<dyn KvStore>| async move { LeasedStore::acquire(Arc::new(Wire::new(&shared)), "r", TTL).await };
        let (a, b) = tokio::join!(open(shared.clone()), open(shared.clone()));
        let mut writers = 0;
        for store in [&a, &b].into_iter().flatten() {
            writers += store.put("r/t/a", b"w".to_vec()).await.is_ok() as usize;
        }
        assert_eq!(writers, 1, "{:?} {:?}", a.err(), b.err());
    }
}

#[tokio::test]
async fn a_store_that_ignores_conditions_is_refused() {
    let shared = memory();
    let wire = Wire::new(&shared);
    wire.set(Fault::IgnoreConditions);
    let refused = LeasedStore::acquire(Arc::new(wire), "r", TTL).await.err().unwrap();
    assert!(refused.to_string().contains("does not honour conditional writes"), "{refused}");
}

#[tokio::test]
async fn a_damaged_inventory_or_a_missing_lease_is_an_error() {
    let shared = memory();
    let store = take(&Wire::new(&shared), LONG).await;
    store.put("r/t/a", b"x".to_vec()).await.unwrap();
    store.release().await.unwrap();
    let inventory = names(shared.as_ref()).await.into_iter().find(|k| k.contains("inventory")).unwrap();
    let good = shared.get(&inventory).await.unwrap().unwrap();
    shared.put(&inventory, b"rdb-lease-names 1 00\n".to_vec()).await.unwrap();
    let error = LeasedStore::acquire(shared.clone(), "r", TTL).await.err().unwrap();
    assert!(error.to_string().contains("is damaged"), "{error}");
    shared.put(&inventory, good).await.unwrap();

    shared.delete(vec!["r/_lease/lease".into()]).await.unwrap();
    let error = LeasedStore::acquire(shared.clone(), "r", TTL).await.err().unwrap();
    assert!(error.to_string().contains("Restore it"), "{error}");
}

// ---- the provider over it --------------------------------------------------

fn config() -> KvConfig {
    let mut config = KvConfig::new("r".to_string());
    config.chunk_size = 4096;
    config.page_size = 1024;
    config.cache_bytes = 4096;
    config.max_deltas = 4;
    config
}

async fn fill(family: &Arc<KvFamily>, name: &str, byte: u8, len: usize) -> io::Result<()> {
    let file = KvStorageProvider::open(family.clone(), name).await?;
    file.write_data(0, &vec![byte; len]).await;
    family.flush_all().await
}

async fn all(family: &Arc<KvFamily>, name: &str) -> Vec<u8> {
    let file = KvStorageProvider::open(family.clone(), name).await.unwrap();
    let mut out = vec![0u8; file.get_len().await as usize];
    let mut position = 0;
    file.read_data_into_buffer(&mut position, &mut out).await.unwrap();
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_written_without_a_lease_is_taken_under_one_and_no_longer_opens_without() {
    let shared = memory();
    let plain = KvFamily::open(shared.clone(), config()).await.unwrap();
    fill(&plain, "t.db", 7, 10_000).await.unwrap();
    drop(plain);

    let leased = Arc::new(take(&Wire::new(&shared), LONG).await);
    let family = KvFamily::open(leased, config()).await.unwrap();
    assert_eq!(all(&family, "t.db").await, vec![7u8; 10_000]);
    for byte in 8..20 {
        fill(&family, "t.db", byte, 10_000).await.unwrap();
    }
    assert_eq!(all(&family, "t.db").await, vec![19u8; 10_000]);

    // Today's build says how to open it.
    let error = KvFamily::open(shared.clone(), config()).await.err().unwrap();
    assert!(error.to_string().contains("LEASE_SECS"), "{error}");
    // An earlier one lists the prefix, and reads every `d/` object there.
    let guard = shared.get("r/_lease/d/0000000000000000").await.unwrap().unwrap();
    let error = super::layout::DeltaBatch::decode(&guard).err().unwrap();
    assert!(error.to_string().contains("format version 65535"), "{error}");

    // A copy reads beside the holder, without its lease.
    let view = KvFamily::open_snapshot(Arc::new(LeaseView::new(shared.clone(), "r")), config(), None).await.unwrap();
    assert_eq!(all(&view, "t.db").await, vec![19u8; 10_000]);
    fill(&family, "t.db", 20, 10_000).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn two_servers_on_one_table_never_mix_their_writes() {
    let shared = memory();
    let wire = Wire::new(&shared);
    let old = KvFamily::open(Arc::new(take(&wire, LONG).await), config()).await.unwrap();
    fill(&old, "t.db", 1, 20_000).await.unwrap();
    from_elsewhere(&shared, Duration::from_millis(20)).await;
    let new = KvFamily::open(Arc::new(take(&Wire::new(&shared), LONG).await), config()).await.unwrap();
    for byte in 2..12 {
        assert!(fill(&old, "t.db", 0xEE, 20_000).await.is_err(), "the fenced server's flush succeeded");
        fill(&new, "t.db", byte, 20_000).await.unwrap();
    }
    assert_eq!(all(&new, "t.db").await, vec![11u8; 20_000]);
    drop((old, new));
    let third = KvFamily::open(Arc::new(take(&Wire::new(&shared), LONG).await), config()).await.unwrap();
    assert_eq!(all(&third, "t.db").await, vec![11u8; 20_000]);
}

#[tokio::test]
async fn a_directory_store_honours_conditions_between_handles() {
    let dir = tempfile::tempdir().unwrap();
    let open = || -> Arc<dyn KvStore> { Arc::new(LocalDirStore::new(dir.path()).unwrap()) };
    let (a, b) = (open(), open());
    let tag = a.put_if("r/x", b"1".to_vec(), PutIf::Absent).await.unwrap().unwrap();
    assert_eq!(b.put_if("r/x", b"2".to_vec(), PutIf::Absent).await.unwrap(), None);
    assert!(b.put_if("r/x", b"2".to_vec(), PutIf::Tag(&tag)).await.unwrap().is_some());
    assert_eq!(a.put_if("r/x", b"3".to_vec(), PutIf::Tag(&tag)).await.unwrap(), None);

    let first = LeasedStore::acquire(a.clone(), "r", LONG).await.unwrap();
    first.put("r/t/a", b"x".to_vec()).await.unwrap();
    first.release().await.unwrap();
    let second = LeasedStore::acquire(b, "r", LONG).await.unwrap();
    assert_eq!(text(&second, "r/t/a").await.unwrap(), "x");
}

// ---- the disk cache --------------------------------------------------------

struct Cached {
    wire: Wire,
    cache: Arc<DiskCache>,
    store: DiskCacheStore,
}

fn cached(shared: &Arc<dyn KvStore>, dir: &std::path::Path, max: u64) -> Cached {
    let wire = Wire::new(shared);
    let cache = Arc::new(DiskCache::open(dir, max).unwrap().with_reserve(0));
    let store = DiskCacheStore::new(Arc::new(wire.clone()), cache.clone(), "store-1", "r");
    Cached { wire, cache, store }
}

impl Cached {
    fn fetched(&self) -> usize {
        self.wire.gets.swap(0, Ordering::Relaxed)
    }
}

fn body(seed: u8, len: usize) -> Vec<u8> {
    (0..len).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

fn files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .flat_map(|shard| std::fs::read_dir(shard.path()).unwrap().flatten().map(|f| f.path()).collect::<Vec<_>>())
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn the_cache_answers_without_the_store_and_after_a_restart() {
    let (shared, dir) = (memory(), tempfile::tempdir().unwrap());
    let object = body(3, 300_000);
    shared.put("r/t/c@1-1", object.clone()).await.unwrap();
    let c = cached(&shared, dir.path(), 10 << 20);
    assert_eq!(c.store.get("r/t/c@1-1").await.unwrap().unwrap(), object);
    c.cache.settle().await;
    assert_eq!(c.fetched(), 1);
    assert_eq!(c.store.get("r/t/c@1-1").await.unwrap().unwrap(), object);
    // Any part of a whole object is answered from it, past its end included.
    for (offset, len) in [(0, 10), (65_530, 20), (131_072, 65_536), (299_990, 50), (400_000, 5)] {
        let want = &object[(offset as usize).min(object.len())..(offset as usize + len).min(object.len())];
        assert_eq!(c.store.get_range("r/t/c@1-1", offset, len).await.unwrap().unwrap(), want, "{offset}+{len}");
    }
    assert_eq!(c.fetched(), 0);

    std::fs::write(files(dir.path())[0].with_extension("7.tmp"), b"half").unwrap();
    drop(c);
    let c = cached(&shared, dir.path(), 10 << 20);
    assert_eq!(c.store.get("r/t/c@1-1").await.unwrap().unwrap(), object);
    assert_eq!(c.fetched(), 0, "a restart forgot the cache");
    assert_eq!(files(dir.path()).len(), 1, "half an entry was kept");
    // Another store's object of the same name is another object.
    let other = DiskCacheStore::new(memory(), c.cache.clone(), "store-2", "r");
    assert_eq!(other.get("r/t/c@1-1").await.unwrap(), None);
}

#[tokio::test]
async fn a_damaged_entry_is_fetched_again() {
    let (shared, dir) = (memory(), tempfile::tempdir().unwrap());
    let object = body(9, 200_000);
    shared.put("r/t/c@1-1", object.clone()).await.unwrap();
    let c = cached(&shared, dir.path(), 10 << 20);
    c.store.get("r/t/c@1-1").await.unwrap();
    c.cache.settle().await;
    let path = files(dir.path())[0].clone();
    let good = std::fs::read(&path).unwrap();
    c.fetched();
    let mut damaged = 0;
    // A flipped bit anywhere, a short file, an empty one, a long one.
    let flips = [0, 5, 9, 30, 41, 50, 60, 70, good.len() / 2, good.len() - 1];
    let mut cases: Vec<Vec<u8>> = flips
        .iter()
        .map(|&at| {
            let mut bad = good.clone();
            bad[at] ^= 0x40;
            bad
        })
        .collect();
    cases.extend([good[..good.len() - 1].to_vec(), Vec::new(), [good.clone(), vec![0]].concat()]);
    for (i, bad) in cases.into_iter().enumerate() {
        std::fs::write(&path, bad).unwrap();
        assert_eq!(c.store.get("r/t/c@1-1").await.unwrap().unwrap(), object, "case {i}");
        c.cache.settle().await;
        damaged += 1;
        assert_eq!(c.cache.stats().corrupt, damaged, "case {i}");
        assert_eq!(c.fetched(), 1, "case {i}");
        assert_eq!(std::fs::read(&path).unwrap(), good, "case {i}: not replaced");
    }
    // Removed under it: a miss, not damage.
    std::fs::remove_file(&path).unwrap();
    assert_eq!(c.store.get("r/t/c@1-1").await.unwrap().unwrap(), object);
    assert_eq!(c.cache.stats().corrupt, damaged);
}

#[tokio::test]
async fn the_cache_stays_within_its_size_and_drops_the_least_used() {
    let (shared, dir) = (memory(), tempfile::tempdir().unwrap());
    let c = cached(&shared, dir.path(), 100_000);
    for i in 0..30u8 {
        let key = format!("r/t/c{i}@1-1");
        shared.put(&key, body(i, 20_000)).await.unwrap();
        c.store.get(&key).await.unwrap();
        c.cache.settle().await;
        // In use throughout.
        assert_eq!(c.store.get("r/t/c0@1-1").await.unwrap().unwrap(), body(0, 20_000));
    }
    let stats = c.cache.stats();
    let on_disk: u64 = files(dir.path()).iter().map(|f| f.metadata().unwrap().len()).sum();
    assert_eq!(stats.bytes, on_disk);
    assert!(on_disk <= 100_000 && stats.entries == 4 && stats.evictions == 26, "{stats:?}");
    // Larger than the cache: served, not kept.
    shared.put("r/t/big@1-1", body(1, 200_000)).await.unwrap();
    assert_eq!(c.store.get("r/t/big@1-1").await.unwrap().unwrap().len(), 200_000);
    assert_eq!(c.cache.stats().skipped, 1);
    // Opened smaller, it is made to fit.
    drop(c);
    let c = cached(&shared, dir.path(), 50_000);
    assert_eq!(c.cache.stats().entries, 2);
    assert_eq!(files(dir.path()).len(), 2);
    // The files' dates say what was used last, and c0's is its first write.
    c.store.delete(vec!["r/t/c28@1-1".into(), "r/t/c29@1-1".into()]).await.unwrap();
    assert_eq!(c.cache.stats().bytes, 0);
}

#[tokio::test]
async fn a_disk_that_takes_nothing_does_not_stop_reads() {
    let (shared, dir) = (memory(), tempfile::tempdir().unwrap());
    let c = cached(&shared, dir.path(), 10 << 20);
    for i in 0..3 {
        shared.put(&format!("r/t/c{i}@1-1"), body(i, 1000)).await.unwrap();
    }
    // Every shard is a file, so no entry can be made under one: what an entry
    // meets on a disk that will not take it, as root as well.
    for shard in 0..=255u8 {
        std::fs::write(dir.path().join(format!("{shard:02x}")), b"").unwrap();
    }
    assert_eq!(c.store.get("r/t/c0@1-1").await.unwrap().unwrap(), body(0, 1000));
    c.cache.settle().await;
    let stats = c.cache.stats();
    assert_eq!((stats.write_errors, stats.bytes, stats.entries), (1, 0, 0));
    // It is left alone for a while, not tried again at every read.
    assert_eq!(c.store.get("r/t/c1@1-1").await.unwrap().unwrap(), body(1, 1000));
    c.cache.settle().await;
    let stats = c.cache.stats();
    assert_eq!((stats.write_errors, stats.skipped), (1, 1));

    // Short of space: nothing is written.
    let dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(DiskCache::open(dir.path(), 10 << 20).unwrap().with_reserve(u64::MAX));
    let store = DiskCacheStore::new(shared.clone(), cache.clone(), "store-1", "r");
    assert_eq!(store.get("r/t/c2@1-1").await.unwrap().unwrap(), body(2, 1000));
    cache.settle().await;
    assert_eq!((cache.stats().skipped, files(dir.path()).len()), (1, 0));
}

/// A filesystem with no room left, really: `RDB_TEST_FULL_DISK` names a small
/// one (`mount -t tmpfs -o size=1m`). Skipped without it.
#[tokio::test]
async fn a_full_disk_does_not_stop_reads() {
    let Some(dir) = std::env::var_os("RDB_TEST_FULL_DISK") else { return };
    let dir = std::path::PathBuf::from(dir).join("cache");
    let shared = memory();
    let c = cached(&shared, &dir, 1 << 30);
    for i in 0..20u8 {
        let key = format!("r/t/c{i}@1-1");
        shared.put(&key, body(i, 200_000)).await.unwrap();
        assert_eq!(c.store.get(&key).await.unwrap().unwrap(), body(i, 200_000));
        c.cache.settle().await;
        assert_eq!(c.store.get(&key).await.unwrap().unwrap(), body(i, 200_000));
    }
    let stats = c.cache.stats();
    assert!(stats.write_errors > 0 && stats.writes > 0 && stats.corrupt == 0, "{stats:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_through_the_cache_reads_the_new_holders_bytes() {
    let (shared, dir) = (memory(), tempfile::tempdir().unwrap());
    let cache = Arc::new(DiskCache::open(dir.path(), 10 << 20).unwrap().with_reserve(0));
    let open = |cache: Arc<DiskCache>, shared: Arc<dyn KvStore>| async move {
        LeasedStore::acquire_through(shared, "r", LONG, move |store, identity| {
            Arc::new(DiskCacheStore::new(store, cache, identity, "r"))
        })
        .await
        .unwrap()
    };
    let mut seen = HashSet::new();
    for round in 0..5u8 {
        // Another server writes, with no cache or its own.
        let elsewhere = take(&Wire::new(&shared), LONG).await;
        elsewhere.put("r/t/c", body(round, 5000)).await.unwrap();
        elsewhere.release().await.unwrap();
        let here = open(cache.clone(), shared.clone()).await;
        for _ in 0..2 {
            let got = here.get("r/t/c").await.unwrap().unwrap();
            assert_eq!(got, body(round, 5000), "round {round} read an earlier round's bytes");
            seen.insert(got);
            cache.settle().await;
        }
        here.release().await.unwrap();
    }
    assert_eq!(seen.len(), 5);
    assert!(cache.stats().hits >= 5, "{:?}", cache.stats());
}

// ---- over S3 ---------------------------------------------------------------

/// The lease, a takeover with a paused holder, the disk cache and a table over
/// the S3 client: against the in-process store always, and against a real one
/// where `RDB_S3_TEST_ENDPOINT` names it (its bucket `rdbtest`, credentials
/// from the environment).
#[cfg(all(feature = "kv_storage_s3", feature = "s3_backup"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_leased_table_over_s3() {
    use crate::core::backup::{fake_s3, s3::Credentials};
    let fake = fake_s3::start();
    let endpoints = [Some(fake.endpoint()), std::env::var("RDB_S3_TEST_ENDPOINT").ok()];
    for endpoint in endpoints.into_iter().flatten() {
        let credentials = Credentials::from_env().unwrap_or(Credentials {
            access_key: "fake".to_string(),
            secret_key: "fake".to_string(),
            session_token: None,
        });
        let shared: Arc<dyn KvStore> =
            Arc::new(super::S3KvStore::from_parts_with(&endpoint, "us-east-1", "rdbtest", true, Some(credentials)).unwrap());
        let root = format!("lease/{:016x}", fastrand::u64(..));
        let (cache_dir, mut config) = (tempfile::tempdir().unwrap(), config());
        config.root = root.clone();
        let wire = Wire::new(&shared);
        let acquire = |wire: Wire, dir: std::path::PathBuf, root: String| async move {
            LeasedStore::acquire_through(Arc::new(wire), &root.clone(), LONG, move |store, identity| {
                let cache = Arc::new(DiskCache::open(dir, 10 << 20).unwrap().with_reserve(0));
                Arc::new(DiskCacheStore::new(store, cache, identity, &root))
            })
            .await
        };
        let held = Arc::new(acquire(wire.clone(), cache_dir.path().join("a"), root.clone()).await.unwrap());
        let old = KvFamily::open(held.clone(), config.clone()).await.unwrap();
        for byte in 1..8 {
            fill(&old, "t.db", byte, 50_000).await.unwrap();
        }
        held.release().await.unwrap();
        let new = Arc::new(acquire(Wire::new(&shared), cache_dir.path().join("b"), root.clone()).await.unwrap());
        assert_eq!(new.status().epoch, 2, "{endpoint}");
        let family = KvFamily::open(new, config.clone()).await.unwrap();
        assert!(fill(&old, "t.db", 0xEE, 50_000).await.is_err());
        assert_eq!(all(&family, "t.db").await, vec![7u8; 50_000], "{endpoint}");
        fill(&family, "t.db", 9, 50_000).await.unwrap();
        let view = KvFamily::open_snapshot(Arc::new(LeaseView::new(shared.clone(), &root)), config, None).await.unwrap();
        assert_eq!(all(&view, "t.db").await, vec![9u8; 50_000], "{endpoint}");
        drop((old, family, view));
        let left = shared.list(&format!("{root}/")).await.unwrap();
        shared.delete(left.into_iter().map(|o| o.key).collect()).await.unwrap();
    }
}
