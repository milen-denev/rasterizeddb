//! The store and its commands, checked against the answers Redis gives.

use std::sync::Arc;

use super::commands::{self, ALL};
use super::reply::{Collect, Item};
use super::store::{Direct, KvCache, Pinned};
use super::{EvictionPolicy, KvCacheHandle};

fn run(store: &KvCache, args: &[&str]) -> Item {
    let args: Vec<&[u8]> = args.iter().map(|a| a.as_bytes()).collect();
    let spec = commands::lookup(args[0]).unwrap_or_else(|| panic!("no command {:?}", args[0]));
    assert!(spec.arity_ok(args.len()), "arity of {:?}", args);
    let mut out = Collect::default();
    commands::run(spec, &mut Direct::new(store), &args, &mut out);
    out.take()
}

/// The same command inside a transaction holding only the shards its key
/// spec names: a wrong spec panics here rather than in production.
fn run_pinned(store: &KvCache, args: &[&str]) -> Item {
    let args: Vec<&[u8]> = args.iter().map(|a| a.as_bytes()).collect();
    let spec = commands::lookup(args[0]).expect("command");
    let mut pinned = if spec.is(ALL) {
        Pinned::lock_all(store)
    } else {
        let hashes: Vec<u64> = spec.keys(&args).iter().map(|k| store.hash(k)).collect();
        Pinned::lock(store, &hashes)
    };
    let mut out = Collect::default();
    commands::run(spec, &mut pinned, &args, &mut out);
    out.take()
}

fn bulk(s: &str) -> Item {
    Item::Bulk(s.as_bytes().to_vec())
}

fn ok() -> Item {
    Item::Simple("OK".into())
}

fn bulks(items: &[&str]) -> Item {
    Item::Array(items.iter().map(|s| bulk(s)).collect())
}

fn is_error(item: &Item, prefix: &str) -> bool {
    matches!(item, Item::Error(e) if e.starts_with(prefix))
}

fn sorted(item: Item) -> Vec<Vec<u8>> {
    let Item::Array(items) = item else {
        panic!("not an array: {item:?}")
    };
    let mut v: Vec<Vec<u8>> = items
        .into_iter()
        .map(|i| match i {
            Item::Bulk(b) => b,
            other => panic!("not a bulk: {other:?}"),
        })
        .collect();
    v.sort();
    v
}

#[test]
fn strings() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    assert_eq!(run(&s, &["GET", "k"]), Item::Null);
    assert_eq!(run(&s, &["SET", "k", "v"]), ok());
    assert_eq!(run(&s, &["GET", "k"]), bulk("v"));
    assert_eq!(run(&s, &["SET", "k", "w", "NX"]), Item::Null);
    assert_eq!(run(&s, &["SET", "k", "w", "XX", "GET"]), bulk("v"));
    assert_eq!(run(&s, &["GET", "k"]), bulk("w"));
    assert_eq!(run(&s, &["SET", "absent", "x", "XX"]), Item::Null);
    assert_eq!(run(&s, &["SETNX", "k", "z"]), Item::Int(0));
    assert_eq!(run(&s, &["APPEND", "k", "xyz"]), Item::Int(4));
    assert_eq!(run(&s, &["STRLEN", "k"]), Item::Int(4));
    assert_eq!(run(&s, &["GETRANGE", "k", "1", "-2"]), bulk("xy"));
    assert_eq!(run(&s, &["GETRANGE", "k", "10", "20"]), bulk(""));
    assert_eq!(run(&s, &["SETRANGE", "k", "6", "!!"]), Item::Int(8));
    assert_eq!(run(&s, &["GET", "k"]), Item::Bulk(b"wxyz\0\0!!".to_vec()));
    assert_eq!(run(&s, &["GETDEL", "k"]), Item::Bulk(b"wxyz\0\0!!".to_vec()));
    assert_eq!(run(&s, &["GET", "k"]), Item::Null);
    assert_eq!(run(&s, &["MSET", "a", "1", "b", "2"]), ok());
    assert_eq!(
        run(&s, &["MGET", "a", "nope", "b"]),
        Item::Array(vec![bulk("1"), Item::Null, bulk("2")])
    );
    assert_eq!(run(&s, &["MSETNX", "b", "9", "c", "3"]), Item::Int(0));
    assert_eq!(run(&s, &["GET", "c"]), Item::Null);
    assert_eq!(run(&s, &["MSETNX", "c", "3", "d", "4"]), Item::Int(1));
    assert!(is_error(&run(&s, &["MSET", "a", "1", "b"]), "ERR wrong number"));
    assert!(is_error(&run(&s, &["SET", "k", "v", "EX", "0"]), "ERR invalid expire"));
    assert!(is_error(&run(&s, &["SET", "k", "v", "BOGUS"]), "ERR syntax"));
}

#[test]
fn counters() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    assert_eq!(run(&s, &["INCR", "n"]), Item::Int(1));
    assert_eq!(run(&s, &["INCRBY", "n", "41"]), Item::Int(42));
    assert_eq!(run(&s, &["DECR", "n"]), Item::Int(41));
    assert_eq!(run(&s, &["DECRBY", "n", "-9"]), Item::Int(50));
    assert_eq!(run(&s, &["GET", "n"]), bulk("50"));
    assert_eq!(run(&s, &["APPEND", "n", "0"]), Item::Int(3));
    assert_eq!(run(&s, &["INCR", "n"]), Item::Int(501));
    run(&s, &["SET", "big", &i64::MAX.to_string()]);
    assert!(is_error(&run(&s, &["INCR", "big"]), "ERR increment or decrement would overflow"));
    run(&s, &["SET", "word", "abc"]);
    assert!(is_error(&run(&s, &["INCR", "word"]), "ERR value is not an integer"));
    run(&s, &["SET", "lead", "01"]);
    assert!(is_error(&run(&s, &["INCR", "lead"]), "ERR value is not an integer"));
    assert!(is_error(&run(&s, &["DECRBY", "n", &i64::MIN.to_string()]), "ERR"));
    assert_eq!(run(&s, &["INCRBYFLOAT", "f", "10.5"]), bulk("10.5"));
    assert_eq!(run(&s, &["INCRBYFLOAT", "f", "-0.5"]), bulk("10"));
    assert!(is_error(&run(&s, &["INCRBYFLOAT", "f", "nan"]), "ERR value is not a valid float"));
    run(&s, &["HSET", "h", "f", "1"]);
    assert!(is_error(&run(&s, &["INCR", "h"]), "WRONGTYPE"));
}

#[test]
fn lifetimes() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    assert_eq!(run(&s, &["TTL", "k"]), Item::Int(-2));
    run(&s, &["SET", "k", "v"]);
    assert_eq!(run(&s, &["TTL", "k"]), Item::Int(-1));
    assert_eq!(run(&s, &["EXPIRE", "k", "100"]), Item::Int(1));
    assert_eq!(run(&s, &["TTL", "k"]), Item::Int(100));
    assert_eq!(run(&s, &["EXPIRE", "k", "50", "GT"]), Item::Int(0));
    assert_eq!(run(&s, &["EXPIRE", "k", "50", "LT"]), Item::Int(1));
    assert_eq!(run(&s, &["EXPIRE", "k", "70", "NX"]), Item::Int(0));
    assert_eq!(run(&s, &["PERSIST", "k"]), Item::Int(1));
    assert_eq!(run(&s, &["PERSIST", "k"]), Item::Int(0));
    assert_eq!(run(&s, &["EXPIRE", "k", "70", "XX"]), Item::Int(0));
    // A plain SET clears a lifetime; KEEPTTL keeps it.
    run(&s, &["SET", "k", "v", "EX", "100"]);
    run(&s, &["SET", "k", "w", "KEEPTTL"]);
    assert_eq!(run(&s, &["TTL", "k"]), Item::Int(100));
    run(&s, &["SET", "k", "x"]);
    assert_eq!(run(&s, &["TTL", "k"]), Item::Int(-1));
    // A past time deletes.
    assert_eq!(run(&s, &["EXPIRE", "k", "-1"]), Item::Int(1));
    assert_eq!(run(&s, &["EXISTS", "k"]), Item::Int(0));
    // An expired key reads as absent before anything sweeps it.
    run(&s, &["SET", "short", "v", "PX", "1"]);
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(run(&s, &["GET", "short"]), Item::Null);
    assert_eq!(run(&s, &["EXISTS", "short"]), Item::Int(0));
    // ... and the sweep reclaims it.
    run(&s, &["SET", "short2", "v", "PX", "1"]);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let before = s.stats().keys;
    for _ in 0..64 {
        s.sweep(usize::MAX);
    }
    assert!(s.stats().keys < before, "sweep left expired keys");
    assert_eq!(run(&s, &["PEXPIREAT", "absent", "1"]), Item::Int(0));
    run(&s, &["SET", "at", "v", "EXAT", "4102444800"]);
    assert_eq!(run(&s, &["EXPIRETIME", "at"]), Item::Int(4102444800));
}

#[test]
fn a_budgeted_sweep_reaches_every_shard() {
    let _settings = default_settings();
    // Enough expired keys that one pass cannot finish; repeated passes must
    // still reach the last shard rather than restarting at the first.
    let s = KvCache::new(0);
    for i in 0..20_000 {
        run(&s, &["SET", &format!("t{i}"), "v", "PX", "1"]);
    }
    std::thread::sleep(std::time::Duration::from_millis(5));
    for _ in 0..1_000 {
        s.sweep(512);
        if s.stats().keys == 0 {
            break;
        }
    }
    assert_eq!(s.stats().keys, 0, "some shard was never swept");
}

#[test]
fn keys_and_rename() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    for k in ["user:1", "user:2", "order:1"] {
        run(&s, &["SET", k, "x"]);
    }
    assert_eq!(sorted(run(&s, &["KEYS", "user:*"])), vec![b"user:1".to_vec(), b"user:2".to_vec()]);
    assert_eq!(run(&s, &["DBSIZE"]), Item::Int(3));
    assert_eq!(run(&s, &["DEL", "user:1", "user:1", "nope"]), Item::Int(1));
    assert_eq!(run(&s, &["EXISTS", "user:2", "user:2", "order:1"]), Item::Int(3));
    assert_eq!(run(&s, &["TYPE", "user:2"]), Item::Simple("string".into()));
    assert_eq!(run(&s, &["TYPE", "nope"]), Item::Simple("none".into()));
    assert!(is_error(&run(&s, &["RENAME", "nope", "x"]), "ERR no such key"));
    run(&s, &["EXPIRE", "user:2", "100"]);
    assert_eq!(run(&s, &["RENAME", "user:2", "u2"]), ok());
    assert_eq!(run(&s, &["TTL", "u2"]), Item::Int(100), "a rename keeps the lifetime");
    assert_eq!(run(&s, &["RENAMENX", "u2", "order:1"]), Item::Int(0));
    assert_eq!(run(&s, &["COPY", "u2", "u3"]), Item::Int(1));
    assert_eq!(run(&s, &["COPY", "u2", "u3"]), Item::Int(0));
    assert_eq!(run(&s, &["COPY", "u2", "u3", "REPLACE"]), Item::Int(1));
    // SCAN visits every key exactly once across its pages.
    for i in 0..500 {
        run(&s, &["SET", &format!("scan:{i}"), "v"]);
    }
    let mut seen = std::collections::HashSet::new();
    let mut cursor = "0".to_string();
    loop {
        let Item::Array(parts) = run(&s, &["SCAN", &cursor, "MATCH", "scan:*", "COUNT", "50"]) else {
            panic!()
        };
        let Item::Bulk(next) = &parts[0] else { panic!() };
        let Item::Array(keys) = &parts[1] else { panic!() };
        for k in keys {
            let Item::Bulk(k) = k else { panic!() };
            assert!(seen.insert(k.clone()), "SCAN returned a key twice");
        }
        cursor = String::from_utf8(next.clone()).unwrap();
        if cursor == "0" {
            break;
        }
    }
    assert_eq!(seen.len(), 500);
    assert!(matches!(run(&s, &["RANDOMKEY"]), Item::Bulk(_)));
    assert!(matches!(run(&s, &["FLUSHDB", "ASYNC", "k"]), Item::Error(_)));
    assert!(matches!(run(&s, &["RANDOMKEY"]), Item::Bulk(_)));
    assert_eq!(run(&s, &["FLUSHDB", "ASYNC"]), ok());
    assert_eq!(run(&s, &["RANDOMKEY"]), Item::Null);
}

#[test]
fn hashes() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    assert_eq!(run(&s, &["HSET", "h", "a", "1", "b", "2"]), Item::Int(2));
    assert_eq!(run(&s, &["HSET", "h", "a", "9", "c", "3"]), Item::Int(1));
    assert_eq!(run(&s, &["HGET", "h", "a"]), bulk("9"));
    assert_eq!(run(&s, &["HMGET", "h", "a", "x"]), Item::Array(vec![bulk("9"), Item::Null]));
    assert_eq!(run(&s, &["HLEN", "h"]), Item::Int(3));
    assert_eq!(run(&s, &["HSETNX", "h", "a", "0"]), Item::Int(0));
    assert_eq!(run(&s, &["HINCRBY", "h", "b", "5"]), Item::Int(7));
    assert_eq!(run(&s, &["HINCRBYFLOAT", "h", "f", "1.5"]), bulk("1.5"));
    assert_eq!(run(&s, &["HSTRLEN", "h", "a"]), Item::Int(1));
    assert_eq!(sorted(run(&s, &["HKEYS", "h"])), vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"f".to_vec()]);
    let Item::Map(pairs) = run(&s, &["HGETALL", "h"]) else { panic!() };
    assert_eq!(pairs.len(), 4);
    assert_eq!(run(&s, &["HDEL", "h", "a", "b", "c", "f", "zz"]), Item::Int(4));
    assert_eq!(run(&s, &["EXISTS", "h"]), Item::Int(0), "an emptied hash is deleted");
    assert_eq!(run(&s, &["HMSET", "h2", "x", "1"]), ok());
    run(&s, &["SET", "str", "v"]);
    assert!(is_error(&run(&s, &["HSET", "str", "a", "1"]), "WRONGTYPE"));
    // Arity is checked before a command runs (the wire layer answers it).
    assert!(!commands::lookup(b"hset").unwrap().arity_ok(3));
}

#[test]
fn lists() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    assert_eq!(run(&s, &["LPUSH", "l", "a", "b"]), Item::Int(2));
    assert_eq!(run(&s, &["RPUSH", "l", "c"]), Item::Int(3));
    assert_eq!(run(&s, &["LRANGE", "l", "0", "-1"]), bulks(&["b", "a", "c"]));
    assert_eq!(run(&s, &["LINDEX", "l", "-1"]), bulk("c"));
    assert_eq!(run(&s, &["LSET", "l", "1", "A"]), ok());
    assert!(is_error(&run(&s, &["LSET", "l", "9", "x"]), "ERR index out of range"));
    assert_eq!(run(&s, &["LINSERT", "l", "BEFORE", "c", "x"]), Item::Int(4));
    assert_eq!(run(&s, &["LINSERT", "l", "AFTER", "nope", "x"]), Item::Int(-1));
    assert_eq!(run(&s, &["LPOS", "l", "x"]), Item::Int(2));
    assert_eq!(run(&s, &["LREM", "l", "0", "x"]), Item::Int(1));
    assert_eq!(run(&s, &["LTRIM", "l", "0", "1"]), ok());
    assert_eq!(run(&s, &["LRANGE", "l", "0", "-1"]), bulks(&["b", "A"]));
    assert_eq!(run(&s, &["LPOP", "l"]), bulk("b"));
    assert_eq!(run(&s, &["RPOP", "l", "5"]), bulks(&["A"]));
    assert_eq!(run(&s, &["EXISTS", "l"]), Item::Int(0), "an emptied list is deleted");
    assert_eq!(run(&s, &["LPOP", "l"]), Item::Null);
    assert_eq!(run(&s, &["LPOP", "l", "2"]), Item::NullArray);
    assert_eq!(run(&s, &["LPUSHX", "l", "a"]), Item::Int(0));
    run(&s, &["RPUSH", "src", "1", "2", "3"]);
    assert_eq!(run(&s, &["LMOVE", "src", "dst", "LEFT", "RIGHT"]), bulk("1"));
    assert_eq!(run(&s, &["RPOPLPUSH", "src", "dst"]), bulk("3"));
    assert_eq!(run(&s, &["LRANGE", "dst", "0", "-1"]), bulks(&["3", "1"]));
    // Rotation onto itself.
    assert_eq!(run(&s, &["LMOVE", "dst", "dst", "LEFT", "RIGHT"]), bulk("3"));
    assert_eq!(run(&s, &["LRANGE", "dst", "0", "-1"]), bulks(&["1", "3"]));
    // A blocking pop outside a connection answers at once.
    assert_eq!(run(&s, &["BLPOP", "empty", "dst", "0"]), bulks(&["dst", "1"]));
    assert_eq!(run(&s, &["BLPOP", "empty", "0"]), Item::NullArray);
    run(&s, &["SET", "str", "v"]);
    assert!(is_error(&run(&s, &["LMOVE", "dst", "str", "LEFT", "LEFT"]), "WRONGTYPE"));
    assert_eq!(run(&s, &["LLEN", "dst"]), Item::Int(1), "a refused move moves nothing");
}

#[test]
fn sets() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    assert_eq!(run(&s, &["SADD", "a", "1", "2", "3", "3"]), Item::Int(3));
    run(&s, &["SADD", "b", "2", "3", "4"]);
    assert_eq!(run(&s, &["SISMEMBER", "a", "2"]), Item::Int(1));
    assert_eq!(
        run(&s, &["SMISMEMBER", "a", "1", "9"]),
        Item::Array(vec![Item::Int(1), Item::Int(0)])
    );
    assert_eq!(sorted(run(&s, &["SINTER", "a", "b"])), vec![b"2".to_vec(), b"3".to_vec()]);
    assert_eq!(sorted(run(&s, &["SUNION", "a", "b"])).len(), 4);
    assert_eq!(sorted(run(&s, &["SDIFF", "a", "b"])), vec![b"1".to_vec()]);
    assert_eq!(run(&s, &["SINTERSTORE", "c", "a", "b"]), Item::Int(2));
    assert_eq!(run(&s, &["SCARD", "c"]), Item::Int(2));
    assert_eq!(run(&s, &["SINTERCARD", "2", "a", "b", "LIMIT", "1"]), Item::Int(1));
    assert_eq!(run(&s, &["SMOVE", "a", "b", "1"]), Item::Int(1));
    assert_eq!(run(&s, &["SMOVE", "a", "b", "1"]), Item::Int(0));
    let Item::Bulk(m) = run(&s, &["SPOP", "c"]) else { panic!() };
    assert!(m == b"2" || m == b"3");
    assert_eq!(run(&s, &["SCARD", "c"]), Item::Int(1));
    assert_eq!(sorted(run(&s, &["SRANDMEMBER", "b", "10"])).len(), 4);
    let Item::Array(rep) = run(&s, &["SRANDMEMBER", "b", "-10"]) else { panic!() };
    assert_eq!(rep.len(), 10, "a negative count may repeat");
    assert_eq!(run(&s, &["SREM", "c", "2", "3"]), Item::Int(1));
    assert_eq!(run(&s, &["EXISTS", "c"]), Item::Int(0));
    // SINTERSTORE with an empty result deletes the destination.
    run(&s, &["SADD", "dest", "x"]);
    assert_eq!(run(&s, &["SINTERSTORE", "dest", "a", "nothing"]), Item::Int(0));
    assert_eq!(run(&s, &["EXISTS", "dest"]), Item::Int(0));
}

#[test]
fn sorted_sets() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    assert_eq!(run(&s, &["ZADD", "z", "1", "a", "2", "b", "3", "c"]), Item::Int(3));
    assert_eq!(run(&s, &["ZADD", "z", "XX", "CH", "5", "a", "9", "nope"]), Item::Int(1));
    assert_eq!(run(&s, &["ZADD", "z", "GT", "1", "a"]), Item::Int(0));
    assert_eq!(run(&s, &["ZSCORE", "z", "a"]), Item::Double(5.0));
    assert_eq!(run(&s, &["ZADD", "z", "INCR", "1", "a"]), Item::Double(6.0));
    assert_eq!(run(&s, &["ZINCRBY", "z", "-4", "a"]), Item::Double(2.0));
    assert_eq!(run(&s, &["ZRANGE", "z", "0", "-1"]), bulks(&["a", "b", "c"]), "ties order by member");
    assert_eq!(run(&s, &["ZREVRANGE", "z", "0", "0"]), bulks(&["c"]));
    assert_eq!(run(&s, &["ZRANK", "z", "c"]), Item::Int(2));
    assert_eq!(run(&s, &["ZREVRANK", "z", "c"]), Item::Int(0));
    assert_eq!(
        run(&s, &["ZRANK", "z", "b", "WITHSCORE"]),
        Item::Array(vec![Item::Int(1), Item::Double(2.0)])
    );
    assert_eq!(run(&s, &["ZCOUNT", "z", "(2", "+inf"]), Item::Int(1));
    assert_eq!(run(&s, &["ZRANGEBYSCORE", "z", "2", "3"]), bulks(&["a", "b", "c"]));
    assert_eq!(run(&s, &["ZRANGEBYSCORE", "z", "-inf", "+inf", "LIMIT", "1", "1"]), bulks(&["b"]));
    assert_eq!(run(&s, &["ZREVRANGEBYSCORE", "z", "+inf", "(2"]), bulks(&["c"]));
    assert_eq!(run(&s, &["ZRANGE", "z", "(2", "3", "BYSCORE"]), bulks(&["c"]));
    assert_eq!(run(&s, &["ZRANGE", "z", "3", "2", "BYSCORE", "REV", "LIMIT", "0", "2"]), bulks(&["c", "b"]));
    assert_eq!(
        run(&s, &["ZRANGE", "z", "0", "0", "WITHSCORES"]),
        Item::Array(vec![bulk("a"), Item::Double(2.0)])
    );
    assert!(is_error(&run(&s, &["ZRANGE", "z", "0", "1", "LIMIT", "0", "1"]), "ERR syntax error, LIMIT"));
    // Lex ranges on equal scores.
    run(&s, &["ZADD", "lex", "0", "apple", "0", "banana", "0", "cherry"]);
    assert_eq!(run(&s, &["ZRANGEBYLEX", "lex", "[b", "+"]), bulks(&["banana", "cherry"]));
    assert_eq!(run(&s, &["ZLEXCOUNT", "lex", "-", "(c"]), Item::Int(2));
    assert_eq!(run(&s, &["ZREVRANGEBYLEX", "lex", "+", "[b"]), bulks(&["cherry", "banana"]));
    assert_eq!(run(&s, &["ZPOPMIN", "z"]), Item::Array(vec![bulk("a"), Item::Double(2.0)]));
    assert_eq!(run(&s, &["ZPOPMAX", "z", "1"]), Item::Array(vec![bulk("c"), Item::Double(3.0)]));
    assert_eq!(run(&s, &["ZCARD", "z"]), Item::Int(1));
    // Unions and intersections, with weights and aggregation.
    run(&s, &["ZADD", "x", "1", "a", "2", "b"]);
    run(&s, &["ZADD", "y", "10", "b", "20", "c"]);
    assert_eq!(run(&s, &["ZUNIONSTORE", "u", "2", "x", "y", "WEIGHTS", "1", "2"]), Item::Int(3));
    assert_eq!(run(&s, &["ZSCORE", "u", "b"]), Item::Double(22.0));
    assert_eq!(run(&s, &["ZINTERSTORE", "i", "2", "x", "y", "AGGREGATE", "MAX"]), Item::Int(1));
    assert_eq!(run(&s, &["ZSCORE", "i", "b"]), Item::Double(10.0));
    assert_eq!(run(&s, &["ZDIFF", "2", "x", "y"]), bulks(&["a"]));
    // A plain set takes part with score 1.
    run(&s, &["SADD", "plain", "a"]);
    assert_eq!(run(&s, &["ZUNIONSTORE", "u2", "2", "x", "plain"]), Item::Int(2));
    assert_eq!(run(&s, &["ZSCORE", "u2", "a"]), Item::Double(2.0));
    assert_eq!(run(&s, &["ZREMRANGEBYSCORE", "u", "-inf", "(20"]), Item::Int(1));
    assert_eq!(run(&s, &["ZREMRANGEBYRANK", "u", "0", "0"]), Item::Int(1));
    assert!(is_error(&run(&s, &["ZADD", "z", "nan", "m"]), "ERR value is not a valid float"));
    assert!(is_error(&run(&s, &["ZADD", "z", "NX", "XX", "1", "m"]), "ERR XX and NX"));
}

#[test]
fn every_command_runs_inside_a_transaction() {
    let _settings = default_settings();
    // Each needs only what its key spec locks; a wrong spec panics.
    let s = KvCache::new(0);
    let script: &[&[&str]] = &[
        &["SET", "a", "1"],
        &["MSET", "b", "2", "c", "3"],
        &["MGET", "a", "b", "c"],
        &["INCR", "n"],
        &["RENAME", "a", "a2"],
        &["COPY", "a2", "a3"],
        &["DEL", "a2", "a3", "zz"],
        &["EXISTS", "b", "c"],
        &["RPUSH", "l1", "x", "y"],
        &["LMOVE", "l1", "l2", "LEFT", "RIGHT"],
        &["RPOPLPUSH", "l1", "l2"],
        &["BLPOP", "l2", "l3", "0"],
        &["BLMOVE", "l2", "l4", "LEFT", "LEFT", "0"],
        &["SADD", "s1", "a", "b"],
        &["SADD", "s2", "b"],
        &["SINTERSTORE", "s3", "s1", "s2"],
        &["SUNION", "s1", "s2"],
        &["SMOVE", "s1", "s2", "a"],
        &["SINTERCARD", "2", "s1", "s2"],
        &["ZADD", "z1", "1", "a"],
        &["ZUNIONSTORE", "z2", "2", "z1", "s1"],
        &["ZINTER", "2", "z1", "z2"],
        &["HSET", "h", "f", "v"],
        &["HEXPIRE", "h", "100", "FIELDS", "1", "f"],
        &["HTTL", "h", "FIELDS", "1", "f"],
        &["HPERSIST", "h", "FIELDS", "1", "f"],
        &["KEYS", "*"],
        &["SCAN", "0"],
        &["DBSIZE"],
        &["RANDOMKEY"],
        &["OBJECT", "ENCODING", "h"],
        &["MEMORY", "USAGE", "h"],
        &["FLUSHDB"],
    ];
    for cmd in script {
        let item = run_pinned(&s, cmd);
        assert!(!matches!(item, Item::Error(_)), "{cmd:?} -> {item:?}");
    }
}

#[test]
fn eviction_keeps_the_store_under_its_bound() {
    let _settings = OwnedSettings::take();
    let s = KvCache::new(0);
    super::set_max_memory(4 * 1024 * 1024);
    super::set_eviction_policy(EvictionPolicy::AllKeysLru);
    let value = "x".repeat(512);
    for i in 0..50_000 {
        let item = run(&s, &["SET", &format!("k{i}"), &value]);
        assert_eq!(item, ok());
    }
    let stats = s.stats();
    assert!(stats.used <= 4 * 1024 * 1024 + 64 * 1024, "used {} over the bound", stats.used);
    assert!(stats.evicted > 0);
    // Under noeviction a full store refuses instead.
    super::set_eviction_policy(EvictionPolicy::NoEviction);
    let mut refused = 0;
    for i in 0..50_000 {
        if is_error(&run(&s, &["SET", &format!("again{i}"), &value]), "OOM") {
            refused += 1;
        }
    }
    assert!(refused > 0);
}

/// Where customers share the server, `maxmemory` bounds a database's sixteen
/// stores together: `SELECT n` is not another whole bound.
#[test]
fn numbered_stores_share_one_bound() {
    let _settings = OwnedSettings::take();
    let bound = 16 * 1024 * 1024;
    super::set_max_memory(bound);
    let held = |handle: &KvCacheHandle| -> usize {
        (0..super::DATABASES).filter_map(|d| handle.existing(d)).map(|s| s.stats().used).sum()
    };
    let value = "x".repeat(512);
    let fill = |handle: &KvCacheHandle| {
        for d in 0..super::DATABASES {
            for i in 0..10_000 {
                run(handle.db(d), &["SET", &format!("k{i}"), &value]);
            }
        }
    };

    super::set_eviction_policy(EvictionPolicy::NoEviction);
    let shared = KvCacheHandle::build(None, true);
    fill(&shared);
    assert!(held(&shared) <= bound + 64 * 1024, "{} held under a bound of {bound}", held(&shared));
    // Emptying one store gives its room to the others.
    for d in 0..super::DATABASES {
        shared.db(d).flush();
    }
    assert_eq!(held(&shared), 0);
    assert_eq!(run(shared.db(9), &["SET", "k", &value]), ok());

    // An evicting policy lets every store take keys, and still holds less
    // than twice the bound.
    super::set_eviction_policy(EvictionPolicy::AllKeysLru);
    let evicting = KvCacheHandle::build(None, true);
    fill(&evicting);
    assert!(held(&evicting) <= bound * 2, "{} held under a bound of {bound}", held(&evicting));
    assert_eq!(run(evicting.db(15), &["SET", "last", &value]), ok());
    // One value larger than a stripe's share is taken while the whole has
    // room for it, and not past that.
    let roomy = KvCacheHandle::build(None, true);
    assert_eq!(run(roomy.db(0), &["SET", "big", &"x".repeat(12 << 20)]), ok());
    assert!(is_error(&run(roomy.db(1), &["SET", "big", &"x".repeat(12 << 20)]), "OOM"));

    // A server without the policy is as it was.
    super::set_eviction_policy(EvictionPolicy::NoEviction);
    let apart = KvCacheHandle::build(None, false);
    fill(&apart);
    assert!(held(&apart) > bound * 4);
}

/// Every database's stores have a ceiling together where customers share the
/// server: each had its own bound, and a few databases the whole memory.
#[test]
fn stores_of_every_database_have_a_ceiling_together() {
    let _settings = OwnedSettings::take();
    let before = super::store::everyone();
    let (one, two) = (KvCacheHandle::build(None, true), KvCacheHandle::build(None, true));
    let big = "x".repeat(20 << 20);
    for handle in [&one, &two] {
        assert_eq!(run(handle.db(3), &["SET", "big", &big]), ok());
    }
    let held = super::store::everyone() - before;
    assert!((40 << 20..41 << 20).contains(&held), "{held}");
    {
        let store = two.db(0);
        let shard = store.cell_at(0).lock.read();
        assert!(shard.fits_everyone(1 << 20, before + (42 << 20)));
        assert!(!shard.fits_everyone(1 << 20, before + (40 << 20)), "the two are past it together");
        let new = KvCacheHandle::build(None, true);
        assert!(new.db(0).cell_at(0).lock.read().fits_everyone(1 << 20, before + (40 << 20)), "one that has nothing");
    }
    // One that is dropped gives its part back.
    drop((one, two));
    assert_eq!(super::store::everyone(), before);
}

/// Hash fields the background sweep removes are no longer counted for their
/// database, nor for all of them together.
#[test]
fn swept_hash_fields_give_their_memory_back() {
    let _settings = OwnedSettings::take();
    let before = super::store::everyone();
    let handle = KvCacheHandle::build(None, true);
    let big = "x".repeat(1 << 20);
    for key in ["kept", "gone"] {
        run(handle.db(0), &["HSET", key, "f", &big]);
        run(handle.db(0), &["HPEXPIRE", key, "1", "FIELDS", "1", "f"]);
    }
    run(handle.db(0), &["HSET", "kept", "g", "1"]);
    std::thread::sleep(std::time::Duration::from_millis(20));
    // The commands above may have removed a field already; the sweep has the
    // rest.
    for _ in 0..64 {
        handle.db(0).sweep(usize::MAX);
    }
    assert!(super::store::everyone() - before < 1 << 16, "{}", super::store::everyone() - before);
    drop(handle);
    assert_eq!(super::store::everyone(), before);
}

/// The store's settings (`maxmemory`, the eviction policy) are process-wide,
/// and every test here runs a store under them. A test that changes them
/// takes this for writing, through [`OwnedSettings`]; every other test takes
/// it for reading, so none runs under another's bound: a 4 MiB `maxmemory`
/// is 4 KiB a shard, and a concurrent multi-megabyte `SET` was refused with
/// `OOM`, or a concurrent test's keys evicted, depending on the policy.
static SETTINGS: parking_lot::RwLock<()> = parking_lot::RwLock::new(());

/// The process-wide settings at their defaults, for this test's duration;
/// `pub(crate)` for the tests elsewhere (replication's) that write to a store.
pub(crate) fn default_settings() -> parking_lot::RwLockReadGuard<'static, ()> {
    SETTINGS.read()
}

/// The process-wide settings, owned by one test and put back to their
/// defaults when it ends, panicking or not.
struct OwnedSettings(#[allow(dead_code)] parking_lot::RwLockWriteGuard<'static, ()>);

impl OwnedSettings {
    fn take() -> OwnedSettings {
        OwnedSettings(SETTINGS.write())
    }
}

impl Drop for OwnedSettings {
    fn drop(&mut self) {
        super::set_max_memory(0);
        super::set_eviction_policy(EvictionPolicy::NoEviction);
        super::set_warm_restart(false);
    }
}

// --- over a clean stop (`--kv-warm-restart`)

const WARM_MARK: u64 = 131_074;

fn warm_handle(dir: &std::path::Path, within: u64) -> KvCacheHandle {
    let handle = KvCacheHandle::new(Some(dir.to_str().unwrap()));
    handle.fill_from(WARM_MARK, within);
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while handle.loading() {
        assert!(std::time::Instant::now() < until, "still loading");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    handle
}

/// What a clean stop does with one database's store.
fn warm_stop(handle: &KvCacheHandle, dir: &std::path::Path) {
    let soon = std::time::Instant::now() + std::time::Duration::from_secs(60);
    assert!(handle.close(soon));
    assert!(!handle.nothing_to_hand_over());
    handle.write_warm(dir, WARM_MARK, soon);
    assert!(dir.join("kv.warm").exists());
}

#[test]
fn a_clean_stop_hands_the_store_to_one_start() {
    let _settings = OwnedSettings::take();
    super::set_warm_restart(true);
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // Loaded within the open, and behind it.
    for within in [u64::MAX, 0] {
        let (first, other) = (warm_handle(a.path(), within), warm_handle(b.path(), within));
        let s = first.db(0).clone();
        run(&s, &["SET", "s", "v\r\n\0bin"]);
        run(&s, &["SET", "ttl", "v", "EX", "1000"]);
        run(&s, &["SET", "gone", "v", "PX", "30"]);
        run(&s, &["HSET", "h", "a", "1", "b", "2"]);
        run(&s, &["ZADD", "z", "1.5", "a", "-2", "b"]);
        run(&s, &["SET", "deleted", "v"]);
        run(&s, &["DEL", "deleted"]);
        run(&first.db(3).clone(), &["SET", "in3", "x"]);
        run(&other.db(0).clone(), &["SET", "theirs", "x"]);
        warm_stop(&first, a.path());
        warm_stop(&other, b.path());
        // Its lifetime runs out while the server is down.
        std::thread::sleep(std::time::Duration::from_millis(60));

        let second = warm_handle(a.path(), within);
        assert!(!a.path().join("kv.warm").exists(), "deleted before its content was used");
        let r = second.db(0).clone();
        assert_eq!(run(&r, &["GET", "s"]), Item::Bulk(b"v\r\n\0bin".to_vec()));
        assert!(matches!(run(&r, &["TTL", "ttl"]), Item::Int(t) if t > 900 && t <= 1000));
        assert_eq!(run(&r, &["ZRANGE", "z", "0", "-1"]), bulks(&["b", "a"]));
        assert_eq!(run(&r, &["HGET", "h", "b"]), bulk("2"));
        assert_eq!(run(&r, &["EXISTS", "gone", "deleted", "theirs"]), Item::Int(0));
        assert_eq!(run(&second.db(3).clone(), &["GET", "in3"]), bulk("x"));
        // A key deleted after the load stays deleted, and the store is not
        // on disk any more: a crash here starts empty.
        assert_eq!(run(&r, &["DEL", "s"]), Item::Int(1));
        assert!(second.is_dirty());
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(run(&r, &["GET", "s"]), Item::Null);
        assert!(warm_handle(a.path(), within).existing(0).is_none(), "used twice");
        let theirs = warm_handle(b.path(), within);
        assert_eq!(run(&theirs.db(0).clone(), &["KEYS", "*"]), bulks(&["theirs"]));
    }
}

#[test]
fn a_file_of_another_start_or_with_the_switch_off_is_deleted() {
    let _settings = OwnedSettings::take();
    super::set_warm_restart(true);
    let dir = tempfile::tempdir().unwrap();
    let stop = || {
        let handle = warm_handle(dir.path(), u64::MAX);
        run(&handle.db(0).clone(), &["SET", "k", "v"]);
        warm_stop(&handle, dir.path());
    };
    stop();
    // An older version opened the database in between: its ids moved on.
    let handle = KvCacheHandle::new(Some(dir.path().to_str().unwrap()));
    handle.fill_from(WARM_MARK + 65_536, u64::MAX);
    assert!(handle.existing(0).is_none());
    assert!(!dir.path().join("kv.warm").exists());
    stop();
    super::set_warm_restart(false);
    assert!(warm_handle(dir.path(), u64::MAX).existing(0).is_none());
    assert!(!dir.path().join("kv.warm").exists());
}

/// The start may have less memory than the one before it.
#[test]
fn a_handed_over_store_keeps_to_the_new_bound() {
    let _settings = OwnedSettings::take();
    super::set_warm_restart(true);
    let dir = tempfile::tempdir().unwrap();
    let handle = warm_handle(dir.path(), u64::MAX);
    let value = "v".repeat(1000);
    for i in 0..4000 {
        run(&handle.db(0).clone(), &["SET", &format!("k{i}"), &value]);
    }
    let used = handle.db(0).stats().used;
    warm_stop(&handle, dir.path());
    super::set_max_memory(used / 4);
    let second = warm_handle(dir.path(), 0);
    let kept = second.db(0).stats().used;
    assert!(kept <= used / 4 && kept > used / 8, "{kept} of {used}");
}

/// An emptied store is handed over as empty where an old snapshot would
/// otherwise be loaded in its place.
#[test]
fn an_old_snapshot_does_not_come_back_after_a_clean_stop() {
    let _settings = OwnedSettings::take();
    super::set_warm_restart(true);
    let dir = tempfile::tempdir().unwrap();
    let handle = warm_handle(dir.path(), u64::MAX);
    run(&handle.db(0).clone(), &["SET", "k", "v"]);
    handle.save().unwrap();
    run(&handle.db(0).clone(), &["DEL", "k"]);
    warm_stop(&handle, dir.path());
    let second = warm_handle(dir.path(), u64::MAX);
    assert_eq!(run(&second.db(0).clone(), &["GET", "k"]), Item::Null);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_a_loading_store_refuses_and_a_closing_one_answers_nothing() {
    use std::sync::atomic::Ordering;
    let _settings = default_settings();
    let (port, handle) = start_server().await;
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "v"]).await, "+OK");
    handle.inner().state.store(super::LOADING, Ordering::SeqCst);
    for command in [&["GET", "k"][..], &["SET", "k", "w"], &["PING"], &["DEL", "k"]] {
        let answer = c.call(command).await;
        assert!(answer.contains("LOADING"), "{command:?}: {answer}");
    }
    assert!(c.call(&["INFO", "persistence"]).await.contains("loading:1"));
    assert!(handle.save().is_err(), "half a store is not saved over the file");
    // A statement waits instead.
    let waiting = {
        let handle = handle.clone();
        tokio::spawn(async move { super::sql::execute("KV DEL k", &handle, true).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert!(!waiting.is_finished());
    drop(super::Load(handle.clone()));
    let ran = tokio::time::timeout(std::time::Duration::from_secs(30), waiting).await;
    ran.expect("woken when the load ended").unwrap();
    assert_eq!(c.call(&["EXISTS", "k"]).await, ":0");

    assert!(handle.close(std::time::Instant::now() + std::time::Duration::from_secs(10)));
    c.send(&["SET", "late", "v"]).await;
    assert_eq!(c.read().await, "<closed>", "an answer to a write the file may not hold");
}

#[test]
fn memory_accounting_returns_to_zero() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    for i in 0..1000 {
        let k = format!("k{i}");
        run(&s, &["SET", &k, "value"]);
        run(&s, &["HSET", &format!("h{i}"), "a", "1", "b", "22"]);
        run(&s, &["RPUSH", &format!("l{i}"), "x", "y"]);
        run(&s, &["SADD", &format!("s{i}"), "x"]);
        run(&s, &["ZADD", &format!("z{i}"), "1", "x"]);
        run(&s, &["APPEND", &k, "more"]);
        run(&s, &["HDEL", &format!("h{i}"), "a"]);
        run(&s, &["LPOP", &format!("l{i}")]);
        run(&s, &["INCR", &format!("n{i}")]);
    }
    assert!(s.stats().used > 0);
    run(&s, &["FLUSHDB"]);
    assert_eq!(s.stats().used, 0);
    for i in 0..100 {
        run(&s, &["SET", &format!("k{i}"), "v"]);
        run(&s, &["ZADD", "z", &i.to_string(), &format!("m{i}")]);
    }
    for i in 0..100 {
        run(&s, &["DEL", &format!("k{i}")]);
        run(&s, &["ZREM", "z", &format!("m{i}")]);
    }
    assert_eq!(s.stats().used, 0, "deletes return every byte they charged");
}

#[test]
fn concurrent_increments_and_moves_are_atomic() {
    let _settings = default_settings();
    let s = Arc::new(KvCache::new(0));
    let threads = 8;
    let per = 20_000;
    run(&s, &["RPUSH", "ring", "0", "1", "2", "3", "4", "5", "6", "7"]);
    std::thread::scope(|scope| {
        for t in 0..threads {
            let s = s.clone();
            scope.spawn(move || {
                for i in 0..per {
                    run(&s, &["INCR", "counter"]);
                    run(&s, &["HINCRBY", "h", "f", "1"]);
                    // Atomic multi-key writes, read back atomically.
                    let v = (t * per + i).to_string();
                    run(&s, &["MSET", "pa", &v, "pb", &v]);
                    let Item::Array(both) = run(&s, &["MGET", "pa", "pb"]) else { panic!() };
                    assert_eq!(both[0], both[1], "MGET saw half an MSET");
                    // Elements move between lists but are never lost.
                    run(&s, &["LMOVE", "ring", "ring2", "LEFT", "RIGHT"]);
                    run(&s, &["LMOVE", "ring2", "ring", "LEFT", "RIGHT"]);
                }
            });
        }
    });
    assert_eq!(run(&s, &["GET", "counter"]), bulk(&(threads * per).to_string()));
    assert_eq!(run(&s, &["HGET", "h", "f"]), bulk(&(threads * per).to_string()));
    let Item::Int(a) = run(&s, &["LLEN", "ring"]) else { panic!() };
    let Item::Int(b) = run(&s, &["LLEN", "ring2"]) else { panic!() };
    assert_eq!(a + b, 8);
}

#[test]
fn snapshot_round_trips_every_type() {
    let _settings = default_settings();
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = KvCacheHandle::new(Some(dir.path().to_str().unwrap()));
    let s = handle.db(0).clone();
    run(&s, &["SET", "s", "v\r\n\0bin"]);
    run(&s, &["INCR", "n"]);
    run(&s, &["SET", "ttl", "v", "EX", "1000"]);
    run(&s, &["SET", "gone", "v", "PX", "1"]);
    run(&s, &["HSET", "h", "a", "1", "b", "2"]);
    run(&s, &["RPUSH", "l", "x", "y", "z"]);
    run(&s, &["SADD", "set", "p", "q"]);
    run(&s, &["ZADD", "z", "1.5", "a", "-2", "b"]);
    run(&handle.db(3).clone(), &["SET", "in3", "x"]);
    assert!(handle.is_dirty());
    let saved = handle.save().expect("save");
    assert!(saved >= 8);
    assert!(!handle.is_dirty());
    std::thread::sleep(std::time::Duration::from_millis(5));

    let reopened = KvCacheHandle::new(Some(dir.path().to_str().unwrap()));
    reopened.load_snapshot_if_present();
    let r = reopened.db(0).clone();
    assert_eq!(run(&r, &["GET", "s"]), Item::Bulk(b"v\r\n\0bin".to_vec()));
    assert_eq!(run(&r, &["INCR", "n"]), Item::Int(2));
    assert!(matches!(run(&r, &["TTL", "ttl"]), Item::Int(t) if t > 990));
    assert_eq!(run(&r, &["EXISTS", "gone"]), Item::Int(0));
    assert_eq!(run(&r, &["HGET", "h", "b"]), bulk("2"));
    assert_eq!(run(&r, &["LRANGE", "l", "0", "-1"]), bulks(&["x", "y", "z"]));
    assert_eq!(run(&r, &["SCARD", "set"]), Item::Int(2));
    assert_eq!(run(&r, &["ZRANGE", "z", "0", "-1"]), bulks(&["b", "a"]));
    assert_eq!(run(&reopened.db(3).clone(), &["GET", "in3"]), bulk("x"));

    // A torn file is refused whole, not loaded in part.
    let path = dir.path().join(super::SNAPSHOT_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    let n = bytes.len();
    bytes[n / 2] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    let torn = KvCacheHandle::new(Some(dir.path().to_str().unwrap()));
    assert!(super::snapshot::load(&torn, &path, false).is_err());
    assert!(torn.existing(0).is_none(), "nothing was loaded from a torn file");
}

#[test]
fn sql_rows_have_the_described_shape() {
    let _settings = default_settings();
    use super::sql::{Cell, rows_for_test};
    let rows = rows_for_test(
        Item::Map(vec![(bulk("f"), bulk("v"))]),
        &["HGETALL", "h"],
    )
    .unwrap();
    assert_eq!(rows, vec![vec![Cell::Text("f".into()), Cell::Text("v".into())]]);
    let rows = rows_for_test(Item::Null, &["GET", "k"]).unwrap();
    assert!(rows.is_empty(), "a missing key is no row");
    let rows = rows_for_test(Item::Array(vec![bulk("a"), Item::Double(1.5)]), &["ZPOPMIN", "z"]).unwrap();
    assert_eq!(rows, vec![vec![Cell::Text("a".into()), Cell::Float(1.5)]]);
    assert!(rows_for_test(Item::Bulk(vec![0xff, 0xfe]), &["GET", "k"]).is_err(), "not UTF-8 is refused");
    let rows = rows_for_test(
        Item::Array(vec![bulk("0"), Item::Array(vec![])]),
        &["SCAN", "0"],
    )
    .unwrap();
    assert_eq!(rows, vec![vec![Cell::Text("0".into()), Cell::Null]]);
}

#[tokio::test]
async fn sql_binary_values_round_trip() {
    let _settings = default_settings();
    let handle = KvCacheHandle::new(None);
    let key = "x'00ff'";
    let value = [0xfe, 0x00, 0x80, 0x27];
    let set = super::sql::execute(&format!("KV SET {key} x'fe008027'"), &handle, true).await;
    assert_eq!(set[0], 2, "{:?}", String::from_utf8_lossy(&set));
    let text = super::sql::execute(&format!("KV GET {key}"), &handle, true).await;
    assert_eq!(text[0], 3, "text mode refuses bytes that are not UTF-8");
    let got = super::sql::execute(&format!("KV BINARY GET {key}"), &handle, true).await;
    assert_eq!(got[0], 2, "{:?}", String::from_utf8_lossy(&got));
    // One row, one cell: its bytes and then its type tag, `bytea`.
    let tag = crate::core::db_type::DbType::BYTEA.to_byte();
    assert!(
        got.ends_with(&[value.as_slice(), &[tag]].concat()),
        "{got:?}"
    );
    // The key really is the two bytes: a text key of the same spelling is
    // another key.
    let other = super::sql::execute("KV EXISTS '00ff'", &handle, true).await;
    assert!(other.ends_with(&[&0i64.to_le_bytes()[..], &[crate::core::db_type::DbType::I64.to_byte()]].concat()));
}

/// A session that does not administer the process is refused by the command
/// the reader makes of the text, not by how the text spells it.
#[tokio::test]
async fn sql_administers_only_for_an_administrator() {
    let _settings = OwnedSettings::take();
    let handle = KvCacheHandle::new(None);
    super::set_max_memory(64 << 20);
    for sql in [
        "KV CONFIG SET maxmemory 0",
        "KV 'CONFIG' SET maxmemory 0",
        "KV x'434f4e464947' SET maxmemory 0",
        "KV BINARY CONFIG SET maxmemory 0",
        "KV BINARY 'config' 'set' maxmemory 0",
        "KV config resetstat",
        "KV 'FLUSHALL'",
        "KV x'53415645'",
        "KV BINARY BGSAVE",
    ] {
        let answer = super::sql::execute(sql, &handle, false).await;
        assert_eq!(answer[0], 3, "{sql} ran");
        let said = String::from_utf8_lossy(&answer[1..]).into_owned();
        assert!(said.starts_with("permission denied"), "{sql}: {said}");
    }
    assert_eq!(super::max_memory(), 64 << 20);
    // Its own data stays its own to read and to empty.
    for sql in ["KV SET k v", "KV GET k", "KV FLUSHDB", "KV CONFIG GET maxmemory", "KV INFO"] {
        let answer = super::sql::execute(sql, &handle, false).await;
        assert_eq!(answer[0], 2, "{sql}: {}", String::from_utf8_lossy(&answer));
    }
    let info = super::sql::execute("KV INFO", &handle, false).await;
    let info = String::from_utf8_lossy(&info).into_owned();
    for process in ["process_id", "maxmemory_policy", "kv_snapshot"] {
        assert!(!info.contains(process), "KV INFO told a tenant {process}: {info}");
    }
    let changed = super::sql::execute("KV 'CONFIG' SET maxmemory 0", &handle, true).await;
    assert_eq!(changed[0], 2, "{}", String::from_utf8_lossy(&changed));
}

// ---------------------------------------------------------------------------
// Over TCP
// ---------------------------------------------------------------------------

/// What a test client talks over: TCP or a unix socket.
trait TestIo: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> TestIo for T {}

/// A minimal RESP client: sends commands, reads whole replies.
struct Client {
    sock: Box<dyn TestIo>,
    buf: Vec<u8>,
}

impl Client {
    async fn connect(port: u16) -> Client {
        Client {
            sock: Box::new(tokio::net::TcpStream::connect(("127.0.0.1", port)).await.expect("connect")),
            buf: Vec::new(),
        }
    }

    #[cfg(unix)]
    async fn connect_unix(path: &std::path::Path) -> Client {
        Client {
            sock: Box::new(tokio::net::UnixStream::connect(path).await.expect("connect")),
            buf: Vec::new(),
        }
    }

    fn encode(args: &[&str]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            out.extend_from_slice(a.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    async fn send(&mut self, args: &[&str]) {
        use tokio::io::AsyncWriteExt;
        self.sock.write_all(&Self::encode(args)).await.expect("write");
    }

    async fn send_raw(&mut self, bytes: &[u8]) {
        use tokio::io::AsyncWriteExt;
        self.sock.write_all(bytes).await.expect("write");
    }

    /// One whole reply, rendered as text for easy comparison.
    async fn read(&mut self) -> String {
        use tokio::io::AsyncReadExt;
        loop {
            if let Some((text, used)) = parse_reply(&self.buf) {
                self.buf.drain(..used);
                return text;
            }
            let mut chunk = [0u8; 4096];
            let n = tokio::time::timeout(std::time::Duration::from_secs(10), self.sock.read(&mut chunk))
                .await
                .expect("reply within 10s")
                .expect("read");
            if n == 0 {
                return "<closed>".into();
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    async fn call(&mut self, args: &[&str]) -> String {
        self.send(args).await;
        self.read().await
    }
}

fn parse_reply(buf: &[u8]) -> Option<(String, usize)> {
    let eol = buf.windows(2).position(|w| w == b"\r\n")?;
    let line = std::str::from_utf8(&buf[1..eol]).ok()?;
    let after = eol + 2;
    match buf.first()? {
        b'+' | b'-' | b':' | b',' | b'#' => Some((format!("{}{}", buf[0] as char, line), after)),
        b'_' => Some(("nil".into(), after)),
        b'$' => {
            let n: i64 = line.parse().ok()?;
            if n < 0 {
                return Some(("nil".into(), after));
            }
            let end = after + n as usize;
            if buf.len() < end + 2 {
                return None;
            }
            Some((String::from_utf8_lossy(&buf[after..end]).into(), end + 2))
        }
        b'*' | b'%' | b'~' | b'>' => {
            let n: i64 = line.parse().ok()?;
            if n < 0 {
                return Some(("nil".into(), after));
            }
            let n = if buf[0] == b'%' { n * 2 } else { n };
            let mut at = after;
            let mut parts = Vec::new();
            for _ in 0..n {
                let (text, used) = parse_reply(&buf[at..])?;
                parts.push(text);
                at += used;
            }
            Some((format!("[{}]", parts.join(",")), at))
        }
        _ => None,
    }
}

async fn start_server() -> (u16, KvCacheHandle) {
    let database = rclite::Arc::new(crate::core::database::Database::new_with_backend("kvtest", true).await);
    let handle = database.kv_cache.clone();
    let config = super::resp::RespConfig {
        addr: "127.0.0.1".into(),
        port: Some(0),
        socket: None,
        auth: super::resp::RespAuth::Trust,
        threads: Some(2),
        tls: None,
    };
    let listener = super::resp::bind(&config).await.expect("bind");
    let port = listener.tcp_port().unwrap();
    tokio::spawn(super::resp::serve(listener, database, handle.clone(), config));
    (port, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_pipelining_transactions_pubsub_and_blocking() {
    let _settings = default_settings();
    let (port, _handle) = start_server().await;
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["PING"]).await, "+PONG");

    // A pipeline: three commands in one write, three replies in order.
    let mut batch = Client::encode(&["SET", "a", "1"]);
    batch.extend(Client::encode(&["INCR", "a"]));
    batch.extend(Client::encode(&["GET", "a"]));
    c.send_raw(&batch).await;
    assert_eq!(c.read().await, "+OK");
    assert_eq!(c.read().await, ":2");
    assert_eq!(c.read().await, "2");

    // A command split across writes is reassembled.
    let whole = Client::encode(&["SET", "split", "value"]);
    c.send_raw(&whole[..7]).await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    c.send_raw(&whole[7..]).await;
    assert_eq!(c.read().await, "+OK");

    // Inline commands, as telnet sends them.
    c.send_raw(b"GET split\r\n").await;
    assert_eq!(c.read().await, "value");

    // MULTI/EXEC, and an error inside one.
    assert_eq!(c.call(&["MULTI"]).await, "+OK");
    assert_eq!(c.call(&["INCR", "a"]).await, "+QUEUED");
    assert_eq!(c.call(&["LPUSH", "a", "x"]).await, "+QUEUED");
    assert_eq!(c.call(&["INCR", "a"]).await, "+QUEUED");
    let exec = c.call(&["EXEC"]).await;
    assert!(exec.starts_with("[:3,-WRONGTYPE"), "{exec}");
    assert!(exec.ends_with(",:4]"), "{exec}");
    // A queued unknown command aborts the whole transaction.
    c.call(&["MULTI"]).await;
    assert!(c.call(&["NOPE"]).await.starts_with("-ERR unknown command"));
    assert!(c.call(&["EXEC"]).await.starts_with("-EXECABORT"));

    // WATCH: a write by another client between WATCH and EXEC aborts it.
    let mut other = Client::connect(port).await;
    assert_eq!(c.call(&["WATCH", "w"]).await, "+OK");
    assert_eq!(other.call(&["SET", "w", "changed"]).await, "+OK");
    c.call(&["MULTI"]).await;
    c.call(&["SET", "w", "mine"]).await;
    assert_eq!(c.call(&["EXEC"]).await, "nil");
    assert_eq!(c.call(&["GET", "w"]).await, "changed");
    // ... and without a conflicting write it commits.
    c.call(&["WATCH", "w"]).await;
    c.call(&["MULTI"]).await;
    c.call(&["SET", "w", "mine"]).await;
    assert_eq!(c.call(&["EXEC"]).await, "[+OK]");

    // Pub/sub, including a pattern.
    let mut sub = Client::connect(port).await;
    assert_eq!(sub.call(&["SUBSCRIBE", "news"]).await, "[subscribe,news,:1]");
    assert_eq!(sub.call(&["PSUBSCRIBE", "n*"]).await, "[psubscribe,n*,:2]");
    assert!(sub.call(&["GET", "a"]).await.starts_with("-ERR Can't execute 'get'"));
    assert_eq!(c.call(&["PUBLISH", "news", "hello"]).await, ":2");
    let mut got = vec![sub.read().await, sub.read().await];
    got.sort();
    assert_eq!(got, vec!["[message,news,hello]", "[pmessage,n*,news,hello]"]);
    assert_eq!(sub.call(&["UNSUBSCRIBE"]).await, "[unsubscribe,news,:1]");
    assert_eq!(sub.call(&["PUNSUBSCRIBE"]).await, "[punsubscribe,n*,:0]");
    assert_eq!(sub.call(&["PING"]).await, "+PONG");

    // A blocking pop waits for a push from another client.
    let mut waiter = Client::connect(port).await;
    waiter.send(&["BLPOP", "jobs", "5"]).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(c.call(&["RPUSH", "jobs", "job-1"]).await, ":1");
    assert_eq!(waiter.read().await, "[jobs,job-1]");
    // ... and times out with nil.
    assert_eq!(waiter.call(&["BLPOP", "nothing", "0.05"]).await, "nil");
    // Two waiters, two pushes: each gets one, none is lost.
    let mut w1 = Client::connect(port).await;
    let mut w2 = Client::connect(port).await;
    w1.send(&["BRPOP", "q", "5"]).await;
    w2.send(&["BRPOP", "q", "5"]).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    c.call(&["LPUSH", "q", "x", "y"]).await;
    let mut both = vec![w1.read().await, w2.read().await];
    both.sort();
    assert_eq!(both, vec!["[q,x]", "[q,y]"]);

    // RESP3 via HELLO.
    let hello = c.call(&["HELLO", "3"]).await;
    assert!(hello.contains("rasterizeddb"), "{hello}");
    assert_eq!(c.call(&["ZADD", "z", "1.5", "m"]).await, ":1");
    assert_eq!(c.call(&["ZSCORE", "z", "m"]).await, ",1.5");
    assert_eq!(c.call(&["GET", "missing"]).await, "nil");

    // CLIENT REPLY SKIP drops the next reply only.
    c.send(&["CLIENT", "REPLY", "SKIP"]).await;
    c.send(&["SET", "silent", "1"]).await;
    assert_eq!(c.call(&["GET", "silent"]).await, "1");

    // SELECT keeps databases apart.
    assert_eq!(c.call(&["SELECT", "2"]).await, "+OK");
    assert_eq!(c.call(&["GET", "a"]).await, "nil");
    assert_eq!(c.call(&["SELECT", "16"]).await, "-ERR DB index is out of range");

    // A protocol error closes the connection after saying why.
    let mut bad = Client::connect(port).await;
    bad.send_raw(b"*1\r\n$-7\r\n").await;
    assert!(bad.read().await.starts_with("-ERR Protocol error"));
    assert_eq!(bad.read().await, "<closed>");

    assert_eq!(c.call(&["QUIT"]).await, "+OK");
}

/// The connection parses a pipeline a window at a time and warms the memory
/// its commands will read before running them. Every reply must still be the
/// one a command-at-a-time server gives, in the same order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_a_pipeline_is_answered_as_if_run_one_command_at_a_time() {
    let _settings = default_settings();
    let (port, _handle) = start_server().await;
    let mut c = Client::connect(port).await;

    // Several windows of writes and reads on distinct keys, then one read of
    // more keys than a window warms, all in one write.
    let mut batch = Vec::new();
    for i in 0..50 {
        batch.extend(Client::encode(&["SET", &format!("k{i}"), &format!("v{i}")]));
    }
    for i in 0..50 {
        batch.extend(Client::encode(&["GET", &format!("k{i}")]));
    }
    let keys: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
    let mut mget = vec!["MGET"];
    mget.extend(keys.iter().map(String::as_str));
    batch.extend(Client::encode(&mget));
    c.send_raw(&batch).await;
    for _ in 0..50 {
        assert_eq!(c.read().await, "+OK");
    }
    for i in 0..50 {
        assert_eq!(c.read().await, format!("v{i}"));
    }
    let all: Vec<String> = (0..50).map(|i| format!("v{i}")).collect();
    assert_eq!(c.read().await, format!("[{}]", all.join(",")));

    // Commands that change what the next one means, in the middle of a
    // pipeline: each later command sees the state the earlier ones left.
    let mut batch = Vec::new();
    let script: &[&[&str]] = &[
        &["SET", "a", "1"],
        &["SELECT", "1"],
        &["SET", "a", "2"],
        &["GET", "a"],
        &["SELECT", "0"],
        &["GET", "a"],
        &["MULTI"],
        &["INCR", "a"],
        &["INCR", "a"],
        &["EXEC"],
        &["GET", "a"],
        &["NOPE"],
        &["CLIENT", "REPLY", "SKIP"],
        &["SET", "a", "skipped"],
        &["GET", "a"],
        &["DEL", "a"],
        &["GET", "a"],
    ];
    for (i, args) in script.iter().enumerate() {
        batch.extend(Client::encode(args));
        // Blank frames between commands are skipped wherever they fall.
        if i % 3 == 0 {
            batch.extend_from_slice(b"*0\r\n\r\n");
        }
    }
    // The batch ends part-way through a command, finished by a later write.
    let last = Client::encode(&["SET", "tail", "done"]);
    batch.extend_from_slice(&last[..9]);
    c.send_raw(&batch).await;
    let expected = [
        "+OK", "+OK", "+OK", "2", "+OK", "1", "+OK", "+QUEUED", "+QUEUED", "[:2,:3]", "3",
    ];
    for want in expected {
        assert_eq!(c.read().await, want);
    }
    assert!(c.read().await.starts_with("-ERR unknown command"));
    for want in ["skipped", ":1", "nil"] {
        assert_eq!(c.read().await, want);
    }
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    c.send_raw(&last[9..]).await;
    assert_eq!(c.read().await, "+OK");
    assert_eq!(c.call(&["GET", "tail"]).await, "done");

    // A malformed frame after good commands: they are answered first, then
    // the error, then the connection closes without running what follows.
    let mut bad = Client::connect(port).await;
    let mut batch = Client::encode(&["SET", "e", "1"]);
    batch.extend(Client::encode(&["INCR", "e"]));
    batch.extend_from_slice(b"*1\r\n$-7\r\n");
    batch.extend(Client::encode(&["INCR", "e"]));
    bad.send_raw(&batch).await;
    assert_eq!(bad.read().await, "+OK");
    assert_eq!(bad.read().await, ":2");
    assert!(bad.read().await.starts_with("-ERR Protocol error"));
    assert_eq!(bad.read().await, "<closed>");
    assert_eq!(c.call(&["GET", "e"]).await, "2");

    // QUIT in a pipeline ends it there.
    let mut quitter = Client::connect(port).await;
    let mut batch = Client::encode(&["SET", "q", "1"]);
    batch.extend(Client::encode(&["QUIT"]));
    batch.extend(Client::encode(&["SET", "q", "2"]));
    quitter.send_raw(&batch).await;
    assert_eq!(quitter.read().await, "+OK");
    assert_eq!(quitter.read().await, "+OK");
    assert_eq!(quitter.read().await, "<closed>");
    assert_eq!(c.call(&["GET", "q"]).await, "1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_large_values_and_many_clients() {
    let _settings = default_settings();
    let (port, _handle) = start_server().await;
    // A value larger than any one read.
    let mut c = Client::connect(port).await;
    let big = "v".repeat(3 * 1024 * 1024 + 17);
    assert_eq!(c.call(&["SET", "big", &big]).await, "+OK");
    assert_eq!(c.call(&["STRLEN", "big"]).await, format!(":{}", big.len()));
    assert_eq!(c.call(&["GET", "big"]).await.len(), big.len());
    // Many clients incrementing one key concurrently lose nothing.
    let mut tasks = Vec::new();
    for _ in 0..16 {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(port).await;
            let mut batch = Vec::new();
            for _ in 0..500 {
                batch.extend(Client::encode(&["INCR", "shared"]));
            }
            c.send_raw(&batch).await;
            for _ in 0..500 {
                assert!(c.read().await.starts_with(':'));
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(c.call(&["GET", "shared"]).await, "8000");
}

/// `--kv-tls on`: a client that completes a handshake against the server's
/// certificate is served as on plain TCP, pipelining included; one that
/// speaks plain RESP to the TLS port is not answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tcp_port_speaks_tls_when_asked() {
    let _settings = default_settings();
    let dir = tempfile::tempdir().unwrap();
    let (cert, key, _) = rastcp::cert::write_self_signed_identity(dir.path(), &["localhost".to_string()])
        .expect("a self-signed identity");
    let acceptor = crate::pgwire::tls_acceptor(cert.to_str(), key.to_str()).expect("the acceptor");
    let database = rclite::Arc::new(crate::core::database::Database::new_with_backend("kvtls", true).await);
    let handle = database.kv_cache.clone();
    let config = super::resp::RespConfig {
        addr: "127.0.0.1".into(),
        port: Some(0),
        socket: None,
        auth: super::resp::RespAuth::Trust,
        threads: Some(2),
        tls: Some(super::resp::RespTls(acceptor)),
    };
    let listener = super::resp::bind(&config).await.expect("bind");
    let port = listener.tcp_port().unwrap();
    tokio::spawn(super::resp::serve(listener, database, handle, config));

    // The client trusts exactly the server's certificate.
    let mut roots = rustls::RootCertStore::empty();
    let pem = std::fs::read(&cert).unwrap();
    for c in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(c.unwrap()).unwrap();
    }
    let client_config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client_config));
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let tls = connector.connect(name, tcp).await.expect("the TLS handshake");
    let mut c = Client { sock: Box::new(tls), buf: Vec::new() };
    assert_eq!(c.call(&["PING"]).await, "+PONG");
    let mut batch = Client::encode(&["SET", "secret", "1"]);
    batch.extend(Client::encode(&["INCR", "secret"]));
    batch.extend(Client::encode(&["GET", "secret"]));
    c.send_raw(&batch).await;
    assert_eq!(c.read().await, "+OK");
    assert_eq!(c.read().await, ":2");
    assert_eq!(c.read().await, "2");
    let value = "x".repeat(100_000);
    assert_eq!(c.call(&["SET", "big", &value]).await, "+OK");
    assert_eq!(c.call(&["GET", "big"]).await, value);

    // Plain RESP on the TLS port: the server reads it as a bad handshake and
    // closes, never answering a command.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut plain = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    plain.write_all(&Client::encode(&["PING"])).await.unwrap();
    let mut got = Vec::new();
    let read = tokio::time::timeout(std::time::Duration::from_secs(10), plain.read_to_end(&mut got)).await;
    assert!(read.is_ok(), "the server kept a plain client on its TLS port open");
    assert!(!String::from_utf8_lossy(&got).contains("PONG"), "a plain client was answered: {got:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trust_is_refused_on_a_public_address() {
    let _settings = default_settings();
    let config = super::resp::RespConfig {
        addr: "0.0.0.0".into(),
        port: Some(0),
        socket: None,
        auth: super::resp::RespAuth::Trust,
        threads: None,
        tls: None,
    };
    assert!(super::resp::bind(&config).await.is_err());
}

// ---------------------------------------------------------------------------
// Over a unix socket
// ---------------------------------------------------------------------------

#[cfg(unix)]
fn socket_path(name: &str) -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    std::path::PathBuf::from(format!(
        "/tmp/rdb-kv-{}-{}-{}.sock",
        std::process::id(),
        name,
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ))
}

/// A server on a unix socket only, under `auth` and `mode`; the task serving it
/// holds the socket file, which goes when the task does.
#[cfg(unix)]
async fn start_unix_server(
    path: &std::path::Path,
    mode: u32,
    auth: super::resp::RespAuth,
) -> std::io::Result<(tokio::task::JoinHandle<std::io::Result<()>>, KvCacheHandle)> {
    let database = rclite::Arc::new(crate::core::database::Database::new_with_backend("kvtest", true).await);
    let handle = database.kv_cache.clone();
    let config = super::resp::RespConfig {
        addr: "127.0.0.1".into(),
        port: None,
        socket: Some(super::resp::RespSocket {
            path: path.to_path_buf(),
            mode,
            group: None,
        }),
        auth,
        threads: Some(2),
        tls: None,
    };
    let listeners = super::resp::bind(&config).await?;
    assert_eq!(listeners.tcp_port(), None, "a socket-only listener bound a TCP port");
    let task = tokio::spawn(super::resp::serve(listeners, database, handle.clone(), config));
    Ok((task, handle))
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_redis_protocol_on_a_unix_socket() {
    let _settings = default_settings();
    let path = socket_path("serve");
    let (task, handle) = start_unix_server(&path, 0o660, super::resp::RespAuth::Trust)
        .await
        .expect("trust on an owner-and-group socket is allowed");

    use std::os::unix::fs::PermissionsExt;
    assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o660);

    let mut c = Client::connect_unix(&path).await;
    assert_eq!(c.call(&["PING"]).await, "+PONG");

    // A pipeline: one write, replies in order.
    let mut batch = Client::encode(&["SET", "a", "1"]);
    batch.extend(Client::encode(&["INCR", "a"]));
    batch.extend(Client::encode(&["GET", "a"]));
    c.send_raw(&batch).await;
    assert_eq!(c.read().await, "+OK");
    assert_eq!(c.read().await, ":2");
    assert_eq!(c.read().await, "2");

    // A large value, past every buffer's first size.
    let large = "x".repeat(300_000);
    assert_eq!(c.call(&["SET", "big", &large]).await, "+OK");
    assert_eq!(c.call(&["GET", "big"]).await, large);

    // Transactions.
    assert_eq!(c.call(&["MULTI"]).await, "+OK");
    assert_eq!(c.call(&["INCR", "a"]).await, "+QUEUED");
    assert_eq!(c.call(&["EXEC"]).await, "[:3]");

    // A blocking pop woken by another client on the socket.
    let mut waiter = Client::connect_unix(&path).await;
    waiter.send(&["BLPOP", "jobs", "5"]).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(c.call(&["RPUSH", "jobs", "job-1"]).await, ":1");
    assert_eq!(waiter.read().await, "[jobs,job-1]");

    // A blocked client that hangs up is noticed — through a peek at the
    // socket, which a unix stream does differently from a TCP one — and
    // stops counting as blocked rather than waiting out its timeout.
    let mut leaver = Client::connect_unix(&path).await;
    leaver.send(&["BLPOP", "never", "30"]).await;
    let stats = &handle.inner().stats;
    for _ in 0..200 {
        if stats.blocked.load(std::sync::atomic::Ordering::Relaxed) == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(stats.blocked.load(std::sync::atomic::Ordering::Relaxed), 1);
    drop(leaver);
    let mut noticed = false;
    for _ in 0..400 {
        if stats.blocked.load(std::sync::atomic::Ordering::Relaxed) == 0 {
            noticed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(noticed, "a client that hung up mid-BLPOP was still counted as blocked");

    // No TCP port at all.
    let info = c.call(&["INFO", "server"]).await;
    assert!(info.contains("tcp_port:0"), "{info}");

    // The socket file goes with its server.
    task.abort();
    let _ = task.await;
    assert!(!path.exists(), "the socket file outlived its server");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trust_on_a_socket_everyone_can_reach_is_refused() {
    let _settings = default_settings();
    let path = socket_path("world");
    let refused = start_unix_server(&path, 0o666, super::resp::RespAuth::Trust).await;
    assert!(refused.is_err(), "trust was served on a world-writable socket");
    assert!(!path.exists(), "the refused socket was created anyway");

    // With authentication, the same mode is the operator's business.
    let path = socket_path("world-auth");
    let auth = super::resp::RespAuth::Roles { default_user: "rasterized".into() };
    let (task, _) = start_unix_server(&path, 0o666, auth).await.expect("authenticated");
    let mut c = Client::connect_unix(&path).await;
    assert!(c.call(&["GET", "a"]).await.starts_with("-NOAUTH"), "an unauthenticated GET was served");
    task.abort();
    let _ = task.await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_needs_a_port_or_a_socket() {
    let _settings = default_settings();
    let config = super::resp::RespConfig {
        addr: "127.0.0.1".into(),
        port: None,
        socket: None,
        auth: super::resp::RespAuth::Trust,
        threads: None,
        tls: None,
    };
    assert!(super::resp::bind(&config).await.is_err());
}

/// A server of two databases on one Redis port, logging in with roles.
async fn start_served_server() -> u16 {
    let served = crate::core::listen::test_served().await;
    let handle = served.default.kv_cache.clone();
    let config = super::resp::RespConfig {
        addr: "127.0.0.1".into(),
        port: Some(0),
        socket: None,
        auth: super::resp::RespAuth::Roles { default_user: "root".into() },
        threads: Some(2),
        tls: None,
    };
    let listener = super::resp::bind(&config).await.expect("bind");
    let port = listener.tcp_port().unwrap();
    tokio::spawn(super::resp::serve(listener, served, handle, config));
    port
}

/// `AUTH role@database` works on that database's store: its keys, its
/// numbered databases and its channels are invisible from the default
/// database's, and the other way round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenants_auth_role_at_database_selects_its_store() {
    let _settings = default_settings();
    let port = start_served_server().await;
    let mut op = Client::connect(port).await;
    assert_eq!(op.call(&["AUTH", "root", "rootpw"]).await, "+OK");
    let mut acme = Client::connect(port).await;
    assert_eq!(acme.call(&["AUTH", "root@acme", "rootpw"]).await, "+OK");
    let mut clerk = Client::connect(port).await;
    assert_eq!(clerk.call(&["HELLO", "2", "AUTH", "clerk@acme", "clerkpw"]).await.starts_with('['), true);

    assert_eq!(op.call(&["SET", "k", "operator"]).await, "+OK");
    assert_eq!(acme.call(&["GET", "k"]).await, "nil", "the default database's key is not acme's");
    assert_eq!(acme.call(&["SET", "k", "acme"]).await, "+OK");
    assert_eq!(clerk.call(&["GET", "k"]).await, "acme", "both acme logins share acme's store");
    assert_eq!(op.call(&["GET", "k"]).await, "operator");
    // SELECT is within the chosen database.
    assert_eq!(acme.call(&["SELECT", "3"]).await, "+OK");
    assert_eq!(acme.call(&["SET", "n", "three"]).await, "+OK");
    assert_eq!(op.call(&["SELECT", "3"]).await, "+OK");
    assert_eq!(op.call(&["GET", "n"]).await, "nil");
    assert_eq!(acme.call(&["DBSIZE"]).await, ":1");
    // FLUSHALL (a superuser of acme) empties acme's alone.
    assert_eq!(acme.call(&["FLUSHALL"]).await, "+OK");
    assert_eq!(op.call(&["SELECT", "0"]).await, "+OK");
    assert_eq!(op.call(&["GET", "k"]).await, "operator", "FLUSHALL in acme reached the default database");
    assert_eq!(clerk.call(&["GET", "k"]).await, "nil");

    // Pub/sub: a channel of acme's hears acme's publishes only.
    let mut sub = Client::connect(port).await;
    assert_eq!(sub.call(&["AUTH", "clerk@acme", "clerkpw"]).await, "+OK");
    assert_eq!(sub.call(&["SUBSCRIBE", "news"]).await, "[subscribe,news,:1]");
    assert_eq!(op.call(&["PUBLISH", "news", "from-default"]).await, ":0", "a default-database publish reached acme");
    assert_eq!(acme.call(&["PUBLISH", "news", "from-acme"]).await, ":1");
    assert_eq!(sub.read().await, "[message,news,from-acme]");
    assert_eq!(op.call(&["PUBSUB", "NUMSUB", "news"]).await, "[news,:0]");

    // A connection that logs in again elsewhere leaves the first store.
    assert_eq!(acme.call(&["SELECT", "0"]).await, "+OK");
    assert_eq!(acme.call(&["SET", "mine", "acme"]).await, "+OK");
    assert_eq!(acme.call(&["AUTH", "root", "rootpw"]).await, "+OK");
    assert_eq!(acme.call(&["GET", "mine"]).await, "nil");
    assert_eq!(acme.call(&["GET", "k"]).await, "operator");
}

/// A database that does not exist is refused exactly as a wrong password
/// is, so a client cannot learn which databases the server holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenants_unknown_database_reads_as_a_wrong_password() {
    let _settings = default_settings();
    let port = start_served_server().await;
    let mut c = Client::connect(port).await;
    let wrong_password = c.call(&["AUTH", "root@acme", "nope"]).await;
    let no_database = c.call(&["AUTH", "root@nosuch", "rootpw"]).await;
    let no_role = c.call(&["AUTH", "clerk", "clerkpw"]).await;
    assert!(wrong_password.starts_with("-WRONGPASS"), "{wrong_password}");
    assert_eq!(no_database, wrong_password);
    assert_eq!(no_role, wrong_password, "clerk is acme's, not the default database's");
    assert_eq!(c.call(&["GET", "k"]).await, "-NOAUTH Authentication required.");
}

/// What is the process's needs a superuser of the default database: a
/// superuser of acme is refused CONFIG SET/RESETSTAT/REWRITE and does not
/// see the process's settings, which the operator does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenants_process_wide_commands_need_the_operator() {
    let _settings = default_settings();
    let port = start_served_server().await;
    let mut tenant = Client::connect(port).await;
    assert_eq!(tenant.call(&["AUTH", "root@acme", "rootpw"]).await, "+OK");
    for cmd in [&["CONFIG", "SET", "timeout", "0"][..], &["CONFIG", "RESETSTAT"], &["CONFIG", "REWRITE"]] {
        let got = tenant.call(cmd).await;
        assert!(got.starts_with("-NOPERM"), "{cmd:?}: {got}");
    }
    // Inside MULTI the refusal aborts the transaction.
    assert_eq!(tenant.call(&["MULTI"]).await, "+OK");
    assert!(tenant.call(&["CONFIG", "SET", "timeout", "0"]).await.starts_with("-NOPERM"));
    assert!(tenant.call(&["EXEC"]).await.starts_with("-EXECABORT"));
    let config = tenant.call(&["CONFIG", "GET", "*"]).await;
    assert!(!config.contains("maxmemory,") && !config.contains("save,"), "{config}");
    assert!(config.contains("databases,16"), "{config}");
    let info = tenant.call(&["INFO"]).await;
    assert!(info.contains("redis_version:"), "{info}");
    assert!(!info.contains("process_id:") && !info.contains("kv_snapshot:") && !info.contains("maxmemory:"), "{info}");
    // acme's own: SAVE of an in-memory store is refused as it always is.
    assert!(!tenant.call(&["DBSIZE"]).await.starts_with('-'));

    let mut op = Client::connect(port).await;
    assert_eq!(op.call(&["AUTH", "root", "rootpw"]).await, "+OK");
    assert_eq!(op.call(&["CONFIG", "SET", "timeout", "0"]).await, "+OK");
    assert_eq!(op.call(&["CONFIG", "RESETSTAT"]).await, "+OK");
    assert!(op.call(&["CONFIG", "GET", "maxmemory"]).await.starts_with("[maxmemory,"));
    assert!(op.call(&["INFO", "server"]).await.contains("process_id:"));

    // A plain role of acme is no superuser there either.
    let mut clerk = Client::connect(port).await;
    assert_eq!(clerk.call(&["AUTH", "clerk@acme", "clerkpw"]).await, "+OK");
    assert!(clerk.call(&["CONFIG", "SET", "timeout", "0"]).await.starts_with("-NOPERM"));
    assert!(clerk.call(&["FLUSHALL"]).await.starts_with("-NOPERM"));
}

/// Breaks when a field's lifetime is not kept, a reader sees a field past its
/// time, or `HSET`/`HINCRBY` treat the lifetime alike.
#[test]
fn hash_fields_have_lifetimes() {
    let _settings = default_settings();
    let s = KvCache::new(0);
    let ints = |v: &[i64]| Item::Array(v.iter().map(|n| Item::Int(*n)).collect());
    assert_eq!(run(&s, &["HEXPIRE", "h", "100", "FIELDS", "2", "a", "b"]), ints(&[-2, -2]));
    run(&s, &["HSET", "h", "a", "1", "b", "2", "c", "3"]);
    assert_eq!(run(&s, &["HTTL", "h", "FIELDS", "2", "a", "nope"]), ints(&[-1, -2]));
    assert_eq!(run(&s, &["HEXPIRE", "h", "100", "FIELDS", "1", "a"]), ints(&[1]));
    assert_eq!(run(&s, &["HTTL", "h", "FIELDS", "1", "a"]), ints(&[100]));
    assert_eq!(run(&s, &["HEXPIRE", "h", "50", "NX", "FIELDS", "2", "a", "b"]), ints(&[0, 1]));
    assert_eq!(run(&s, &["HEXPIRE", "h", "50", "GT", "FIELDS", "2", "a", "c"]), ints(&[0, 0]));
    assert_eq!(run(&s, &["HEXPIRE", "h", "50", "LT", "FIELDS", "1", "a"]), ints(&[1]));
    assert_eq!(run(&s, &["HTTL", "h", "FIELDS", "1", "a"]), ints(&[50]));
    // The increment keeps the lifetime, a new value takes it away.
    run(&s, &["HINCRBY", "h", "a", "1"]);
    assert_eq!(run(&s, &["HTTL", "h", "FIELDS", "1", "a"]), ints(&[50]));
    run(&s, &["HSET", "h", "a", "9"]);
    assert_eq!(run(&s, &["HTTL", "h", "FIELDS", "1", "a"]), ints(&[-1]));
    assert_eq!(run(&s, &["HPERSIST", "h", "FIELDS", "3", "a", "b", "z"]), ints(&[-1, 1, -2]));
    // A time already past removes the field.
    assert_eq!(run(&s, &["HEXPIREAT", "h", "1", "FIELDS", "1", "c"]), ints(&[2]));
    assert_eq!(run(&s, &["HEXISTS", "h", "c"]), Item::Int(0));
    for (bad, message) in [
        (&["HEXPIRE", "h", "-1", "FIELDS", "1", "a"][..], "ERR invalid expire time"),
        (&["HEXPIRE", "h", "1", "FIELDS", "2", "a"], "ERR The `numfields` parameter"),
        (&["HEXPIRE", "h", "1", "FIELDS", "0", "a"], "ERR Parameter `numFields`"),
        (&["HEXPIRE", "h", "1", "SOON", "FIELDS", "1", "a"], "ERR Mandatory argument FIELDS"),
    ] {
        assert!(is_error(&run(&s, bad), message), "{bad:?}");
    }
    run(&s, &["SET", "str", "x"]);
    assert!(is_error(&run(&s, &["HTTL", "str", "FIELDS", "1", "a"]), "WRONGTYPE"));

    // Past its time a field is absent before anything removes it, and the
    // sweep takes it, and the key with its last field.
    run(&s, &["HSET", "short", "x", "1"]);
    run(&s, &["HPEXPIRE", "short", "5", "FIELDS", "1", "x"]);
    run(&s, &["HPEXPIRE", "h", "5", "FIELDS", "1", "a"]);
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(run(&s, &["HGET", "h", "a"]), Item::Null);
    assert_eq!(run(&s, &["HLEN", "h"]), Item::Int(1));
    assert_eq!(run(&s, &["HKEYS", "h"]), bulks(&["b"]));
    assert_eq!(run(&s, &["HRANDFIELD", "short"]), Item::Null);
    for _ in 0..4 {
        s.sweep(usize::MAX);
    }
    assert_eq!(run(&s, &["EXISTS", "short", "h"]), Item::Int(1));
    run(&s, &["DEL", "h", "str"]);
    assert_eq!(s.stats().used, 0, "the lifetimes' bytes were given back");
}

/// Breaks when a snapshot forgets a field's lifetime: the field would last
/// for ever after a restart.
#[test]
fn snapshot_keeps_field_lifetimes() {
    let _settings = default_settings();
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = KvCacheHandle::new(Some(dir.path().to_str().unwrap()));
    let s = handle.db(0).clone();
    run(&s, &["HSET", "h", "a", "1", "b", "2"]);
    run(&s, &["HEXPIRE", "h", "1000", "FIELDS", "1", "a"]);
    handle.save().expect("save");
    let reopened = KvCacheHandle::new(Some(dir.path().to_str().unwrap()));
    reopened.load_snapshot_if_present();
    let r = reopened.db(0).clone();
    let Item::Array(left) = run(&r, &["HTTL", "h", "FIELDS", "2", "a", "b"]) else { panic!("an array") };
    assert!(matches!(left[0], Item::Int(t) if t > 990 && t <= 1000), "{left:?}");
    assert_eq!(left[1], Item::Int(-1));
}

/// Reads one bulk string's bytes off the wire, its length line included.
async fn raw_reply(c: &mut tokio::net::TcpStream, request: &[u8]) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    c.write_all(request).await.unwrap();
    let mut got = Vec::new();
    loop {
        let mut buf = [0u8; 4096];
        // Everything of one reply arrives together on loopback.
        match tokio::time::timeout(std::time::Duration::from_millis(300), c.read(&mut buf)).await {
            Ok(Ok(n)) if n > 0 => got.extend_from_slice(&buf[..n]),
            _ => return got,
        }
    }
}

/// What redis-cli and the desktop tools read, byte for byte. Breaks when
/// INFO's last line loses its CRLF (`redis-cli --stat` stops with "out of
/// memory" at the first key), NUMSUB is a map in RESP3, or COMMAND DOCS is
/// an empty map (HELP prints nothing).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_answers_the_tools_read() {
    let _settings = default_settings();
    let (port, _handle) = start_server().await;
    let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    for key in [false, true] {
        if key {
            assert_eq!(raw_reply(&mut c, b"SET k v\r\n").await, b"+OK\r\n");
        }
        let info = String::from_utf8(raw_reply(&mut c, b"INFO\r\n").await).unwrap();
        // The text's own CRLF and then the bulk string's.
        assert!(info.ends_with("\r\n\r\n") && !info.ends_with("\r\n\r\n\r\n"), "{info:?}");
        assert_eq!(info.contains("db0:keys=1,expires=0,avg_ttl=0\r\n\r\n"), key, "{info:?}");
        for line in ["used_memory_peak:", "instantaneous_ops_per_sec:"] {
            assert!(info.contains(line), "{line} in {info}");
        }
    }
    assert_eq!(raw_reply(&mut c, b"SLOWLOG GET 5\r\n").await, b"*0\r\n");
    assert_eq!(raw_reply(&mut c, b"SLOWLOG LEN\r\n").await, b":0\r\n");
    assert!(raw_reply(&mut c, b"COMMAND DOCS get\r\n").await.starts_with(b"-ERR"));
    let numsub = b"*4\r\n$1\r\na\r\n:0\r\n$1\r\nb\r\n:0\r\n";
    assert_eq!(raw_reply(&mut c, b"PUBSUB NUMSUB a b\r\n").await, numsub);
    raw_reply(&mut c, b"HELLO 3\r\n").await;
    assert_eq!(raw_reply(&mut c, b"PUBSUB NUMSUB a b\r\n").await, numsub);
}

/// INFO names the port a customer of a shared server came to, not where the
/// server behind it listens; an unshared one names its own.
#[test]
fn info_names_the_port_a_customer_came_to() {
    assert_eq!(super::server::shown_port(16_400, true), 6379);
    assert_eq!(super::server::shown_port(16_400, false), 16_400);
}
