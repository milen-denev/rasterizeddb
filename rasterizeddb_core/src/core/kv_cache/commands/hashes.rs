//! Hash commands.

use super::{Hset, SYNTAX, eq, float_arg, int_arg, modify, modify_existing, parse_int, random_u64, read_key, room};
use crate::core::kv_cache::KvError;
use crate::core::kv_cache::reply::{Reply, double_string, write_i64};
use crate::core::kv_cache::store::{Access, Value};
use crate::core::kv_cache::values::{ELEMENT_OVERHEAD, HashVal};

fn new_hash() -> Value {
    Value::Hash(Box::new(HashVal::new()))
}

/// The hash a write works on, without the fields whose lifetime is over.
fn as_hash(v: &mut Value, now: u64) -> Result<&mut HashVal, KvError> {
    match v {
        Value::Hash(h) => {
            h.purge(now);
            Ok(h)
        }
        _ => Err(KvError::WrongType),
    }
}

pub fn hset<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O, reply: Hset) {
    if args.len() % 2 != 0 {
        return out.error(&format!(
            "ERR wrong number of arguments for '{}' command",
            match reply {
                Hset::Count => "hset",
                Hset::Ok => "hmset",
            }
        ));
    }
    let key = args[1];
    let pairs = &args[2..];
    let need: usize = pairs.iter().map(|b| b.len()).sum::<usize>() + ELEMENT_OVERHEAD * pairs.len() / 2;
    let now = a.now();
    let h = a.hash(key);
    a.write(h, |s| {
        if let Err(e) = room(s, need) {
            return out.err(&e);
        }
        let result = modify(s, h, key, now, new_hash, |v| {
            let map = as_hash(v, now)?;
            Ok(pairs
                .chunks(2)
                .filter(|p| map.insert(p[0], p[1]))
                .count())
        });
        match (result, &reply) {
            (Ok(n), Hset::Count) => out.int(n as i64),
            (Ok(_), Hset::Ok) => out.ok(),
            (Err(e), _) => out.err(&e),
        }
    });
}

pub fn hsetnx<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let (key, field, value) = (args[1], args[2], args[3]);
    let now = a.now();
    let h = a.hash(key);
    a.write(h, |s| {
        if let Err(e) = room(s, field.len() + value.len() + ELEMENT_OVERHEAD) {
            return out.err(&e);
        }
        let result = modify(s, h, key, now, new_hash, |v| {
            let map = as_hash(v, now)?;
            if map.get(field).is_some() {
                return Ok(0);
            }
            map.insert(field, value);
            Ok(1)
        });
        match result {
            Ok(n) => out.int(n),
            Err(e) => out.err(&e),
        }
    });
}

pub fn hget<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let field = args[2];
    let now = a.now();
    read_key(a, args[1], out, |slot, out| match slot.map(|s| &s.value) {
        None => out.null(),
        Some(Value::Hash(map)) => match map.get_at(field, now) {
            Some(v) => out.bulk(v),
            None => out.null(),
        },
        Some(_) => out.err(&KvError::WrongType),
    });
}

pub fn hmget<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let fields = &args[2..];
    let now = a.now();
    read_key(a, args[1], out, |slot, out| match slot.map(|s| &s.value) {
        None => {
            out.array(fields.len());
            for _ in fields {
                out.null();
            }
        }
        Some(Value::Hash(map)) => {
            out.array(fields.len());
            for f in fields {
                match map.get_at(f, now) {
                    Some(v) => out.bulk(v),
                    None => out.null(),
                }
            }
        }
        Some(_) => out.err(&KvError::WrongType),
    });
}

pub fn hgetall<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O, fields: bool, values: bool) {
    let now = a.now();
    read_key(a, args[1], out, |slot, out| match slot.map(|s| &s.value) {
        None => {
            if fields && values {
                out.map(0)
            } else {
                out.array(0)
            }
        }
        Some(Value::Hash(map)) => {
            if fields && values {
                out.map(map.len_at(now));
                for (f, v) in map.iter_at(now) {
                    out.bulk(f);
                    out.bulk(v);
                }
            } else {
                out.array(map.len_at(now));
                for (f, v) in map.iter_at(now) {
                    out.bulk(if fields { f } else { v });
                }
            }
        }
        Some(_) => out.err(&KvError::WrongType),
    });
}

pub fn hdel<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let (key, fields) = (args[1], &args[2..]);
    let now = a.now();
    let h = a.hash(key);
    a.write(h, |s| {
        let result = modify_existing(s, h, key, now, |v| {
            let map = as_hash(v, now)?;
            Ok(fields.iter().filter(|f| map.remove(f)).count())
        });
        match result {
            Ok(n) => out.int(n.unwrap_or(0) as i64),
            Err(e) => out.err(&e),
        }
    });
}

pub fn hexists<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let field = args[2];
    let now = a.now();
    read_key(a, args[1], out, |slot, out| match slot.map(|s| &s.value) {
        None => out.int(0),
        Some(Value::Hash(map)) => out.int(i64::from(map.get_at(field, now).is_some())),
        Some(_) => out.err(&KvError::WrongType),
    });
}

pub fn hlen<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let now = a.now();
    read_key(a, args[1], out, |slot, out| match slot.map(|s| &s.value) {
        None => out.int(0),
        Some(Value::Hash(map)) => out.int(map.len_at(now) as i64),
        Some(_) => out.err(&KvError::WrongType),
    });
}

pub fn hstrlen<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let field = args[2];
    let now = a.now();
    read_key(a, args[1], out, |slot, out| match slot.map(|s| &s.value) {
        None => out.int(0),
        Some(Value::Hash(map)) => out.int(map.get_at(field, now).map_or(0, |v| v.len()) as i64),
        Some(_) => out.err(&KvError::WrongType),
    });
}

pub fn hincrby<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let (key, field) = (args[1], args[2]);
    let delta = match int_arg(args[3]) {
        Ok(d) => d,
        Err(e) => return out.err(&e),
    };
    let now = a.now();
    let h = a.hash(key);
    a.write(h, |s| {
        if let Err(e) = room(s, field.len() + 20 + ELEMENT_OVERHEAD) {
            return out.err(&e);
        }
        let result = modify(s, h, key, now, new_hash, |v| {
            let map = as_hash(v, now)?;
            let current = match map.get(field) {
                Some(b) => parse_int(b).ok_or(KvError::Other("hash value is not an integer".into()))?,
                None => 0,
            };
            let next = current.checked_add(delta).ok_or(KvError::Overflow)?;
            let mut text = Vec::with_capacity(20);
            write_i64(&mut text, next);
            map.insert_keeping(field, &text);
            Ok(next)
        });
        match result {
            Ok(n) => out.int(n),
            Err(e) => out.err(&e),
        }
    });
}

pub fn hincrbyfloat<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let (key, field) = (args[1], args[2]);
    let delta = match float_arg(args[3]) {
        Ok(d) => d,
        Err(e) => return out.err(&e),
    };
    let now = a.now();
    let h = a.hash(key);
    a.write(h, |s| {
        if let Err(e) = room(s, field.len() + 24 + ELEMENT_OVERHEAD) {
            return out.err(&e);
        }
        let result = modify(s, h, key, now, new_hash, |v| {
            let map = as_hash(v, now)?;
            let current = match map.get(field) {
                Some(b) => super::parse_float(b).ok_or(KvError::Other("hash value is not a float".into()))?,
                None => 0.0,
            };
            let next = current + delta;
            if next.is_nan() || next.is_infinite() {
                return Err(KvError::Other("increment would produce NaN or Infinity".into()));
            }
            let text = double_string(next);
            map.insert_keeping(field, &text);
            Ok(text)
        });
        match result {
            Ok(text) => out.bulk(&text),
            Err(e) => out.err(&e),
        }
    });
}

/// `HRANDFIELD key [count [WITHVALUES]]`.
pub fn hrandfield<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let count = match args.get(2) {
        None => None,
        Some(c) => match int_arg(c) {
            Ok(n) => Some(n),
            Err(e) => return out.err(&e),
        },
    };
    // Repeats are allowed past the collection's size, so the count alone
    // sizes the reply: bound it.
    if count.is_some_and(|n| n < -(1 << 20)) {
        return out.err(&KvError::Other("value is out of range, must be at least -1048576".into()));
    }
    let with_values = match args.get(3) {
        None => false,
        Some(o) if eq(o, b"WITHVALUES") && args.len() == 4 => true,
        Some(_) => return out.error(SYNTAX),
    };
    let now = a.now();
    read_key(a, args[1], out, |slot, out| {
        let map = match slot.map(|s| &s.value) {
            None => {
                return if count.is_some() { out.array(0) } else { out.null() };
            }
            Some(Value::Hash(map)) => map,
            Some(_) => return out.err(&KvError::WrongType),
        };
        let entries: Vec<(&[u8], &[u8])> = map.iter_at(now).collect();
        if entries.is_empty() {
            // Every field's lifetime is over.
            return if count.is_some() { out.array(0) } else { out.null() };
        }
        let pick = |n: usize| -> Vec<usize> {
            // Positive: distinct fields; negative: may repeat.
            let mut idx: Vec<usize> = (0..entries.len()).collect();
            for i in (1..idx.len()).rev() {
                idx.swap(i, (random_u64() as usize) % (i + 1));
            }
            idx.truncate(n);
            idx
        };
        match count {
            None => out.bulk(entries[(random_u64() as usize) % entries.len()].0),
            Some(n) => {
                let chosen: Vec<usize> = if n >= 0 {
                    pick(n as usize)
                } else {
                    (0..n.unsigned_abs() as usize)
                        .map(|_| (random_u64() as usize) % entries.len())
                        .collect()
                };
                if with_values && out.resp3() {
                    out.array(chosen.len());
                    for i in chosen {
                        out.array(2);
                        out.bulk(entries[i].0);
                        out.bulk(entries[i].1);
                    }
                } else {
                    out.array(chosen.len() * if with_values { 2 } else { 1 });
                    for i in chosen {
                        out.bulk(entries[i].0);
                        if with_values {
                            out.bulk(entries[i].1);
                        }
                    }
                }
            }
        }
    });
}

/// `HSCAN key cursor [MATCH p] [COUNT n] [NOVALUES]`: the whole hash in one
/// page (cursor `0`), which is what Redis does for any hash small enough to be
/// compactly encoded and is always a correct answer.
pub fn hscan<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let (pattern, novalues) = match scan_options(&args[3..], true) {
        Ok(o) => o,
        Err(e) => return out.error(e),
    };
    if std::str::from_utf8(args[2]).ok().and_then(|s| s.parse::<u64>().ok()).is_none() {
        return out.error("ERR invalid cursor");
    }
    let now = a.now();
    read_key(a, args[1], out, |slot, out| {
        let map = match slot.map(|s| &s.value) {
            None => {
                out.array(2);
                out.bulk(b"0");
                return out.array(0);
            }
            Some(Value::Hash(map)) => map,
            Some(_) => return out.err(&KvError::WrongType),
        };
        let hits: Vec<(&[u8], &[u8])> = map
            .iter_at(now)
            .filter(|(f, _)| pattern.is_none_or(|p| crate::core::kv_cache::glob::matches(p, f)))
            .collect();
        out.array(2);
        out.bulk(b"0");
        out.array(hits.len() * if novalues { 1 } else { 2 });
        for (f, v) in hits {
            out.bulk(f);
            if !novalues {
                out.bulk(v);
            }
        }
    });
}

/// The fields after `FIELDS numfields` at `args[at..]`.
fn named_fields<'a, 'b>(args: &'a [&'b [u8]], at: usize) -> Result<&'a [&'b [u8]], &'static str> {
    if !args.get(at).is_some_and(|w| eq(w, b"FIELDS")) {
        return Err("ERR Mandatory argument FIELDS is missing or not at the right position");
    }
    let n = args.get(at + 1).and_then(|n| parse_int(n)).filter(|n| *n > 0);
    let Some(n) = n else {
        return Err("ERR Parameter `numFields` should be greater than 0");
    };
    let fields = args.get(at + 2..).unwrap_or(&[]);
    if fields.len() as i64 != n {
        return Err("ERR The `numfields` parameter must match the number of arguments");
    }
    Ok(fields)
}

/// Sends a field command's codes, one per field; `-2` for each on a key that
/// is not there.
fn send_codes<O: Reply>(codes: Result<Option<Vec<i64>>, KvError>, fields: usize, out: &mut O) {
    match codes {
        Ok(codes) => {
            let codes = codes.unwrap_or_else(|| vec![-2; fields]);
            out.array(codes.len());
            for c in codes {
                out.int(c);
            }
        }
        Err(e) => out.err(&e),
    }
}

/// `HEXPIRE key seconds [NX | XX | GT | LT] FIELDS numfields field …` and its
/// millisecond and absolute forms. Per field: 1 set, 0 the condition was not
/// met, 2 removed since the time is past, -2 no such field.
pub fn hexpire<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O, unit: i64, absolute: bool) {
    let key = args[1];
    let n = match int_arg(args[2]) {
        Ok(n) => n,
        Err(e) => return out.err(&e),
    };
    if n < 0 {
        return out.error("ERR invalid expire time, must be >= 0");
    }
    let condition = if eq(args[3], b"FIELDS") { None } else { Some(args[3]) };
    if condition.is_some_and(|c| ![&b"NX"[..], b"XX", b"GT", b"LT"].iter().any(|w| eq(c, w))) {
        return out.error("ERR Mandatory argument FIELDS is missing or not at the right position");
    }
    let fields = match named_fields(args, if condition.is_some() { 4 } else { 3 }) {
        Ok(f) => f,
        Err(e) => return out.error(e),
    };
    let now = a.now();
    let at = n
        .checked_mul(unit)
        .and_then(|ms| if absolute { Some(ms) } else { ms.checked_add(now as i64) })
        // Redis's own bound on a field's time.
        .filter(|at| *at < 1 << 46);
    let Some(at) = at else {
        return out.error(&format!(
            "ERR invalid expire time in '{}' command",
            String::from_utf8_lossy(args[0]).to_ascii_lowercase()
        ));
    };
    let at = at as u64;
    let need: usize = fields.iter().map(|f| f.len() + ELEMENT_OVERHEAD).sum();
    let h = a.hash(key);
    a.write(h, |s| {
        if let Err(e) = room(s, need) {
            return out.err(&e);
        }
        let mut any = false;
        let codes = modify_existing(s, h, key, now, |v| {
            let map = as_hash(v, now)?;
            let mut codes = Vec::with_capacity(fields.len());
            for field in fields {
                if map.get(field).is_none() {
                    codes.push(-2);
                    continue;
                }
                let current = map.deadline(field);
                // A field without a lifetime lasts longer than any time.
                let met = match condition {
                    None => true,
                    Some(c) if eq(c, b"NX") => current.is_none(),
                    Some(c) if eq(c, b"XX") => current.is_some(),
                    Some(c) if eq(c, b"GT") => current.is_some_and(|c| at > c),
                    Some(_) => current.is_none_or(|c| at < c),
                };
                codes.push(if !met {
                    0
                } else if at <= now {
                    map.remove(field);
                    2
                } else {
                    map.set_deadline(field, at);
                    any = true;
                    1
                });
            }
            Ok(codes)
        });
        if any {
            s.note_field_ttls();
        }
        send_codes(codes, fields.len(), out);
    });
}

/// `HTTL key FIELDS numfields field …` and its kin: what is left of each
/// field's lifetime, or (`absolute`) when it ends. -1 is a field without one,
/// -2 no field.
pub fn httl<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O, millis: bool, absolute: bool) {
    let fields = match named_fields(args, 2) {
        Ok(f) => f,
        Err(e) => return out.error(e),
    };
    let now = a.now();
    read_key(a, args[1], out, |slot, out| {
        let codes = match slot.map(|s| &s.value) {
            None => Ok(None),
            Some(Value::Hash(map)) => Ok(Some(
                fields
                    .iter()
                    .map(|f| match (map.get_at(f, now), map.deadline(f)) {
                        (None, _) => -2,
                        (Some(_), None) => -1,
                        (Some(_), Some(at)) => {
                            let ms = if absolute { at } else { at.saturating_sub(now) };
                            (if millis { ms } else { ms.div_ceil(1000) }) as i64
                        }
                    })
                    .collect(),
            )),
            Some(_) => Err(KvError::WrongType),
        };
        send_codes(codes, fields.len(), out);
    });
}

/// `HPERSIST key FIELDS numfields field …`: 1 per field whose lifetime was
/// taken away.
pub fn hpersist<A: Access, O: Reply>(a: &mut A, args: &[&[u8]], out: &mut O) {
    let key = args[1];
    let fields = match named_fields(args, 2) {
        Ok(f) => f,
        Err(e) => return out.error(e),
    };
    let now = a.now();
    let h = a.hash(key);
    a.write(h, |s| {
        let codes = modify_existing(s, h, key, now, |v| {
            let map = as_hash(v, now)?;
            Ok(fields
                .iter()
                .map(|f| {
                    if map.get(f).is_none() {
                        -2
                    } else if map.clear_deadline(f) {
                        1
                    } else {
                        -1
                    }
                })
                .collect::<Vec<i64>>())
        });
        send_codes(codes, fields.len(), out);
    });
}

/// `MATCH`/`COUNT` (and `NOVALUES` for `HSCAN`) after a cursor.
pub fn scan_options<'a>(opts: &[&'a [u8]], allow_novalues: bool) -> Result<(Option<&'a [u8]>, bool), &'static str> {
    let mut pattern = None;
    let mut novalues = false;
    let mut i = 0;
    while i < opts.len() {
        if eq(opts[i], b"NOVALUES") && allow_novalues {
            novalues = true;
            i += 1;
            continue;
        }
        if i + 1 >= opts.len() {
            return Err(SYNTAX);
        }
        if eq(opts[i], b"MATCH") {
            pattern = Some(opts[i + 1]).filter(|p| *p != b"*");
        } else if eq(opts[i], b"COUNT") {
            match parse_int(opts[i + 1]) {
                Some(n) if n >= 1 => {}
                _ => return Err(SYNTAX),
            }
        } else {
            return Err(SYNTAX);
        }
        i += 2;
    }
    Ok((pattern, novalues))
}
