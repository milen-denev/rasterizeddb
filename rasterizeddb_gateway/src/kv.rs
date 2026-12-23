//! The Redis protocol through the gateway (sharding-plan.md B4): each
//! command goes to the shard its key hashes to, by the same routing function
//! as rows (`route_v1`, the key's bytes in the text family), so one key
//! lives on one shard's cache.
//!
//! `--kv-listen ADDR:PORT` and `--kv-shards ID=ADDR:PORT,…`, each shard's
//! `--kv-port`. Per client connection, the gateway keeps one connection per
//! shard, opened when first needed, and replays the client's `AUTH`/`HELLO`
//! on it.
//!
//! - A command whose keys all hash to one shard is relayed there as bytes,
//!   and its one reply relayed back.
//! - A multi-key command whose keys span shards is refused (`-CROSSSLOT`).
//! - Keyless commands that read or change a whole server (`KEYS`, `SCAN`,
//!   `FLUSHALL`, `INFO`, `CONFIG`, pub/sub, `MULTI`) are refused: they would
//!   answer for one shard only. `PING`, `ECHO` and `QUIT` are answered here.
//! - Moving a range between shards does not move cache entries: the store
//!   is a cache, and a moved key starts empty on its new shard.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use rasterizeddb_router::key::{KeyFamily, level_hash};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::pg;
use crate::state::Shared;

/// The longest argument the gateway relays (64 MiB).
const MAX_ARGUMENT: usize = 64 << 20;

/// The longest command, all of its arguments together. One from a client that
/// has yet to log in is held to `pg::MAX_LOGIN_MESSAGE`.
const MAX_COMMAND: usize = 256 << 20;

/// The longest line: a length, a number, a simple string or an error.
const MAX_LINE: usize = 1 << 20;

/// Which arguments of a command are keys: `(first, step, last)`, `last`
/// negative counting from the end (Redis's own key specs, simplified).
fn key_spec(cmd: &str) -> Option<(usize, usize, isize)> {
    Some(match cmd {
        "GET" | "SET" | "SETNX" | "SETEX" | "PSETEX" | "GETSET" | "GETDEL" | "GETEX" | "INCR" | "DECR" | "INCRBY"
        | "DECRBY" | "INCRBYFLOAT" | "APPEND" | "STRLEN" | "GETRANGE" | "SETRANGE" | "EXPIRE" | "PEXPIRE"
        | "EXPIREAT" | "PEXPIREAT" | "TTL" | "PTTL" | "PERSIST" | "TYPE" | "HSET" | "HGET" | "HDEL" | "HGETALL"
        | "HMSET" | "HMGET" | "HINCRBY" | "HINCRBYFLOAT" | "HKEYS" | "HVALS" | "HLEN" | "HEXISTS" | "HSETNX"
        | "LPUSH" | "RPUSH" | "LPOP" | "RPOP" | "LLEN" | "LRANGE" | "LINDEX" | "LSET" | "LREM" | "LTRIM"
        | "SADD" | "SREM" | "SMEMBERS" | "SISMEMBER" | "SCARD" | "SPOP" | "SRANDMEMBER" | "ZADD" | "ZREM"
        | "ZRANGE" | "ZREVRANGE" | "ZSCORE" | "ZCARD" | "ZINCRBY" | "ZRANK" | "ZREVRANK" | "ZRANGEBYSCORE"
        | "ZCOUNT" | "ZREMRANGEBYSCORE" | "ZREMRANGEBYRANK" => (1, 1, 1),
        "DEL" | "UNLINK" | "EXISTS" | "MGET" | "TOUCH" => (1, 1, -1),
        "MSET" | "MSETNX" => (1, 2, -1),
        _ => return None,
    })
}

/// Answered at the gateway.
fn local(cmd: &str) -> bool {
    matches!(cmd, "PING" | "ECHO" | "QUIT")
}

/// Carries no key but must reach every shard connection: credentials.
fn session(cmd: &str) -> bool {
    matches!(cmd, "AUTH" | "HELLO" | "SELECT" | "CLIENT")
}

/// The shard a key's bytes hash to.
fn shard_of_key(shared: &Shared, key: &[u8]) -> Result<u32, String> {
    let h = level_hash(0, KeyFamily::Text, key)?;
    Ok(shared.map.local().shard_of_block(h >> 16))
}

/// What a client's session commands may come to: they are kept for as long as
/// it is connected, to be said to each shard it reaches.
const MAX_REPLAY: usize = pg::MAX_LOGIN_MESSAGE;

/// Whether the session command `new` takes the place of `old`, said before:
/// the same one again, or another value of the same setting.
fn replaces(new: &[&[u8]], old: &[u8]) -> bool {
    let Some(old) = args_of(old) else { return false };
    if new == old.as_slice() {
        return true;
    }
    let setting = new.first().is_some_and(|n| n.eq_ignore_ascii_case(b"SELECT") || n.eq_ignore_ascii_case(b"CLIENT"));
    setting && new.len() >= 2 && new.len() == old.len() && new.iter().zip(&old).take(new.len() - 1).all(|(a, b)| a.eq_ignore_ascii_case(b))
}

/// What a value may take while it is read: from a client all three; from a
/// shard its memory alone.
struct Bounds<'a> {
    total: usize,
    /// The longest wait for its next bytes.
    stall: Option<std::time::Duration>,
    /// When its first byte was here: all of it has `stall` from then on, and
    /// the time its bytes take at the slowest rate (`pg::LEAST_RATE`). A
    /// client that sends a byte now and then does not keep its memory.
    began: std::time::Instant,
    /// Counts what was read of it.
    held: Option<&'a mut pg::Held>,
}

impl Bounds<'_> {
    fn none() -> Bounds<'static> {
        Bounds { total: usize::MAX, stall: None, began: std::time::Instant::now(), held: None }
    }

    /// `bytes` of the value are here.
    fn room(&mut self, bytes: usize) -> std::io::Result<()> {
        if bytes > self.total {
            return Err(invalid("a RESP value past the limit"));
        }
        if bytes > pg::COUNTED
            && let Some(h) = &mut self.held
            && !h.hold(bytes.next_multiple_of(pg::COUNTED))
        {
            return Err(invalid("the gateway's memory for large messages is in use by other sessions"));
        }
        Ok(())
    }

    /// Moves what has arrived to `out`, `most` bytes of it at most and none
    /// after a line's end when `line`; whether that end came. Memory is taken
    /// for what is here, never for what a length announces.
    async fn some<R: AsyncBufRead + Unpin>(&mut self, r: &mut R, out: &mut Vec<u8>, most: usize, line: bool) -> std::io::Result<bool> {
        let came = r.fill_buf();
        let buf = match self.stall {
            None => came.await?,
            Some(limit) => {
                let paced = self.began + limit + std::time::Duration::from_secs((out.len() / pg::LEAST_RATE) as u64);
                let until = paced.min(std::time::Instant::now() + limit);
                tokio::time::timeout_at(until.into(), came)
                    .await
                    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "a command stopped arriving before its end"))??
            }
        };
        if buf.is_empty() {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let buf = &buf[..buf.len().min(most)];
        let end = if line { buf.iter().position(|&b| b == b'\n') } else { None };
        let n = end.map_or(buf.len(), |i| i + 1);
        out.extend_from_slice(&buf[..n]);
        r.consume(n);
        self.room(out.len())?;
        Ok(end.is_some())
    }
}

fn invalid(what: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, what)
}

/// Reads one RESP value's bytes from `r` into `out` (whole, nested).
async fn read_value<R: AsyncBufRead + Unpin>(r: &mut R, out: &mut Vec<u8>, bounds: &mut Bounds<'_>) -> std::io::Result<()> {
    // The values still to come. What is nested in what does not matter to
    // where the outermost one ends, so nothing is kept of it.
    let mut items = 1i64;
    while items > 0 {
        items -= 1;
        let start = out.len();
        while !bounds.some(r, out, usize::MAX, true).await? {
            if out.len() - start > MAX_LINE {
                return Err(invalid("a RESP line past the limit"));
            }
        }
        let line = &out[start..];
        if line.len() < 3 || !line.ends_with(b"\r\n") {
            return Err(invalid("a malformed RESP line"));
        }
        let tag = line[0];
        let num = || -> std::io::Result<i64> {
            std::str::from_utf8(&line[1..line.len() - 2]).ok().and_then(|s| s.parse().ok()).ok_or_else(|| invalid("a malformed RESP length"))
        };
        match tag {
            b'+' | b'-' | b':' | b'_' | b'#' | b',' | b'(' => {}
            b'$' | b'!' | b'=' => {
                let len = num()?;
                if len < 0 {
                    continue;
                }
                let len = len as usize;
                if len > MAX_ARGUMENT {
                    return Err(invalid("a RESP string past the limit"));
                }
                let end = out.len() + len + 2;
                while out.len() < end {
                    let most = end - out.len();
                    bounds.some(r, out, most, false).await?;
                }
            }
            b'*' | b'~' | b'>' | b'%' | b'|' => {
                let n = num()?.max(0);
                let n = if tag == b'%' || tag == b'|' { n.checked_mul(2) } else { Some(n) };
                items = n.and_then(|n| items.checked_add(n)).ok_or_else(|| invalid("a RESP array past the limit"))?;
            }
            _ => return Err(invalid("an unknown RESP type")),
        }
    }
    Ok(())
}

/// A command's arguments, from its RESP array bytes.
fn args_of(bytes: &[u8]) -> Option<Vec<&[u8]>> {
    let mut out = Vec::new();
    let mut i = bytes.iter().position(|&b| b == b'\n')? + 1;
    if bytes.first() != Some(&b'*') {
        return None;
    }
    while i < bytes.len() {
        if bytes[i] != b'$' {
            return None;
        }
        let nl = i + bytes[i..].iter().position(|&b| b == b'\n')?;
        let len: usize = std::str::from_utf8(&bytes[i + 1..nl - 1]).ok()?.parse().ok()?;
        let s = nl + 1;
        out.push(bytes.get(s..s + len)?);
        i = s + len + 2;
    }
    Some(out)
}

pub async fn serve(shared: Arc<Shared>, addr: SocketAddr, shards: BTreeMap<u32, String>) {
    let listener = match crate::bind_side(addr).await {
        Ok(l) => l,
        Err(e) => {
            log::error!("kv: cannot listen on {addr}: {e}");
            return;
        }
    };
    log::info!("kv (Redis protocol) listening on {addr}");
    let shards = Arc::new(shards);
    loop {
        let Ok((sock, from)) = listener.accept().await else {
            continue;
        };
        // The firewall (firewall.rs): a connection that names no database
        // works on the shards' default one, so that one's rule applies at
        // accept; an `AUTH role@database` is checked again for its own.
        #[cfg(feature = "firewall")]
        if !crate::firewall::global().admit(&shared.cfg.api_shard_database, Some(from.ip()), "Redis") {
            drop(sock);
            continue;
        }
        #[cfg(not(feature = "firewall"))]
        let _ = from;
        let (shared, shards) = (shared.clone(), shards.clone());
        let open = shared.drain.kv_connection();
        tokio::spawn(async move {
            let _open = open;
            if let Err(e) = client(shared, shards, sock, from.ip()).await {
                log::debug!("kv client ended: {e}");
            }
        });
    }
}

struct Upstream {
    r: BufReader<tokio::net::tcp::OwnedReadHalf>,
    w: tokio::net::tcp::OwnedWriteHalf,
}

/// The database a Redis login name picks, as the shard reads it
/// (`listen::Served::resolve`): `role@database`, else the default one. A
/// suffix that names no database there is a default-database role, so
/// checking the suffix's rule too only ever refuses more.
fn login_database<'a>(user: &'a [u8], default: &'a str) -> std::borrow::Cow<'a, str> {
    let user = String::from_utf8_lossy(user);
    match user.rsplit_once('@') {
        Some((role, db)) if !role.is_empty() => std::borrow::Cow::Owned(db.to_string()),
        _ => std::borrow::Cow::Borrowed(default),
    }
}

/// The login name an `AUTH` or `HELLO … AUTH user pass` carries, if any.
fn login_user<'a>(name: &str, args: &[&'a [u8]]) -> Option<&'a [u8]> {
    match name {
        "AUTH" if args.len() >= 3 => Some(args[1]),
        "HELLO" => args.iter().position(|a| a.eq_ignore_ascii_case(b"AUTH")).and_then(|i| args.get(i + 1).copied()),
        _ => None,
    }
}

/// The `AUTH` or `HELLO … AUTH user pass` in `args` with a password nobody
/// has, for a login the firewall refuses: the shard answers it as it answers
/// a wrong password, in its own words and time. An answer of the gateway's
/// own would tell that the database exists and has a rule.
#[cfg(any(feature = "firewall", test))]
fn with_wrong_password(name: &str, args: &[&[u8]]) -> Vec<u8> {
    let at = match name {
        "AUTH" => Some(2),
        _ => args.iter().position(|a| a.eq_ignore_ascii_case(b"AUTH")).map(|i| i + 2),
    };
    let wrong: String = crate::scram::random_bytes::<16>().iter().map(|b| format!("{b:02x}")).collect();
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for (i, a) in args.iter().enumerate() {
        out.extend_from_slice(&bulk(if Some(i) == at { wrong.as_bytes() } else { a }));
    }
    out
}

async fn client(shared: Arc<Shared>, shards: Arc<BTreeMap<u32, String>>, sock: TcpStream, ip: std::net::IpAddr) -> std::io::Result<()> {
    let (rd, mut wr) = sock.into_split();
    let mut rd = BufReader::new(rd);
    let mut ups: BTreeMap<u32, Upstream> = BTreeMap::new();
    // Session commands replayed on each new upstream, in order.
    let mut replay: Vec<Vec<u8>> = Vec::new();
    // The databases this connection has logged in to (the default first),
    // and `Ended::now` before each login: a rule change that refuses any of
    // them closes it, and so does a drop of one, whose name may be another
    // customer's next.
    let mut databases: Vec<(String, u64)> = vec![(shared.cfg.api_shard_database.clone(), shared.ended.now())];
    let mut ended_rx = shared.ended.subscribe();
    #[cfg(feature = "firewall")]
    let mut fw_rx = crate::firewall::global().subscribe();
    #[cfg(not(feature = "firewall"))]
    let _ = ip;
    // On a gateway of many owners' databases a client that has not logged in
    // is nobody's yet: it has as long as any login, and its commands are as
    // small as a login's. Elsewhere a shard may ask for no login at all.
    let routed = shared.cfg.user_routing != crate::config::UserRoutingMode::Off;
    let mut logged_in = !routed;
    let login_due = (routed && !shared.cfg.login_timeout.is_zero()).then(|| tokio::time::Instant::now() + shared.cfg.login_timeout);
    // What it buffers counts in its own database's share, as a PostgreSQL
    // session's does; before it names one, that is the default database.
    let share_of = |database: &str| pg::Held::new(&shared.large).sharing(shared.hooks.limits.of(database).large());
    let mut held = share_of(&shared.cfg.api_shard_database);
    // And the reply it has not taken, in its database's part for those.
    let replies_of = |database: &str| pg::Held::new(&shared.large).sharing(shared.hooks.limits.of(database).replies()).lasting();
    let mut unread = replies_of(&shared.cfg.api_shard_database);
    let stall = (!shared.cfg.message_stall.is_zero()).then_some(shared.cfg.message_stall);
    let draining = shared.drain.reached(crate::drain::Stage::Draining);
    tokio::pin!(draining);
    loop {
        held.hold(0);
        unread.hold(0);
        let mut cmd = Vec::new();
        let read = {
            // What the client is told when it is over.
            #[cfg(feature = "firewall")]
            let refused = async {
                loop {
                    if fw_rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                    if let Some((d, _)) = databases.iter().find(|(d, _)| !crate::firewall::global().allows(d, Some(ip))) {
                        log::info!("firewall: closed a Redis connection of database {d:?} from {}: a rule changed", crate::firewall::normalise(ip));
                        return crate::firewall::refusal(d);
                    }
                }
            };
            #[cfg(not(feature = "firewall"))]
            let refused = std::future::pending::<String>();
            let dropped = async {
                loop {
                    if let Some((d, _)) = databases.iter().find(|(d, since)| shared.ended.is_over(d, *since)) {
                        return crate::state::ended_message(d);
                    }
                    if ended_rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            };
            let late = async {
                match login_due.filter(|_| !logged_in) {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            };
            let next = async {
                // Between commands a client may be quiet for as long as it
                // likes.
                // A gateway that stops closes the connection here, between two
                // commands, as a Redis server does.
                let over = tokio::select! {
                    biased;
                    r = rd.fill_buf() => r?.is_empty(),
                    _ = &mut draining => true,
                };
                if over {
                    return Err(std::io::ErrorKind::UnexpectedEof.into());
                }
                let total = if logged_in { MAX_COMMAND } else { pg::MAX_LOGIN_MESSAGE };
                read_value(&mut rd, &mut cmd, &mut Bounds { total, stall, began: std::time::Instant::now(), held: Some(&mut held) }).await
            };
            let over = tokio::select! {
                r = next => Ok(r),
                m = refused => Err(m),
                m = dropped => Err(m),
                _ = late => Err("not logged in within login_timeout_secs".to_string()),
            };
            match over {
                Ok(r) => r,
                Err(message) => {
                    let _ = wr.write_all(format!("-ERR {message}\r\n").as_bytes()).await;
                    return Ok(());
                }
            }
        };
        match read {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => {
                // Not waited for long: a client that does not read would
                // keep what is held for it.
                let said = format!("-ERR {e}\r\n");
                let _ = tokio::time::timeout(std::time::Duration::from_secs(1), wr.write_all(said.as_bytes())).await;
                return Err(e);
            }
        }
        let Some(args) = args_of(&cmd) else {
            wr.write_all(b"-ERR the gateway accepts commands as RESP arrays only\r\n").await?;
            continue;
        };
        let Some(name) = args.first().map(|a| String::from_utf8_lossy(a).to_ascii_uppercase()) else {
            continue;
        };
        if local(&name) {
            match name.as_str() {
                "PING" => match args.get(1) {
                    Some(m) => wr.write_all(&bulk(m)).await?,
                    None => wr.write_all(b"+PONG\r\n").await?,
                },
                "ECHO" => wr.write_all(&args.get(1).map(|m| bulk(m)).unwrap_or_else(|| b"-ERR wrong number of arguments\r\n".to_vec())).await?,
                _ => {
                    wr.write_all(b"+OK\r\n").await?;
                    return Ok(());
                }
            }
            continue;
        }
        if session(&name) {
            if cmd.len() > MAX_REPLAY {
                wr.write_all(b"-ERR the command is too long\r\n").await?;
                continue;
            }
            // The login's database, if it names one, and before it is made.
            let login = login_user(&name, &args).map(|u| (login_database(u, &shared.cfg.api_shard_database).into_owned(), shared.ended.now()));
            #[cfg(feature = "firewall")]
            let wrong = match &login {
                Some((database, _)) if !crate::firewall::global().admit(database, Some(ip), "Redis") => Some(with_wrong_password(&name, &args)),
                _ => None,
            };
            #[cfg(not(feature = "firewall"))]
            let wrong: Option<Vec<u8>> = None;
            let sent = wrong.as_ref().unwrap_or(&cmd);
            // Checked by the first shard it reaches; replayed on the others.
            let target = match ups.keys().next().copied().or_else(|| shards.keys().next().copied()) {
                Some(s) => s,
                None => {
                    wr.write_all(b"-ERR the gateway knows no kv shard (--kv-shards)\r\n").await?;
                    continue;
                }
            };
            let mut reply = match relay(&mut ups, &shards, &replay, target, sent, &mut Bounds::none()).await {
                Ok(r) => r,
                Err(e) => {
                    ups.remove(&target);
                    format!("-ERR shard {target}: {e}\r\n").into_bytes()
                }
            };
            // A server that asks for no password took this one: it is refused
            // here, and the connection that is logged in there now is not kept.
            if wrong.is_some() && !reply.starts_with(b"-") {
                ups.remove(&target);
                reply = b"-WRONGPASS invalid username-password pair or user is disabled.\r\n".to_vec();
            }
            if !reply.starts_with(b"-") {
                // A shard answers none of these before the login it asks for.
                logged_in = true;
                // `AUTH password` names no database: it is the default one's.
                if login.is_some() || name == "AUTH" {
                    let database = login.as_ref().map_or(shared.cfg.api_shard_database.as_str(), |(d, _)| d.as_str());
                    held = share_of(database);
                    unread = replies_of(database);
                }
                if let Some(login) = login
                    && !databases.iter().any(|(d, _)| *d == login.0)
                {
                    databases.push(login);
                }
                replay.retain(|old| !replaces(&args, old));
                if replay.iter().map(Vec::len).sum::<usize>() + cmd.len() > MAX_REPLAY {
                    wr.write_all(b"-ERR too many logins and settings on one connection\r\n").await?;
                    return Ok(());
                }
                replay.push(cmd.clone());
                // The connections already open get it too.
                for id in ups.clone_keys() {
                    if id != target && relay(&mut ups, &shards, &[], id, &cmd, &mut Bounds::none()).await.is_err() {
                        ups.remove(&id);
                    }
                }
            }
            wr.write_all(&reply).await?;
            continue;
        }
        let Some((first, step, last)) = key_spec(&name) else {
            wr.write_all(format!("-ERR {name} is not available through the gateway: it has no key to route by\r\n").as_bytes()).await?;
            continue;
        };
        let end = if last < 0 { (args.len() as isize + last + 1).max(0) as usize } else { (last as usize + 1).min(args.len()) };
        let mut target: Option<u32> = None;
        let mut cross = false;
        let mut bad = None;
        let mut i = first;
        while i < end {
            match shard_of_key(&shared, args[i]) {
                Ok(s) if target.is_none_or(|t| t == s) => target = Some(s),
                Ok(_) => cross = true,
                Err(e) => bad = Some(e),
            }
            i += step;
        }
        if let Some(e) = bad {
            wr.write_all(format!("-ERR {e}\r\n").as_bytes()).await?;
            continue;
        }
        if cross {
            wr.write_all(b"-CROSSSLOT Keys in request don't hash to the same shard\r\n").await?;
            continue;
        }
        let Some(target) = target else {
            wr.write_all(b"-ERR wrong number of arguments\r\n").await?;
            continue;
        };
        let mut bounds = Bounds { total: usize::MAX, stall: None, began: std::time::Instant::now(), held: Some(&mut unread) };
        let reply = match relay(&mut ups, &shards, &replay, target, &cmd, &mut bounds).await {
            Ok(r) => r,
            Err(e) => {
                ups.remove(&target);
                format!("-ERR shard {target}: {e}\r\n").into_bytes()
            }
        };
        // A shard that serves it without a login asks for none.
        logged_in |= !reply.starts_with(b"-");
        wr.write_all(&reply).await?;
    }
}

trait CloneKeys {
    fn clone_keys(&self) -> Vec<u32>;
}

impl CloneKeys for BTreeMap<u32, Upstream> {
    fn clone_keys(&self) -> Vec<u32> {
        self.keys().copied().collect()
    }
}

fn bulk(b: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", b.len()).into_bytes();
    out.extend_from_slice(b);
    out.extend_from_slice(b"\r\n");
    out
}

/// Sends `cmd` to shard `id` (connecting, and replaying `replay`, first if
/// needed) and returns its one reply, read within `bounds`. After an error the
/// connection may stand in the middle of a reply: it is not used again.
async fn relay(
    ups: &mut BTreeMap<u32, Upstream>,
    shards: &BTreeMap<u32, String>,
    replay: &[Vec<u8>],
    id: u32,
    cmd: &[u8],
    bounds: &mut Bounds<'_>,
) -> std::io::Result<Vec<u8>> {
    if !ups.contains_key(&id) {
        let addr = shards
            .get(&id)
            .ok_or_else(|| std::io::Error::other(format!("no --kv-shards address for shard {id}")))?;
        let sock = TcpStream::connect(addr).await?;
        sock.set_nodelay(true)?;
        let (r, w) = sock.into_split();
        let mut up = Upstream { r: BufReader::new(r), w };
        for c in replay {
            up.w.write_all(c).await?;
            let mut ignored = Vec::new();
            read_value(&mut up.r, &mut ignored, &mut Bounds::none()).await?;
        }
        ups.insert(id, up);
    }
    let up = ups.get_mut(&id).expect("inserted above");
    up.w.write_all(cmd).await?;
    let mut reply = Vec::new();
    read_value(&mut up.r, &mut reply, bounds).await?;
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kv_login_names_its_database() {
        let args: Vec<&[u8]> = vec![b"AUTH", b"bob@acme", b"pw"];
        assert_eq!(login_user("AUTH", &args), Some(&b"bob@acme"[..]));
        assert_eq!(login_user("AUTH", &[b"AUTH", b"pw"]), None, "AUTH pass logs in the default user");
        let hello: Vec<&[u8]> = vec![b"HELLO", b"3", b"auth", b"eve@shop", b"pw", b"SETNAME", b"x"];
        assert_eq!(login_user("HELLO", &hello), Some(&b"eve@shop"[..]));
        assert_eq!(login_user("HELLO", &[b"HELLO", b"3"]), None);
        assert_eq!(login_database(b"bob@acme", "postgres"), "acme");
        assert_eq!(login_database(b"a@b@acme", "postgres"), "acme");
        assert_eq!(login_database(b"bob", "postgres"), "postgres");
        assert_eq!(login_database(b"@acme", "postgres"), "postgres", "no role before the @: a default-database role");
    }

    #[test]
    fn a_refused_login_reaches_the_shard_with_a_password_nobody_has() {
        let auth: Vec<&[u8]> = vec![b"AUTH", b"bob@acme", b"right"];
        let sent = with_wrong_password("AUTH", &auth);
        let args = args_of(&sent).unwrap();
        assert_eq!((args[0], args[1], args.len()), (&b"AUTH"[..], &b"bob@acme"[..], 3));
        assert!(args[2] != b"right" && args[2].len() == 32);
        let hello: Vec<&[u8]> = vec![b"HELLO", b"3", b"auth", b"eve@shop", b"right", b"SETNAME", b"x"];
        let sent = with_wrong_password("HELLO", &hello);
        let args = args_of(&sent).unwrap();
        assert!(args[4] != b"right");
        assert_eq!((&args[..4], &args[5..]), (&hello[..4], &hello[5..]), "the rest as the client sent it");
    }

    #[tokio::test]
    async fn kv_values_are_read_as_they_arrive() {
        async fn read(bytes: &[u8]) -> std::io::Result<usize> {
            let mut out = Vec::new();
            read_value(&mut &*bytes, &mut out, &mut Bounds::none()).await?;
            assert_eq!(out, bytes[..out.len()]);
            Ok(out.len())
        }
        for whole in [&b"+OK\r\n"[..], b"$2\r\nhi\r\n", b"$-1\r\n", b"*-1\r\n", b"*0\r\n", b"*2\r\n*1\r\n:1\r\n$3\r\na\r\n\r\n", b"%1\r\n+a\r\n*2\r\n:1\r\n:2\r\n"] {
            let mut more = whole.to_vec();
            more.extend_from_slice(b"+NEXT\r\n");
            assert_eq!(read(&more).await.unwrap(), whole.len(), "one value, not the next");
        }
        // Any depth: nothing is kept for each level.
        let mut deep = b"*1\r\n".repeat(200_000);
        deep.extend_from_slice(b":1\r\n");
        assert_eq!(read(&deep).await.unwrap(), deep.len());
        for bad in [&b"*9223372036854775807\r\n%9223372036854775807\r\n"[..], b"$999999999999\r\n", b"?\r\n", b"$x\r\n"] {
            assert_eq!(read(bad).await.unwrap_err().kind(), std::io::ErrorKind::InvalidData);
        }
        assert_eq!(read(b"$5\r\nhi").await.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn a_kv_length_takes_no_memory_and_what_arrives_is_counted() {
        let memory = pg::LargeMemory::new(1 << 30, std::time::Duration::ZERO);
        let share = Arc::new(pg::Share::new(1 << 20));
        let mut held = pg::Held::new(&memory).sharing(&share);
        let stall = Some(std::time::Duration::from_millis(50));
        let (mut client, server) = tokio::io::duplex(8 << 20);
        let mut r = BufReader::new(server);
        client.write_all(b"*1\r\n$67108864\r\nabc").await.unwrap();
        let mut out = Vec::new();
        let e = read_value(&mut r, &mut out, &mut Bounds { total: MAX_COMMAND, stall, began: std::time::Instant::now(), held: Some(&mut held) }).await.unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::TimedOut, "it stopped arriving");
        assert!(out.capacity() <= pg::COUNTED && share.used() == 0, "{} bytes for a length", out.capacity());
        // Two megabytes of an argument, where its database's clients have one.
        let mut big = b"$2097152\r\n".to_vec();
        big.resize(big.len() + (2 << 20), b'x');
        let e = read_value(&mut BufReader::new(&big[..]), &mut Vec::new(), &mut Bounds { total: MAX_COMMAND, stall, began: std::time::Instant::now(), held: Some(&mut held) }).await.unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
        assert!(share.used() > 0);
        drop(held);
        assert_eq!(share.used(), 0);
    }

    #[tokio::test]
    async fn a_kv_command_sent_a_byte_at_a_time_ends() {
        let stall = std::time::Duration::from_millis(100);
        let (mut client, server) = tokio::io::duplex(4096);
        let writer = tokio::spawn(async move {
            client.write_all(b"*1\r\n$100000\r\n").await.unwrap();
            // Each well within the stall.
            while client.write_all(b"x").await.is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        });
        let mut bounds = Bounds { total: MAX_COMMAND, stall: Some(stall), began: std::time::Instant::now(), held: None };
        let mut r = BufReader::new(server);
        let mut out = Vec::new();
        let read = read_value(&mut r, &mut out, &mut bounds);
        let e = tokio::time::timeout(stall * 100, read).await.expect("it has an end").unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::TimedOut);
        writer.abort();
    }

    #[tokio::test]
    async fn a_kv_reply_is_counted_until_it_is_written() {
        let shard = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shards = BTreeMap::from([(0, shard.local_addr().unwrap().to_string())]);
        tokio::spawn(async move {
            // Kept open: one closed too early would lose what it sent.
            let mut open = Vec::new();
            while let Ok((mut sock, _)) = shard.accept().await {
                let mut value = b"$2097152\r\n".to_vec();
                value.resize(value.len() + (2 << 20), b'x');
                value.extend_from_slice(b"\r\n");
                let _ = sock.write_all(&value).await;
                open.push(sock);
            }
        });
        let memory = pg::LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        for (room, fits) in [(1usize << 20, false), (16 << 20, true)] {
            let share = Arc::new(pg::Share::new(room));
            let mut held = pg::Held::new(&memory).sharing(&share).lasting();
            let mut bounds = Bounds { total: usize::MAX, stall: None, began: std::time::Instant::now(), held: Some(&mut held) };
            let read = relay(&mut BTreeMap::new(), &shards, &[], 0, b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", &mut bounds).await;
            assert_eq!(read.is_ok(), fits);
            assert_eq!(share.used() >= 2 << 20, fits, "{}", share.used());
            drop(held);
            assert_eq!((share.used(), memory.used()), (0, 0));
        }
    }

    #[test]
    fn a_kv_setting_given_again_is_kept_once() {
        let cmd = |args: &[&str]| {
            let mut c = format!("*{}\r\n", args.len()).into_bytes();
            for a in args {
                c.extend_from_slice(&bulk(a.as_bytes()));
            }
            c
        };
        let replaces = |new: &[&str], old: &[&str]| {
            let new = cmd(new);
            replaces(&args_of(&new).unwrap(), &cmd(old))
        };
        assert!(replaces(&["SELECT", "1"], &["select", "0"]));
        assert!(replaces(&["CLIENT", "SETNAME", "b"], &["CLIENT", "SETNAME", "a"]));
        assert!(!replaces(&["CLIENT", "SETINFO", "LIB-VER", "1"], &["CLIENT", "SETINFO", "LIB-NAME", "x"]));
        assert!(replaces(&["AUTH", "bob@acme", "pw"], &["AUTH", "bob@acme", "pw"]));
        assert!(!replaces(&["AUTH", "bob@acme", "pw"], &["AUTH", "bob@acme", "old"]));
    }

    /// A Redis client of a gateway with routed logins, before a shard that
    /// answers every command `+OK`; how its connection ends.
    async fn routed_client(login_timeout: std::time::Duration) -> (Arc<Shared>, TcpStream, tokio::task::JoinHandle<std::io::Result<()>>) {
        let shard = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shards = Arc::new(BTreeMap::from([(0, shard.local_addr().unwrap().to_string())]));
        tokio::spawn(async move {
            let (sock, _) = shard.accept().await.unwrap();
            let (r, mut w) = sock.into_split();
            let mut r = BufReader::new(r);
            while read_value(&mut r, &mut Vec::new(), &mut Bounds::none()).await.is_ok() {
                w.write_all(b"+OK\r\n").await.unwrap();
            }
        });
        let mut cfg = crate::config::Config::default();
        cfg.user_routing = crate::config::UserRoutingMode::Require;
        cfg.login_timeout = login_timeout;
        let shared = Arc::new(crate::probe_shared(cfg));
        let front = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let c = TcpStream::connect(front.local_addr().unwrap()).await.unwrap();
        let (sock, from) = front.accept().await.unwrap();
        let served = tokio::spawn(client(shared.clone(), shards, sock, from.ip()));
        (shared, c, served)
    }

    #[tokio::test]
    async fn a_kv_client_counts_in_its_own_database_once_it_is_logged_in() {
        let minute = std::time::Duration::from_secs(60);
        // The start of a 2 MiB value.
        let mut large = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2097152\r\n".to_vec();
        large.resize(large.len() + (512 << 10), b'x');

        let (_, mut c, served) = routed_client(minute).await;
        let _ = c.write_all(&large).await;
        let e = tokio::time::timeout(minute, served).await.unwrap().unwrap().unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidData, "no large command before the login");

        let (shared, mut c, _served) = routed_client(minute).await;
        c.write_all(b"*3\r\n$4\r\nAUTH\r\n$8\r\nbob@acme\r\n$2\r\npw\r\n").await.unwrap();
        let mut said = [0u8; 5];
        tokio::io::AsyncReadExt::read_exact(&mut c, &mut said).await.unwrap();
        assert_eq!(&said, b"+OK\r\n");
        c.write_all(&large).await.unwrap();
        let used = |d: &str| shared.hooks.limits.of(d).large().used();
        let began = std::time::Instant::now();
        while used("acme") < 512 << 10 {
            assert!(began.elapsed() < minute, "{} counted", used("acme"));
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!((used("globex"), used(&shared.cfg.api_shard_database)), (0, 0), "nobody else's share");
    }

    #[tokio::test]
    async fn a_kv_client_that_does_not_log_in_ends() {
        let (_, mut c, served) = routed_client(std::time::Duration::from_millis(50)).await;
        let mut said = Vec::new();
        let read = tokio::io::AsyncReadExt::read_to_end(&mut c, &mut said);
        tokio::time::timeout(std::time::Duration::from_secs(20), read).await.expect("it is closed").unwrap();
        assert!(said.starts_with(b"-ERR not logged in"), "{}", String::from_utf8_lossy(&said));
        served.await.unwrap().unwrap();
    }

    #[test]
    fn kv_arguments_and_key_positions() {
        let cmd = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhe\r\nl\r\n";
        let args = args_of(cmd).unwrap();
        assert_eq!(args, vec![&b"SET"[..], b"k", b"he\r\nl"], "a value may hold CRLF");
        assert!(args_of(b"*1\r\n$9\r\nSHORT\r\n").is_none(), "a length past the end");
        assert!(args_of(b"PING\r\n").is_none());
        assert_eq!(key_spec("MSET"), Some((1, 2, -1)), "every other argument a key");
        assert_eq!(key_spec("DEL"), Some((1, 1, -1)));
        assert_eq!(key_spec("FLUSHALL"), None);
        assert!(local("PING") && session("AUTH") && !local("GET"));
    }
}
