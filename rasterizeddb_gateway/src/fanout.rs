//! Statements without a route key, sent to every shard (B1b tier 1, B1c).
//!
//! Only merges that need no value decoding happen here: concatenation,
//! `COUNT` sums (one int8 per part), any-row, and top-N by sort keys the
//! shards computed. Everything with engine semantics (aggregates, GROUP
//! BY) is [`Merge::Coordinator`]: forwarded to the home shard, which
//! scatters and merges with the engine's own code.
//!
//! Outside a transaction, reads run each shard at its own snapshot. Under
//! two-phase commit a fan-out also runs inside a transaction (every shard
//! joined to it first), and a write runs on every shard as one two-phase
//! transaction: the client's, or the gateway's own in autocommit. Without
//! it, writes (`unrouted_writes = each_shard`) run one shard after another,
//! each its own transaction, and a failure names the shards that already
//! applied.

use std::io;
use std::rc::Rc;

use rasterizeddb_router::rshard::{Merge, PartReply, Request, Response, SCHEMA_MOVED};
use tokio::io::AsyncWrite;

use crate::config::Consistent;
use crate::core::{CallError, Core};
use crate::pg;
use crate::session::{Outcome, Session};

impl Session {
    pub(crate) async fn fan_out<S: AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        msg: &[u8],
        merge: Merge,
        writes: bool,
    ) -> io::Result<Outcome> {
        self.core.counters.borrow_mut().fan_outs += 1;
        let map = self.core.map();
        if self.txn.status == b'E' {
            self.error_ready("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            return Ok(Outcome::Done { error: true });
        }
        let in_txn = self.txn.status != b'I';
        if let Merge::Coordinator = merge {
            let home = self.core.shared.home(&map);
            if !in_txn && !writes && self.consistent_fanout == Consistent::Hlc {
                return self.coordinate_at_clock(msg, home).await;
            }
            if in_txn {
                // The home shard coordinates with the others outside this
                // transaction: right only while it has run nowhere else, so
                // no other shard holds a change of its own it would miss.
                if self.txn.shards.iter().chain(self.txn.shard.iter()).any(|&s| s != home) {
                    // A top-N or a DISTINCT merges here instead, over parts
                    // run inside the transaction on every shard.
                    if let Some(text) = pg::query_text(msg) {
                        if let Some((part_sql, limit, offset)) = gateway_top_n(&text) {
                            let part = query_message(&part_sql);
                            return self.in_txn_merge(&part, Merge::TopN { limit, offset }, false).await;
                        }
                        if is_plain_distinct(&text) {
                            return self.in_txn_merge(msg, Merge::Concat, true).await;
                        }
                    } else if let Some((text, bind)) = extended_statement(msg) {
                        // Prepared: each shard rewrites its own part (keys
                        // in text, the client's formats kept); the gateway
                        // needs only the bound LIMIT and OFFSET.
                        if let Some((_, limit, offset)) = bind_tail(&text, &bind).and_then(|t| gateway_top_n(&t)) {
                            return self.in_txn_merge(msg, Merge::TopN { limit, offset }, false).await;
                        }
                        if is_plain_distinct(&text) {
                            return self.in_txn_merge(msg, Merge::Concat, true).await;
                        }
                    }
                    // A fold: every other shard's partial gathered here,
                    // inside the transaction, and merged on the home
                    // shard's session in it.
                    return self.in_txn_coordinate(msg, home).await;
                }
                // Joined first: the shard coordinates only a statement that
                // comes alone, not behind a deferred BEGIN.
                if let Err((code, m)) = self.join_txn(&[home]).await {
                    self.error_ready(&code, &m);
                    return Ok(Outcome::Done { error: true });
                }
            }
            // Not `routed`: the shard is to coordinate it.
            let by = self.decisions.last().cloned();
            return self.run_on_as(conn, home, msg, Vec::new(), by.as_ref().map(|d| (d.source, &*d.text)), false).await;
        }
        let shards: Vec<u32> = map.shards().iter().map(|s| s.id).collect();
        if !self.schema_ready(&shards).await {
            return Ok(Outcome::Retry);
        }
        if writes {
            if self.core.shared.cfg.two_phase {
                return self.fan_write(conn, msg, merge, &shards).await;
            }
            return self.each_shard(conn, msg, merge, &shards).await;
        }
        if in_txn {
            if let Err((code, m)) = self.join_txn(&shards).await {
                self.error_ready(&code, &m);
                return Ok(Outcome::Done { error: true });
            }
            let parts = match self.run_parts(&shards, &merge, msg).await {
                Ok(p) => p,
                Err((code, m)) => {
                    self.error_ready(&code, &m);
                    return Ok(Outcome::Done { error: true });
                }
            };
            merge_parts(&mut self.out, &merge, &parts);
            let status = self.txn.status;
            pg::ready(&mut self.out, status);
            return Ok(Outcome::Done { error: false });
        }
        // A commit decided and mid-flight would show here half done (B5.2).
        committing::settle(std::time::Duration::from_secs(5)).await;
        // One snapshot across the shards (B6.1): every multi-shard commit
        // wholly in or wholly out.
        let consistent = self.consistent_fanout != Consistent::Off;
        let snapped = match self.consistent_fanout {
            Consistent::Off => Ok(()),
            Consistent::Barrier => self.consistent_snapshots(&shards).await,
            Consistent::Hlc => self.clock_snapshots(&shards, None).await,
        };
        if let Err((code, m)) = snapped {
            for &s in &shards {
                let _ = self.quiet_query(s, "ROLLBACK").await;
            }
            self.error_ready(&code, &m);
            return Ok(Outcome::Done { error: true });
        }
        // Every part's virtual session first, then the parts at once.
        let mut sessions = Vec::with_capacity(shards.len());
        for &s in &shards {
            match self.ensure_vs(s).await {
                Ok(id) => sessions.push((s, id)),
                Err((code, m)) => {
                    self.error_ready(&code, &format!("shard {s}: {m}"));
                    return Ok(Outcome::Done { error: true });
                }
            }
        }
        let cap = self.core.shared.cfg.gather_max_bytes;
        let epoch = map.epoch();
        let mut handles = Vec::with_capacity(sessions.len());
        for (s, id) in sessions {
            let core = self.core.clone();
            let req = Request::ExecPart { session: id, map_epoch: epoch, merge: merge.clone(), bytes: msg.to_vec() }.encode();
            handles.push((s, tokio::task::spawn_local(crate::meter::carry(gather(core, s, id, req, cap)))));
        }
        let mut parts: Vec<(u32, PartReply)> = Vec::with_capacity(handles.len());
        let mut failure: Option<(String, String)> = None;
        // Parts refused before they ran because the map moved under them
        // (a shard one epoch apart): the shard, and whether it is behind.
        let mut moving: Vec<(u32, bool)> = Vec::new();
        // ...or because the schema had.
        let mut schema = false;
        for (s, h) in handles {
            match h.await {
                Ok(Ok(p)) => parts.push((s, p)),
                Ok(Err((code, _))) if code.as_bytes() == rasterizeddb_router::rshard::MOVED => moving.push((s, false)),
                Ok(Err((code, _))) if code.as_bytes() == rasterizeddb_router::rshard::FENCED => moving.push((s, true)),
                Ok(Err((code, _))) if code.as_bytes() == SCHEMA_MOVED => schema = true,
                Ok(Err(e)) => {
                    failure.get_or_insert(e);
                }
                Err(_) => {
                    failure.get_or_insert(("XX000".into(), format!("the part on shard {s} panicked")));
                }
            }
        }
        if failure.is_none() && (schema || !moving.is_empty()) {
            self.schema_moved = schema;
            // Nothing ran on the refusing shards and the others only read:
            // the statement goes again once the map settles, so every part
            // answers at one epoch. A map one epoch ahead is fetched; a
            // shard behind is waited for.
            if consistent {
                for &s in &shards {
                    let _ = self.quiet_query(s, "ROLLBACK").await;
                }
            }
            for &(s, behind) in &moving {
                if behind {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                } else {
                    let _ = self.core.fetch_map(s).await;
                }
            }
            return Ok(Outcome::Retry);
        }
        if let Some((code, m)) = failure {
            // The parts that did answer still hold their blocks.
            if consistent {
                for &s in &shards {
                    let _ = self.quiet_query(s, "ROLLBACK").await;
                }
            }
            self.error_ready(&code, &m);
            return Ok(Outcome::Done { error: true });
        }
        // A part's own error (in its tail) answers for the statement.
        if let Err((code, m)) = part_error(&parts) {
            if consistent {
                for &s in &shards {
                    let _ = self.quiet_query(s, "ROLLBACK").await;
                }
            }
            self.error_ready(&code, &m);
            return Ok(Outcome::Done { error: true });
        }
        if consistent {
            for &s in &shards {
                let _ = self.quiet_query(s, "COMMIT").await;
            }
        }
        merge_parts(&mut self.out, &merge, &parts);
        pg::ready(&mut self.out, b'I');
        Ok(Outcome::Done { error: false })
    }

    /// Opens a REPEATABLE READ block on every shard at one instant of the
    /// cluster (B6.1): commit decisions are held on the anchor, the
    /// commits already decided are waited out (no shard still holds one
    /// prepared), every part's snapshot is taken, and the hold is released.
    async fn consistent_snapshots(&mut self, shards: &[u32]) -> Result<(), (String, String)> {
        let home = self.core.shared.home(&self.core.map());
        let link = self.core.link(home).map_err(|e| ("08006".to_string(), e))?;
        let core = self.core.clone();
        let call = |req: Request| {
            let link = link.clone();
            let core = core.clone();
            async move { link.call(&core, &req.encode()).await }
        };
        if !matches!(call(Request::HoldCommits { ms: 3_000 }).await, Ok(Response::Done)) {
            return Err(("08006".into(), format!("the anchor shard {home} did not hold commits for a consistent read")));
        }
        let result = async {
            // Decided commits still prepared somewhere: wait them out.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            // Without two-phase commit no transaction spans shards.
            while self.core.shared.cfg.two_phase {
                let mut in_flight = false;
                for &s in shards {
                    let gids = self.first_column(s, "SHOW PREPARED TRANSACTIONS").await.map_err(|e| ("08006".to_string(), e))?;
                    for gid in gids.into_iter().flatten() {
                        if matches!(call(Request::Decision { gid }).await, Ok(Response::Decided { commit: Some(true) })) {
                            in_flight = true;
                        }
                    }
                }
                if !in_flight {
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    return Err(("40001".to_string(), "a commit stayed half finished across shards; retry the read".to_string()));
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            for &s in shards {
                for sql in ["BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "SELECT 1"] {
                    match self.quiet_query(s, sql).await {
                        Ok((_, None)) => {}
                        Ok((_, Some(e))) => return Err(e),
                        Err(e) => return Err(("08006".to_string(), format!("shard {s}: {e}"))),
                    }
                }
            }
            Ok(())
        }
        .await;
        let _ = call(Request::ReleaseCommits).await;
        result
    }

    /// Opens a REPEATABLE READ, READ ONLY block on every shard at one commit
    /// timestamp (B6.1, `rasterizeddb_core::core::shard::clock`): every
    /// shard begins and answers its clock, and each then takes the snapshot
    /// of the highest. Nothing is held up; a transaction prepared on a shard
    /// at that moment is waited for there. `opening`: the client's own BEGIN
    /// and what followed it, instead of the gateway's. On an error every
    /// block is rolled back.
    async fn clock_snapshots(&mut self, shards: &[u32], opening: Option<&[u8]>) -> Result<(), (String, String)> {
        const TRIES: usize = 4;
        let mut asks = opening.map_or_else(|| query_message("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"), <[u8]>::to_vec);
        push_query(&mut asks, "SHOW TRANSACTION CLOCK");
        let mut attempt = 0;
        loop {
            attempt += 1;
            let failed = match self.clock_snapshots_once(shards, &asks).await {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            let undo: Vec<(u32, String)> = shards.iter().map(|s| (*s, "ROLLBACK".to_string())).collect();
            let _ = self.quiet_each(&undo).await;
            if failed.0 != "40001" || attempt >= TRIES {
                return Err(failed);
            }
        }
    }

    async fn clock_snapshots_once(&mut self, shards: &[u32], asks: &[u8]) -> Result<(), (String, String)> {
        let work: Vec<(u32, Vec<u8>)> = shards.iter().map(|s| (*s, asks.to_vec())).collect();
        let mut at = 0u64;
        for (s, r) in self.send_each_replies(&work).await {
            let reply = r.map_err(|e| ("08006".to_string(), format!("shard {s}: {e}")))?;
            if let Some((_, m)) = pg::messages(&reply).find(|(t, _)| *t == b'E') {
                let code = pg::error_sqlstate(m).unwrap_or("XX000");
                let message = pg::error_message(m).unwrap_or_default();
                // 42704: an older shard reads the SHOW as a parameter's.
                return Err(if matches!(code, "0A000" | "42704") {
                    ("0A000".to_string(), format!("rdb.consistent_fanout = hlc needs --commit-timestamps on every shard; shard {s}: {message}"))
                } else {
                    (code.to_string(), format!("shard {s}: {message}"))
                });
            }
            let clock = pg::messages(&reply)
                .find(|(t, _)| *t == b'D')
                .and_then(|(_, m)| pg::data_row_first(m).flatten())
                .and_then(|v| std::str::from_utf8(v).ok()?.parse::<u64>().ok())
                .ok_or_else(|| ("XX000".to_string(), format!("shard {s} answered no clock")))?;
            at = at.max(clock);
        }
        let work: Vec<(u32, String)> = shards.iter().map(|s| (*s, format!("SET TRANSACTION SNAPSHOT 'hlc:{at}'"))).collect();
        let mut failed = None;
        for (s, r) in self.quiet_each(&work).await {
            match r {
                Ok(None) => {}
                Ok(Some((code, m))) => {
                    failed.get_or_insert((code, format!("shard {s}: {m}")));
                }
                Err(e) => {
                    failed.get_or_insert(("08006".to_string(), format!("shard {s}: {e}")));
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Under `rdb.consistent_fanout = hlc` and two-phase commit, a client's
    /// `BEGIN … REPEATABLE READ … READ ONLY` block opens on every shard at
    /// one timestamp before its first statement runs, so everything it
    /// reads, wherever it lives, is of one moment. Any other block is left
    /// as it is.
    pub(crate) async fn open_clock_block(&mut self) -> Result<(), (String, String)> {
        if self.consistent_fanout != Consistent::Hlc
            || self.txn.status != b'T'
            || self.txn.shard.is_some()
            || self.txn.pending.is_empty()
            || !self.core.shared.cfg.two_phase
            || self.login.pinned.is_some()
            || !begins_a_snapshot(&self.txn.opening)
        {
            return Ok(());
        }
        let shards: Vec<u32> = self.core.map().shards().iter().map(|s| s.id).collect();
        let opening = self.txn.opening.clone();
        self.clock_snapshots(&shards, Some(&opening)).await?;
        self.txn.shard = shards.first().copied();
        self.txn.shards = shards;
        self.txn.pending.clear();
        self.txn.pending_queries = 0;
        Ok(())
    }

    /// An autocommit aggregate at one commit timestamp: its partials read in
    /// blocks opened on every shard at that timestamp, and merged on the
    /// home shard in its own.
    async fn coordinate_at_clock(&mut self, msg: &[u8], home: u32) -> io::Result<Outcome> {
        let shards: Vec<u32> = self.core.map().shards().iter().map(|s| s.id).collect();
        if let Err((code, m)) = self.clock_snapshots(&shards, None).await {
            self.error_ready(&code, &m);
            return Ok(Outcome::Done { error: true });
        }
        let outcome = self.coordinate_here(msg, home, false).await;
        let end = if matches!(outcome, Ok(Outcome::Done { error: false })) { "COMMIT" } else { "ROLLBACK" };
        let work: Vec<(u32, String)> = shards.iter().map(|s| (*s, end.to_string())).collect();
        for (s, r) in self.quiet_each(&work).await {
            if !matches!(r, Ok(None)) {
                log::warn!("shard {s} did not end a read's block: {r:?}");
            }
        }
        // The block was the gateway's own: the client is in none.
        self.txn.status = b'I';
        let at = self.out.len();
        if at >= 6 && self.out[at - 6..at - 1] == [b'Z', 0, 0, 0, 5] {
            self.out[at - 1] = b'I';
        }
        outcome
    }

    /// A read no one shard can answer (B4.5): each sharded table in
    /// `tables` read from every shard as fan-out parts, loaded into a
    /// temporary table on the home shard (which holds the unsharded ones),
    /// and the statement run there over those. Bounded by
    /// `gather_max_bytes` across every table; the temporaries are dropped
    /// after.
    pub(crate) async fn gather_run<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, text: &str, tables: &[String]) -> io::Result<Outcome> {
        self.gather_run_with(conn, text, tables, None).await
    }

    /// [`Self::gather_run`] for `text`, the final statement sent as a simple
    /// Query or, given `prepared`, as the client's own extended statement
    /// with the tables renamed (its parameters and formats kept).
    ///
    /// Inside a transaction the parts are read where the transaction can see
    /// its own writes: under two-phase commit every shard joins it first;
    /// without it the block lives on one shard, which becomes the target
    /// (its part read inside the block, the others' committed rows read as
    /// READ COMMITTED reads them).
    async fn gather_run_with<S: AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        text: &str,
        tables: &[String],
        prepared: Option<&OneStatement>,
    ) -> io::Result<Outcome> {
        self.core.counters.borrow_mut().fan_outs += 1;
        if self.txn.status == b'E' {
            self.error_ready("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            return Ok(Outcome::Done { error: true });
        }
        let map = self.core.map();
        let shards: Vec<u32> = map.shards().iter().map(|s| s.id).collect();
        let in_txn = self.txn.status != b'I';
        if !self.schema_ready(&shards).await {
            return Ok(Outcome::Retry);
        }
        // The statement's other tables (not gathered) live on the home
        // shard: it runs there. Under two-phase commit every shard joins the
        // block first; without it the block's own shard reads its part inside
        // the block, and the home shard runs the join outside it, as READ
        // COMMITTED reads elsewhere (`Session::within_block`).
        let home = self.core.shared.home(&map);
        if in_txn && (self.core.shared.cfg.two_phase || self.txn.shard.is_none()) {
            let join: Vec<u32> = if self.core.shared.cfg.two_phase { shards.clone() } else { vec![home] };
            if let Err((code, m)) = self.join_txn(&join).await {
                self.error_ready(&code, &m);
                return Ok(Outcome::Done { error: true });
            }
        } else {
            committing::settle(std::time::Duration::from_secs(5)).await;
        }
        let cap = self.core.shared.cfg.gather_max_bytes;
        let mut used = 0usize;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut renames: Vec<(String, String)> = Vec::new();
        let fail = |me: &mut Self, code: &str, m: String| {
            me.error_ready(code, &m);
            Outcome::Done { error: true }
        };
        for table in tables {
            let temp = format!("rdb_gather_{n}_{}", table.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_').collect::<String>());
            let sql = format!("SELECT * FROM {}", quote_ident(table));
            let mut q = vec![b'Q'];
            q.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
            q.extend_from_slice(sql.as_bytes());
            q.push(0);
            let parts = match self.collect_parts(&shards, &q, cap.saturating_sub(used)).await {
                Ok(p) => p,
                Err((code, m)) => {
                    self.drop_temps(home, &renames).await;
                    return Ok(fail(self, code.as_str(), m));
                }
            };
            used += parts.iter().map(|(_, p)| p.rows.iter().map(|(_, r)| r.len()).sum::<usize>()).sum::<usize>();
            let Some(columns) = parts.first().and_then(|(_, p)| row_columns(&p.head)) else {
                self.drop_temps(home, &renames).await;
                return Ok(fail(self, "XX000", format!("gathering {table}: no row description")));
            };
            let defs: Vec<String> = columns.iter().map(|(name, oid)| format!("{} {}", quote_ident(name), type_name(*oid))).collect();
            let create = format!("CREATE TEMP TABLE {} ({})", quote_ident(&temp), defs.join(", "));
            match self.quiet_query(home, &create).await {
                Ok((_, None)) => {}
                Ok((_, Some((code, m)))) => {
                    self.drop_temps(home, &renames).await;
                    return Ok(fail(self, code.as_str(), format!("gathering {table} on shard {home}: {m}")));
                }
                Err(e) => {
                    self.drop_temps(home, &renames).await;
                    return Ok(fail(self, "08006", format!("gathering {table} on shard {home}: {e}")));
                }
            }
            renames.push((table.clone(), temp.clone()));
            // The rows, in one COPY: the parts' cells are text already.
            let all_rows: Vec<&Vec<u8>> = parts.iter().flat_map(|(_, p)| p.rows.iter().map(|(_, r)| r)).collect();
            if let Err((code, m)) = self.copy_rows_into(home, &temp, &all_rows).await {
                self.drop_temps(home, &renames).await;
                return Ok(fail(self, code.as_str(), format!("gathering {table}: {m}")));
            }
        }
        let rewritten = rename_tables(text, &renames);
        let q = match prepared {
            None => query_message(&rewritten),
            Some(one) => {
                let mut b = Vec::with_capacity(rewritten.len() + 64);
                pg::encode_parse(&mut b, "", &rewritten, &one.types);
                pg::encode_bind(&mut b, &pg::BindAll { portal: String::new(), statement: String::new(), ..one.bind.clone() });
                if let Some(kind) = one.describe {
                    pg::encode_describe(&mut b, kind);
                }
                pg::encode_execute(&mut b);
                pg::encode_sync(&mut b);
                if let Some(vs) = self.vs.get_mut(&home) {
                    vs.parsed.remove("");
                }
                b
            }
        };
        let outcome = self.run_on(conn, home, &q, Vec::new(), None).await;
        // A failed statement failed the block: its temporary tables go
        // with the block's rollback, or with the session.
        if self.txn.status != b'E' {
            self.drop_temps(home, &renames).await;
        }
        outcome
    }

    /// A read joining one sharded table with global tables (inner joins,
    /// `RouteTemplate::Broadcast`): the global tables' rows read from the
    /// home shard and loaded into temporary tables on every shard, the read
    /// fanned out there with `merge` (each shard joining its own rows), the
    /// copies dropped. Tables larger than `broadcast_max_bytes` are not
    /// copied: the sharded table is gathered instead (`gather_run`).
    ///
    /// Outside a transaction block only (`decide` sends a block's to the
    /// gather, which reads what the block can see).
    pub(crate) async fn broadcast_run<S: AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        text: &str,
        small: &[String],
        merge: Merge,
        gather: &[String],
        prepared: Option<&OneStatement>,
    ) -> io::Result<Outcome> {
        let map = self.core.map();
        let shards: Vec<u32> = map.shards().iter().map(|s| s.id).collect();
        let home = self.core.shared.home(&map);
        if !self.schema_ready(&shards).await {
            return Ok(Outcome::Retry);
        }
        let cap = self.core.shared.cfg.broadcast_max_bytes;
        // Each table's columns and rows, from the home shard.
        let mut copies: Vec<(String, Vec<String>, Vec<Vec<u8>>)> = Vec::new();
        let mut used = 0usize;
        for table in small {
            let q = query_message(&format!("SELECT * FROM {}", quote_ident(table)));
            let parts = match self.collect_parts(&[home], &q, cap.saturating_sub(used)).await {
                Ok(p) => p,
                // Too large to copy: gathered, as before broadcasting.
                Err((code, _)) if code == "54000" => {
                    self.core.counters.borrow_mut().broadcasts_too_large += 1;
                    return self.gather_run_with(conn, text, gather, prepared).await;
                }
                Err((code, m)) => {
                    self.error_ready(&code, &m);
                    return Ok(Outcome::Done { error: true });
                }
            };
            let Some((_, part)) = parts.into_iter().next() else {
                return self.gather_run_with(conn, text, gather, prepared).await;
            };
            used += part.rows.iter().map(|(_, r)| r.len()).sum::<usize>();
            let Some(columns) = row_columns(&part.head) else {
                self.error_ready("XX000", &format!("copying {table}: no row description"));
                return Ok(Outcome::Done { error: true });
            };
            let defs = columns.iter().map(|(name, oid)| format!("{} {}", quote_ident(name), type_name(*oid))).collect();
            copies.push((table.clone(), defs, part.rows.into_iter().map(|(_, r)| r).collect()));
        }
        self.core.counters.borrow_mut().broadcasts += 1;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut renames: Vec<(String, String)> = Vec::new();
        let mut failure = None;
        'copy: for (table, defs, rows) in &copies {
            let temp = format!("rdb_bcast_{n}_{}", table.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_').collect::<String>());
            renames.push((table.clone(), temp.clone()));
            let create = format!("CREATE TEMP TABLE {} ({})", quote_ident(&temp), defs.join(", "));
            let refs: Vec<&Vec<u8>> = rows.iter().collect();
            for &s in &shards {
                match self.quiet_query(s, &create).await {
                    Ok((_, None)) => {}
                    Ok((_, Some((code, m)))) => {
                        failure = Some((code, format!("copying {table} to shard {s}: {m}")));
                        break 'copy;
                    }
                    Err(e) => {
                        failure = Some(("08006".to_string(), format!("copying {table} to shard {s}: {e}")));
                        break 'copy;
                    }
                }
                if let Err((code, m)) = self.copy_rows_into(s, &temp, &refs).await {
                    failure = Some((code, format!("copying {table} to shard {s}: {m}")));
                    break 'copy;
                }
            }
        }
        let outcome = match failure {
            Some((code, m)) => {
                self.error_ready(&code, &m);
                Ok(Outcome::Done { error: true })
            }
            None => {
                let rewritten = rename_tables(text, &renames);
                let built = match prepared {
                    None => query_message(&rewritten),
                    Some(one) => {
                        let mut b = Vec::with_capacity(rewritten.len() + 64);
                        pg::encode_parse(&mut b, "", &rewritten, &one.types);
                        pg::encode_bind(&mut b, &pg::BindAll { portal: String::new(), statement: String::new(), ..one.bind.clone() });
                        if let Some(kind) = one.describe {
                            pg::encode_describe(&mut b, kind);
                        }
                        pg::encode_execute(&mut b);
                        pg::encode_sync(&mut b);
                        for vs in self.vs.values_mut() {
                            vs.parsed.remove("");
                        }
                        b
                    }
                };
                // An aggregate's partials are collected here, through the
                // sessions that hold the copies.
                if merge == Merge::Coordinator {
                    self.core.counters.borrow_mut().fan_outs += 1;
                    self.coordinate_here(&built, home, false).await
                } else {
                    self.fan_out(conn, &built, merge, false).await
                }
            }
        };
        for &s in &shards {
            self.drop_temps(s, &renames).await;
        }
        outcome
    }

    /// [`Self::broadcast_run`] for a prepared statement alone in its batch.
    pub(crate) async fn broadcast_extended<S: AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        batch: &[u8],
        small: &[String],
        merge: Merge,
        gather: &[String],
    ) -> io::Result<Option<Outcome>> {
        let Some(one) = self.one_statement(batch) else {
            return Ok(None);
        };
        let start = self.out.len();
        self.unasked_parse = one.parse.is_none();
        let outcome = self.broadcast_run(conn, &one.text.clone(), small, merge, gather, Some(&one)).await;
        self.unasked_parse = false;
        let outcome = outcome?;
        if one.parse.is_none() {
            // The client sent no Parse: drop the ParseComplete.
            let mut at = start;
            while at + 5 <= self.out.len() {
                let len = i32::from_be_bytes(self.out[at + 1..at + 5].try_into().unwrap()) as usize;
                if self.out[at] == b'1' {
                    self.out.drain(at..at + 1 + len);
                    break;
                }
                at += 1 + len;
            }
        } else if let Some(p) = &one.parse
            && self.parse_was_taken(&outcome, start)
        {
            self.keep_statement(p);
        }
        Ok(Some(outcome))
    }

    /// A prepared statement that gathers (module docs of `gather_run`).
    /// `None` when the batch is not one extended statement.
    pub(crate) async fn gather_extended<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, batch: &[u8], tables: &[String]) -> io::Result<Option<Outcome>> {
        let Some(one) = self.one_statement(batch) else {
            return Ok(None);
        };
        let start = self.out.len();
        self.unasked_parse = one.parse.is_none();
        let outcome = self.gather_run_with(conn, &one.text.clone(), tables, Some(&one)).await;
        self.unasked_parse = false;
        let outcome = outcome?;
        if one.parse.is_none() {
            // The client sent no Parse: drop the ParseComplete.
            let mut at = start;
            while at + 5 <= self.out.len() {
                let len = i32::from_be_bytes(self.out[at + 1..at + 5].try_into().unwrap()) as usize;
                if self.out[at] == b'1' {
                    self.out.drain(at..at + 1 + len);
                    break;
                }
                at += 1 + len;
            }
        } else if let Some(p) = &one.parse
            && self.parse_was_taken(&outcome, start)
        {
            self.keep_statement(p);
        }
        Ok(Some(outcome))
    }

    /// Loads `rows` (DataRows in text format) into `table` on shard
    /// `shard`'s session with one COPY, in CopyData of about 1 MiB.
    async fn copy_rows_into(&mut self, shard: u32, table: &str, rows: &[&Vec<u8>]) -> Result<(), (String, String)> {
        if rows.is_empty() {
            return Ok(());
        }
        let id = self.ensure_vs(shard).await.map_err(|(c, m)| (c, format!("shard {shard}: {m}")))?;
        let epoch = self.core.map().epoch();
        let send = |me: &Self, msgs: Vec<u8>| {
            let mut req = Vec::new();
            Request::encode_pg(&mut req, id, epoch, &msgs);
            collect_pg(me.core.clone(), shard, id, req)
        };
        let first_error = |bytes: &[u8]| {
            pg::messages(bytes)
                .find(|(t, _)| *t == b'E')
                .map(|(_, m)| (pg::error_sqlstate(m).unwrap_or("XX000").to_string(), pg::error_message(m).unwrap_or_default()))
        };
        let started = send(self, query_message(&format!("COPY {} FROM STDIN", quote_ident(table)))).await?;
        if let Some(e) = first_error(&started) {
            return Err(e);
        }
        let mut buf: Vec<u8> = Vec::with_capacity(1 << 20);
        let flush = |me: &Self, buf: &mut Vec<u8>| {
            let mut d = Vec::with_capacity(buf.len() + 5);
            pg::put(&mut d, b'd', buf);
            buf.clear();
            send(me, d)
        };
        for row in rows {
            for (i, cell) in row_cells(row).iter().enumerate() {
                if i > 0 {
                    buf.push(b'\t');
                }
                match cell {
                    None => buf.extend_from_slice(b"\\N"),
                    Some(v) => {
                        for &b in v.iter() {
                            match b {
                                b'\\' => buf.extend_from_slice(b"\\\\"),
                                b'\t' => buf.extend_from_slice(b"\\t"),
                                b'\n' => buf.extend_from_slice(b"\\n"),
                                b'\r' => buf.extend_from_slice(b"\\r"),
                                other => buf.push(other),
                            }
                        }
                    }
                }
            }
            buf.push(b'\n');
            if buf.len() >= 1 << 20 {
                flush(self, &mut buf).await?;
            }
        }
        if !buf.is_empty() {
            flush(self, &mut buf).await?;
        }
        let mut done = Vec::new();
        pg::put(&mut done, b'c', &[]);
        let ended = send(self, done).await?;
        match first_error(&ended) {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    async fn drop_temps(&mut self, home: u32, renames: &[(String, String)]) {
        for (_, temp) in renames {
            let _ = self.quiet_query(home, &format!("DROP TABLE IF EXISTS {}", quote_ident(temp))).await;
        }
    }

    /// Every shard's part of `msg` (a plain read, concatenated), within
    /// `cap` bytes in all.
    async fn collect_parts(&mut self, shards: &[u32], msg: &[u8], cap: usize) -> Result<Vec<(u32, PartReply)>, (String, String)> {
        let epoch = self.core.map().epoch();
        let mut sessions = Vec::with_capacity(shards.len());
        for &s in shards {
            let id = self.ensure_vs(s).await.map_err(|(c, m)| (c, format!("shard {s}: {m}")))?;
            sessions.push((s, id));
        }
        let mut handles = Vec::with_capacity(sessions.len());
        for (s, id) in sessions {
            let req = Request::ExecPart { session: id, map_epoch: epoch, merge: Merge::Concat, bytes: msg.to_vec() }.encode();
            handles.push((s, tokio::task::spawn_local(crate::meter::carry(gather(self.core.clone(), s, id, req, cap)))));
        }
        let mut parts = Vec::with_capacity(handles.len());
        for (s, h) in handles {
            let p = h.await.map_err(|_| ("XX000".to_string(), format!("the part on shard {s} panicked")))??;
            if let Some((_, m)) = pg::messages(&p.tail).find(|(t, _)| *t == b'E') {
                let code = pg::error_sqlstate(m).unwrap_or("XX000").to_string();
                return Err((code, format!("shard {s}: {}", pg::error_message(m).unwrap_or_default())));
            }
            parts.push((s, p));
        }
        Ok(parts)
    }

    /// `unrouted_writes = each_shard`: the write on every shard in turn,
    /// each in its own transaction; counts summed.
    async fn each_shard<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, msg: &[u8], merge: Merge, shards: &[u32]) -> io::Result<Outcome> {
        let _ = conn;
        let mut applied: Vec<u32> = Vec::new();
        let mut total = 0u64;
        let mut tag_head = String::new();
        // The first shard's head (its description, and for a prepared
        // statement its Parse/Bind acknowledgements) and every shard's rows
        // (RETURNING).
        let mut first_head: Option<Vec<u8>> = None;
        let mut rows: Vec<u8> = Vec::new();
        for &s in shards {
            let id = match self.ensure_vs(s).await {
                Ok(id) => id,
                Err((code, m)) => return Ok(self.partial(&code, &format!("shard {s}: {m}"), &applied)),
            };
            let link = match self.core.link(s) {
                Ok(l) => l,
                Err(e) => return Ok(self.partial("08006", &e, &applied)),
            };
            // A part, so the shard writes the rows it owns and skips the
            // ranges it does not.
            let req = Request::ExecPart { session: id, map_epoch: self.core.map().epoch(), merge: merge.clone(), bytes: msg.to_vec() }.encode();
            // Every shard's copy of a reference table has the same rows: one
            // shard's answer is the statement's.
            let counted = merge != Merge::Any || applied.is_empty();
            let mut bytes = Vec::new();
            let mut resp = link.call(&self.core, &req).await;
            loop {
                match resp {
                    Ok(Response::PartReply(p)) => {
                        if first_head.is_none() && !p.head.is_empty() {
                            first_head = Some(p.head.clone());
                        }
                        for (_, r) in p.rows.iter().filter(|_| counted) {
                            rows.extend_from_slice(r);
                        }
                        bytes.extend_from_slice(&p.tail);
                        if p.more {
                            resp = link.call(&self.core, &Request::Continue { session: id }.encode()).await;
                            continue;
                        }
                        break;
                    }
                    Ok(Response::Refused(r)) => return Ok(self.partial(r.sqlstate_str(), &r.message, &applied)),
                    Ok(other) => return Ok(self.partial("XX000", &format!("reply kind {:#04x}", other.kind()), &applied)),
                    Err(CallError::Down(e)) => return Ok(self.partial("08006", &e, &applied)),
                    Err(CallError::Lost(e)) | Err(CallError::Bad(e)) => {
                        return Ok(self.partial("08007", &format!("shard {s}'s outcome is unknown: {e}"), &applied));
                    }
                }
            }
            if let Some((_, m)) = pg::messages(&bytes).find(|(t, _)| *t == b'E') {
                let code = pg::error_sqlstate(m).unwrap_or("XX000").to_string();
                return Ok(self.partial(&code, &format!("shard {s}: {}", pg::error_message(m).unwrap_or_default()), &applied));
            }
            if let Some((_, m)) = pg::messages(&bytes).filter(|(t, _)| *t == b'C').last()
                && let Some((head, n)) = pg::tag_count(m)
            {
                tag_head = head;
                total += if counted { n } else { 0 };
            }
            applied.push(s);
        }
        if let Some(h) = first_head {
            self.out.extend_from_slice(&h);
        }
        self.out.extend_from_slice(&rows);
        pg::command_complete(&mut self.out, &format!("{} {total}", if tag_head.is_empty() { "UPDATE" } else { &tag_head }));
        pg::ready(&mut self.out, b'I');
        Ok(Outcome::Done { error: false })
    }

    /// Joins every one of `shards` the session's open transaction has not
    /// reached yet: each gets the transaction's opening messages (its BEGIN,
    /// the global id it is tagged with, its SET LOCALs) and, when the
    /// transaction then spans shards, the multi-shard lock timeout.
    pub(crate) async fn join_txn(&mut self, shards: &[u32]) -> Result<(), (String, String)> {
        let mut opening = self.txn.opening.clone();
        if opening.is_empty() {
            opening = self.txn.pending.clone();
        }
        if opening.is_empty() {
            push_query(&mut opening, "BEGIN");
        }
        let ms = self.core.shared.cfg.two_phase_lock_timeout_ms;
        let spans = shards.len() > 1 || self.txn.shards.iter().chain(self.txn.shard.iter()).any(|s| !shards.contains(s));
        if spans && ms > 0 && self.core.shared.cfg.two_phase {
            push_query(&mut opening, &format!("SET LOCAL lock_timeout = {ms}"));
        }
        // Every shard not yet in the transaction opens its part at once.
        let new: Vec<(u32, Vec<u8>)> = shards
            .iter()
            .filter(|s| !self.txn.shards.contains(s) && self.txn.shard != Some(**s))
            .map(|&s| (s, opening.clone()))
            .collect();
        let mut failure = None;
        for (s, r) in self.send_each(&new).await {
            match r {
                Ok(None) => {
                    self.txn.shards.push(s);
                    self.txn.shard.get_or_insert(s);
                }
                Ok(Some((c, m))) => {
                    failure.get_or_insert((c, format!("shard {s}: {m}")));
                }
                Err(e) => {
                    failure.get_or_insert(("08006".to_string(), format!("shard {s}: {e}")));
                }
            }
        }
        if let Some(f) = failure {
            return Err(f);
        }
        self.txn.pending.clear();
        self.txn.pending_queries = 0;
        Ok(())
    }

    /// Runs `msg` as a part on each of `shards` at once (inside the
    /// session's transaction there, if one is open), every part's reply in
    /// shard order. A part's own error fails the whole.
    async fn run_parts(&mut self, shards: &[u32], merge: &Merge, msg: &[u8]) -> Result<Vec<(u32, PartReply)>, (String, String)> {
        let mut sessions = Vec::with_capacity(shards.len());
        for &s in shards {
            let id = self.ensure_vs(s).await.map_err(|(c, m)| (c, format!("shard {s}: {m}")))?;
            sessions.push((s, id));
        }
        let cap = self.core.shared.cfg.gather_max_bytes;
        let epoch = self.core.map().epoch();
        let mut handles = Vec::with_capacity(sessions.len());
        for (s, id) in sessions {
            let req = Request::ExecPart { session: id, map_epoch: epoch, merge: merge.clone(), bytes: msg.to_vec() }.encode();
            handles.push((s, tokio::task::spawn_local(crate::meter::carry(gather(self.core.clone(), s, id, req, cap)))));
        }
        let mut parts = Vec::with_capacity(handles.len());
        let mut failure = None;
        for (s, h) in handles {
            match h.await {
                Ok(Ok(p)) => parts.push((s, p)),
                Ok(Err(e)) => {
                    failure.get_or_insert(e);
                }
                Err(_) => {
                    failure.get_or_insert(("XX000".into(), format!("the part on shard {s} panicked")));
                }
            }
        }
        if let Some(e) = failure {
            return Err(e);
        }
        part_error(&parts)?;
        Ok(parts)
    }

    /// A write without a route key under two-phase commit: run on every
    /// shard inside one transaction (the client's, or one of the gateway's
    /// own that commits it in two phases), so it changes every shard's rows
    /// or none. Answered with the shards' counts summed (one shard's for a
    /// reference table, whose every shard holds the same rows).
    async fn fan_write<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, msg: &[u8], merge: Merge, shards: &[u32]) -> io::Result<Outcome> {
        let _ = conn;
        let implicit = self.begin_implicit();
        let ran = match self.join_txn(shards).await {
            Ok(()) => self.run_parts(shards, &merge, msg).await,
            Err(e) => Err(e),
        };
        let parts = match ran {
            Ok(p) => p,
            Err((code, m)) => return Ok(self.write_failed(implicit, &code, &m).await),
        };
        let mut out = Vec::new();
        merge_parts(&mut out, &merge, &parts);
        Ok(self.write_done(implicit, out).await)
    }

    /// Under two-phase commit, a write outside a block runs in a
    /// transaction of the gateway's own (tagged like a client's): opened
    /// here, `true` returned, ended by [`Self::write_done`] or
    /// [`Self::write_failed`].
    fn begin_implicit(&mut self) -> bool {
        if self.txn.status != b'I' {
            return false;
        }
        let tag = self.tag_txn();
        self.txn.opening.clear();
        push_query(&mut self.txn.opening, "BEGIN");
        push_query(&mut self.txn.opening, &format!("SET LOCAL rdb.global_txn = '{tag}'"));
        self.txn.opening_queries = 2;
        self.txn.status = b'T';
        true
    }

    /// A multi-shard write failed: the gateway's own transaction rolled
    /// back on every shard it reached; a client's left failed.
    async fn write_failed(&mut self, implicit: bool, code: &str, m: &str) -> Outcome {
        if implicit {
            for s in self.txn.shards.clone() {
                let _ = self.quiet_query(s, "ROLLBACK").await;
            }
            self.end_txn();
        }
        // In the client's own block other shards' parts may have run: only
        // the client can start it over.
        let code = if !implicit && code.as_bytes() == SCHEMA_MOVED { "40001" } else { code };
        self.error_ready(code, m);
        Outcome::Done { error: true }
    }

    /// A multi-shard write's merged reply `out` (rows, then its tag): in a
    /// client's block, relayed; in the gateway's own transaction, the rows
    /// relayed and the tag the two-phase commit's answer.
    async fn write_done(&mut self, implicit: bool, out: Vec<u8>) -> Outcome {
        if !implicit {
            self.out.extend_from_slice(&out);
            let status = self.txn.status;
            pg::ready(&mut self.out, status);
            return Outcome::Done { error: false };
        }
        // Rows (RETURNING) go out now; the count is the commit's answer.
        let mut tag = None;
        for (t, m) in pg::messages(&out) {
            if t == b'C' {
                tag = pg::cstr(pg::body(m)).map(|(c, _)| c.to_string());
            } else {
                self.out.extend_from_slice(m);
            }
        }
        self.end_two_phase_tagged(true, tag).await
    }

    /// A multi-row INSERT whose rows go to several shards (module docs of
    /// [`crate::split`]): `None` when it is not one (a row with no route
    /// key of its own), for the caller to answer as it would have.
    pub(crate) async fn split_insert<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, msg: &[u8], text: &str) -> io::Result<Option<Outcome>> {
        let Some(rows) = crate::split::split(text) else {
            return Ok(None);
        };
        let map = self.core.map();
        let mut groups: std::collections::BTreeMap<u32, Vec<usize>> = std::collections::BTreeMap::new();
        for i in 0..rows.rows.len() {
            match self.decide_simple(&map, &rows.statement(&[i])).await.0 {
                crate::session::Target::Shard(s) => groups.entry(s).or_default().push(i),
                _ => return Ok(None),
            }
        }
        let shards: Vec<u32> = groups.keys().copied().collect();
        if groups.len() == 1 {
            let by = self.decisions.last().cloned();
            return self.run_on(conn, shards[0], msg, Vec::new(), by.as_ref().map(|d| (d.source, &*d.text))).await.map(Some);
        }
        if !self.schema_ready(&shards).await {
            return Ok(Some(Outcome::Retry));
        }
        if !self.core.shared.cfg.two_phase {
            self.error_ready(
                "0A000",
                "this INSERT's rows go to several shards, which needs two_phase = on in the gateway; or send one INSERT per shard",
            );
            return Ok(Some(Outcome::Done { error: true }));
        }
        if self.txn.status == b'E' {
            self.error_ready("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            return Ok(Some(Outcome::Done { error: true }));
        }
        self.core.counters.borrow_mut().fan_outs += 1;
        let implicit = self.begin_implicit();
        if let Err((code, m)) = self.join_txn(&shards).await {
            return Ok(Some(self.write_failed(implicit, &code, &m).await));
        }
        // Every shard's INSERT at once, each a plain statement there (not
        // a part: a row the shard does not own is refused, never skipped).
        let epoch = map.epoch();
        let mut handles = Vec::with_capacity(groups.len());
        for (s, idx) in &groups {
            let id = match self.ensure_vs(*s).await {
                Ok(id) => id,
                Err((code, m)) => return Ok(Some(self.write_failed(implicit, &code, &format!("shard {s}: {m}")).await)),
            };
            let mut req = Vec::new();
            self.encode_checked(&mut req, *s, id, epoch, &query_message(&rows.statement(idx)));
            handles.push((*s, tokio::task::spawn_local(crate::meter::carry(collect_pg(self.core.clone(), *s, id, req)))));
        }
        let mut replies = Vec::with_capacity(handles.len());
        let mut failure = None;
        for (s, h) in handles {
            match h.await {
                Ok(Ok(bytes)) => {
                    if failure.is_none()
                        && let Some((_, m)) = pg::messages(&bytes).find(|(t, _)| *t == b'E')
                    {
                        failure = Some((pg::error_sqlstate(m).unwrap_or("XX000").to_string(), format!("shard {s}: {}", pg::error_message(m).unwrap_or_default())));
                    }
                    replies.push(bytes);
                }
                Ok(Err(e)) => {
                    failure.get_or_insert(e);
                }
                Err(_) => {
                    failure.get_or_insert(("XX000".into(), format!("the part on shard {s} panicked")));
                }
            }
        }
        if let Some((code, m)) = failure {
            return Ok(Some(self.write_failed(implicit, &code, &m).await));
        }
        // One RowDescription (RETURNING), every row, the counts summed.
        let mut out = Vec::new();
        let mut described = false;
        let mut total = 0u64;
        let mut head = "INSERT 0".to_string();
        for bytes in &replies {
            for (t, m) in pg::messages(bytes) {
                match t {
                    b'T' if !described => {
                        out.extend_from_slice(m);
                        described = true;
                    }
                    b'D' => out.extend_from_slice(m),
                    b'C' => {
                        if let Some((h, n)) = pg::tag_count(m) {
                            head = h;
                            total += n;
                        }
                    }
                    _ => {}
                }
            }
        }
        pg::command_complete(&mut out, &format!("{head} {total}"));
        Ok(Some(self.write_done(implicit, out).await))
    }

    /// A read merged here from parts run inside the session's transaction
    /// on every shard (every shard joined to it first); `distinct` drops
    /// rows another part already returned.
    async fn in_txn_merge(&mut self, msg: &[u8], merge: Merge, distinct: bool) -> io::Result<Outcome> {
        let shards: Vec<u32> = self.core.map().shards().iter().map(|s| s.id).collect();
        let joined = self.join_txn(&shards).await;
        let ran = match joined {
            Ok(()) => self.run_parts(&shards, &merge, msg).await,
            Err(e) => Err(e),
        };
        let mut parts = match ran {
            Ok(p) => p,
            Err((code, m)) => {
                self.error_ready(&code, &m);
                return Ok(Outcome::Done { error: true });
            }
        };
        if distinct {
            let mut seen = std::collections::HashSet::new();
            for (_, p) in parts.iter_mut() {
                p.rows.retain(|(_, row)| seen.insert(row.clone()));
            }
        }
        merge_parts(&mut self.out, &merge, &parts);
        let status = self.txn.status;
        pg::ready(&mut self.out, status);
        Ok(Outcome::Done { error: false })
    }

    /// An aggregate inside a transaction that already ran beyond the home
    /// shard: every shard joined; each other shard's partial fold taken by
    /// an `ExecPart` on the transaction's session there; the home shard then
    /// runs the statement on its own session in the transaction with those
    /// partials merged into its fold (`Request::Coordinate`).
    async fn in_txn_coordinate(&mut self, msg: &[u8], home: u32) -> io::Result<Outcome> {
        self.coordinate_here(msg, home, true).await
    }

    /// An aggregate whose partials the gateway collects itself, each run in
    /// this session's own virtual session on its shard, and merges on the
    /// home shard's (Coordinate with the partials given). Inside a
    /// transaction (`join`) every shard joins it first; a broadcast's
    /// statement (outside one) needs it because its temporary tables live in
    /// those sessions, where the home shard's own peer links would not see
    /// them.
    async fn coordinate_here(&mut self, msg: &[u8], home: u32, join: bool) -> io::Result<Outcome> {
        let shards: Vec<u32> = self.core.map().shards().iter().map(|s| s.id).collect();
        let others: Vec<u32> = shards.iter().copied().filter(|&s| s != home).collect();
        let joined = if join { self.join_txn(&shards).await } else { Ok(()) };
        let gathered = match joined {
            Ok(()) => self.run_parts(&others, &Merge::Coordinator, msg).await,
            Err(e) => Err(e),
        };
        let parts = match gathered {
            Ok(p) => p,
            Err((code, m)) => {
                self.error_ready(&code, &m);
                return Ok(Outcome::Done { error: true });
            }
        };
        let mut partials = Vec::with_capacity(parts.len());
        for (s, p) in parts {
            match p.rows.into_iter().next() {
                Some((_, partial)) => partials.push(partial),
                None => {
                    self.error_ready("XX000", &format!("shard {s} returned no partial for the aggregate"));
                    return Ok(Outcome::Done { error: true });
                }
            }
        }
        let id = match self.ensure_vs(home).await {
            Ok(id) => id,
            Err((code, m)) => {
                self.error_ready(&code, &format!("shard {home}: {m}"));
                return Ok(Outcome::Done { error: true });
            }
        };
        let req = Request::Coordinate { session: id, map_epoch: self.core.map().epoch(), partials, bytes: msg.to_vec() }.encode();
        match collect_pg(self.core.clone(), home, id, req).await {
            Ok(bytes) => {
                // The reply ends in the home session's ReadyForQuery, which
                // says whether the statement failed the transaction.
                if let Some((_, z)) = pg::messages(&bytes).filter(|(t, _)| *t == b'Z').last()
                    && let Some(&st) = pg::body(z).first()
                {
                    self.txn.status = st;
                }
                let error = pg::messages(&bytes).any(|(t, _)| t == b'E');
                self.out.extend_from_slice(&bytes);
                Ok(Outcome::Done { error })
            }
            Err((code, m)) => {
                self.error_ready(&code, &m);
                Ok(Outcome::Done { error: true })
            }
        }
    }

    /// One extended-protocol statement (`[Parse] Bind [Describe] Execute
    /// Sync`), as any shard can run it: the client's statement under the
    /// unnamed name, parsed in the batch itself. `None` for any other batch.
    pub(crate) fn one_statement(&self, batch: &[u8]) -> Option<OneStatement> {
        // One more than the longest that fits: a batch may hold millions.
        let msgs: Vec<(u8, &[u8])> = pg::messages(batch).take(6).collect();
        let tags: Vec<u8> = msgs.iter().map(|(t, _)| *t).collect();
        if !matches!(tags.as_slice(), [b'P', b'B', b'E', b'S'] | [b'P', b'B', b'D', b'E', b'S'] | [b'B', b'E', b'S'] | [b'B', b'D', b'E', b'S']) {
            return None;
        }
        let parse = msgs.iter().find(|(t, _)| *t == b'P').map(|(_, m)| m.to_vec());
        let bind = msgs.iter().find(|(t, _)| *t == b'B').and_then(|(_, m)| pg::parse_bind_all(m))?;
        let describe = msgs.iter().find(|(t, _)| *t == b'D').and_then(|(_, m)| pg::body(m).first().copied());
        let (text, parse_msg) = match &parse {
            Some(p) => match pg::parse_parse(p) {
                Some((name, text)) if name == bind.statement => (text.to_string(), p.clone()),
                _ => return None,
            },
            None => {
                let st = self.statements.get(&bind.statement)?;
                (st.text.to_string(), st.parse(&bind.statement))
            }
        };
        let types = pg::parse_types(&parse_msg).unwrap_or_default();
        Some(OneStatement { parse, bind, describe, text, types })
    }

    /// Whether the client's own Parse succeeded in a batch answered from
    /// `start` of `out` on: with the batch, or before what failed in it.
    fn parse_was_taken(&self, outcome: &Outcome, start: usize) -> bool {
        matches!(outcome, Outcome::Done { error: false })
            || self.out.get(start..).is_some_and(|answer| pg::messages(answer).any(|(t, _)| t == b'1'))
    }

    /// The one shard of the block that `batch` ends, under two-phase commit:
    /// it goes there, with nothing to prepare, as a simple query's does.
    pub(crate) fn ends_on(&self, batch: &[u8]) -> Option<u32> {
        if self.txn.shards.len() != 1 || self.txn.status == b'I' || !self.core.shared.cfg.two_phase || batch.len() > 4096 {
            return None;
        }
        let one = self.one_statement(batch)?;
        matches!(crate::session::local_of(&one.text), crate::session::Local::End { .. }).then(|| self.txn.shards[0])
    }

    /// COMMIT or ROLLBACK sent with the extended protocol, under two-phase
    /// commit: the block ends on every shard it reached, as it does for a
    /// simple query. Sent to a shard like any statement, it would end there
    /// alone. `None` for any other batch, and for a block on one shard or none
    /// ([`Self::ends_on`]).
    pub(crate) async fn end_prepared(&mut self, batch: &[u8]) -> Option<Outcome> {
        // Nothing longer is one of them: not worth taking apart.
        if self.txn.shards.len() < 2 || batch.len() > 4096 {
            return None;
        }
        // COMMIT AND CHAIN opens another block: the shard's to do.
        let one = self.one_statement(batch).filter(|one| !crate::session::says_chain(&one.text))?;
        let crate::session::Local::End { commit } = crate::session::local_of(&one.text) else {
            return None;
        };
        if let Some(p) = &one.parse
            && self.keep_statement(p).is_some()
        {
            self.out.extend_from_slice(&[b'1', 0, 0, 0, 4]);
        }
        self.out.extend_from_slice(&[b'2', 0, 0, 0, 4]);
        match one.describe {
            // A statement's description starts with its (no) parameters.
            Some(b'S') => self.out.extend_from_slice(&[b't', 0, 0, 0, 6, 0, 0, b'n', 0, 0, 0, 4]),
            Some(_) => self.out.extend_from_slice(&[b'n', 0, 0, 0, 4]),
            None => {}
        }
        Some(self.end_two_phase_tagged(commit && self.txn.status == b'T', None).await)
    }

    /// A statement without a route key sent with the extended protocol,
    /// fanned out like the simple Query of [`Self::fan_out`]: the batch made
    /// self-contained (Parse under the unnamed name, then Bind, Describe,
    /// Execute, Sync), so every shard runs the same thing in the client's
    /// formats, and the ParseComplete the client did not ask for dropped.
    pub(crate) async fn fan_out_extended<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, batch: &[u8], merge: Merge, writes: bool) -> io::Result<Option<Outcome>> {
        // Without two-phase commit a write runs shard after shard
        // (`unrouted_writes = each_shard`): its reply carries the first
        // shard's acknowledgements and description, as a fan-out's does.
        let Some(one) = self.one_statement(batch) else {
            return Ok(None);
        };
        let mut norm = Vec::with_capacity(batch.len() + one.text.len() + 32);
        pg::encode_parse(&mut norm, "", &one.text, &one.types);
        pg::encode_bind(&mut norm, &pg::BindAll { portal: String::new(), statement: String::new(), ..one.bind.clone() });
        if let Some(kind) = one.describe {
            pg::encode_describe(&mut norm, kind);
        }
        pg::encode_execute(&mut norm);
        pg::encode_sync(&mut norm);
        // The unnamed statement on every shard is this one now.
        for vs in self.vs.values_mut() {
            vs.parsed.remove("");
        }
        let start = self.out.len();
        self.unasked_parse = one.parse.is_none();
        let outcome = self.fan_out(conn, &norm, merge, writes).await;
        self.unasked_parse = false;
        let outcome = outcome?;
        if one.parse.is_none() {
            // The client sent no Parse: drop the first ParseComplete.
            let mut at = start;
            while at + 5 <= self.out.len() {
                let len = i32::from_be_bytes(self.out[at + 1..at + 5].try_into().unwrap()) as usize;
                if self.out[at] == b'1' {
                    self.out.drain(at..at + 1 + len);
                    break;
                }
                at += 1 + len;
            }
        } else if let Some(p) = &one.parse
            && self.parse_was_taken(&outcome, start)
        {
            // Known here from now on; a later Bind re-parses it where it goes.
            self.keep_statement(p);
        }
        Ok(Some(outcome))
    }

    /// A prepared multi-row INSERT whose rows go to several shards: a
    /// batch of `[Parse] Bind [Describe] Execute Sync` for one statement
    /// that [`crate::split::split`] cuts. Each row is routed by its own key
    /// parameter; each shard gets its rows as its own Parse/Bind/Execute
    /// (parameters renumbered, the client's types and formats kept), inside
    /// the client's block or a two-phase transaction of the gateway's own.
    /// The client gets the replies its own messages ask for. `None` when the
    /// batch is not one of these, for the caller to answer as before.
    pub(crate) async fn split_extended<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, batch: &[u8]) -> io::Result<Option<Outcome>> {
        // One more than the longest that fits: a batch may hold millions.
        let msgs: Vec<(u8, &[u8])> = pg::messages(batch).take(6).collect();
        let tags: Vec<u8> = msgs.iter().map(|(t, _)| *t).collect();
        let shape_ok = matches!(tags.as_slice(), [b'P', b'B', b'E', b'S'] | [b'P', b'B', b'D', b'E', b'S'] | [b'B', b'E', b'S'] | [b'B', b'D', b'E', b'S']);
        if !shape_ok {
            return Ok(None);
        }
        let parse = msgs.iter().find(|(t, _)| *t == b'P').map(|(_, m)| *m);
        let Some(bind) = msgs.iter().find(|(t, _)| *t == b'B').and_then(|(_, m)| pg::parse_bind_all(m)) else {
            return Ok(None);
        };
        let describe = msgs.iter().find(|(t, _)| *t == b'D').and_then(|(_, m)| pg::body(m).first().copied());
        // The statement's text and parameter types: the batch's own Parse, or
        // the one the client made earlier.
        let (text, parse_msg) = match parse {
            Some(p) => match pg::parse_parse(p) {
                Some((name, text)) if name == bind.statement => (text.to_string(), p.to_vec()),
                _ => return Ok(None),
            },
            None => match self.statements.get(&bind.statement) {
                Some(st) => (st.text.to_string(), st.parse(&bind.statement)),
                None => return Ok(None),
            },
        };
        let types = pg::parse_types(&parse_msg).unwrap_or_default();
        let Some(rows) = crate::split::split(&text) else {
            return Ok(None);
        };

        // Each row's shard, from its own key parameter.
        let map = self.core.map();
        let home = self.core.shared.home(&map);
        let mut groups: std::collections::BTreeMap<u32, Vec<usize>> = std::collections::BTreeMap::new();
        for i in 0..rows.rows.len() {
            let Some((one, orig)) = crate::split::renumber(&rows.statement(&[i])) else {
                return Ok(None);
            };
            let source = rasterizeddb_router::rshard::Source::Parse;
            let template = match crate::route::template(&self.core, &self.login.database, &self.schema, source, &one, home).await {
                Ok(r) => {
                    self.decided_by(source, one.as_str().into(), r.clone());
                    r.template.clone()
                }
                Err(_) => return Ok(None),
            };
            let shard = match template {
                rasterizeddb_router::rshard::RouteTemplate::Param { index, family } => {
                    let Some(&n) = orig.get(index as usize) else { return Ok(None) };
                    let Some((fmt, value)) = bind.params.get(n - 1) else { return Ok(None) };
                    match crate::route::param_block(*fmt == 1, value.as_deref(), family) {
                        Some(b) => map.shard_of_block(b),
                        None => return Ok(None),
                    }
                }
                rasterizeddb_router::rshard::RouteTemplate::Fixed { block } => map.shard_of_block(block),
                rasterizeddb_router::rshard::RouteTemplate::Home => home,
                _ => return Ok(None),
            };
            groups.entry(shard).or_default().push(i);
        }
        if groups.len() > 1 && !self.core.shared.cfg.two_phase {
            self.error_ready("0A000", "this INSERT's rows go to several shards, which needs two_phase = on in the gateway; or send one INSERT per shard");
            return Ok(Some(Outcome::Done { error: true }));
        }
        if self.txn.status == b'E' {
            self.error_ready("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            return Ok(Some(Outcome::Done { error: true }));
        }
        let _ = conn;
        let shards: Vec<u32> = groups.keys().copied().collect();
        if !self.schema_ready(&shards).await {
            return Ok(Some(Outcome::Retry));
        }
        self.core.counters.borrow_mut().fan_outs += 1;
        // One shard outside a block: one INSERT is atomic there by itself.
        let implicit = if shards.len() > 1 { self.begin_implicit() } else { false };
        if (implicit || self.txn.status != b'I')
            && let Err((code, m)) = self.join_txn(&shards).await
        {
            return Ok(Some(self.write_failed(implicit, &code, &m).await));
        }

        // What Describe answers, from the whole statement on the first
        // shard (Parse and Describe only: nothing runs).
        let mut described = Vec::new();
        if let Some(kind) = describe {
            let first = shards[0];
            let id = match self.ensure_vs(first).await {
                Ok(id) => id,
                Err((code, m)) => return Ok(Some(self.write_failed(implicit, &code, &format!("shard {first}: {m}")).await)),
            };
            let mut d = Vec::new();
            pg::encode_parse(&mut d, "", &text, &types);
            if kind == b'P' {
                pg::encode_bind(&mut d, &pg::BindAll { portal: String::new(), statement: String::new(), ..bind.clone() });
            }
            pg::encode_describe(&mut d, kind);
            pg::encode_sync(&mut d);
            let mut req = Vec::new();
            self.encode_checked(&mut req, first, id, map.epoch(), &d);
            match collect_pg(self.core.clone(), first, id, req).await {
                Ok(bytes) => {
                    if let Some((_, m)) = pg::messages(&bytes).find(|(t, _)| *t == b'E') {
                        let (code, msg) = (pg::error_sqlstate(m).unwrap_or("XX000").to_string(), pg::error_message(m).unwrap_or_default());
                        return Ok(Some(self.write_failed(implicit, &code, &msg).await));
                    }
                    for (t, m) in pg::messages(&bytes) {
                        if matches!(t, b't' | b'T' | b'n') {
                            described.extend_from_slice(m);
                        }
                    }
                }
                Err((code, m)) => return Ok(Some(self.write_failed(implicit, &code, &m).await)),
            }
        }

        // Every shard's rows at once.
        let mut handles = Vec::with_capacity(groups.len());
        for (s, idx) in &groups {
            let Some((part_text, orig)) = crate::split::renumber(&rows.statement(idx)) else {
                return Ok(Some(self.write_failed(implicit, "08P01", "a parameter number past 65535").await));
            };
            let part_types: Vec<u32> = orig.iter().map(|&n| types.get(n - 1).copied().unwrap_or(0)).collect();
            let part_bind = pg::BindAll {
                portal: String::new(),
                statement: String::new(),
                params: orig.iter().map(|&n| bind.params.get(n - 1).cloned().unwrap_or((0, None))).collect(),
                results: bind.results.clone(),
            };
            let mut b = Vec::new();
            pg::encode_parse(&mut b, "", &part_text, &part_types);
            pg::encode_bind(&mut b, &part_bind);
            pg::encode_execute(&mut b);
            pg::encode_sync(&mut b);
            let id = match self.ensure_vs(*s).await {
                Ok(id) => id,
                Err((code, m)) => return Ok(Some(self.write_failed(implicit, &code, &format!("shard {s}: {m}")).await)),
            };
            // The unnamed statement there is this one now.
            if let Some(vs) = self.vs.get_mut(s) {
                vs.parsed.remove("");
            }
            let mut req = Vec::new();
            self.encode_checked(&mut req, *s, id, map.epoch(), &b);
            handles.push((*s, tokio::task::spawn_local(crate::meter::carry(collect_pg(self.core.clone(), *s, id, req)))));
        }
        let mut replies = Vec::with_capacity(handles.len());
        let mut failure = None;
        for (s, h) in handles {
            match h.await {
                Ok(Ok(bytes)) => {
                    if failure.is_none()
                        && let Some((_, m)) = pg::messages(&bytes).find(|(t, _)| *t == b'E')
                    {
                        failure = Some((pg::error_sqlstate(m).unwrap_or("XX000").to_string(), format!("shard {s}: {}", pg::error_message(m).unwrap_or_default())));
                    }
                    replies.push(bytes);
                }
                Ok(Err(e)) => {
                    failure.get_or_insert(e);
                }
                Err(_) => {
                    failure.get_or_insert(("XX000".into(), format!("the part on shard {s} panicked")));
                }
            }
        }
        if let Some((code, m)) = failure {
            return Ok(Some(self.write_failed(implicit, &code, &m).await));
        }
        // The client's statement is known here from now on; no shard has it
        // under its name, so a later Bind parses it again where it goes.
        if let Some(p) = parse {
            self.keep_statement(p);
        }

        let mut out = Vec::new();
        if parse.is_some() {
            pg::put(&mut out, b'1', &[]);
        }
        pg::put(&mut out, b'2', &[]);
        out.extend_from_slice(&described);
        let (mut total, mut head) = (0u64, "INSERT 0".to_string());
        for bytes in &replies {
            for (t, m) in pg::messages(bytes) {
                match t {
                    b'D' => out.extend_from_slice(m),
                    b'C' => {
                        if let Some((h, n)) = pg::tag_count(m) {
                            head = h;
                            total += n;
                        }
                    }
                    _ => {}
                }
            }
        }
        pg::command_complete(&mut out, &format!("{head} {total}"));
        if !implicit && self.txn.status == b'I' {
            // One shard, autocommit: done there already.
            self.out.extend_from_slice(&out);
            pg::ready(&mut self.out, b'I');
            return Ok(Some(Outcome::Done { error: false }));
        }
        Ok(Some(self.write_done(implicit, out).await))
    }

    /// `COPY t FROM STDIN` into a sharded table (module docs of
    /// `copysplit`): answered here with CopyInResponse, its rows split as
    /// they come. `None` when `text` is not such a COPY (a table with one
    /// home, a COPY TO), for the caller to answer as before.
    pub(crate) async fn copy_split_start<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, text: &str) -> io::Result<Option<Outcome>> {
        let _ = conn;
        // (Else a comment before it had the rows loaded into one shard alone.)
        let text = crate::session::past_comments(text);
        let copy = match crate::copysplit::parse(text) {
            None => return Ok(None),
            Some(Ok(c)) => c,
            Some(Err(e)) => {
                let (code, msg) = e.split_once(": ").unwrap_or(("0A000", &e));
                self.error_ready(code, msg);
                return Ok(Some(Outcome::Done { error: true }));
            }
        };
        let map = self.core.map();
        let home = self.core.shared.home(&map);
        // The columns the rows carry, in order: as written, or the table's.
        let columns: Vec<String> = match &copy.columns {
            Some(c) => c.clone(),
            None => {
                let sql = format!(
                    "SELECT column_name FROM information_schema.columns WHERE table_name = {} ORDER BY ordinal_position",
                    crate::split::literal(&copy.table)
                );
                match self.first_column(home, &sql).await {
                    Ok(names) => names.into_iter().flatten().collect(),
                    Err(e) => {
                        self.error_ready("08006", &format!("the table's columns could not be read: {e}"));
                        return Ok(Some(Outcome::Done { error: true }));
                    }
                }
            }
        };
        if columns.is_empty() {
            return Ok(None);
        }
        // Where the key is: the one-row INSERT of these columns, classified.
        let probe = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            quote_ident(&copy.table),
            columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", "),
            (1..=columns.len()).map(|i| format!("${i}")).collect::<Vec<_>>().join(", ")
        );
        // A keyed INSERT: rows split by key. A write that fans out with no
        // key: a reference table, every row to every shard.
        self.decisions.clear();
        let source = rasterizeddb_router::rshard::Source::Parse;
        let Ok(r) = crate::route::template(&self.core, &self.login.database, &self.schema, source, &probe, home).await else {
            return Ok(None);
        };
        self.decided_by(source, probe.as_str().into(), r.clone());
        // Its rows go out later, shard by shard, and none is taken back: every
        // shard is asked now.
        let every: Vec<u32> = map.shards().iter().map(|s| s.id).collect();
        if !self.schema_ready(&every).await {
            return Ok(Some(Outcome::Retry));
        }
        let (key, family, broadcast) = match r.template {
            rasterizeddb_router::rshard::RouteTemplate::Param { index, family } => (index as usize, family, false),
            rasterizeddb_router::rshard::RouteTemplate::FanOut { writes: true, .. } => (0, rasterizeddb_router::KeyFamily::Integer, true),
            _ => return Ok(None),
        };
        if self.txn.status == b'E' {
            self.error_ready("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            return Ok(Some(Outcome::Done { error: true }));
        }
        // (Of no matter to a table with one home, whose shard reads them.)
        if let Some(e) = &copy.refused {
            let (code, msg) = e.split_once(": ").unwrap_or(("0A000", e));
            self.error_ready(code, msg);
            return Ok(Some(Outcome::Done { error: true }));
        }
        let atomic = self.core.shared.cfg.two_phase;
        if broadcast && !atomic {
            self.error_ready(
                "0A000",
                "a COPY into a reference table loads every shard's copy at once, which needs the gateway's two_phase = on; use INSERT, or load each shard",
            );
            return Ok(Some(Outcome::Done { error: true }));
        }
        if !atomic && !(self.split_bulk_writes && self.txn.status == b'I') {
            self.error_ready(
                "0A000",
                "a COPY into a sharded table is split by shard only under the gateway's two_phase = on (atomic), or in autocommit after SET rdb.split_bulk_writes = on (each shard's part committed alone)",
            );
            return Ok(Some(Outcome::Done { error: true }));
        }
        let implicit = atomic && self.begin_implicit();
        self.core.counters.borrow_mut().fan_outs += 1;
        let ncols = columns.len();
        let header = copy.header;
        let held = pg::Held::new(&self.core.shared.large).sharing(self.login.slot.limit().kept()).lasting();
        self.copy_split = Some(crate::copysplit::Split {
            copy,
            statement: text.trim().trim_end_matches(';').to_string(),
            key,
            family,
            rows: crate::copysplit::Rows::new().counted_in(held),
            header_line: None,
            header_pending: header,
            buffers: std::collections::BTreeMap::new(),
            opened: Vec::new(),
            atomic,
            implicit,
            failure: None,
            columns: ncols,
            broadcast,
        });
        // CopyInResponse: text, every column text.
        let mut g = vec![0u8];
        g.extend_from_slice(&(ncols as i16).to_be_bytes());
        for _ in 0..ncols {
            g.extend_from_slice(&0i16.to_be_bytes());
        }
        pg::put(&mut self.out, b'G', &g);
        Ok(Some(Outcome::Done { error: false }))
    }

    /// CopyData, CopyDone or CopyFail of a split COPY.
    pub(crate) async fn copy_split_data(&mut self, t: u8, msg: &[u8]) -> io::Result<Outcome> {
        let body = msg.get(5..).unwrap_or(&[]);
        match t {
            b'd' => {
                self.copy_split_rows(body, false).await;
                Ok(Outcome::Done { error: false })
            }
            b'c' => {
                self.copy_split_rows(&[], true).await;
                Ok(self.copy_split_done().await)
            }
            _ => {
                let why = pg::cstr(body).map(|(m, _)| m.to_string()).unwrap_or_default();
                Ok(self.copy_split_abort("57014", &format!("COPY from stdin failed: {why}")).await)
            }
        }
    }

    /// Routes the rows in `data` (and, at the end, the last one without a
    /// line end) into their shards' buffers, sending the full ones.
    async fn copy_split_rows(&mut self, data: &[u8], end: bool) {
        let map = self.core.map();
        let Some(split) = self.copy_split.as_mut() else { return };
        if split.failure.is_some() {
            return;
        }
        let mut routed: Vec<(u32, Vec<u8>)> = Vec::new();
        let mut header: Option<Vec<u8>> = None;
        let mut header_pending = split.header_pending;
        let (copy, key, family, broadcast) = (split.copy.clone(), split.key, split.family, split.broadcast);
        let every: Vec<u32> = map.shards().iter().map(|s| s.id).collect();
        let mut on_row = |row: &[u8]| -> Result<(), String> {
            if header_pending {
                header_pending = false;
                header = Some(row.to_vec());
                return Ok(());
            }
            if broadcast {
                for &shard in &every {
                    match routed.iter_mut().find(|(s, _)| *s == shard) {
                        Some((_, buf)) => buf.extend_from_slice(row),
                        None => routed.push((shard, row.to_vec())),
                    }
                }
                return Ok(());
            }
            let block = match crate::copysplit::field(&copy, row, key)? {
                None => return Err("23502: a row's shard key is NULL".to_string()),
                Some(v) => crate::route::param_block(false, Some(&v), family)
                    .ok_or_else(|| format!("22P02: a row's shard key {:?} is not a value of the key's type", String::from_utf8_lossy(&v)))?,
            };
            let shard = map.shard_of_block(block);
            match routed.last_mut() {
                Some((s, buf)) if *s == shard => buf.extend_from_slice(row),
                _ => routed.push((shard, row.to_vec())),
            }
            Ok(())
        };
        let mut result = split.rows.feed(&copy, data, &mut on_row);
        if result.is_ok() && end {
            result = split.rows.finish(&copy, &mut on_row);
        }
        split.header_pending = header_pending;
        if header.is_some() {
            split.header_line = header;
        }
        if let Err(e) = result {
            let (code, msg) = e.split_once(": ").map(|(c, m)| (c.to_string(), m.to_string())).unwrap_or(("22P04".into(), e));
            split.failure = Some((code, msg));
            // Nothing of it is loaded any more: the client may go on
            // sending for long.
            split.rows = crate::copysplit::Rows::new();
            split.buffers.clear();
            return;
        }
        for (s, rows) in routed {
            split.buffers.entry(s).or_default().extend_from_slice(&rows);
        }
        // A header with no row after it is compared all the same.
        if end && copy.header_match && split.header_line.is_some() && split.opened.is_empty() && split.buffers.is_empty() {
            split.buffers.extend(every.first().map(|s| (*s, Vec::new())));
        }
        let full: Vec<u32> = split.buffers.iter().filter(|(_, b)| end || b.len() >= crate::copysplit::FLUSH_BYTES).map(|(s, _)| *s).collect();
        for s in full {
            if let Err(e) = self.copy_split_flush(s).await {
                if let Some(split) = self.copy_split.as_mut() {
                    split.failure.get_or_insert(e);
                }
                return;
            }
        }
    }

    /// Sends shard `s` its buffered rows, opening its COPY first if this is
    /// its first.
    async fn copy_split_flush(&mut self, s: u32) -> Result<(), (String, String)> {
        let (opened, atomic, statement) = {
            let split = self.copy_split.as_ref().expect("a split COPY");
            (split.opened.contains(&s), split.atomic, split.statement.clone())
        };
        // Its COPY went with its session. Another one is in none, and takes
        // rows without a word.
        if opened && !self.lives_on(s) {
            return Err(copy_gone(s));
        }
        let id = self.ensure_vs(s).await.map_err(|(c, m)| (c, format!("shard {s}: {m}")))?;
        let epoch = self.core.map().epoch();
        if !opened {
            if atomic {
                self.join_txn(&[s]).await?;
            }
            let mut q = vec![b'Q'];
            q.extend_from_slice(&((statement.len() + 5) as i32).to_be_bytes());
            q.extend_from_slice(statement.as_bytes());
            q.push(0);
            let mut req = Vec::new();
            self.encode_checked(&mut req, s, id, epoch, &q);
            let reply = collect_pg(self.core.clone(), s, id, req).await.map_err(|(code, m)| {
                // The client's rows are gone by now: it starts the COPY over.
                (if code.as_bytes() == SCHEMA_MOVED { "40001".to_string() } else { code }, m)
            })?;
            if let Some((_, m)) = pg::messages(&reply).find(|(t, _)| *t == b'E') {
                return Err((pg::error_sqlstate(m).unwrap_or("XX000").to_string(), format!("shard {s}: {}", pg::error_message(m).unwrap_or_default())));
            }
            if !pg::messages(&reply).any(|(t, _)| t == b'G') {
                return Err(("08P01".into(), format!("shard {s} did not start its COPY")));
            }
            let split = self.copy_split.as_mut().expect("a split COPY");
            split.opened.push(s);
            if let Some(h) = split.header_line.clone() {
                let buf = split.buffers.entry(s).or_default();
                buf.splice(0..0, h);
            }
        }
        let rows = self.copy_split.as_mut().expect("a split COPY").buffers.remove(&s).unwrap_or_default();
        if rows.is_empty() {
            return Ok(());
        }
        let mut d = Vec::with_capacity(rows.len() + 5);
        pg::put(&mut d, b'd', &rows);
        let mut req = Vec::new();
        Request::encode_pg(&mut req, id, epoch, &d);
        collect_pg(self.core.clone(), s, id, req).await.map(drop)
    }

    /// CopyDone: every shard's COPY ended, the counts summed, and the load
    /// committed (in two phases when it is the gateway's own transaction).
    async fn copy_split_done(&mut self) -> Outcome {
        let split = self.copy_split.as_ref().expect("a split COPY");
        if let Some((code, msg)) = split.failure.clone() {
            return self.copy_split_abort(&code, &msg).await;
        }
        let opened = split.opened.clone();
        // One shard's COPY is gone: the others are ended too, before any of
        // them stores its part.
        if let Some(s) = opened.iter().copied().find(|s| !self.lives_on(*s)) {
            let (code, msg) = copy_gone(s);
            return self.copy_split_abort(&code, &msg).await;
        }
        let mut done = Vec::new();
        pg::put(&mut done, b'c', &[]);
        let work: Vec<(u32, Vec<u8>)> = opened.iter().map(|s| (*s, done.clone())).collect();
        // Each shard's CopyDone at once; its reply carries its count.
        let mut handles = Vec::new();
        let mut failure = None;
        let epoch = self.core.map().epoch();
        for (s, msgs) in &work {
            let id = match self.ensure_vs(*s).await {
                Ok(id) => id,
                Err((code, m)) => {
                    failure.get_or_insert((code, format!("shard {s}: {m}")));
                    continue;
                }
            };
            let mut req = Vec::new();
            Request::encode_pg(&mut req, id, epoch, msgs);
            handles.push((*s, tokio::task::spawn_local(crate::meter::carry(collect_pg(self.core.clone(), *s, id, req)))));
        }
        let mut total = 0u64;
        let mut applied = Vec::new();
        for (s, h) in handles {
            match h.await {
                Ok(Ok(bytes)) => {
                    if let Some((_, m)) = pg::messages(&bytes).find(|(t, _)| *t == b'E') {
                        failure.get_or_insert((pg::error_sqlstate(m).unwrap_or("XX000").to_string(), format!("shard {s}: {}", pg::error_message(m).unwrap_or_default())));
                        continue;
                    }
                    if let Some((_, m)) = pg::messages(&bytes).find(|(t, _)| *t == b'C')
                        && let Some((_, n)) = pg::tag_count(m)
                    {
                        // A reference table's copies each took every row.
                        total = if self.copy_split.as_ref().is_some_and(|c| c.broadcast) { total.max(n) } else { total + n };
                    }
                    applied.push(s);
                }
                Ok(Err(e)) => {
                    failure.get_or_insert(e);
                }
                Err(_) => {
                    failure.get_or_insert(("XX000".into(), format!("shard {s}'s COPY panicked")));
                }
            }
        }
        let split = self.copy_split.take().expect("a split COPY");
        if let Some((code, msg)) = failure {
            if split.atomic {
                return self.write_failed(split.implicit, &code, &msg).await;
            }
            let msg = if applied.is_empty() { msg } else { format!("{msg}; the rows of shards {applied:?} were loaded and stay") };
            self.error_ready(&code, &msg);
            return Outcome::Done { error: true };
        }
        let mut out = Vec::new();
        pg::command_complete(&mut out, &format!("COPY {total}"));
        if split.atomic {
            return self.write_done(split.implicit, out).await;
        }
        self.out.extend_from_slice(&out);
        pg::ready(&mut self.out, b'I');
        Outcome::Done { error: false }
    }

    /// CopyFail, or a failure found while splitting: every open shard COPY
    /// failed too, and the load undone where it can be.
    async fn copy_split_abort(&mut self, code: &str, msg: &str) -> Outcome {
        let Some(split) = self.copy_split.take() else {
            self.error_ready(code, msg);
            return Outcome::Done { error: true };
        };
        let mut fail = Vec::new();
        pg::put(&mut fail, b'f', b"the gateway ended the COPY\0");
        let work: Vec<(u32, Vec<u8>)> = split.opened.iter().map(|s| (*s, fail.clone())).collect();
        let _ = self.send_each(&work).await;
        if split.atomic {
            return self.write_failed(split.implicit, code, msg).await;
        }
        self.error_ready(code, msg);
        Outcome::Done { error: true }
    }

    /// A `SHOW` about this node's tables and storage, asked of every shard
    /// and answered for the cluster (the studio's pages read them): `None`
    /// for any other statement, inside a transaction, for a session pinned
    /// to its shard, or with one shard.
    ///
    /// - `SHOW TABLES`: a partitioned table's sizes and row counts summed
    ///   over the shards; a plain one (on the home shard, or a reference
    ///   table every shard copies) as the home shard has it.
    /// - `SHOW STORAGE LOCATIONS` / `PLACEMENTS`: every shard's rows, with a
    ///   `shard` column.
    /// - `SHOW STORAGE STATS`: counts summed, settings shown once (or each
    ///   shard's when they differ), free space counted once per value (shards
    ///   on one filesystem report the same).
    pub(crate) async fn cluster_show<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, text: &str) -> io::Result<Option<Outcome>> {
        let _ = conn;
        if !crate::session::begins_with_word(crate::session::past_comments(text), &["show"]) {
            return Ok(None);
        }
        let Some(one) = crate::split::one(text) else {
            return Ok(None);
        };
        let text = &*one;
        // None of them has more than four words.
        let up = crate::session::first_words(text, 5).join(" ").to_ascii_uppercase();
        let kind = match up.as_str() {
            "SHOW TABLES" => 0,
            "SHOW STORAGE LOCATIONS" | "SHOW STORAGE PLACEMENTS" | "SHOW SHARD LOAD" => 1,
            "SHOW STORAGE STATS" => 2,
            "SHOW DATABASE STATS" => 3,
            u if u.starts_with("SHOW TABLE STATS ") && u.split(' ').count() == 4 => 4,
            _ => return Ok(None),
        };
        let map = self.core.map();
        if self.txn.status != b'I' || self.login.pinned.is_some() || map.shards().len() < 2 {
            return Ok(None);
        }
        let home = self.core.shared.home(&map);
        // A plain table's statistics are the home shard's (or, for a
        // reference table, any shard's): passed through as they are.
        if kind == 4 {
            let name = text.split_whitespace().nth(3).unwrap_or_default();
            let name = name.strip_prefix('"').and_then(|n| n.strip_suffix('"')).unwrap_or(name);
            if !self.partitioned(name, home).await {
                return Ok(None);
            }
        }
        let answers = match self.ask_every_shard(text).await {
            Ok(a) => a,
            Err((code, msg)) => {
                self.error_ready(&code, &msg);
                return Ok(Some(Outcome::Done { error: true }));
            }
        };
        let Some((_, columns, _)) = answers.iter().find(|(s, _, _)| *s == home).or(answers.first()).cloned() else {
            return Ok(None);
        };
        let (columns, rows): (Vec<String>, Vec<Vec<Option<String>>>) = match kind {
            0 => {
                let col = |name: &str| columns.iter().position(|c| c == name);
                let summed = ["row_slots", "data_bytes", "pointer_bytes", "index_bytes", "total_bytes", "reclaimable_bytes"];
                let home_rows = &answers.iter().find(|(s, _, _)| *s == home).expect("home answered").2;
                let mut out = Vec::new();
                for row in home_rows {
                    let name = row.first().cloned().flatten().unwrap_or_default();
                    let partitioned = self.partitioned(&name, home).await;
                    let mut merged = row.clone();
                    if partitioned {
                        for c in summed.iter().filter_map(|n| col(n)) {
                            let total: i128 = answers
                                .iter()
                                .filter_map(|(_, cols, rows)| {
                                    let i = cols.iter().position(|x| *x == columns[c])?;
                                    let r = rows.iter().find(|r| r.first().cloned().flatten().as_deref() == Some(name.as_str()))?;
                                    r.get(i)?.as_deref()?.parse::<i128>().ok()
                                })
                                .sum();
                            merged[c] = Some(total.to_string());
                        }
                    }
                    out.push(merged);
                }
                (columns, out)
            }
            1 => {
                let mut cols = columns.clone();
                cols.push("shard".to_string());
                let mut out = Vec::new();
                for (s, _, rows) in &answers {
                    for r in rows {
                        let mut r = r.clone();
                        r.push(Some(s.to_string()));
                        out.push(r);
                    }
                }
                (cols, out)
            }
            _ => {
                // metric, value, detail
                let counts = ["locations", "primaries", "backups", "disabled", "locations_below_floor"];
                let home_rows = &answers.iter().find(|(s, _, _)| *s == home).expect("home answered").2;
                let mut out = Vec::new();
                for row in home_rows {
                    let metric = row.first().cloned().flatten().unwrap_or_default();
                    let values: Vec<(u32, String)> = answers
                        .iter()
                        .filter_map(|(s, _, rows)| {
                            let r = rows.iter().find(|r| r.first().cloned().flatten().as_deref() == Some(metric.as_str()))?;
                            Some((*s, r.get(1)?.clone().unwrap_or_default()))
                        })
                        .collect();
                    if LARGEST.contains(&metric.as_str()) {
                        out.push(largest(&metric, &answers).unwrap_or_else(|| row.clone()));
                        continue;
                    }
                    let value = if counts.contains(&metric.as_str()) {
                        values.iter().filter_map(|(_, v)| v.parse::<i128>().ok()).sum::<i128>().to_string()
                    } else if metric == "free_bytes" {
                        let mut seen: Vec<i128> = Vec::new();
                        for v in values.iter().filter_map(|(_, v)| v.parse::<i128>().ok()) {
                            // Within 1%: the same filesystem, read moments apart.
                            if !seen.iter().any(|x| (x - v).abs() * 100 <= (*x).max(1)) {
                                seen.push(v);
                            }
                        }
                        seen.iter().sum::<i128>().to_string()
                    } else if metric == "tables" && kind == 2 {
                        values.iter().filter_map(|(_, v)| v.parse::<i128>().ok()).max().unwrap_or(0).to_string()
                    } else if kind >= 3
                        && !NOT_SUMMED.contains(&metric.as_str())
                        && values.iter().all(|(_, v)| v.parse::<i128>().is_ok())
                    {
                        values.iter().filter_map(|(_, v)| v.parse::<i128>().ok()).sum::<i128>().to_string()
                    } else if values.iter().all(|(_, v)| *v == values[0].1) {
                        values.first().map(|(_, v)| v.clone()).unwrap_or_default()
                    } else {
                        values.iter().map(|(s, v)| format!("shard {s}: {v}")).collect::<Vec<_>>().join(", ")
                    };
                    let mut r = row.clone();
                    if r.len() > 1 {
                        r[1] = Some(value);
                    }
                    out.push(r);
                }
                // Ratios over the sums, not any one shard's.
                if kind >= 3 {
                    let int = |out: &Vec<Vec<Option<String>>>, m: &str| {
                        out.iter()
                            .find(|r| r.first().cloned().flatten().as_deref() == Some(m))
                            .and_then(|r| r.get(1).cloned().flatten())
                            .and_then(|v| v.parse::<i128>().ok())
                    };
                    let (data, slots, dead) = (int(&out, "data_bytes"), int(&out, "row_slots"), int(&out, "reclaimable_bytes"));
                    for r in out.iter_mut() {
                        let m = r.first().cloned().flatten().unwrap_or_default();
                        let v = match (m.as_str(), data, slots, dead) {
                            ("avg_row_bytes", Some(d), Some(s), _) if s > 0 => Some((d / s).to_string()),
                            ("dead_ratio", Some(d), _, Some(x)) if d > 0 => Some(format!("{:.1}%", x as f64 * 100.0 / d as f64)),
                            _ => None,
                        };
                        if let Some(v) = v
                            && r.len() > 1
                        {
                            r[1] = Some(v);
                        }
                    }
                }
                let mut cols = columns.clone();
                if !cols.is_empty() {
                    out.push({
                        let mut r = vec![Some("shards".to_string()), Some(answers.len().to_string())];
                        r.resize(cols.len(), Some("shards answering for this cluster".to_string()));
                        r
                    });
                }
                cols.truncate(cols.len());
                (cols, out)
            }
        };
        let names: Vec<&str> = columns.iter().map(String::as_str).collect();
        pg::row_description(&mut self.out, &names);
        for r in &rows {
            let cells: Vec<Option<&str>> = r.iter().map(|c| c.as_deref()).collect();
            pg::data_row(&mut self.out, &cells);
        }
        pg::command_complete(&mut self.out, &format!("SHOW {}", rows.len()));
        pg::ready(&mut self.out, b'I');
        Ok(Some(Outcome::Done { error: false }))
    }

    /// `sql` (one simple query) on every shard at once: each shard's
    /// column names and rows, as text. The first error, named by shard.
    pub(crate) async fn ask_every_shard(&mut self, sql: &str) -> Result<Vec<ShardAnswer>, (String, String)> {
        let map = self.core.map();
        let shards: Vec<u32> = map.shards().iter().map(|s| s.id).collect();
        let epoch = map.epoch();
        let mut handles = Vec::with_capacity(shards.len());
        for &s in &shards {
            let id = self.ensure_vs(s).await.map_err(|(c, m)| (c, format!("shard {s}: {m}")))?;
            let mut req = Vec::new();
            Request::encode_pg(&mut req, id, epoch, &query_message(sql));
            handles.push((s, tokio::task::spawn_local(crate::meter::carry(collect_pg(self.core.clone(), s, id, req)))));
        }
        let mut answers = Vec::with_capacity(handles.len());
        for (s, h) in handles {
            let bytes = match h.await {
                Ok(r) => r?,
                Err(_) => return Err(("XX000".to_string(), format!("the call to shard {s} panicked"))),
            };
            if let Some((_, m)) = pg::messages(&bytes).find(|(t, _)| *t == b'E') {
                let code = pg::error_sqlstate(m).unwrap_or("XX000").to_string();
                return Err((code, format!("shard {s}: {}", pg::error_message(m).unwrap_or_default())));
            }
            let columns: Vec<String> = row_columns(&bytes).unwrap_or_default().into_iter().map(|(n, _)| n).collect();
            let rows = pg::messages(&bytes)
                .filter(|(t, _)| *t == b'D')
                .map(|(_, m)| row_cells(&m.to_vec()).into_iter().map(|c| c.map(|v| String::from_utf8_lossy(&v).into_owned())).collect())
                .collect();
            answers.push((s, columns, rows));
        }
        Ok(answers)
    }

    /// The rebalance statements (the studio's Shards tab), answered here:
    /// `SHOW REBALANCE PLAN` (every shard's load and the planner's moves,
    /// as `rdb-shard rebalance` plans them), `REBALANCE CLUSTER [MAX MOVES
    /// n]` (runs `rdb-shard rebalance --apply --online` in the background,
    /// [`crate::rebalance`]), `SHOW REBALANCE STATUS`. `None` for anything
    /// else. Only roles named in `rebalance_roles` may run them.
    pub(crate) async fn rebalance_stmt<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, text: &str) -> io::Result<Option<Outcome>> {
        let _ = conn;
        if !crate::session::begins_with_word(crate::session::past_comments(text), &["show", "rebalance"]) {
            return Ok(None);
        }
        let Some(one) = crate::split::one(text) else {
            return Ok(None);
        };
        let up = crate::session::first_words(&one, 6).join(" ").to_ascii_uppercase();
        let words: Vec<&str> = up.split(' ').collect();
        let max_moves = match words.as_slice() {
            ["SHOW", "REBALANCE", "PLAN"] | ["SHOW", "REBALANCE", "STATUS"] | ["REBALANCE", "CLUSTER"] => None,
            ["REBALANCE", "CLUSTER", "MAX", "MOVES", n] => match n.parse::<usize>() {
                Ok(n) if n > 0 => Some(n),
                _ => {
                    self.error_ready("22023", "REBALANCE CLUSTER MAX MOVES takes a positive number");
                    return Ok(Some(Outcome::Done { error: true }));
                }
            },
            _ => return Ok(None),
        };
        let cfg = &self.core.shared.cfg;
        // A customer's session (locked to its shard) never rebalances,
        // whatever its role is called.
        if self.login.pinned.is_some() || !cfg.rebalance_roles.iter().any(|r| *r == self.login.role) {
            let msg = format!("role \"{}\" may not rebalance the cluster: the gateway's rebalance_roles does not name it", self.login.role);
            self.error_ready("42501", &msg);
            return Ok(Some(Outcome::Done { error: true }));
        }
        if self.txn.status != b'I' {
            self.error_ready("25001", "the rebalance statements run outside a transaction block");
            return Ok(Some(Outcome::Done { error: true }));
        }
        match words.as_slice() {
            ["SHOW", "REBALANCE", "STATUS"] => {
                let rows = crate::rebalance::status_rows();
                pg::row_description(&mut self.out, &["name", "value"]);
                for (k, v) in &rows {
                    pg::data_row(&mut self.out, &[Some(k), Some(v)]);
                }
                pg::command_complete(&mut self.out, &format!("SHOW {}", rows.len()));
            }
            ["REBALANCE", ..] => {
                let cfg = self.core.shared.cfg.clone();
                let current = self.core.map();
                match crate::rebalance::start(&cfg, &current, max_moves) {
                    Ok(line) => {
                        pg::notice(&mut self.out, &line);
                        pg::command_complete(&mut self.out, "REBALANCE");
                    }
                    Err(e) => {
                        self.error_ready("55000", &e);
                        return Ok(Some(Outcome::Done { error: true }));
                    }
                }
            }
            _ => {
                let answers = match self.ask_every_shard("SHOW SHARD LOAD").await {
                    Ok(a) => a,
                    Err((code, msg)) => {
                        self.error_ready(&code, &msg);
                        return Ok(Some(Outcome::Done { error: true }));
                    }
                };
                let map = self.core.map();
                match crate::rebalance::plan_rows(&map, &self.core.shared.cfg, &answers) {
                    Ok(rows) => {
                        pg::row_description(&mut self.out, &crate::rebalance::PLAN_COLUMNS);
                        for r in &rows {
                            let cells: Vec<Option<&str>> = r.iter().map(|c| c.as_deref()).collect();
                            pg::data_row(&mut self.out, &cells);
                        }
                        pg::command_complete(&mut self.out, &format!("SHOW {}", rows.len()));
                    }
                    Err(e) => {
                        self.error_ready("XX000", &e);
                        return Ok(Some(Outcome::Done { error: true }));
                    }
                }
            }
        }
        pg::ready(&mut self.out, b'I');
        Ok(Some(Outcome::Done { error: false }))
    }

    /// A role or privilege statement (`CREATE`/`ALTER`/`DROP ROLE`, `USER`
    /// or `GROUP`, `GRANT`, `REVOKE`, `ALTER DEFAULT PRIVILEGES`, `COMMENT ON
    /// ROLE`), run on every shard: each shard checks its sessions against its
    /// own roles and privileges, so a role made on one alone could log in
    /// (the home shard proves logins) and then do nothing on the others.
    ///
    /// The home shard first: refused there, it is refused, changing nothing.
    /// Then each other shard in id order; one refusing it after others took
    /// it is reported with the shards that did (a role statement is not
    /// atomic across shards: run it again, or fix that shard). A `GRANT` or
    /// `REVOKE` on a table only the home shard holds is skipped where the
    /// table does not exist. Outside a transaction block only. The gateway's
    /// cached login keys are dropped, so a new password counts at once.
    ///
    /// `None` too for a privilege in a database that no other shard has
    /// (`alone`): it goes to the home shard as any schema change of it does.
    /// The others refused the database after the home shard had taken it.
    pub(crate) async fn role_stmt<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, text: &str) -> io::Result<Option<Outcome>> {
        let _ = conn;
        // (One shard takes the statement as it takes any.)
        let text = if self.core.map().shards().len() > 1 { crate::session::past_comments(text) } else { text };
        if !crate::session::begins_with_word(text, &["create", "alter", "drop", "comment", "grant", "revoke"]) {
            return Ok(None);
        }
        let Some(kind) = role_statement_kind(text) else {
            return Ok(None);
        };
        if self.login.pinned.is_some() {
            return Ok(None);
        }
        if kind == RoleKind::Privilege && crate::alone::changes(text) && (self.goes_alone() || Box::pin(self.ask_alone()).await) {
            return Ok(None);
        }
        if self.txn.status != b'I' {
            self.error_ready(
                "25001",
                "through the gateway a role or privilege statement is applied on every shard, outside a transaction block: run it on its own",
            );
            return Ok(Some(Outcome::Done { error: true }));
        }
        let map = self.core.map();
        let home = self.core.shared.home(&map);
        let mut order: Vec<u32> = map.shards().iter().map(|s| s.id).filter(|&s| s != home).collect();
        order.insert(0, home);
        let one = crate::split::one(text);
        let statement = one.as_deref().unwrap_or(text);
        let mut applied: Vec<u32> = Vec::new();
        let mut tag = String::new();
        for s in order {
            match self.tagged_query(s, statement).await {
                Ok((_, None, t)) => {
                    if s == home {
                        tag = t.unwrap_or_default();
                    }
                    applied.push(s);
                }
                // A privilege on a table the home shard alone holds.
                Ok((_, Some((code, _)), _)) if s != home && kind == RoleKind::Privilege && matches!(code.as_str(), "42P01" | "3F000") => {}
                Ok((_, Some((code, m)), _)) => {
                    self.core.shared.auth.clear();
                    let msg = if applied.is_empty() {
                        m
                    } else {
                        format!("shard {s}: {m}; the statement took effect on shards {applied:?} already (role statements are applied shard by shard: run it again once shard {s} takes it)")
                    };
                    self.error_ready(&code, &msg);
                    return Ok(Some(Outcome::Done { error: true }));
                }
                Err(e) => {
                    self.core.shared.auth.clear();
                    let msg = if applied.is_empty() {
                        format!("shard {s}: {e}")
                    } else {
                        format!("shard {s}: {e}; the statement took effect on shards {applied:?} already")
                    };
                    self.error_ready("08006", &msg);
                    return Ok(Some(Outcome::Done { error: true }));
                }
            }
        }
        self.core.shared.auth.clear();
        self.core.counters.borrow_mut().role_statements += 1;
        pg::command_complete(&mut self.out, if tag.is_empty() { "OK" } else { &tag });
        pg::ready(&mut self.out, b'I');
        Ok(Some(Outcome::Done { error: false }))
    }

    /// Whether `table` is spread over the shards (its reads fan out), as
    /// the home shard's routing template says.
    async fn partitioned(&mut self, table: &str, home: u32) -> bool {
        let probe = format!("SELECT count(*) FROM {}", quote_ident(table));
        matches!(
            crate::route::template(&self.core, &self.login.database, &self.schema, rasterizeddb_router::rshard::Source::Shape, &probe, home).await.map(|r| r.template.clone()),
            Ok(rasterizeddb_router::rshard::RouteTemplate::FanOut { .. })
        )
    }

    /// One batch for `shard`'s session, which the shard refuses when its
    /// schema is not the one the batch was routed by.
    fn encode_checked(&self, req: &mut Vec<u8>, shard: u32, id: u64, epoch: u64, msgs: &[u8]) {
        Request::begin_pg(req, true, self.checked(shard), id, epoch);
        req.extend_from_slice(msgs);
        Request::finish_pg(req);
    }

    fn partial(&mut self, code: &str, message: &str, applied: &[u32]) -> Outcome {
        let msg = if applied.is_empty() {
            message.to_string()
        } else {
            format!("{message}; the write already applied on shards {applied:?} and is not undone there")
        };
        let code = if !applied.is_empty() && code.as_bytes() == SCHEMA_MOVED { "40001" } else { code };
        self.error_ready(code, &msg);
        Outcome::Done { error: true }
    }
}

/// The first part whose reply holds an error, as that error, the shard
/// named.
fn part_error(parts: &[(u32, PartReply)]) -> Result<(), (String, String)> {
    for (s, p) in parts {
        if let Some((_, m)) = pg::messages(&p.tail).find(|(t, _)| *t == b'E') {
            let code = pg::error_sqlstate(m).unwrap_or("XX000").to_string();
            return Err((code, format!("shard {s}: {}", pg::error_message(m).unwrap_or_default())));
        }
    }
    Ok(())
}

/// The statement text and Bind of a normalised extended batch (`Parse Bind
/// [Describe] Execute Sync`).
fn extended_statement(msg: &[u8]) -> Option<(String, pg::BindAll)> {
    let mut text = None;
    let mut bind = None;
    for (t, m) in pg::messages(msg) {
        match t {
            b'P' => text = pg::parse_parse(m).map(|(_, q)| q.to_string()),
            b'B' => bind = pg::parse_bind_all(m),
            _ => {}
        }
    }
    Some((text?, bind?))
}

/// `text` with `LIMIT $n` / `OFFSET $m` in its tail replaced by their bound
/// values, for [`gateway_top_n`]; `None` for a bound value that is not a
/// whole number.
fn bind_tail(text: &str, bind: &pg::BindAll) -> Option<String> {
    let one = crate::split::one(text)?;
    let t = &*one;
    let (_, words) = tail_words(t)?;
    let mut out = t.to_string();
    for w in words.windows(2).rev() {
        let ((kw, _), (tok, at)) = (&w[0], &w[1]);
        if kw != "LIMIT" && kw != "OFFSET" {
            continue;
        }
        let Some(n) = tok.strip_prefix('$').and_then(|d| d.parse::<usize>().ok()) else { continue };
        let (fmt, value) = bind.params.get(n.checked_sub(1)?)?;
        let v: u64 = match (fmt, value.as_deref()?) {
            (0, b) => std::str::from_utf8(b).ok()?.trim().parse().ok()?,
            (_, b) if b.len() == 8 => u64::try_from(i64::from_be_bytes(b.try_into().ok()?)).ok()?,
            (_, b) if b.len() == 4 => u64::try_from(i32::from_be_bytes(b.try_into().ok()?)).ok()?,
            (_, b) if b.len() == 2 => u64::try_from(i16::from_be_bytes(b.try_into().ok()?)).ok()?,
            _ => return None,
        };
        out.replace_range(*at..*at + tok.len(), &v.to_string());
    }
    Some(out)
}

/// A simple Query message for `sql`.
/// Whether a block's opening messages begin it REPEATABLE READ and READ ONLY.
fn begins_a_snapshot(opening: &[u8]) -> bool {
    let Some(text) = pg::messages(opening).next().and_then(|(_, m)| pg::query_text(m)) else {
        return false;
    };
    let words: Vec<String> = crate::split::words(&text).map(|(_, w)| w.to_ascii_uppercase()).collect();
    let has = |pair: [&str; 2]| words.windows(2).any(|w| w[0] == pair[0] && w[1] == pair[1]);
    has(["REPEATABLE", "READ"]) && has(["READ", "ONLY"])
}

/// The refusal of a COPY whose shard session is gone before its end.
fn copy_gone(shard: u32) -> (String, String) {
    ("08006".to_string(), format!("the connection to shard {shard} was lost during the COPY"))
}

pub(crate) fn query_message(sql: &str) -> Vec<u8> {
    let mut m = Vec::with_capacity(sql.len() + 6);
    push_query(&mut m, sql);
    m
}

/// The statement's trailing words, upper-cased, after its last closing
/// parenthesis or quote: only there can a top-level LIMIT or OFFSET be told
/// apart without a parser.
fn tail_words(t: &str) -> Option<(usize, Vec<(String, usize)>)> {
    let start = t.rfind([')', '\'', '"']).map_or(0, |i| i + 1);
    // Nobody writes so much behind the last of them: not worth its words.
    if t.len() - start > 64 << 10 {
        return None;
    }
    let mut words = Vec::new();
    let mut at = start;
    for w in t[start..].split_whitespace() {
        let p = t[at..].find(w)? + at;
        words.push((w.to_ascii_uppercase(), p));
        at = p + w.len();
    }
    Some((start, words))
}

/// A top-N the gateway merges itself (inside a transaction, where the home
/// shard cannot coordinate): the part each shard runs (`LIMIT limit +
/// offset`, no OFFSET), `limit` and `offset`. `None` unless the statement
/// has a top-level ORDER BY and ends in literal LIMIT/OFFSET clauses (or
/// none: every row, in order). The shards check the keys are output
/// columns.
fn gateway_top_n(sql: &str) -> Option<(String, u64, u64)> {
    let one = crate::split::one(sql)?;
    let t = &*one;
    let mut order = None;
    let mut order_at = None;
    for (at, w) in crate::split::words(t) {
        if w.eq_ignore_ascii_case("by") && order.is_some() {
            order_at = order;
        }
        order = w.eq_ignore_ascii_case("order").then_some(at);
    }
    let order_at = order_at?;
    // This statement's ORDER BY, not a subquery's: after the last ')'.
    if order_at < t.rfind(')').unwrap_or(0) {
        return None;
    }
    let (_, words) = tail_words(t)?;
    let n = words.len();
    let num = |i: usize| words.get(i).and_then(|(w, _)| w.parse::<u64>().ok());
    let (mut limit, mut offset, mut cut) = (u64::MAX, 0u64, t.len());
    let mut i = n;
    // Up to two trailing clauses, LIMIT n and OFFSET m, in either order.
    for _ in 0..2 {
        if i >= 2 {
            match (words[i - 2].0.as_str(), num(i - 1)) {
                ("LIMIT", Some(_)) if limit != u64::MAX => return None,
                ("OFFSET", Some(_)) if cut != t.len() && limit == u64::MAX => return None,
                ("LIMIT", Some(v)) => limit = v,
                ("OFFSET", Some(v)) => offset = v,
                ("LIMIT" | "OFFSET", None) => return None,
                _ => break,
            }
            cut = words[i - 2].1;
            i -= 2;
        }
    }
    // Nothing else after the ORDER BY: no parameter LIMIT, no FETCH, no
    // locking clause, no second LIMIT.
    let rest = t.get(order_at..cut)?;
    if crate::split::words(rest).any(|(_, w)| ["LIMIT", "OFFSET", "FETCH", "FOR"].iter().any(|k| w.eq_ignore_ascii_case(k))) {
        return None;
    }
    let head = t[..cut].trim_end();
    let part = if limit == u64::MAX { head.to_string() } else { format!("{head} LIMIT {}", limit.saturating_add(offset)) };
    Some((part, limit, offset))
}

/// `SELECT DISTINCT …` (not DISTINCT ON) with no ORDER BY, LIMIT or OFFSET.
fn is_plain_distinct(sql: &str) -> bool {
    let mut words = crate::split::words(crate::split::past(sql)).map(|(_, w)| w).peekable();
    let is = |w: Option<&str>, k: &str| w.is_some_and(|w| w.eq_ignore_ascii_case(k));
    if !is(words.next(), "SELECT") || !is(words.next(), "DISTINCT") || is(words.peek().copied(), "ON") {
        return false;
    }
    while let Some(w) = words.next() {
        if is(Some(w), "LIMIT") || is(Some(w), "OFFSET") || (is(Some(w), "ORDER") && is(words.peek().copied(), "BY")) {
            return false;
        }
    }
    true
}

/// Appends a simple Query message for `sql`.
fn push_query(out: &mut Vec<u8>, sql: &str) {
    out.push(b'Q');
    out.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
    out.extend_from_slice(sql.as_bytes());
    out.push(0);
}

/// One extended-protocol statement of a client's batch.
pub(crate) struct OneStatement {
    /// The batch's own Parse message, if it had one.
    pub(crate) parse: Option<Vec<u8>>,
    pub(crate) bind: pg::BindAll,
    /// `b'S'` or `b'P'`.
    pub(crate) describe: Option<u8>,
    pub(crate) text: String,
    types: Vec<u32>,
}

/// Which of the statements `role_stmt` applies on every shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RoleKind {
    /// CREATE / ALTER / DROP ROLE, USER, GROUP; COMMENT ON ROLE; ALTER
    /// DATABASE … SET and RESET.
    Role,
    /// GRANT, REVOKE, ALTER DEFAULT PRIVILEGES.
    Privilege,
}

/// Whether `text` is one role or privilege statement the gateway applies on
/// every shard (`role_stmt`).
pub(crate) fn role_statement_kind(text: &str) -> Option<RoleKind> {
    let one = crate::split::one(text)?;
    let t = &*one;
    let up: Vec<String> = crate::session::first_words(t, 4).iter().map(|w| w.to_ascii_uppercase()).collect();
    let w = |i: usize| up.get(i).map(String::as_str).unwrap_or("");
    match (w(0), w(1)) {
        ("CREATE" | "ALTER" | "DROP", "ROLE" | "USER" | "GROUP") => Some(RoleKind::Role),
        ("COMMENT", "ON") if w(2) == "ROLE" => Some(RoleKind::Role),
        ("GRANT" | "REVOKE", _) => Some(RoleKind::Privilege),
        ("ALTER", "DEFAULT") if w(2) == "PRIVILEGES" => Some(RoleKind::Privilege),
        ("ALTER", "DATABASE") if sets_database(t) => Some(RoleKind::Role),
        _ => None,
    }
}

/// Whether `t`, an ALTER DATABASE, is `ALTER DATABASE name SET …` or `RESET
/// …`: a setting its sessions start with, which every shard keeps for
/// itself (a shard's database has the name the client connects to). `SET
/// TABLESPACE` is about files.
fn sets_database(t: &str) -> bool {
    let Some(at) = t.to_ascii_uppercase().find("DATABASE") else { return false };
    let rest = t[at + "DATABASE".len()..].trim_start();
    let rest = match rest.strip_prefix('"') {
        // A quoted name may have spaces, and quotes written twice.
        Some(quoted) => {
            let b = quoted.as_bytes();
            let mut i = 0;
            loop {
                match b.get(i) {
                    Some(b'"') if b.get(i + 1) == Some(&b'"') => i += 2,
                    Some(b'"') => break &quoted[i + 1..],
                    Some(_) => i += 1,
                    None => return false,
                }
            }
        }
        None => rest.trim_start_matches(|c: char| !c.is_whitespace()),
    };
    let words = crate::session::first_words(rest, 2);
    match words.first().map(String::as_str) {
        Some("set") => words.get(1).is_some_and(|w| w != "tablespace"),
        Some("reset") => words.len() == 2,
        _ => false,
    }
}

/// One shard's answer to a query: its id, column names and rows as text.
pub(crate) type ShardAnswer = (u32, Vec<String>, Vec<Vec<Option<String>>>);

/// `SHOW DATABASE STATS` / `SHOW TABLE STATS` metrics that are the same
/// figure on every shard, or a position rather than an amount: never summed.
const NOT_SUMMED: &[&str] = &[
    "tables", "columns", "map_epoch", "route_v", "partitions_declared", "fixed_row_width", "nullable_columns", "dropped_columns",
    "last_row_id", "next_transaction_id", "oldest_active_transaction", "forgotten_below", "check_constraints", "generated_columns",
    "default_expressions", "path_indexes", "foreign_keys", "unique_constraints", "unique_indexes", "json_columns", "avg_row_bytes",
];

/// Metrics that say how long or how old something is: the cluster's is the
/// largest of its shards'.
const LARGEST: &[&str] = &["oldest_transaction_seconds"];

/// The row of `metric` with the largest value, and in its last column
/// (`detail`) the shard it is from: what it names is on that shard.
fn largest(metric: &str, answers: &[ShardAnswer]) -> Option<Vec<Option<String>>> {
    let (_, shard, row) = answers
        .iter()
        .filter_map(|(s, _, rows)| {
            let r = rows.iter().find(|r| r.first().and_then(|c| c.as_deref()) == Some(metric))?;
            Some((r.get(1)?.as_deref()?.parse::<i128>().ok()?, *s, r))
        })
        // The first shard of those with the same value.
        .max_by_key(|&(v, s, _)| (v, std::cmp::Reverse(s)))?;
    let mut row = row.clone();
    if let Some(Some(detail)) = row.get_mut(2) {
        *detail = format!("shard {shard}: {detail}");
    }
    Some(row)
}

/// One plain batch's whole reply on `shard`, every chunk fetched.
pub(crate) async fn collect_pg(core: Rc<Core>, shard: u32, id: u64, req: Vec<u8>) -> Result<Vec<u8>, (String, String)> {
    let link = core.link(shard).map_err(|e| ("08006".to_string(), e))?;
    let mut resp = link.call(&core, &req).await;
    let mut out = Vec::new();
    loop {
        match resp {
            Ok(Response::PgReply { more, bytes, .. }) => {
                out.extend_from_slice(&bytes);
                if !more {
                    return Ok(out);
                }
                resp = link.call(&core, &Request::Continue { session: id }.encode()).await;
            }
            Ok(Response::Refused(r)) => return Err((r.sqlstate_str().to_string(), format!("shard {shard}: {}", r.message))),
            Ok(other) => return Err(("XX000".into(), format!("shard {shard} answered with kind {:#04x}", other.kind()))),
            Err(CallError::Down(e)) => return Err(("08006".into(), e)),
            Err(CallError::Lost(e)) | Err(CallError::Bad(e)) => return Err(("08007".into(), format!("shard {shard}'s outcome is unknown: {e}"))),
        }
    }
}

/// One shard's part, every chunk fetched, within `cap` bytes.
async fn gather(core: Rc<Core>, shard: u32, id: u64, req: Vec<u8>, cap: usize) -> Result<PartReply, (String, String)> {
    let link = core.link(shard).map_err(|e| ("08006".to_string(), e))?;
    let mut resp = link.call(&core, &req).await;
    let mut whole: Option<PartReply> = None;
    let mut size = 0usize;
    loop {
        match resp {
            Ok(Response::PartReply(p)) => {
                size += p.head.len() + p.tail.len() + p.rows.iter().map(|(k, r)| k.len() + r.len()).sum::<usize>();
                if size > cap {
                    return Err(("54000".into(), format!("the fan-out's result passed gather_max_bytes ({cap}) on shard {shard}")));
                }
                let more = p.more;
                match &mut whole {
                    None => whole = Some(p),
                    Some(w) => {
                        w.rows.extend(p.rows);
                        w.tail = p.tail;
                        w.more = p.more;
                        w.status = p.status;
                    }
                }
                if more {
                    resp = link.call(&core, &Request::Continue { session: id }.encode()).await;
                    continue;
                }
                return Ok(whole.expect("set above"));
            }
            Ok(Response::Refused(r)) => return Err((r.sqlstate_str().to_string(), format!("shard {shard}: {}", r.message))),
            Ok(other) => return Err(("XX000".into(), format!("shard {shard} answered ExecPart with kind {:#04x}", other.kind()))),
            Err(CallError::Down(e)) => return Err(("08006".into(), e)),
            Err(CallError::Lost(e)) | Err(CallError::Bad(e)) => return Err(("08006".into(), e)),
        }
    }
}

/// Writes the merged result (without ReadyForQuery).
fn merge_parts(out: &mut Vec<u8>, merge: &Merge, parts: &[(u32, PartReply)]) {
    let Some((_, first)) = parts.first() else {
        pg::command_complete(out, "SELECT 0");
        return;
    };
    // The RowDescription (and anything before rows) once, from the first.
    out.extend_from_slice(&first.head);
    let tag = parts
        .iter()
        .find_map(|(_, p)| pg::messages(&p.tail).find(|(t, _)| *t == b'C').and_then(|(_, m)| pg::tag_count(m)).map(|(h, _)| h))
        .unwrap_or_else(|| "SELECT".to_string());
    let n = match merge {
        Merge::Concat => {
            let mut n = 0u64;
            for (_, p) in parts {
                for (_, row) in &p.rows {
                    out.extend_from_slice(row);
                    n += 1;
                }
            }
            n
        }
        Merge::CountSum => {
            let binary = pg::messages(&first.head)
                .find(|(t, _)| *t == b'T')
                .and_then(|(_, m)| pg::row_description_first_format(m))
                == Some(1);
            let mut sum: i64 = 0;
            for (_, p) in parts {
                for (_, row) in &p.rows {
                    if let Some(Some(v)) = pg::data_row_first(row) {
                        let x = if binary {
                            v.try_into().map(i64::from_be_bytes).unwrap_or(0)
                        } else {
                            std::str::from_utf8(v).ok().and_then(|s| s.parse().ok()).unwrap_or(0)
                        };
                        sum = sum.saturating_add(x);
                    }
                }
            }
            if binary {
                let mut b = 1i16.to_be_bytes().to_vec();
                b.extend_from_slice(&8i32.to_be_bytes());
                b.extend_from_slice(&sum.to_be_bytes());
                pg::put(out, b'D', &b);
            } else {
                pg::data_row(out, &[Some(&sum.to_string())]);
            }
            1
        }
        Merge::Any => {
            let chosen = parts.iter().find(|(_, p)| !p.rows.is_empty()).map(|(_, p)| p).unwrap_or(first);
            for (_, row) in &chosen.rows {
                out.extend_from_slice(row);
            }
            chosen.rows.len() as u64
        }
        Merge::TopN { limit, offset } => {
            // k-way merge by the shards' sort keys, stable in shard order.
            let mut idx = vec![0usize; parts.len()];
            let mut emitted = 0u64;
            let mut skipped = 0u64;
            loop {
                let mut best: Option<usize> = None;
                for (i, (_, p)) in parts.iter().enumerate() {
                    if let Some((k, _)) = p.rows.get(idx[i])
                        && best.is_none_or(|b| k < &parts[b].1.rows[idx[b]].0)
                    {
                        best = Some(i);
                    }
                }
                let Some(b) = best else { break };
                let row = &parts[b].1.rows[idx[b]].1;
                idx[b] += 1;
                if skipped < *offset {
                    skipped += 1;
                    continue;
                }
                if emitted >= *limit {
                    break;
                }
                out.extend_from_slice(row);
                emitted += 1;
            }
            emitted
        }
        Merge::Coordinator => 0,
    };
    // A statement that returns no rows (a write without RETURNING) counts
    // by the shards' own tags: summed when each changed its own rows, one
    // shard's when every shard holds the same rows (a reference table).
    // Counted from rows, every fan-out write said `UPDATE 0`.
    let returns_rows = pg::messages(&first.head).any(|(t, _)| t == b'T');
    let n = if returns_rows {
        n
    } else {
        let counts = parts.iter().filter_map(|(_, p)| {
            pg::messages(&p.tail).find(|(t, _)| *t == b'C').and_then(|(_, m)| pg::tag_count(m)).map(|(_, c)| c)
        });
        match merge {
            Merge::Any => counts.max().unwrap_or(0),
            _ => counts.sum(),
        }
    };
    pg::command_complete(out, &format!("{tag} {n}"));
}

#[cfg(test)]
mod tests {
    #[test]
    fn gateway_top_n_reads_only_trailing_literal_clauses() {
        use super::gateway_top_n as g;
        assert_eq!(g("SELECT id FROM t ORDER BY id DESC LIMIT 3"), Some(("SELECT id FROM t ORDER BY id DESC LIMIT 3".into(), 3, 0)));
        assert_eq!(g("SELECT id FROM t ORDER BY id LIMIT 3 OFFSET 2;"), Some(("SELECT id FROM t ORDER BY id LIMIT 5".into(), 3, 2)));
        assert_eq!(g("SELECT id FROM t ORDER BY id OFFSET 2 LIMIT 3"), Some(("SELECT id FROM t ORDER BY id LIMIT 5".into(), 3, 2)));
        assert_eq!(g("SELECT id FROM t ORDER BY id"), Some(("SELECT id FROM t ORDER BY id".into(), u64::MAX, 0)));
        assert_eq!(g("SELECT id FROM t ORDER BY id OFFSET 4"), Some(("SELECT id FROM t ORDER BY id".into(), u64::MAX, 4)));
        // Not literal, not this statement's, or not a plain tail.
        assert_eq!(g("SELECT id FROM t ORDER BY id LIMIT $1"), None);
        assert_eq!(g("SELECT * FROM (SELECT id FROM t ORDER BY id LIMIT 3) s"), None);
        assert_eq!(g("SELECT id FROM t"), None);
        assert_eq!(g("SELECT id FROM t ORDER BY id FOR UPDATE"), None);
        assert_eq!(g("SELECT id FROM t ORDER BY id LIMIT 2 LIMIT 3"), None);
        // What a comment or a string says is no clause.
        assert_eq!(g("SELECT id FROM t ORDER/**/BY id -- LIMIT 5"), Some(("SELECT id FROM t ORDER BY id".into(), u64::MAX, 0)));
        assert_eq!(g("SELECT id FROM t ORDER BY id -- a\rLIMIT 3 /* OFFSET 2 */;"), Some(("SELECT id FROM t ORDER BY id LIMIT 3".into(), 3, 0)));
        assert_eq!(g("SELECT 'ORDER BY' FROM t LIMIT 3"), None);
        let distinct = super::is_plain_distinct;
        assert!(distinct("SELECT DISTINCT a FROM t") && distinct("-- a\rselect/* b */distinct ' LIMIT ' FROM t -- ORDER BY a"));
        for not in ["SELECT DISTINCT ON (a) a FROM t", "SELECT DISTINCT/**/ON (a) a FROM t", "SELECT DISTINCT a FROM t ORDER\nBY a", "SELECT DISTINCT a FROM t\nLIMIT 2", "SELECT a FROM t"] {
            assert!(!distinct(not), "{not}");
        }
        assert!(begins_a_snapshot(&query_message("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")));
        assert!(!begins_a_snapshot(&query_message("BEGIN /* REPEATABLE READ */ READ ONLY")));
    }

    use super::*;

    fn part(head: Vec<u8>, rows: Vec<(Vec<u8>, Vec<u8>)>, tag: &str) -> PartReply {
        let mut tail = Vec::new();
        pg::command_complete(&mut tail, tag);
        PartReply { session: 1, map_epoch: 1, more: false, status: b'I', head, rows, tail }
    }

    fn row(v: &str) -> Vec<u8> {
        let mut out = Vec::new();
        pg::data_row(&mut out, &[Some(v)]);
        out
    }

    fn head() -> Vec<u8> {
        let mut out = Vec::new();
        pg::row_description(&mut out, &["c"]);
        out
    }

    /// The merged rows' first cells and the command tag.
    fn merged(merge: Merge, parts: &[(u32, PartReply)]) -> (Vec<String>, String) {
        let mut out = Vec::new();
        merge_parts(&mut out, &merge, parts);
        let mut cells = Vec::new();
        let mut tag = String::new();
        for (t, m) in pg::messages(&out) {
            match t {
                b'D' => cells.push(String::from_utf8(pg::data_row_first(m).unwrap().unwrap().to_vec()).unwrap()),
                b'C' => tag = pg::cstr(pg::body(m)).unwrap().0.to_string(),
                _ => {}
            }
        }
        (cells, tag)
    }

    #[test]
    fn fanout_concat_and_count_sum() {
        let parts = vec![
            (0, part(head(), vec![(vec![], row("a")), (vec![], row("b"))], "SELECT 2")),
            (1, part(head(), vec![(vec![], row("c"))], "SELECT 1")),
        ];
        assert_eq!(merged(Merge::Concat, &parts), (vec!["a".into(), "b".into(), "c".into()], "SELECT 3".into()));
        let counts = vec![
            (0, part(head(), vec![(vec![], row("40"))], "SELECT 1")),
            (1, part(head(), vec![(vec![], row("2"))], "SELECT 1")),
        ];
        assert_eq!(merged(Merge::CountSum, &counts), (vec!["42".into()], "SELECT 1".into()));
    }

    #[test]
    fn fanout_top_n_merges_by_key_then_offset_and_limit() {
        let p = |rows: &[(&str, &str)]| rows.iter().map(|(k, v)| (k.as_bytes().to_vec(), row(v))).collect::<Vec<_>>();
        let parts = vec![
            (0, part(head(), p(&[("a", "1"), ("d", "4"), ("e", "5")]), "SELECT 3")),
            (1, part(head(), p(&[("b", "2"), ("c", "3"), ("f", "6")]), "SELECT 3")),
        ];
        let (cells, tag) = merged(Merge::TopN { limit: 3, offset: 1 }, &parts);
        assert_eq!(cells, vec!["2", "3", "4"]);
        assert_eq!(tag, "SELECT 3");
    }

    #[test]
    fn fanout_writes_count_by_the_shards_tags() {
        let parts = vec![(0, part(Vec::new(), vec![], "UPDATE 3")), (1, part(Vec::new(), vec![], "UPDATE 4"))];
        assert_eq!(merged(Merge::Concat, &parts).1, "UPDATE 7", "each shard changed its own rows");
        // A reference table: every shard changed the same rows.
        let same = vec![(0, part(Vec::new(), vec![], "UPDATE 5")), (1, part(Vec::new(), vec![], "UPDATE 5"))];
        assert_eq!(merged(Merge::Any, &same).1, "UPDATE 5");
        let inserts = vec![(0, part(Vec::new(), vec![], "INSERT 0 2")), (1, part(Vec::new(), vec![], "INSERT 0 2"))];
        assert_eq!(merged(Merge::Any, &inserts).1, "INSERT 0 2");
    }
}

/// An identifier, double-quoted.
fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The columns a RowDescription names: (name, type oid).
fn row_columns(head: &[u8]) -> Option<Vec<(String, u32)>> {
    let (_, m) = pg::messages(head).find(|(t, _)| *t == b'T')?;
    let b = pg::body(m);
    let n = u16::from_be_bytes(b.get(0..2)?.try_into().ok()?) as usize;
    let mut at = 2;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let end = at + b.get(at..)?.iter().position(|&c| c == 0)?;
        let name = String::from_utf8_lossy(&b[at..end]).into_owned();
        at = end + 1;
        let oid = u32::from_be_bytes(b.get(at + 6..at + 10)?.try_into().ok()?);
        at += 18;
        out.push((name, oid));
    }
    Some(out)
}

/// A DataRow's cells, text format.
fn row_cells(row: &[u8]) -> Vec<Option<Vec<u8>>> {
    let b = pg::body(row);
    let Some(n) = b.get(0..2).map(|x| u16::from_be_bytes([x[0], x[1]]) as usize) else { return Vec::new() };
    let mut at = 2;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let Some(len) = b.get(at..at + 4).map(|x| i32::from_be_bytes([x[0], x[1], x[2], x[3]])) else { break };
        at += 4;
        if len < 0 {
            out.push(None);
        } else {
            let end = at + len as usize;
            out.push(b.get(at..end).map(<[u8]>::to_vec));
            at = end;
        }
    }
    out
}

/// The SQL type for a column of type `oid`, for the gathered temporary.
fn type_name(oid: u32) -> &'static str {
    match oid {
        16 => "boolean",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        700 => "real",
        701 => "double precision",
        1700 => "numeric",
        17 => "bytea",
        1082 => "date",
        1114 => "timestamp",
        1184 => "timestamptz",
        1083 => "time",
        1266 => "timetz",
        1186 => "interval",
        2950 => "uuid",
        3802 => "jsonb",
        114 => "json",
        // The catalogue's own: an oid is ordered as a number. The engine has
        // no column of type "char" (18).
        26 => "oid",
        19 => "name",
        869 => "inet",
        650 => "cidr",
        _ => "text",
    }
}

/// `text` with every table in `renames` written as its temporary, outside
/// strings and comments. A dotted name is read part by part:
/// - `t` is a relation;
/// - `public.t` is a relation (the schema dropped: temporaries are not in it);
/// - `t.c` is a column of `t` (the qualifier renamed);
/// - `s.t.c` likewise.
fn rename_tables(text: &str, renames: &[(String, String)]) -> String {
    use crate::split::{gap, ident, skip};
    let b = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 64);
    let (mut i, mut copied) = (0usize, 0usize);
    let temp_of = |part: &str| {
        let name = match part.strip_prefix('"') {
            Some(quoted) => quoted.strip_suffix('"').unwrap_or(quoted).replace("\"\"", "\""),
            None => part.to_ascii_lowercase(),
        };
        renames.iter().find(|(t, _)| *t == name).map(|(_, temp)| quote_ident(temp))
    };
    let begins = |c: u8| c == b'"' || (ident(c) && !c.is_ascii_digit());
    while i < b.len() {
        let c = b[i];
        if c != b'"' {
            if let Some(end) = skip(b, i) {
                i = end.max(i + 1);
                continue;
            }
            if !begins(c) || (i > 0 && (ident(b[i - 1]) || b[i - 1] == b'$')) {
                i += 1;
                continue;
            }
        }
        // The dotted chain's parts.
        let mut parts: Vec<&str> = Vec::new();
        let mut from = i;
        let end = loop {
            let to = match b[from] {
                b'"' => skip(b, from).unwrap_or(b.len()),
                _ => from + b[from..].iter().take_while(|c| ident(**c)).count(),
            };
            parts.push(&text[from..to]);
            let dot = gap(b, to);
            let next = gap(b, dot + 1);
            if b.get(dot) != Some(&b'.') || !b.get(next).is_some_and(|c| begins(*c)) {
                break to;
            }
            from = next;
        };
        let is_public = |p: &str| p.eq_ignore_ascii_case("public") || p == "\"public\"";
        // What the temporary stands for: the schema and the table, or the
        // table alone.
        let (table, stands_for) = match parts.len() {
            1 => (Some(parts[0]), 1),
            _ if is_public(parts[0]) => (Some(parts[1]), 2),
            2 => (Some(parts[0]), 1),
            _ => (None, 0),
        };
        if let Some(temp) = table.and_then(temp_of) {
            out.push_str(&text[copied..i]);
            out.push_str(&temp);
            for part in &parts[stands_for..] {
                out.push('.');
                out.push_str(part);
            }
            copied = end;
        }
        i = end;
    }
    out.push_str(&text[copied..]);
    out
}

#[cfg(test)]
mod gather_tests {
    use super::*;

    #[test]
    fn gather_renames_relations_not_their_columns_or_strings() {
        let r = vec![("orders".to_string(), "rdb_gather_1_orders".to_string())];
        assert_eq!(
            rename_tables("SELECT o.id FROM orders o JOIN public.orders p ON true WHERE note = 'orders'", &r),
            "SELECT o.id FROM \"rdb_gather_1_orders\" o JOIN \"rdb_gather_1_orders\" p ON true WHERE note = 'orders'"
        );
        // `orders.id`: the qualifier of a column is the table too.
        assert_eq!(
            rename_tables("SELECT orders.id, public.orders.v FROM orders", &r),
            "SELECT \"rdb_gather_1_orders\".id, \"rdb_gather_1_orders\".v FROM \"rdb_gather_1_orders\""
        );
        assert_eq!(rename_tables("SELECT x.orders FROM t x", &r), "SELECT x.orders FROM t x", "a column named like the table");
    }

    /// Strings, comments and names end where the shards end them, and all that
    /// is no table's name stays as it was written.
    #[test]
    fn gather_reads_strings_and_comments_as_the_shards_do() {
        let r = vec![("orders".to_string(), "tmp_o".to_string()), ("items".to_string(), "tmp_i".to_string()), ("a\"b".to_string(), "tmp_q".to_string())];
        for (sql, is) in [
            ("SELECT 1 FROM orders WHERE note = E'it\\'s orders now'", "SELECT 1 FROM \"tmp_o\" WHERE note = E'it\\'s orders now'"),
            ("SELECT 1 FROM orders WHERE note = 'a\\' AND orders.id = 1", "SELECT 1 FROM \"tmp_o\" WHERE note = 'a\\' AND \"tmp_o\".id = 1"),
            ("SELECT 1 FROM orders WHERE note = $$my orders$$ OR note = $x$ $$orders $x$", "SELECT 1 FROM \"tmp_o\" WHERE note = $$my orders$$ OR note = $x$ $$orders $x$"),
            ("SELECT 1 FROM orders o -- it's all\n JOIN items i ON true", "SELECT 1 FROM \"tmp_o\" o -- it's all\n JOIN \"tmp_i\" i ON true"),
            ("SELECT 1 FROM orders -- it's\r, items /* 'items /* */ orders */", "SELECT 1 FROM \"tmp_o\" -- it's\r, \"tmp_i\" /* 'items /* */ orders */"),
            ("SELECT café, 'é', caféorders FROM\"orders\"", "SELECT café, 'é', caféorders FROM\"tmp_o\""),
            ("SELECT x . orders, public /* a */ . orders.v FROM \"a\"\"b\", orders", "SELECT x . orders, \"tmp_o\".v FROM \"tmp_q\", \"tmp_o\""),
            ("SELECT orders.*, $1 FROM public.orders WHERE s.orders.id = 1.5", "SELECT \"tmp_o\".*, $1 FROM \"tmp_o\" WHERE s.orders.id = 1.5"),
            ("SELECT 'orders", "SELECT 'orders"),
        ] {
            assert_eq!(rename_tables(sql, &r), is, "{sql}");
        }
    }
}

/// Two-phase commits this gateway has decided and not yet finished on
/// every shard (B5.2): a read across shards waits for them, so it never
/// sees one part of a committed transaction without the rest.
pub(crate) mod committing {
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    static SET: Mutex<Option<HashSet<String>>> = Mutex::new(None);

    pub(crate) fn begin(gid: &str) {
        SET.lock().unwrap_or_else(|e| e.into_inner()).get_or_insert_with(HashSet::new).insert(gid.to_string());
    }

    pub(crate) fn end(gid: &str) {
        if let Some(s) = SET.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            s.remove(gid);
        }
    }

    fn busy() -> bool {
        SET.lock().unwrap_or_else(|e| e.into_inner()).as_ref().is_some_and(|s| !s.is_empty())
    }

    /// Waits until no decided commit is mid-flight, at most `bound`;
    /// `false` when it gave up (a stuck part is `rdb-shard resolve`'s).
    pub(crate) async fn settle(bound: Duration) -> bool {
        let until = Instant::now() + bound;
        while busy() {
            if Instant::now() >= until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        true
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[tokio::test]
        async fn b52_a_read_waits_for_a_commit_mid_flight() {
            begin("g1");
            let start = Instant::now();
            let waiter = tokio::spawn(settle(Duration::from_secs(5)));
            tokio::time::sleep(Duration::from_millis(30)).await;
            end("g1");
            assert!(waiter.await.unwrap(), "settled once the commit finished");
            assert!(start.elapsed() >= Duration::from_millis(25));
            begin("stuck");
            assert!(!settle(Duration::from_millis(20)).await, "bounded");
            end("stuck");
        }
    }
}

#[cfg(test)]
mod role_statement_tests {
    use super::*;

    #[test]
    fn role_and_privilege_statements_are_known() {
        for (sql, kind) in [
            ("CREATE ROLE app LOGIN PASSWORD 'x'", Some(RoleKind::Role)),
            ("create user app with password 'x';", Some(RoleKind::Role)),
            ("ALTER ROLE app PASSWORD 'y'", Some(RoleKind::Role)),
            ("DROP ROLE IF EXISTS app", Some(RoleKind::Role)),
            ("DROP GROUP g", Some(RoleKind::Role)),
            ("COMMENT ON ROLE app IS 'the app'", Some(RoleKind::Role)),
            ("GRANT SELECT ON orders TO app", Some(RoleKind::Privilege)),
            ("REVOKE ALL ON orders FROM app", Some(RoleKind::Privilege)),
            ("GRANT admin TO app", Some(RoleKind::Privilege)),
            ("ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO app", Some(RoleKind::Privilege)),
            ("ALTER DATABASE shop SET statement_timeout = '5s'", Some(RoleKind::Role)),
            ("alter database shop reset all;", Some(RoleKind::Role)),
            ("ALTER DATABASE \"my \"\"shop\"\" set\" SET lock_timeout TO 100", Some(RoleKind::Role)),
            ("ALTER DATABASE \"a set\" RENAME TO b", None),
            ("ALTER DATABASE \"open SET x = 1", None),
            ("ALTER DATABASE shop SET TABLESPACE fast", None),
            ("ALTER DATABASE shop OWNER TO app", None),
            ("ALTER DATABASE shop CHARACTER SET utf8mb4", None),
            ("ALTER DATABASE", None),
            ("ALTER TABLE orders ADD COLUMN x INT", None),
            ("CREATE TABLE roles (id INT)", None),
            ("SELECT 'GRANT'", None),
            ("GRANT SELECT ON a TO b; DROP TABLE a", None),
        ] {
            assert_eq!(role_statement_kind(sql), kind, "{sql}");
        }
    }

    /// The oldest transaction of the cluster is one shard's, not the sum.
    #[test]
    fn an_age_is_the_largest_of_the_shards() {
        let row = |v: &str, d: &str| vec![Some("oldest_transaction_seconds".to_string()), Some(v.to_string()), Some(d.to_string())];
        let answers: Vec<ShardAnswer> = vec![(0, vec![], vec![row("9", "pid 7")]), (1, vec![], vec![row("40", "pid 3")]), (2, vec![], vec![row("40", "pid 4")])];
        assert_eq!(largest("oldest_transaction_seconds", &answers), Some(row("40", "shard 1: pid 3")));
        assert_eq!(largest("open_transactions", &answers), None);
    }

    /// A gathered copy keeps the types it can: a number is not ordered as
    /// text.
    #[test]
    fn a_gathered_column_keeps_its_type() {
        for (oid, name) in [(26, "oid"), (19, "name"), (18, "text"), (25, "text"), (1186, "interval"), (20, "bigint")] {
            assert_eq!(type_name(oid), name, "{oid}");
        }
    }
}
