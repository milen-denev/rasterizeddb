//! `rdb-shard`: the offline shard tool (sharding-plan A3, A6).
//!
//! ```text
//! rdb-shard init        --map MAP
//! rdb-shard show        --map MAP
//! rdb-shard move-tenant --map MAP --out NEW_MAP --state STATE
//!                       --key-type int|text|uuid --key VALUE --to SHARD
//!                       --table TABLE:COLUMN [--table …] --fenced|--online
//! rdb-shard rollback    --map NEW_MAP --out MAP --state STATE
//! rdb-shard retire      --map NEW_MAP --state STATE [--retention-hours 24] [--force]
//! rdb-shard resume      --state STATE [--out MAP]   (a hand-off left half done, finished)
//! rdb-shard rebalance   --map MAP [--tolerance 0.10] [--max-moves 4] [--max-bytes N]
//!                       [--pin LO:HI …] [--exclude SHARD …]
//!                       [--apply --fenced|--online --out NEW_MAP --state-dir DIR
//!                        [--table TABLE:COLUMN:TYPE …]] [--every SECS]
//!                       (no --table: every partitioned table, by its key)
//! rdb-shard split       --map MAP --shard HOT --new-id N --new-addr HOST:PORT [--at BLOCK]
//!                       --fenced|--online --out NEW_MAP --state-dir DIR --table TABLE:COLUMN:TYPE [--table …]
//! rdb-shard split       … --clone --new-raft HOST:PORT [--wait SECS]   (in place of --fenced|--online and --table)
//! rdb-shard exec        --map MAP --sql SQL
//! rdb-shard backup      --map MAP --out MANIFEST [--snapshot] [--home SHARD]
//! rdb-shard restore     --manifest MANIFEST [--map MAP]
//! rdb-shard backup      --map MAP --mark NAME [--snapshot] [--home SHARD]
//! rdb-shard marks       --map MAP
//! rdb-shard restore     --map MAP --mark NAME --out MARK_MAP
//! rdb-shard drop-mark   --map MAP --mark NAME
//! rdb-shard resolve     --map MAP [--home SHARD] [--grace SECS]
//! rdb-shard keygen      --key FILE [--algorithm mldsa65|ed25519]
//! rdb-shard sign        --map MAP --key FILE
//! rdb-shard ddl         --map MAP --file DDL.sql --table TABLE [--table …]
//!                       [--home SHARD] [--state STATE] [--frontend ADDR …]
//! rdb-shard ddl         --file SCHEMA.sql --frontend ADDR [--frontend …] --frontend-only
//! ```
//!
//! `ddl` is cluster DDL (sharding-plan.md B1a.10): the file runs on the home
//! shard, then on every other shard in id order; then every named table's
//! `SHOW SCHEMA FINGERPRINT` must agree on every shard, and only then is
//! each shard's `shard.schema_epoch` raised past the highest, so gateways
//! drop their old templates. A failure or a disagreement stops, names the
//! shard, and records the shards already applied in STATE; the next run
//! with the same STATE resumes from there (DDL is not transactional).
//!
//! `rebalance` reads `SHOW SHARD LOAD` from every shard and prints the round
//! the auto-balancer plans (sharding-plan.md §4.6b). With `--apply` it runs
//! each move as an offline range move, one after another: the rows whose key
//! falls in the moved blocks (`rdb_route_block(TYPE, COLUMN)`) are copied at
//! one snapshot, verified, and handed off one map epoch up, with a state file
//! per move in DIR that `rollback` and `retire` take like a tenant move's.
//!
//! `backup` takes a consistent cut of the whole cluster in every shard's own
//! S3 archive (each shard started with its `--s3-*` flags) and writes a
//! manifest naming each shard's restore point. With `--snapshot` each shard
//! first takes a full snapshot. Then each shard's archive is flushed
//! (`BACKUP WAL`) to drain the backlog, and, with commit decisions held on the
//! anchor shard (`SHARD HOLD COMMITS`) and every decided two-phase commit
//! finished everywhere, in every database of the backup, each shard's log is
//! flushed again: that flush is the shard's point. The hold lasts until every
//! shard's clock has left the second of its point, so no later flush can share
//! it, and is then released.
//! No two-phase transaction is committed on one shard at its point and not on
//! another; one prepared and undecided is rolled back at the restore (`rdb-shard
//! resolve`). Single-shard transactions are not held: each shard's point is
//! exact for it, as a restore point is in other distributed databases, so two
//! separate transactions on two shards are not ordered by the cut.
//!
//! `restore` checks every shard's archive still holds its point and prints
//! what to run: every shard stopped; each restored into a new directory with
//! its usual `--s3-*` flags and `--restore-to <dir> --restore-at-time '<its
//! point>'`; each started on that directory with a new `--s3-prefix` (the
//! restored database is a new timeline, and its old prefix also holds what
//! came after the point, so the server refuses to archive there); then
//! `rdb-shard resolve`. It cannot stop the processes itself.
//!
//! `backup --mark NAME` names the cut instead, in every shard's archive, and
//! stops the restore at each log's own commit sequence rather than at a
//! second. With decisions held and settled as above, every shard is sent
//! `CLUSTER BACKUP MARK 'NAME' EPOCH n NOWAIT`, which reads its logs'
//! sequences and its prepared transactions and makes them durable, a few
//! milliseconds each; the hold is released, and only then are the logs
//! archived. A shard that serves another map epoch, or has a range fenced for
//! a move, refuses, and a mark not taken on every shard is dropped again.
//! `marks` lists them. `restore --mark NAME` checks that every shard's
//! archive holds the mark under one map, writes that map to MARK_MAP (the
//! ranges the restored rows lie in; a shard restored at a mark refuses to
//! start with others) and prints what to run, with `--restore-at-mark` in
//! place of `--restore-at-time`.
//!
//! `split --clone` copies the hot shard as a replica instead of row by row:
//! the new node, started empty with `--shard-id N --raft-id R --raft-join
//! <the hot shard's Raft members> --raft-clone`, joins the hot shard's Raft
//! group as a learner, takes a snapshot of its files, indexes included, and
//! follows its log. Writes are not held meanwhile. Once it has caught up,
//! the moved blocks and the reference tables are fenced on the hot shard,
//! the transactions older than the fence end, and a Split entry goes into
//! the log: at that entry the learner leaves the group and starts again as
//! a group of its own, holding everything the hot shard did. The moved rows
//! are counted on both sides, the map with the new shard in it is handed
//! off as a move's is, and each side gives up the blocks that are now the
//! other's, whose files go at its next restart. The pause for the moved
//! blocks is the new node's restart and election, a few seconds, whatever
//! the size. A failure before the hand-off unfences the hot shard, and the
//! clone, which then lacks what is written after, is refused from then on:
//! empty its directory and start over. A failure after it is finished by
//! running the same command again. The hot shard must run a Raft group (one
//! member will do), and every member must know the Split entry (1.2.10).
//!
//! Every command that writes a map signs it with `--sign-key FILE` (the
//! authority's key, `keygen`), writing `MAP.sig` beside it; shards started
//! with `--authority-key` accept only signed maps. `--key FILE` is the same
//! everywhere but in `move-tenant`, whose `--key` is the tenant's value.
//!
//! Every command also takes `--user U` (with the password in
//! `RDB_PASSWORD`), `--ca PEM`, `--pin SHA256` or `--accept-any` (the
//! default), and `--database NAME`. The tool speaks the native protocol to
//! each shard: at the map's address, or where `--native ID=HOST:PORT`
//! (repeatable; `split`: `--new-native HOST:PORT`) says, when the map's
//! addresses are the shards' rshard listeners.
//!
//! A move is offline. Between shards (`--role shard`) the engine fences it:
//! the source refuses writes to the moved blocks (`SHARD FENCE`), the
//! destination takes the span in (`SHARD TAKE`), and after the hand-off the
//! new map is installed on both and the source gives the span up (`SHARD
//! GIVE`), so no flag is needed and a stale router gets `RDB02`, never a
//! write in the wrong place. Between plain servers the tool refuses to run
//! without `--fenced`, the operator's word that no writer touches the moved
//! rows until the hand-off. It copies each table's rows at one snapshot,
//! verifies count and a digest of every row on both sides, publishes the map
//! with the tenant on its new shard (one epoch up), and writes a state file.
//! The source rows stay until `retire` (after the retention, 24 h by
//! default); until then `rollback` puts the tenant back.
//!
//! `--online` (shards only, B4.4) moves without stopping writers. The
//! destination takes the range; the rows are copied at a snapshot; unfenced
//! rounds bring the destination up to the source's rows until few change
//! between two; then the source is fenced for one last round and both
//! sides are compared before the map moves. Writes to the moving rows are
//! held only for that last round, which the tool reports in milliseconds.

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use rasterizeddb_client::orm::{ShardFamily, ShardKey};
use rasterizeddb_client::shard::{Identity, ShardId, ShardMap};
use rasterizeddb_client::{Client, Error, Executor, Isolation, Options, Result, ToSql, TransactionOptions, Value};

/// Rows per destination transaction.
const COPY_TX_ROWS: usize = 10_000;
/// Rows per INSERT statement.
const COPY_STATEMENT_ROWS: usize = 500;
/// Seed of a row digest ("RDBMOVE").
const ROW_SEED: u64 = 0x5244_424D_4F56_4500;

struct Args {
    command: String,
    flags: BTreeMap<String, Vec<String>>,
    switches: Vec<String>,
}

impl Args {
    fn parse() -> std::result::Result<Args, String> {
        let mut it = std::env::args().skip(1);
        let command = it.next().ok_or_else(usage)?;
        let mut flags: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut switches = Vec::new();
        while let Some(a) = it.next() {
            let Some(name) = a.strip_prefix("--") else {
                return Err(format!("unexpected argument {a:?}\n{}", usage()));
            };
            if matches!(name, "fenced" | "online" | "force" | "accept-any" | "apply" | "frontend-only" | "snapshot" | "clone") {
                switches.push(name.to_string());
            } else {
                let v = it.next().ok_or_else(|| format!("--{name} needs a value"))?;
                flags.entry(name.to_string()).or_default().push(v);
            }
        }
        Ok(Args { command, flags, switches })
    }

    fn one(&self, name: &str) -> std::result::Result<&str, String> {
        self.opt(name).ok_or_else(|| format!("--{name} is required"))
    }

    fn opt(&self, name: &str) -> Option<&str> {
        self.flags.get(name).and_then(|v| v.last()).map(String::as_str)
    }

    fn has(&self, name: &str) -> bool {
        self.switches.iter().any(|s| s == name)
    }
}

fn usage() -> String {
    "usage: rdb-shard init|show|move-tenant|rollback|retire|rebalance|ddl --map MAP … (see the source header)".to_string()
}

fn main() -> ExitCode {
    let args = match Args::parse() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rdb-shard: no runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(&args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rdb-shard: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: &Args) -> std::result::Result<(), String> {
    let options = options(args)?;
    let mut native = BTreeMap::new();
    for spec in args.flags.get("native").into_iter().flatten() {
        let (id, addr) = spec.split_once('=').ok_or_else(|| format!("--native {spec:?}: write ID=HOST:PORT"))?;
        let id: ShardId = id.trim().parse().map_err(|_| format!("--native {spec:?}: {id:?} is not a shard id"))?;
        native.insert(id, addr.trim().to_string());
    }
    *NATIVE.lock().unwrap_or_else(|e| e.into_inner()) = native;
    match args.command.as_str() {
        "init" => init(&read_map(args.one("map")?)?, &options).await,
        "show" => show(&read_map(args.one("map")?)?, &options).await,
        "move-tenant" => move_tenant(args, &options).await,
        "rollback" => rollback(args, &options).await,
        "retire" => retire(args, &options).await,
        "resume" => resume(args, &options).await,
        "rebalance" if args.opt("every").is_some() => rebalance_forever(args, &options).await,
        "rebalance" => rebalance(args, &options).await,
        // For a test to ask whether this build injects failures.
        #[cfg(feature = "fault_points")]
        "fault-points" => {
            println!("on");
            Ok(())
        }
        "split" => split(args, &options).await,
        "ddl" => cluster_ddl(args, &options).await,
        "keygen" => keygen(args),
        "resolve" => resolve(args, &options).await,
        "backup" => cluster_backup(args, &options).await,
        "restore" => cluster_restore(args, &options).await,
        "marks" => list_marks(args, &options).await,
        "drop-mark" => drop_mark(args, &options).await,
        "exec" => exec_each(args, &options).await,
        "sign" => {
            let path = args.one("map")?;
            let map = read_map(path)?;
            if authority_key(args)?.is_none() {
                return Err("sign needs --key FILE".to_string());
            }
            write_signed(args, path, &map)?;
            println!("{path}.sig written for map epoch {}", map.epoch());
            Ok(())
        }
        other => Err(format!("unknown command {other:?}\n{}", usage())),
    }
}

fn options(args: &Args) -> std::result::Result<Options, String> {
    let mut o = Options::default();
    if let Some(user) = args.opt("user") {
        let password = std::env::var("RDB_PASSWORD").map_err(|_| "--user needs RDB_PASSWORD set".to_string())?;
        o.login = rasterizeddb_client::Login::password(user, password);
    }
    if let Some(db) = args.opt("database") {
        o.database = Some(db.to_string());
    }
    if let Some(ca) = args.opt("ca") {
        o.trust = rasterizeddb_client::load_ca(ca).map_err(|e| e.to_string())?;
    } else if let Some(pin) = args.opt("pin") {
        o.trust = rasterizeddb_client::pin(&[pin]).map_err(|e| e.to_string())?;
    }
    o.migrations = None;
    o.auto_migrate = rasterizeddb_client::orm::AutoMigrate::Off;
    Ok(o)
}

fn read_map(path: &str) -> std::result::Result<ShardMap, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    ShardMap::from_text(&text).map_err(|e| format!("{path}: {e}"))
}

fn write_map(path: &str, map: &ShardMap) -> std::result::Result<(), String> {
    let tmp = format!("{path}.tmp");
    std::fs::write(&tmp, map.to_text()).map_err(|e| format!("{tmp}: {e}"))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("{path}: {e}"))
}

/// An authority's key pair: ML-DSA-65 (FIPS 204), what `keygen` makes, or
/// Ed25519, what it made before.
enum AuthorityKey {
    MlDsa65(aws_lc_rs::signature::PqdsaKeyPair),
    Ed25519(aws_lc_rs::signature::Ed25519KeyPair),
}

impl AuthorityKey {
    fn from_pkcs8(der: &[u8]) -> Option<AuthorityKey> {
        use aws_lc_rs::signature::{Ed25519KeyPair, ML_DSA_65_SIGNING, PqdsaKeyPair};
        if let Ok(k) = PqdsaKeyPair::from_pkcs8(&ML_DSA_65_SIGNING, der) {
            return Some(AuthorityKey::MlDsa65(k));
        }
        Ed25519KeyPair::from_pkcs8(der).ok().map(AuthorityKey::Ed25519)
    }

    fn sign(&self, msg: &[u8]) -> std::result::Result<Vec<u8>, String> {
        match self {
            AuthorityKey::MlDsa65(k) => {
                let mut sig = vec![0u8; aws_lc_rs::signature::ML_DSA_65_SIGNING.signature_len()];
                let n = k.sign(msg, &mut sig).map_err(|_| "ML-DSA-65 signing failed".to_string())?;
                sig.truncate(n);
                Ok(sig)
            }
            AuthorityKey::Ed25519(k) => Ok(k.sign(msg).as_ref().to_vec()),
        }
    }

    fn public(&self) -> Vec<u8> {
        use aws_lc_rs::signature::KeyPair;
        match self {
            AuthorityKey::MlDsa65(k) => k.public_key().as_ref().to_vec(),
            AuthorityKey::Ed25519(k) => k.public_key().as_ref().to_vec(),
        }
    }
}

/// The authority's key pair from `--sign-key FILE` (PKCS#8, hex), if given;
/// or from `--key FILE`, except in `move-tenant`, where `--key` is the
/// tenant's value (read as a key file, it failed every engine move after
/// the copy, before the hand-off).
fn authority_key(args: &Args) -> std::result::Result<Option<AuthorityKey>, String> {
    let path = match args.opt("sign-key") {
        Some(p) => p,
        None if args.command == "move-tenant" => return Ok(None),
        None => match args.opt("key") {
            Some(p) => p,
            None => return Ok(None),
        },
    };
    let hex = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    let der = unhex(hex.trim()).ok_or_else(|| format!("{path}: not a hex PKCS#8 key"))?;
    AuthorityKey::from_pkcs8(&der)
        .map(Some)
        .ok_or_else(|| format!("{path}: not an ML-DSA-65 or Ed25519 PKCS#8 key"))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok()).collect()
}

/// Writes `map` to `path`, and with `--key` its signature to `path.sig`;
/// returns the signature (hex) for `SHARD MAP INSTALL`.
fn write_signed(args: &Args, path: &str, map: &ShardMap) -> std::result::Result<Option<String>, String> {
    write_map(path, map)?;
    let Some(key) = authority_key(args)? else {
        return Ok(None);
    };
    let sig = hex(&key.sign(&map.to_binary())?);
    let sig_path = format!("{path}.sig");
    let tmp = format!("{sig_path}.tmp");
    std::fs::write(&tmp, format!("{sig}\n")).map_err(|e| format!("{tmp}: {e}"))?;
    std::fs::rename(&tmp, &sig_path).map_err(|e| format!("{sig_path}: {e}"))?;
    Ok(Some(sig))
}

/// `keygen --key FILE [--algorithm mldsa65|ed25519]`: a new authority key
/// pair, ML-DSA-65 unless asked otherwise (Ed25519 only for shards that
/// predate ML-DSA, which refuse a longer key). The public half is printed
/// and written to `FILE.pub`, for every shard's `--authority-key`.
fn keygen(args: &Args) -> std::result::Result<(), String> {
    let path = args.one("key")?;
    if std::path::Path::new(path).exists() {
        return Err(format!("{path} exists: refusing to replace an authority key"));
    }
    let pkcs8: Vec<u8> = match args.opt("algorithm").unwrap_or("mldsa65") {
        "mldsa65" | "ml-dsa-65" => aws_lc_rs::signature::PqdsaKeyPair::generate(&aws_lc_rs::signature::ML_DSA_65_SIGNING)
            .and_then(|k| k.to_pkcs8v1())
            .map(|d| d.as_ref().to_vec())
            .map_err(|_| "key generation failed".to_string())?,
        "ed25519" => {
            let rng = aws_lc_rs::rand::SystemRandom::new();
            aws_lc_rs::signature::Ed25519KeyPair::generate_pkcs8(&rng)
                .map(|d| d.as_ref().to_vec())
                .map_err(|_| "key generation failed".to_string())?
        }
        other => return Err(format!("--algorithm {other:?}: mldsa65 or ed25519")),
    };
    let pair = AuthorityKey::from_pkcs8(&pkcs8).ok_or("key generation failed")?;
    let text = format!("{}\n", hex(&pkcs8));
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| format!("{path}: {e}"))?;
        f.write_all(text.as_bytes()).map_err(|e| format!("{path}: {e}"))?;
    }
    #[cfg(not(unix))]
    std::fs::write(path, text.as_bytes()).map_err(|e| format!("{path}: {e}"))?;
    let public = hex(&pair.public());
    let public_path = format!("{path}.pub");
    std::fs::write(&public_path, format!("{public}\n")).map_err(|e| format!("{public_path}: {e}"))?;
    let algorithm = match pair {
        AuthorityKey::MlDsa65(_) => "ML-DSA-65",
        AuthorityKey::Ed25519(_) => "Ed25519",
    };
    println!(
        "{algorithm} authority key written to {path}, its public half to {public_path}; start every shard with \
         --authority-key {public_path} (or the hex: {public})"
    );
    Ok(())
}

/// `--native ID=HOST:PORT`: where shard ID's native endpoint is, when the
/// map's address is its rshard listener (the gateways' mTLS link), which
/// this tool does not speak.
static NATIVE: std::sync::Mutex<BTreeMap<ShardId, String>> = std::sync::Mutex::new(BTreeMap::new());

fn native_addr(id: ShardId, map_addr: &str) -> String {
    NATIVE.lock().unwrap_or_else(|e| e.into_inner()).get(&id).cloned().unwrap_or_else(|| map_addr.to_string())
}

async fn connect(map: &ShardMap, id: ShardId, options: &Options) -> std::result::Result<Client, String> {
    let info = map.shard(id).ok_or_else(|| format!("shard {id} is not in the map"))?;
    let addr = native_addr(id, &info.addr);
    Client::connect(&addr, options.clone()).await.map_err(|e| format!("shard {id} ({addr}): {e}"))
}

async fn init(map: &ShardMap, options: &Options) -> std::result::Result<(), String> {
    for info in map.shards() {
        let c = connect(map, info.id, options).await?;
        if let Some(old) = Identity::read(&c).await.map_err(|e| e.to_string())?
            && (old.cluster_id != map.cluster_id() || old.shard_id != info.id)
        {
            return Err(format!(
                "shard {} ({}) already says it is shard {} of cluster {:032x}: refusing to overwrite",
                info.id, info.addr, old.shard_id, old.cluster_id
            ));
        }
        Identity::of(map, info.id).write(&c).await.map_err(|e| format!("shard {}: {e}", info.id))?;
        println!("shard {} ({}): identity written at epoch {}", info.id, info.addr, map.epoch());
    }
    Ok(())
}

async fn show(map: &ShardMap, options: &Options) -> std::result::Result<(), String> {
    println!(
        "cluster {:032x}  epoch {}  digest {:016x}  {} shards, {} ranges",
        map.cluster_id(),
        map.epoch(),
        map.digest(),
        map.shards().len(),
        map.entries().len()
    );
    for info in map.shards() {
        let blocks: u64 = map.ranges_of(info.id).iter().map(|(lo, hi)| hi - lo).sum();
        let state = match connect(map, info.id, options).await {
            Err(e) => format!("unreachable: {e}"),
            Ok(c) => match Identity::read(&c).await {
                Ok(Some(i)) if i.cluster_id == map.cluster_id() && i.shard_id == info.id => {
                    format!("ok, identity at epoch {}", i.map_epoch)
                }
                Ok(Some(i)) => format!("WRONG identity: shard {} of {:032x}", i.shard_id, i.cluster_id),
                Ok(None) => "no identity row (run init)".to_string(),
                Err(e) => format!("identity unreadable: {e}"),
            },
        };
        println!(
            "shard {:>5}  {:<24} {:>6.2}% of blocks  {}",
            info.id,
            info.addr,
            blocks as f64 * 100.0 / rasterizeddb_client::shard::BLOCKS as f64,
            state
        );
    }
    Ok(())
}

/// The rows a move carries: one tenant's, or every row whose key falls in a
/// range of level-0 blocks.
enum Selection {
    Tenant(Tenant),
    /// Blocks `[lo, hi)`; each table names its key column's type.
    Blocks { lo: u64, hi: u64 },
}

impl Selection {
    /// The `WHERE` naming the moved rows of a table keyed by `column` (of
    /// `key_type`, for a block range).
    fn filter(&self, column: &str, key_type: &str) -> std::result::Result<String, String> {
        let col = rasterizeddb_client::quote_ident(column).map_err(|e| e.to_string())?;
        match self {
            Selection::Tenant(t) => {
                let head = format!("{col} = $1");
                t.with_param(|p| rasterizeddb_client::render_dyn(&head, &[p]))?
                    .map_err(|e| e.to_string())
            }
            Selection::Blocks { lo, hi } => {
                family_of(key_type)?;
                Ok(format!(
                    "rdb_route_block('{key_type}', {col}) >= {lo} AND rdb_route_block('{key_type}', {col}) < {hi}"
                ))
            }
        }
    }
}

/// The tenant a move names.
#[derive(Clone)]
struct Tenant {
    family: ShardFamily,
    text: String,
}

impl Tenant {
    fn key(&self) -> std::result::Result<ShardKey<'static>, String> {
        let k = ShardKey::Text(self.text.clone().into());
        k.coerce(self.family)
            .map(ShardKey::into_owned)
            .ok_or_else(|| format!("{:?} is not a {:?} key", self.text, self.family))
    }

    fn block(&self) -> std::result::Result<u64, String> {
        rasterizeddb_client::shard::block_of_key(&self.key()?, self.family).map_err(|e| e.to_string())
    }

    /// The value as a statement parameter.
    fn with_param<T>(&self, f: impl FnOnce(&dyn ToSql) -> T) -> std::result::Result<T, String> {
        Ok(match self.key()? {
            ShardKey::Int(v) => match i64::try_from(v) {
                Ok(v) => f(&v),
                Err(_) => f(&v),
            },
            ShardKey::Uuid(b) => f(&rasterizeddb_client::Uuid(b)),
            ShardKey::Text(t) => f(&t.into_owned()),
        })
    }
}

fn family_of(s: &str) -> std::result::Result<ShardFamily, String> {
    match s {
        "int" | "integer" | "bigint" => Ok(ShardFamily::Integer),
        "text" | "varchar" => Ok(ShardFamily::Text),
        "uuid" => Ok(ShardFamily::Uuid),
        _ => Err(format!("--key-type {s:?}: write int, text or uuid")),
    }
}

/// The move's record, one `key value` per line.
struct MoveState {
    fields: BTreeMap<String, String>,
    tables: Vec<(String, String)>,
}

impl MoveState {
    fn read(path: &str) -> std::result::Result<MoveState, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        let mut fields = BTreeMap::new();
        let mut tables = Vec::new();
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let (k, v) = line.split_once(' ').ok_or_else(|| format!("{path}: bad line {line:?}"))?;
            if k == "table" {
                let (t, c) = v.split_once(':').ok_or_else(|| format!("{path}: bad table {v:?}"))?;
                tables.push((t.to_string(), c.to_string()));
            } else {
                fields.insert(k.to_string(), v.to_string());
            }
        }
        Ok(MoveState { fields, tables })
    }

    fn write(&self, path: &str) -> std::result::Result<(), String> {
        let mut out = String::new();
        for (k, v) in &self.fields {
            out.push_str(&format!("{k} {v}\n"));
        }
        for (t, c) in &self.tables {
            out.push_str(&format!("table {t}:{c}\n"));
        }
        let tmp = format!("{path}.tmp");
        std::fs::write(&tmp, out).map_err(|e| format!("{tmp}: {e}"))?;
        std::fs::rename(&tmp, path).map_err(|e| format!("{path}: {e}"))
    }

    fn get(&self, k: &str) -> std::result::Result<&str, String> {
        self.fields.get(k).map(String::as_str).ok_or_else(|| format!("the move state has no {k}"))
    }

    /// What the move carried, and the blocks it handed off.
    fn selection(&self) -> std::result::Result<(Selection, u64, u64), String> {
        if self.fields.get("kind").map(String::as_str) == Some("range") {
            let lo = parse_block(self.get("lo")?)?;
            let hi = parse_block(self.get("hi")?)?;
            return Ok((Selection::Blocks { lo, hi }, lo, hi));
        }
        let t = self.tenant()?;
        let block = t.block()?;
        Ok((Selection::Tenant(t), block, block + 1))
    }

    /// A table's key type, for a range move (`table T:C:TYPE`).
    fn split_column(column: &str) -> (&str, &str) {
        column.split_once(':').unwrap_or((column, ""))
    }

    fn tenant(&self) -> std::result::Result<Tenant, String> {
        Ok(Tenant {
            family: family_of(self.get("key_type")?)?,
            text: self.get("key")?.to_string(),
        })
    }

    fn shard(&self, k: &str) -> std::result::Result<ShardId, String> {
        self.get(k)?.parse().map_err(|_| format!("the move state's {k} is not a shard id"))
    }
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn tables(args: &Args) -> std::result::Result<Vec<(String, String)>, String> {
    let list = args.flags.get("table").ok_or("--table TABLE:COLUMN is required (once per sharded table)")?;
    list.iter()
        .map(|t| {
            let (table, column) = t.split_once(':').ok_or_else(|| format!("--table {t:?}: write TABLE:COLUMN"))?;
            rasterizeddb_client::quote_ident(table).map_err(|e| e.to_string())?;
            rasterizeddb_client::quote_ident(column).map_err(|e| e.to_string())?;
            Ok((table.to_string(), column.to_string()))
        })
        .collect()
}

/// A table's columns, in order.
async fn columns(c: &Client, table: &str) -> Result<Vec<String>> {
    let names: Vec<(String,)> = c
        .fetch_all(
            "SELECT column_name FROM information_schema.columns WHERE table_name = $1 ORDER BY ordinal_position",
            &[&table],
        )
        .await?;
    if names.is_empty() {
        return Err(Error::Param(format!("table {table} has no columns (does it exist?)")));
    }
    Ok(names.into_iter().map(|(n,)| n).collect())
}

/// `SELECT cols FROM table WHERE <the selection>`.
fn select_sql(table: &str, cols: &[String], filter: &str) -> std::result::Result<String, String> {
    let list = cols
        .iter()
        .map(|c| rasterizeddb_client::quote_ident(c))
        .collect::<Result<Vec<_>>>()
        .map_err(|e| e.to_string())?
        .join(", ");
    Ok(format!(
        "SELECT {list} FROM {} WHERE {filter}",
        rasterizeddb_client::quote_ident(table).map_err(|e| e.to_string())?
    ))
}

fn delete_sql(table: &str, filter: &str) -> std::result::Result<String, String> {
    Ok(format!(
        "DELETE FROM {} WHERE {filter}",
        rasterizeddb_client::quote_ident(table).map_err(|e| e.to_string())?
    ))
}

/// Copies one table's selected rows from `snapshot` (on shard `from`) into
/// `dst` (shard `to`) and verifies them; the row count copied.
async fn copy_table(
    snapshot: &rasterizeddb_client::Transaction,
    src: &Client,
    dst: &Client,
    (from, to): (ShardId, ShardId),
    table: &str,
    filter: &str,
) -> std::result::Result<u64, String> {
    let cols = columns(src, table).await.map_err(|e| format!("{table}: {e}"))?;
    let sql = select_sql(table, &cols, filter)?;
    let existing = dst.run(&sql).await.map_err(|e| format!("{table} on shard {to}: {e}"))?;
    if !existing.is_empty() {
        return Err(format!(
            "shard {to} already holds {} {table} rows of what is being moved: clean it first",
            existing.len()
        ));
    }
    let rows = snapshot.run(&sql).await.map_err(|e| format!("{table} on shard {from}: {e}"))?;
    let want = digest(&rows, cols.len()).map_err(|e| e.to_string())?;
    let head = format!(
        "INSERT INTO {} ({}) VALUES ",
        rasterizeddb_client::quote_ident(table).map_err(|e| e.to_string())?,
        cols.iter()
            .map(|c| rasterizeddb_client::quote_ident(c))
            .collect::<Result<Vec<_>>>()
            .map_err(|e| e.to_string())?
            .join(", ")
    );
    let all: Vec<Vec<Value>> = rows
        .iter()
        .map(|r| (0..cols.len()).map(|i| r.get::<Value>(i)).collect::<Result<Vec<_>>>())
        .collect::<Result<_>>()
        .map_err(|e| e.to_string())?;
    for tx_rows in all.chunks(COPY_TX_ROWS) {
        let tx = dst.begin().await.map_err(|e| e.to_string())?;
        for stmt_rows in tx_rows.chunks(COPY_STATEMENT_ROWS) {
            let mut sql = head.clone();
            for (n, row) in stmt_rows.iter().enumerate() {
                if n > 0 {
                    sql.push_str(", ");
                }
                let placeholders: Vec<String> = (1..=row.len()).map(|i| format!("${i}")).collect();
                let params: Vec<&dyn ToSql> = row.iter().map(|v| v as &dyn ToSql).collect();
                let tuple = rasterizeddb_client::render_dyn(&format!("({})", placeholders.join(", ")), &params)
                    .map_err(|e| e.to_string())?;
                sql.push_str(&tuple);
            }
            tx.run(&sql).await.map_err(|e| format!("{table} into shard {to}: {e}"))?;
        }
        tx.commit().await.map_err(|e| e.to_string())?;
    }
    // Verify: the destination's rows, read back, against the snapshot's.
    let back = dst.run(&sql).await.map_err(|e| e.to_string())?;
    let got = digest(&back, cols.len()).map_err(|e| e.to_string())?;
    if got != want {
        return Err(format!(
            "{table}: the copy does not verify (source {} rows, digest {:016x}; destination {} rows, \
             digest {:016x}). Nothing was handed off; delete the destination's copied rows and retry",
            want.0, want.1, got.0, got.1
        ));
    }
    Ok(want.0)
}

/// `(rows, Σ xxh64(row) mod 2⁶⁴)` over rows decoded as values.
fn digest(rows: &rasterizeddb_client::Rows, width: usize) -> Result<(u64, u64)> {
    let mut sum = 0u64;
    for row in rows.iter() {
        let mut canon = String::new();
        for i in 0..width {
            let v: Value = row.get(i)?;
            canon.push_str(&format!("{v:?}\u{1f}"));
        }
        sum = sum.wrapping_add(rasterizeddb_router::xxh64::xxh64(canon.as_bytes(), ROW_SEED));
    }
    Ok((rows.len() as u64, sum))
}

async fn move_tenant(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let out = args.one("out")?;
    let state_path = args.one("state")?;
    if std::path::Path::new(state_path).exists() {
        if MoveState::read(state_path)?.get("status")? == HANDING_OFF {
            let next = resume_hand_off(state_path, options).await?;
            write_map(out, &next)?;
            println!("finished the hand-off recorded in {state_path}: map epoch {} on every shard, written to {out}", next.epoch());
            return Ok(());
        }
        return Err(format!("{state_path} exists: a move is already recorded there"));
    }
    let tenant = Tenant {
        family: family_of(args.one("key-type")?)?,
        text: args.one("key")?.to_string(),
    };
    let to: ShardId = args.one("to")?.parse().map_err(|_| "--to takes a shard id".to_string())?;
    if map.shard(to).is_none() {
        return Err(format!("shard {to} is not in the map"));
    }
    let tables = tables(args)?;
    let block = tenant.block()?;
    let from = map.shard_of_block(block);
    if from == to {
        return Err(format!("the tenant is already on shard {to}"));
    }
    let src = connect(&map, from, options).await?;
    let dst = connect(&map, to, options).await?;
    // Both shards must be who the map says, at this map.
    for (id, c) in [(from, &src), (to, &dst)] {
        match Identity::read(c).await.map_err(|e| e.to_string())? {
            Some(i) if i.cluster_id == map.cluster_id() && i.shard_id == id && i.map_epoch <= map.epoch() => {}
            other => return Err(format!("shard {id}'s identity does not match the map: {other:?}")),
        }
    }
    let value = match tenant.family {
        ShardFamily::Text | ShardFamily::Uuid => format!("'{}'", tenant.text.replace('\'', "''")),
        ShardFamily::Integer => tenant.text.clone(),
    };
    let names: Vec<(String, String)> =
        tables.iter().map(|(t, c)| (t.clone(), format!("ALTER TABLE {t} ISOLATE KEY ({c} = {value})"))).collect();
    preflight(&src, &dst, (from, to), (block, block + 1), &names).await?;
    let selection = Selection::Tenant(tenant);
    let filters: Vec<(String, String)> = tables
        .iter()
        .map(|(t, c)| Ok((t.clone(), selection.filter(c, "")?)))
        .collect::<std::result::Result<_, String>>()?;
    let Selection::Tenant(tenant) = selection else { unreachable!() };
    let engine = match begin_move(args, &src, &dst, &filters, block, block + 1).await {
        Ok(engine) => engine,
        Err(e) => return Err(undo_move(is_shard(&src).await && is_shard(&dst).await, &src, &dst, (from, to), block, block + 1, &filters, e).await),
    };
    // Copy each table at one snapshot of the source.
    let copy = async {
        let snapshot = src
            .begin_with(TransactionOptions {
                isolation: Some(Isolation::RepeatableRead),
                read_only: true,
                ..Default::default()
            })
            .await
            .map_err(|e| e.to_string())?;
        let mut copied = Vec::new();
        for ((table, column), (_, filter)) in tables.iter().zip(&filters) {
            let n = copy_table(&snapshot, &src, &dst, (from, to), table, filter).await?;
            println!("{table}: {n} rows copied and verified");
            copied.push((table.clone(), column.clone()));
            fail_point("after-table", table)?;
        }
        snapshot.rollback().await.map_err(|e| e.to_string())?;
        if args.has("online") {
            online_tail(&src, &dst, &filters, block, block + 1).await?;
        }
        Ok::<_, String>(copied)
    };
    let copied = match copy.await {
        Ok(copied) => copied,
        Err(e) => return Err(undo_move(engine, &src, &dst, (from, to), block, block + 1, &filters, e).await),
    };
    // Hand off: the tenant's block on the destination, one epoch up.
    let next = map.reassign(block, block + 1, to)?;
    let mut state = MoveState {
        fields: BTreeMap::from([
            ("key".to_string(), tenant.text.clone()),
            ("key_type".to_string(), format!("{:?}", tenant.family).to_ascii_lowercase()),
            ("from".to_string(), from.to_string()),
            ("to".to_string(), to.to_string()),
            ("block".to_string(), format!("{block:#x}")),
            ("epoch".to_string(), next.epoch().to_string()),
            ("moved_at".to_string(), now_secs().to_string()),
            ("status".to_string(), if engine { HANDING_OFF } else { "moved" }.to_string()),
        ]),
        tables: copied,
    };
    if engine {
        write_signed(args, &handoff_map(state_path), &next)?;
    }
    state.write(state_path)?;
    for (id, c) in [(from, &src), (to, &dst)] {
        Identity::of(&next, id).write(c).await.map_err(|e| format!("shard {id}: {e}"))?;
    }
    let sig = write_signed(args, out, &next)?;
    if engine {
        hand_off(&next, sig.as_deref(), options, (from, to), block, block + 1).await.map_err(|e| unfinished(&e, state_path))?;
        state.fields.insert("status".to_string(), "moved".to_string());
        state.write(state_path)?;
        println!(
            "moved to shard {to}; map epoch {} installed on both shards and written to {out}. Reload every router \
             and gateway; the source's rows stay unread until it is restarted or retired.",
            next.epoch()
        );
    } else {
        println!(
            "moved to shard {to}; map epoch {} written to {out}. Reload every router, then lift the fence. \
             The source rows stay until `rdb-shard retire`.",
            next.epoch()
        );
    }
    Ok(())
}

async fn rollback(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let out = args.one("out")?;
    let state_path = args.one("state")?;
    let mut state = MoveState::read(state_path)?;
    if state.get("status")? != "moved" {
        return Err(format!("the move is {}: only a moved, unretired tenant rolls back", state.get("status")?));
    }
    let (selection, lo, hi) = state.selection()?;
    let (from, to) = (state.shard("from")?, state.shard("to")?);
    if map.shard_of_block(lo) != to || map.shard_of_block(hi - 1) != to {
        return Err(format!("the map does not have the moved rows on shard {to}: roll back from the map the move wrote"));
    }
    let back = map.reassign(lo, hi, from)?;
    let src = connect(&map, from, options).await?;
    let dst = connect(&map, to, options).await?;
    if is_shard(&src).await {
        return Err(format!(
            "on shards the source gave its span up when the move finished: move the rows back instead \
             (rdb-shard move-tenant or rebalance onto shard {from})"
        ));
    }
    for (id, c) in [(from, &src), (to, &dst)] {
        Identity::of(&back, id).write(c).await.map_err(|e| format!("shard {id}: {e}"))?;
    }
    write_signed(args, out, &back)?;
    for (table, column) in &state.tables {
        let (column, key_type) = MoveState::split_column(column);
        let n = dst
            .run(&delete_sql(table, &selection.filter(column, key_type)?)?)
            .await
            .map_err(|e| format!("{table} on shard {to}: {e}"))?
            .rows_affected()
            .unwrap_or(0);
        println!("{table}: {n} copied rows removed from shard {to}");
    }
    state.fields.insert("status".to_string(), "rolled_back".to_string());
    state.write(state_path)?;
    println!("the moved rows are back on shard {from}; map epoch {} written to {out}. Reload every router.", back.epoch());
    Ok(())
}

async fn retire(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let state_path = args.one("state")?;
    let mut state = MoveState::read(state_path)?;
    if state.get("status")? != "moved" {
        return Err(format!("the move is {}: nothing to retire", state.get("status")?));
    }
    let hours: u64 = args.opt("retention-hours").unwrap_or("24").parse().map_err(|_| "--retention-hours takes a number")?;
    let moved_at: u64 = state.get("moved_at")?.parse().map_err(|_| "the move state's moved_at is not a time")?;
    let age = now_secs().saturating_sub(moved_at);
    if age < hours * 3600 && !args.has("force") {
        return Err(format!(
            "the move is {}h old, inside its {hours}h retention: wait, or say --force",
            age / 3600
        ));
    }
    let (selection, lo, hi) = state.selection()?;
    let (from, to) = (state.shard("from")?, state.shard("to")?);
    if map.shard_of_block(lo) != to || map.shard_of_block(hi - 1) != to {
        return Err(format!("the map does not have the moved rows on shard {to}: refusing to delete their source"));
    }
    let src = connect(&map, from, options).await?;
    for (table, column) in &state.tables {
        let (column, key_type) = MoveState::split_column(column);
        let n = src
            .run(&delete_sql(table, &selection.filter(column, key_type)?)?)
            .await
            .map_err(|e| format!("{table} on shard {from}: {e}"))?
            .rows_affected()
            .unwrap_or(0);
        println!("{table}: {n} source rows removed from shard {from}");
    }
    state.fields.insert("status".to_string(), "retired".to_string());
    state.write(state_path)?;
    Ok(())
}

fn parse_block(s: &str) -> std::result::Result<u64, String> {
    match s.strip_prefix("0x") {
        Some(h) => u64::from_str_radix(h, 16),
        None => s.parse(),
    }
    .map_err(|_| format!("{s:?} is not a block number"))
}

/// `rebalance` (module docs).
async fn rebalance(args: &Args, options: &Options) -> std::result::Result<(), String> {
    use rasterizeddb_router::balance::{self, BalanceConfig, PartitionReport};
    let map = read_map(args.one("map")?)?;
    let mut cfg = BalanceConfig::default();
    if let Some(t) = args.opt("tolerance") {
        cfg.tolerance = t.parse().map_err(|_| "--tolerance takes a fraction, such as 0.10")?;
    }
    if let Some(m) = args.opt("max-moves") {
        cfg.max_moves = m.parse().map_err(|_| "--max-moves takes a number")?;
    }
    if let Some(b) = args.opt("max-bytes") {
        cfg.max_bytes = b.parse().map_err(|_| "--max-bytes takes a byte count")?;
    }
    for p in args.flags.get("pin").into_iter().flatten() {
        let (lo, hi) = p.split_once(':').ok_or_else(|| format!("--pin {p:?}: write LO:HI blocks"))?;
        cfg.pinned.push((parse_block(lo)?, parse_block(hi)?));
    }
    for x in args.flags.get("exclude").into_iter().flatten() {
        cfg.not_accepting.push(x.parse().map_err(|_| format!("--exclude {x:?}: a shard id"))?);
    }
    // Every shard's load.
    let mut reports = Vec::new();
    for info in map.shards() {
        let c = connect(&map, info.id, options).await?;
        let rows: Vec<(String, i64, String, String, i64, i64, i64)> =
            c.fetch_all("SHOW SHARD LOAD", &[]).await.map_err(|e| format!("shard {}: {e}", info.id))?;
        for (_, _, lo, hi, _, bytes, ops) in rows {
            reports.push(PartitionReport {
                shard: info.id,
                lo: parse_block(&lo)?,
                hi: parse_block(&hi)?,
                bytes: bytes.max(0) as u64,
                ops: ops.max(0) as u64,
            });
        }
    }
    let segments = balance::segments(&map, &reports);
    let plan = balance::plan(&map, &segments, &cfg)?;
    for ((id, before), (_, after)) in plan.before.iter().zip(&plan.after) {
        println!("shard {id:>5}: load {:>6.2}% -> {:>6.2}%", before * 100.0, after * 100.0);
    }
    if plan.balanced {
        println!("balanced: every shard is within {:.0}% of the mean", cfg.tolerance * 100.0);
        return Ok(());
    }
    for mv in &plan.moves {
        println!("move blocks [{:#x}, {:#x}) from shard {} to shard {} ({} bytes)", mv.lo, mv.hi, mv.from, mv.to, mv.bytes);
    }
    for (lo, hi, at) in &plan.splits {
        println!("split [{lo:#x}, {hi:#x}) at {at:#x} before a later round can move part of it");
    }
    if !args.has("apply") {
        println!("(plan only; --apply --fenced runs it)");
        return Ok(());
    }
    apply_moves(args, options, &map, &plan.moves).await
}

/// `split` (B6.2): a hot shard's range split onto a new shard. The new
/// node, already running as a shard, joins the map one epoch up; then the
/// upper half of the range (or from `--at`) moves there as any move does,
/// online with `--online`.
async fn split(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let hot: ShardId = args.one("shard")?.parse().map_err(|_| "--shard takes the hot shard's id".to_string())?;
    let new_id: ShardId = args.one("new-id")?.parse().map_err(|_| "--new-id takes a shard id".to_string())?;
    let new_addr = args.one("new-addr")?.to_string();
    // A clone split stopped in its hand-off: the map may name the shard.
    if args.has("clone")
        && let Some(path) = args.opt("state-dir").map(|d| clone_state(d, new_id))
        && MoveState::read(&path).is_ok_and(|s| s.fields.get("status").map(String::as_str) == Some(HANDING_OFF))
    {
        let new_native = args.opt("new-native").map(str::to_string).unwrap_or_else(|| native_addr(new_id, &new_addr));
        NATIVE.lock().unwrap_or_else(|e| e.into_inner()).insert(new_id, new_native);
        let next = resume_hand_off(&path, options).await?;
        write_map(args.one("out")?, &next)?;
        println!("the split's hand-off is finished: map epoch {} written to {}", next.epoch(), args.one("out")?);
        return Ok(());
    }
    if map.shard(new_id).is_some() {
        return Err(format!("shard {new_id} is in the map already"));
    }
    // The hot shard's largest range, split in half unless --at says where.
    let (lo, hi) = map
        .ranges_of(hot)
        .into_iter()
        .max_by_key(|(lo, hi)| hi - lo)
        .ok_or_else(|| format!("shard {hot} owns no range"))?;
    let at = match args.opt("at") {
        Some(a) => parse_block(a)?,
        None => lo + (hi - lo) / 2,
    };
    if at <= lo || at >= hi {
        return Err(format!("--at {at:#x} is not inside shard {hot}'s range [{lo:#x}, {hi:#x})"));
    }
    let grown = map.with_shard(rasterizeddb_router::shard_map::ShardInfo { id: new_id, addr: new_addr.clone(), standbys: Vec::new() })?;
    // `--new-native`: the new shard's native endpoint, when `--new-addr` (its
    // map address) is its rshard listener.
    let new_native = args.opt("new-native").map(str::to_string).unwrap_or_else(|| native_addr(new_id, &new_addr));
    // Every later connection to the new shard goes there too.
    NATIVE.lock().unwrap_or_else(|e| e.into_inner()).insert(new_id, new_native.clone());
    let dst = Client::connect(&new_native, options.clone()).await.map_err(|e| format!("the new shard {new_native}: {e}"))?;
    if !is_shard(&dst).await {
        return Err(format!("{new_addr} is not running as a shard (start it with --role shard)"));
    }
    if args.has("clone") {
        return split_by_clone(args, options, &map, &grown, (hot, new_id), (at, hi), &new_native).await;
    }
    Identity::of(&grown, new_id).write(&dst).await.map_err(|e| format!("shard {new_id}: {e}"))?;
    // Every shard learns of the new one before any range moves to it.
    let text = grown.to_text().replace('\'', "''");
    let sig = write_signed(args, &format!("{}.grown", args.one("out")?), &grown)?;
    let signed = sig.as_deref().map(|s| format!(" SIGNATURE '{s}'")).unwrap_or_default();
    for info in grown.shards() {
        let c = connect(&grown, info.id, options).await?;
        c.run(&format!("SHARD MAP INSTALL '{text}'{signed}")).await.map_err(|e| format!("shard {}: installing the grown map: {e}", info.id))?;
    }
    println!("shard {new_id} ({new_addr}) joined at map epoch {}; moving [{at:#x}, {hi:#x}) to it", grown.epoch());
    let mv = rasterizeddb_router::balance::Move { lo: at, hi, from: hot, to: new_id, bytes: 0 };
    apply_moves(args, options, &grown, &[mv]).await
}

/// Where a clone split's hand-off is recorded.
fn clone_state(dir: &str, new_id: ShardId) -> String {
    format!("{dir}/clone-{new_id}.state")
}

/// `SHOW SHARD SPLIT`: side, state, shard, lo, hi, id.
type SplitRow = (String, String, i64, Option<String>, Option<String>, Option<String>);
/// `SHOW SHARD MEMBERS`: id, role, self, address, matched, last index.
type MemberRow = (i64, String, bool, Option<String>, Option<i64>, i64);

async fn split_side(c: &Client, side: &str) -> std::result::Result<Option<SplitRow>, String> {
    let rows: Vec<SplitRow> = c.fetch_all("SHOW SHARD SPLIT", &[]).await.map_err(|e| format!("SHOW SHARD SPLIT: {e}"))?;
    Ok(rows.into_iter().find(|r| r.0 == side))
}

/// A connection to shard `id` of `map` in each of its databases: spans are
/// given up a database at a time.
async fn each_database(map: &ShardMap, id: ShardId, options: &Options) -> std::result::Result<Vec<(String, Client)>, String> {
    let c = connect(map, id, options).await?;
    let rows = c.run("SHOW DATABASES").await.map_err(|e| format!("shard {id}: SHOW DATABASES: {e}"))?;
    let mut out = Vec::new();
    for r in rows.iter() {
        let name: String = r.get(0).map_err(|e| e.to_string())?;
        let mut o = options.clone();
        o.database = Some(name.clone());
        out.push((name, connect(map, id, &o).await?));
    }
    Ok(out)
}

/// `split --clone` (sharding.md §18; module docs).
async fn split_by_clone(
    args: &Args,
    options: &Options,
    map: &ShardMap,
    grown: &ShardMap,
    (hot, new_id): (ShardId, ShardId),
    (lo, hi): (u64, u64),
    new_native: &str,
) -> std::result::Result<(), String> {
    let out = args.one("out")?;
    let dir = args.one("state-dir")?;
    let wait: u64 = args.opt("wait").unwrap_or("3600").parse().map_err(|_| "--wait takes seconds".to_string())?;
    std::fs::create_dir_all(dir).map_err(|e| format!("{dir}: {e}"))?;
    let src = connect(map, hot, options).await?;
    let dst = Client::connect(new_native, options.clone()).await.map_err(|e| format!("the new shard {new_native}: {e}"))?;
    let me: Vec<MemberRow> = dst.fetch_all("SHOW SHARD MEMBERS", &[]).await.map_err(|e| format!("shard {new_id}: {e}"))?;
    let member = me.iter().find(|m| m.2).map(|m| m.0).ok_or_else(|| {
        format!("shard {new_id} runs no Raft group: start it with --raft-id, --raft-join <shard {hot}'s members> and --raft-clone")
    })?;
    if src.fetch_all::<MemberRow>("SHOW SHARD MEMBERS", &[]).await.map_err(|e| format!("shard {hot}: {e}"))?.is_empty() {
        return Err(format!("shard {hot} runs no Raft group (--raft-id), which a clone is taken through; split it with --online"));
    }
    // What the last step refuses, before the first: a partition across an
    // edge of the blocks, in any database.
    for (database, c) in each_database(map, hot, options).await? {
        for table in partitioned_names(&c).await.map_err(|e| format!("database {database}: {e}"))? {
            straddles(&c, &table, (lo, hi)).await.map_err(|e| format!("database {database}: {e}"))?;
        }
    }
    let state = split_side(&dst, "clone").await?.ok_or_else(|| {
        format!("shard {new_id} is no clone (start it, on an empty directory, with --raft-join and --raft-clone)")
    })?;
    if state.2 != new_id as i64 {
        return Err(format!("the new node is to become shard {}, not {new_id}", state.2));
    }
    let undo = async |e: String| -> String {
        let mut left = Vec::new();
        for sql in [format!("SHARD UNFENCE RANGE {lo:#x} {hi:#x}"), "SHARD UNFENCE REFERENCE TABLES".to_string()] {
            if let Err(e) = src.run(&sql).await {
                left.push(format!("shard {hot} may still refuse writes there: {sql} on its leader ({e})"));
            }
        }
        if left.is_empty() {
            format!("{e}. Shard {hot} takes writes again and nothing moved. If the clone split off already it cannot be used: empty its directory and start over")
        } else {
            format!("{e}. The split was undone only in part: {}", left.join("; "))
        }
    };
    let fenced_at;
    if state.1 == "copying" {
        let raft = args.one("new-raft")?;
        src.run(&format!("SHARD MEMBER ADD {member} AT '{}'", raft.replace('\'', "''")))
            .await
            .map_err(|e| format!("shard {hot}: adding the clone to its Raft group: {e}"))?;
        println!("shard {hot}: member {member} ({raft}) copies it");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(wait);
        let mut said = None;
        loop {
            let members: Vec<MemberRow> = src.fetch_all("SHOW SHARD MEMBERS", &[]).await.map_err(|e| format!("shard {hot}: {e}"))?;
            let at = members.iter().find(|m| m.0 == member).ok_or_else(|| format!("shard {hot}: member {member} is gone from its group"))?;
            let Some(matched) = at.4 else {
                return Err(format!("shard {hot}: the node connected to no longer leads its group; run this again with the leader's address"));
            };
            // Close enough that what is left passes under the fence at once.
            if matched > 0 && matched + 64 >= at.5 {
                break;
            }
            if said != Some(matched) {
                println!("the clone holds {matched} of {} entries", at.5);
                said = Some(matched);
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!(
                    "the clone had not caught up after {wait}s; it goes on copying, so run this again, or \
                     `SHARD MEMBER REMOVE {member}` on shard {hot} and stop it"
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        fenced_at = std::time::Instant::now();
        let id = format!("{:x}-{:x}", now_secs(), std::process::id());
        let fence = async {
            for sql in [format!("SHARD FENCE RANGE {lo:#x} {hi:#x}"), "SHARD FENCE REFERENCE TABLES".to_string()] {
                src.run(&sql).await.map_err(|e| format!("fencing shard {hot}: {e}"))?;
            }
            drain_writers(&src).await?;
            src.run(&format!("SHARD SPLIT RANGE {lo:#x} {hi:#x} TO {new_id} AS '{id}'"))
                .await
                .map_err(|e| format!("the Split entry on shard {hot}: {e}"))?;
            fail_point("after-split", "source")?;
            // It restarts at the entry, and then elects itself.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
            loop {
                if let Ok(c) = Client::connect(new_native, options.clone()).await
                    && let Ok(Some(s)) = split_side(&c, "clone").await
                    && s.1 == "detached"
                {
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    return Err(format!("shard {new_id} did not come back from the Split entry within 120s; see its log"));
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Ok::<_, String>(())
        };
        if let Err(e) = fence.await {
            return Err(undo(e).await);
        }
    } else {
        fenced_at = std::time::Instant::now();
    }
    // From here on both sides say which split they are of, whoever made it.
    let ready = async {
        let c = Client::connect(new_native, options.clone()).await.map_err(|e| format!("shard {new_id}: {e}"))?;
        let there = split_side(&c, "clone").await?;
        let here = split_side(&src, "source").await?;
        let same = |a: &SplitRow, b: &SplitRow| (a.2, &a.3, &a.4, &a.5) == (b.2, &b.3, &b.4, &b.5);
        if !matches!((&here, &there), (Some(a), Some(b)) if same(a, b)) {
            return Err(format!(
                "shard {new_id} split off from shard {hot} by another split than the one shard {hot} holds its fence for: shard \
                 {hot} has taken writes since, which the clone lacks"
            ));
        }
        let (a, b) = (here.as_ref().and_then(|s| s.3.clone()), here.as_ref().and_then(|s| s.4.clone()));
        if (a.as_deref(), b.as_deref()) != (Some(format!("{lo:#x}").as_str()), Some(format!("{hi:#x}").as_str())) {
            return Err(format!("the split under way is of blocks [{}, {}): pass --at to match", a.unwrap_or_default(), b.unwrap_or_default()));
        }
        // It leads once it has elected itself; a write says so.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while let Err(e) = Identity::of(grown, new_id).write(&c).await {
            if std::time::Instant::now() >= deadline {
                return Err(format!("shard {new_id} takes no writes: {e}"));
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        src.run(&format!("SHARD MEMBER REMOVE {member}")).await.map_err(|e| format!("shard {hot}: removing the clone from its group: {e}"))?;
        same_rows(map, grown, (hot, new_id), (lo, hi), options).await
    };
    if let Err(e) = ready.await {
        return Err(undo(e).await);
    }
    let next = grown.reassign(lo, hi, new_id)?;
    let path = clone_state(dir, new_id);
    let mut state = MoveState {
        fields: BTreeMap::from([
            ("kind".to_string(), "range".to_string()),
            ("clone".to_string(), member.to_string()),
            ("lo".to_string(), format!("{lo:#x}")),
            ("hi".to_string(), format!("{hi:#x}")),
            ("from".to_string(), hot.to_string()),
            ("to".to_string(), new_id.to_string()),
            ("epoch".to_string(), next.epoch().to_string()),
            ("moved_at".to_string(), now_secs().to_string()),
            ("status".to_string(), HANDING_OFF.to_string()),
        ]),
        tables: Vec::new(),
    };
    let sig = write_signed(args, &handoff_map(&path), &next)?;
    state.write(&path)?;
    fail_point("after-state", "clone")?;
    hand_off(&next, sig.as_deref(), options, (hot, new_id), lo, hi).await.map_err(|e| unfinished(&e, &path))?;
    println!("blocks [{lo:#x}, {hi:#x}) were fenced for {} ms", fenced_at.elapsed().as_millis());
    finish_clone(&next, options, (hot, new_id), (lo, hi)).await.map_err(|e| unfinished(&e, &path))?;
    write_signed(args, out, &next)?;
    state.fields.insert("status".to_string(), "moved".to_string());
    state.write(&path)?;
    println!("shard {new_id} split off from shard {hot}; map epoch {} written to {out}. Reload every router.", next.epoch());
    println!("Each side's files of the other's blocks go at its next restart. Give shard {new_id} its own --s3-prefix before its first backup.");
    Ok(())
}

/// Refuses a partition of `table` that crosses an edge of `[lo, hi)`.
async fn straddles(c: &Client, table: &str, (lo, hi): (u64, u64)) -> std::result::Result<(), String> {
    let quoted = rasterizeddb_client::quote_ident(table).map_err(|e| e.to_string())?;
    let parts = c.run(&format!("SHOW PARTITIONS {quoted}")).await.map_err(|e| format!("{table}: {e}"))?;
    for p in parts.iter() {
        let point = |i: usize| -> std::result::Result<u128, String> {
            let v: String = p.get(i).map_err(|e| e.to_string())?;
            u128::from_str_radix(v.trim_start_matches("0x"), 16).map_err(|_| format!("{table}: partition bound {v:?}"))
        };
        let (plo, phi) = (point(1)?, point(2)?);
        if [(lo as u128) << 16, (hi as u128) << 16].iter().any(|&e| plo < e && e < phi) {
            let pid: i64 = p.get(0).map_err(|e| e.to_string())?;
            return Err(format!(
                "{table}'s partition {pid} covers [{plo:#x}, {phi:#x}), across an edge of blocks [{lo:#x}, {hi:#x}): split it first \
                 (ALTER TABLE {table} SPLIT PARTITION …); nothing was moved"
            ));
        }
    }
    Ok(())
}

/// Both sides of a clone split hold the moved blocks' rows: the same
/// schema and the same number of them, in every database.
async fn same_rows(
    map: &ShardMap,
    grown: &ShardMap,
    (hot, new_id): (ShardId, ShardId),
    (lo, hi): (u64, u64),
    options: &Options,
) -> std::result::Result<(), String> {
    let here = each_database(map, hot, options).await?;
    let there = each_database(grown, new_id, options).await?;
    for (database, a) in &here {
        let Some((_, b)) = there.iter().find(|(n, _)| n == database) else {
            return Err(format!("shard {new_id} has no database {database}"));
        };
        for table in partitioned_names(a).await? {
            let quoted = rasterizeddb_client::quote_ident(&table).map_err(|e| e.to_string())?;
            let (x, y) = (fingerprint(a, hot, &table, &quoted).await?, fingerprint(b, new_id, &table, &quoted).await?);
            if x != y {
                return Err(format!("{database}.{table} has another schema on shard {new_id} than on shard {hot}"));
            }
        }
        let keyed = match sharded_tables(a).await {
            Ok(t) => t,
            Err(e) => {
                println!("{database}: the moved rows are not counted ({e})");
                continue;
            }
        };
        for (table, column, family) in keyed {
            let filter = Selection::Blocks { lo, hi }.filter(&column, &family)?;
            let quoted = rasterizeddb_client::quote_ident(&table).map_err(|e| e.to_string())?;
            let sql = format!("SELECT COUNT(*) FROM {quoted} WHERE {filter}");
            let count = async |c: &Client, id: ShardId| -> std::result::Result<i64, String> {
                let r: Vec<(i64,)> = c.fetch_all(&sql, &[]).await.map_err(|e| format!("{database}.{table} on shard {id}: {e}"))?;
                r.first().map(|r| r.0).ok_or_else(|| format!("{database}.{table} on shard {id}: no count"))
            };
            let (x, y) = (count(a, hot).await?, count(b, new_id).await?);
            if x != y {
                return Err(format!("{database}.{table}: shard {hot} holds {x} of the moved rows and shard {new_id} {y}"));
            }
            println!("{database}.{table}: {x} rows on both sides");
        }
    }
    Ok(())
}

/// After a clone split's hand-off: each side gives up, in every database,
/// the blocks that are the other's, and the source takes writes to its
/// reference tables again. Every step may be run again.
async fn finish_clone(
    next: &ShardMap,
    options: &Options,
    (hot, new_id): (ShardId, ShardId),
    (lo, hi): (u64, u64),
) -> std::result::Result<(), String> {
    let src = each_database(next, hot, options).await?;
    // The map names the new shard on every other one by now: a write to a
    // reference table under an older map is refused, and one under it
    // reaches the new shard too.
    if let Some((_, c)) = src.first() {
        c.run("SHARD UNFENCE REFERENCE TABLES").await.map_err(|e| format!("shard {hot}: {e}"))?;
    }
    for (database, c) in &src {
        c.run(&format!("SHARD GIVE RANGE {lo:#x} {hi:#x}")).await.map_err(|e| format!("shard {hot}, database {database}: {e}"))?;
    }
    for id in [hot, new_id] {
        let c = connect(next, id, options).await?;
        Identity::of(next, id).write(&c).await.map_err(|e| format!("shard {id}: {e}"))?;
    }
    for (database, c) in each_database(next, new_id, options).await? {
        for (a, b) in [(0, lo), (hi, rasterizeddb_router::shard_map::BLOCKS)] {
            if a < b {
                c.run(&format!("SHARD GIVE RANGE {a:#x} {b:#x}"))
                    .await
                    .map_err(|e| format!("shard {new_id}, database {database}: {e}"))?;
            }
        }
    }
    Ok(())
}

/// Runs `moves` from `map` (rebalance --apply, split): each copied,
/// verified and handed off in turn, the map one epoch up after each.
async fn apply_moves(
    args: &Args,
    options: &Options,
    map: &ShardMap,
    moves: &[rasterizeddb_router::balance::Move],
) -> std::result::Result<(), String> {
    let out = args.one("out")?;
    let dir = args.one("state-dir")?;
    std::fs::create_dir_all(dir).map_err(|e| format!("{dir}: {e}"))?;
    // An earlier run's hand-off left half done: finished first, and the run
    // stops there, since the map it was given predates it.
    let mut unfinished_states: Vec<String> = std::fs::read_dir(dir)
        .map_err(|e| format!("{dir}: {e}"))?
        .filter_map(|e| e.ok().map(|e| e.path().to_string_lossy().into_owned()))
        .filter(|p| p.ends_with(".state"))
        .filter(|p| MoveState::read(p).is_ok_and(|s| s.fields.get("status").map(String::as_str) == Some(HANDING_OFF)))
        .collect();
    unfinished_states.sort();
    if !unfinished_states.is_empty() {
        let mut last = None;
        for path in &unfinished_states {
            last = Some(resume_hand_off(path, options).await?);
        }
        let map = last.expect("one at least");
        write_map(out, &map)?;
        println!(
            "finished {} hand-off(s) an earlier run left half done; map epoch {} written to {out}. Nothing else \
             was moved: run again to plan from that map",
            unfinished_states.len(),
            map.epoch()
        );
        return Ok(());
    }
    let tables: Vec<(String, String, String)> = match args.flags.get("table") {
        // Without --table, every partitioned table a shard holds.
        None => {
            let first = map.shards().first().map(|s| s.id).ok_or("the map has no shards")?;
            let found = sharded_tables(&connect(map, first, options).await?).await.map_err(|e| format!("shard {first}: {e}"))?;
            if found.is_empty() {
                return Err("no partitioned table to move; name them with --table TABLE:COLUMN:TYPE".to_string());
            }
            for (t, c, k) in &found {
                println!("moving {t} by {c} ({k})");
            }
            found
        }
        Some(given) => given
        .iter()
        .map(|t| {
            let mut it = t.splitn(3, ':');
            match (it.next(), it.next(), it.next()) {
                (Some(a), Some(b), Some(c)) => {
                    family_of(c)?;
                    Ok((a.to_string(), b.to_string(), c.to_string()))
                }
                _ => Err(format!("--table {t:?}: write TABLE:COLUMN:TYPE")),
            }
        })
        .collect::<std::result::Result<_, String>>()?,
    };
    let mut current = map.clone();
    let names: Vec<(String, String)> =
        tables.iter().map(|(t, _, _)| (t.clone(), format!("ALTER TABLE {t} SPLIT PARTITION … at the moved blocks' edges"))).collect();
    for (n, mv) in moves.iter().enumerate() {
        if mv.from == mv.to || current.shard_of_block(mv.lo) != mv.from || current.shard_of_block(mv.hi - 1) != mv.from {
            return Err(format!(
                "move {n}: blocks [{:#x}, {:#x}) are not shard {}'s in the map at epoch {}, so they cannot move to shard {}",
                mv.lo,
                mv.hi,
                mv.from,
                current.epoch(),
                mv.to
            ));
        }
        let src = connect(&current, mv.from, options).await?;
        let dst = connect(&current, mv.to, options).await?;
        preflight(&src, &dst, (mv.from, mv.to), (mv.lo, mv.hi), &names).await?;
        let selection = Selection::Blocks { lo: mv.lo, hi: mv.hi };
        let filters: Vec<(String, String)> = tables
            .iter()
            .map(|(t, c, k)| Ok((t.clone(), selection.filter(c, k)?)))
            .collect::<std::result::Result<_, String>>()?;
        let engine = match begin_move(args, &src, &dst, &filters, mv.lo, mv.hi).await {
            Ok(engine) => engine,
            Err(e) => return Err(undo_move(is_shard(&src).await && is_shard(&dst).await, &src, &dst, (mv.from, mv.to), mv.lo, mv.hi, &filters, e).await),
        };
        let copy = async {
            let snapshot = src
                .begin_with(TransactionOptions {
                    isolation: Some(Isolation::RepeatableRead),
                    read_only: true,
                    ..Default::default()
                })
                .await
                .map_err(|e| e.to_string())?;
            let mut copied = Vec::new();
            for ((table, column, key_type), (_, filter)) in tables.iter().zip(&filters) {
                let rows = copy_table(&snapshot, &src, &dst, (mv.from, mv.to), table, filter).await?;
                println!("move {n}: {table}: {rows} rows copied and verified");
                copied.push((table.clone(), format!("{column}:{key_type}")));
                fail_point("after-table", table)?;
            }
            snapshot.rollback().await.map_err(|e| e.to_string())?;
            if args.has("online") {
                online_tail(&src, &dst, &filters, mv.lo, mv.hi).await?;
            }
            Ok::<_, String>(copied)
        };
        let copied = match copy.await {
            Ok(copied) => copied,
            Err(e) => return Err(undo_move(engine, &src, &dst, (mv.from, mv.to), mv.lo, mv.hi, &filters, e).await),
        };
        let next = current.reassign(mv.lo, mv.hi, mv.to)?;
        let state_path = format!("{dir}/move-{}-{n}.state", next.epoch());
        let mut state = MoveState {
            fields: BTreeMap::from([
                ("kind".to_string(), "range".to_string()),
                ("lo".to_string(), format!("{:#x}", mv.lo)),
                ("hi".to_string(), format!("{:#x}", mv.hi)),
                ("from".to_string(), mv.from.to_string()),
                ("to".to_string(), mv.to.to_string()),
                ("epoch".to_string(), next.epoch().to_string()),
                ("moved_at".to_string(), now_secs().to_string()),
                ("status".to_string(), if engine { HANDING_OFF } else { "moved" }.to_string()),
            ]),
            tables: copied,
        };
        if engine {
            write_signed(args, &handoff_map(&state_path), &next)?;
        }
        state.write(&state_path)?;
        for (id, c) in [(mv.from, &src), (mv.to, &dst)] {
            Identity::of(&next, id).write(c).await.map_err(|e| format!("shard {id}: {e}"))?;
        }
        let sig = write_signed(args, out, &next)?;
        if engine {
            hand_off(&next, sig.as_deref(), options, (mv.from, mv.to), mv.lo, mv.hi).await.map_err(|e| unfinished(&e, &state_path))?;
            state.fields.insert("status".to_string(), "moved".to_string());
            state.write(&state_path)?;
        }
        current = next;
    }
    println!(
        "{} moves applied; map epoch {} written to {out}. Reload every router, then lift the fence. \
         The source rows stay until `rdb-shard retire` of each state file in {dir}.",
        moves.len(),
        current.epoch()
    );
    Ok(())
}

/// The partitioned tables `c`'s database holds, by name (any key).
async fn partitioned_names(c: &Client) -> std::result::Result<Vec<String>, String> {
    let names = c.run("SHOW TABLES").await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for r in names.iter() {
        let table: String = r.get(0).map_err(|e| e.to_string())?;
        if table.starts_with("__") || table == "rdb_roles" {
            continue;
        }
        let quoted = format!("\"{}\"", table.replace('"', "\"\""));
        let stats = c.run(&format!("SHOW TABLE STATS {quoted}")).await.map_err(|e| format!("{table}: {e}"))?;
        let keyed = stats.iter().any(|m| m.get::<String>(0).is_ok_and(|metric| metric == "partition_key"));
        if keyed {
            out.push(table);
        }
    }
    Ok(out)
}

/// Every partitioned table `c`'s database holds, with its key column and the
/// key's family (`int`, `text`, `uuid`): what a move copies when no `--table`
/// names them. A key of several columns is refused: name such tables.
async fn sharded_tables(c: &Client) -> std::result::Result<Vec<(String, String, String)>, String> {
    let names = c.run("SHOW TABLES").await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for r in names.iter() {
        let table: String = r.get(0).map_err(|e| e.to_string())?;
        // System catalogues: never partitioned, and not ours to read.
        if table.starts_with("__") || table == "rdb_roles" {
            continue;
        }
        let quoted = format!("\"{}\"", table.replace('"', "\"\""));
        let stats = match c.run(&format!("SHOW TABLE STATS {quoted}")).await {
            Ok(s) => s,
            Err(e) => {
                println!("{table}: not moved, its statistics cannot be read ({e}); name it with --table if it is sharded");
                continue;
            }
        };
        let key = stats.iter().find_map(|m| {
            let metric: String = m.get(0).ok()?;
            (metric == "partition_key").then(|| m.get::<String>(1).ok()).flatten()
        });
        let Some(key) = key else { continue };
        if key.contains(',') {
            return Err(format!("{table} is partitioned by {key}; name it with --table TABLE:COLUMN:TYPE"));
        }
        let columns = c.run(&format!("SHOW COLUMNS FROM {quoted}")).await.map_err(|e| format!("{table}: {e}"))?;
        let ty = columns
            .iter()
            .find_map(|col| {
                let name: String = col.get(1).ok()?;
                name.eq_ignore_ascii_case(key.trim()).then(|| col.get::<String>(2).ok()).flatten()
            })
            .ok_or_else(|| format!("{table}: no column {key}"))?
            .to_ascii_uppercase();
        let family = if ty.contains("UUID") {
            "uuid"
        } else if ty.contains("TEXT") || ty.contains("STRING") || ty.contains("CHAR") {
            "text"
        } else if ty.contains("INT") || ty.contains("SERIAL") || ((ty.starts_with('I') || ty.starts_with('U')) && ty.len() > 1 && ty[1..].chars().all(|ch| ch.is_ascii_digit())) {
            // INTEGER, BIGINT, SMALLINT, INT8, SERIAL, or the engine's I32, U64.
            "int"
        } else {
            return Err(format!("{table}: its key {key} is {ty}, which no move routes by; name it with --table"));
        };
        out.push((table, key.trim().to_string(), family.to_string()));
    }
    Ok(out)
}

/// `ddl` (module docs).
async fn cluster_ddl(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let file = args.one("file")?;
    let sql = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    // Front-end nodes (B4.7) keep a copy of the schema, no rows: they take
    // the DDL once every shard has it, or alone with --frontend-only (a new
    // node seeded with the schema's DDL).
    let frontends: Vec<String> = args.flags.get("frontend").cloned().unwrap_or_default();
    if args.has("frontend-only") {
        if frontends.is_empty() {
            return Err("--frontend-only needs --frontend ADDR".to_string());
        }
        for addr in &frontends {
            let c = Client::connect(addr, options.clone()).await.map_err(|e| format!("front-end node {addr}: {e}"))?;
            c.run(&sql).await.map_err(|e| format!("front-end node {addr}: {e}"))?;
            println!("front-end node {addr}: applied");
        }
        return Ok(());
    }
    let tables: Vec<String> = args.flags.get("table").cloned().ok_or("--table TABLE is required (each table the DDL changes)")?;
    let home: ShardId = match args.opt("home") {
        Some(h) => h.parse().map_err(|_| "--home takes a shard id".to_string())?,
        None => map.shards().first().map(|s| s.id).ok_or("the map has no shards")?,
    };
    if map.shard(home).is_none() {
        return Err(format!("home shard {home} is not in the map"));
    }
    let state_path = args.opt("state").map(str::to_string).unwrap_or_else(|| format!("{file}.state"));
    // Shards already applied by an earlier run of this DDL.
    let digest = rasterizeddb_router::xxh64::xxh64(sql.as_bytes(), 0x5244_4244_444C_0001);
    let mut applied: Vec<ShardId> = Vec::new();
    if let Ok(text) = std::fs::read_to_string(&state_path) {
        let mut lines = text.lines();
        if lines.next() != Some(&format!("ddl {digest:016x}")) {
            return Err(format!("{state_path} records another DDL file: remove it or pass another --state"));
        }
        applied = lines.filter_map(|l| l.strip_prefix("applied ")).filter_map(|v| v.parse().ok()).collect();
    }
    let record = |applied: &[ShardId]| -> std::result::Result<(), String> {
        let mut out = format!("ddl {digest:016x}\n");
        for id in applied {
            out.push_str(&format!("applied {id}\n"));
        }
        let tmp = format!("{state_path}.tmp");
        std::fs::write(&tmp, out).map_err(|e| format!("{tmp}: {e}"))?;
        std::fs::rename(&tmp, &state_path).map_err(|e| format!("{state_path}: {e}"))
    };
    let mut order: Vec<ShardId> = vec![home];
    order.extend(map.shards().iter().map(|s| s.id).filter(|&id| id != home));
    let mut clients = Vec::with_capacity(order.len());
    for &id in &order {
        clients.push((id, connect(&map, id, options).await?));
    }
    // B4.6, step 1: the DDL tried on every shard and rolled back, so one it
    // would fail on is applied on none. A statement a block cannot hold
    // (25001) is not tried there.
    if applied.is_empty() {
        for (id, c) in &clients {
            let tx = c.begin().await.map_err(|e| format!("shard {id}: {e}"))?;
            let tried = tx.run(&sql).await;
            let _ = tx.rollback().await;
            match tried {
                Ok(_) => {}
                Err(e) if e.to_string().contains("25001") || e.to_string().contains("inside a transaction block") => {
                    println!("shard {id}: the DDL cannot be tried in a block; applied without a dry run");
                }
                Err(e) => return Err(format!("shard {id} would refuse the DDL, so no shard was changed: {e}")),
            }
        }
    }
    // Step 2: the changed tables fenced everywhere until the epoch moves.
    let fence = tables.join(",").replace('\'', "''");
    for (id, c) in &clients {
        c.run(&format!("SET CONFIG shard.ddl_fence = '{fence}'")).await.map_err(|e| format!("shard {id}: fencing {fence}: {e}"))?;
    }
    for (id, c) in &clients {
        if applied.contains(id) {
            println!("shard {id}: already applied");
            continue;
        }
        if let Err(e) = c.run(&sql).await {
            record(&applied)?;
            return Err(format!(
                "shard {id}: {e}. Shards {applied:?} have the DDL; fix the cause and run again with --state {state_path} to resume"
            ));
        }
        applied.push(*id);
        record(&applied)?;
        println!("shard {id}: applied");
    }
    // Every table's fingerprint must agree everywhere.
    let mut highest_epoch = 0i64;
    for table in &tables {
        let mut seen: Option<(ShardId, String)> = None;
        for (id, c) in &clients {
            let rows: Vec<(String, String, i64)> = c
                .fetch_all(&format!("SHOW SCHEMA FINGERPRINT {table}"), &[])
                .await
                .map_err(|e| format!("shard {id}, {table}: {e}"))?;
            let Some((_, fp, epoch)) = rows.into_iter().next() else {
                return Err(format!("shard {id} gave no fingerprint for {table}"));
            };
            highest_epoch = highest_epoch.max(epoch);
            match &seen {
                None => seen = Some((*id, fp)),
                Some((first, want)) if *want != fp => {
                    return Err(format!(
                        "PARTIAL: {table} has fingerprint {want} on shard {first} but {fp} on shard {id}. \
                         Gateways keep the old schema epoch; make the shards agree, then run again with --state {state_path}"
                    ));
                }
                Some(_) => {}
            }
        }
        println!("{table}: one fingerprint on every shard");
    }
    let next = highest_epoch + 1;
    for (id, c) in &clients {
        c.run(&format!("SET CONFIG shard.schema_epoch = {next}"))
            .await
            .map_err(|e| format!("shard {id}: raising the schema epoch: {e}"))?;
    }
    // The epoch has moved: the tables are open again.
    for (id, c) in &clients {
        c.run("SET CONFIG shard.ddl_fence = ''").await.map_err(|e| format!("shard {id}: lifting the fence: {e}"))?;
    }
    let _ = std::fs::remove_file(&state_path);
    println!("schema epoch {next} on every shard; the fence on {fence} is lifted");
    for addr in &frontends {
        let applied = match Client::connect(addr, options.clone()).await {
            Ok(c) => c.run(&sql).await.map(drop).map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        match applied {
            Ok(()) => println!("front-end node {addr}: applied"),
            Err(e) => eprintln!(
                "front-end node {addr}: {e}. The shards have the DDL; bring the node level with \
                 rdb-shard ddl --file {file} --frontend {addr} --frontend-only"
            ),
        }
    }
    Ok(())
}

/// Whether `c` runs as a shard (`--role shard`): its `SHOW SHARDS` has rows.
async fn is_shard(c: &Client) -> bool {
    matches!(c.run("SHOW SHARDS").await, Ok(rows) if !rows.is_empty())
}

/// Before a move of blocks `[lo, hi)` touches either shard: every table it
/// copies exists on the destination, with the source's schema (one `SHOW
/// SCHEMA FINGERPRINT` on shards; the columns on plain servers), and on
/// shards no partition of the source's crosses either edge of the blocks,
/// which the hand-off's `SHARD GIVE` refuses. Found mid-move, a missing
/// table left the tables copied before it on the destination; found at the
/// hand-off, a straddling partition left the new map on two shards of the
/// cluster and the source fenced. `tables` pairs each table with the
/// statement that would split it there, for the error.
async fn preflight(
    src: &Client,
    dst: &Client,
    (from, to): (ShardId, ShardId),
    (lo, hi): (u64, u64),
    tables: &[(String, String)],
) -> std::result::Result<(), String> {
    let engine = is_shard(src).await && is_shard(dst).await;
    let edges = [(lo as u128) << 16, (hi as u128) << 16];
    if engine {
        // The hand-off (`SHARD GIVE`) gives the blocks up in every
        // partitioned table of the source: one the move does not copy would
        // have its rows there left unread on both shards.
        for table in partitioned_names(src).await.map_err(|e| format!("shard {from}: {e}"))? {
            if !tables.iter().any(|(t, _)| *t == table) {
                return Err(format!(
                    "{table} is partitioned on shard {from} too, and the hand-off gives the moved blocks up in every \
                     partitioned table: move it as well (--table), or its rows there would be left unread; nothing was moved"
                ));
            }
        }
    }
    for (table, split) in tables {
        let quoted = rasterizeddb_client::quote_ident(table).map_err(|e| e.to_string())?;
        if engine {
            let (a, b) = (fingerprint(src, from, table, &quoted).await?, fingerprint(dst, to, table, &quoted).await?);
            if a != b {
                return Err(format!(
                    "{table} has another schema on shard {to} than on shard {from} (fingerprint {b} against {a}): \
                     make them agree (rdb-shard ddl) before the move; nothing was moved"
                ));
            }
            let parts = src.run(&format!("SHOW PARTITIONS {quoted}")).await.map_err(|e| format!("{table} on shard {from}: {e}"))?;
            for p in parts.iter() {
                let point = |i: usize| -> std::result::Result<u128, String> {
                    let v: String = p.get(i).map_err(|e| e.to_string())?;
                    u128::from_str_radix(v.trim_start_matches("0x"), 16).map_err(|_| format!("{table}: partition bound {v:?}"))
                };
                let (plo, phi) = (point(1)?, point(2)?);
                if edges.iter().any(|&e| plo < e && e < phi) {
                    let pid: i64 = p.get(0).map_err(|e| e.to_string())?;
                    return Err(format!(
                        "{table}'s partition {pid} on shard {from} covers [{plo:#x}, {phi:#x}), across an edge of the moved \
                         blocks [{lo:#x}, {hi:#x}), which the hand-off cannot give away: split it first ({split} on shard \
                         {from}); nothing was moved"
                    ));
                }
            }
        } else {
            columns(dst, table)
                .await
                .map_err(|e| format!("{table} on shard {to}: {e}. Create it there before the move; nothing was moved"))?;
        }
    }
    Ok(())
}

/// `table`'s schema fingerprint on shard `id` (`SHOW SCHEMA FINGERPRINT`), for
/// [`preflight`]; an error that says the move did nothing when it has none.
async fn fingerprint(c: &Client, id: ShardId, table: &str, quoted: &str) -> std::result::Result<String, String> {
    let rows = c
        .run(&format!("SHOW SCHEMA FINGERPRINT {quoted}"))
        .await
        .map_err(|e| format!("{table} on shard {id}: {e}. Create it there (rdb-shard ddl) before the move; nothing was moved"))?;
    let row = rows.iter().next().ok_or_else(|| format!("shard {id} gave no fingerprint for {table}"))?;
    row.get::<String>(1).map_err(|e| e.to_string())
}

/// On a destination shard, before it takes blocks `[lo, hi)` in: whatever an
/// earlier move of them left there (one that failed, or whose tool died
/// mid-copy) given back. Its rows go with the span (unread, then reaped),
/// so the copy starts clean. Nothing when there is none: a span already
/// FOREIGN is left as it is. The caller has checked that the map gives the
/// blocks to another shard.
async fn clear_leftovers(dst: &Client, lo: u64, hi: u64) -> std::result::Result<(), String> {
    dst.run(&format!("SHARD GIVE RANGE {lo:#x} {hi:#x}"))
        .await
        .map(drop)
        .map_err(|e| format!("clearing what an earlier move left on the destination: {e}"))
}

/// A move that failed before its hand-off, undone: the destination's copy
/// given back (on shards; deleted by `filters` on plain servers) and the
/// source unfenced, so nothing moved and a retry starts clean. Both are
/// idempotent. Returns the error to report, naming what is left if the undo
/// itself failed.
#[allow(clippy::too_many_arguments)]
async fn undo_move(
    engine: bool,
    src: &Client,
    dst: &Client,
    (from, to): (ShardId, ShardId),
    lo: u64,
    hi: u64,
    filters: &[(String, String)],
    error: String,
) -> String {
    let mut left = Vec::new();
    if engine {
        if let Err(e) = clear_leftovers(dst, lo, hi).await {
            left.push(format!("shard {to} still holds the copy ({e}); run the move again, which clears it first"));
        }
        if let Err(e) = src.run(&format!("SHARD UNFENCE RANGE {lo:#x} {hi:#x}")).await {
            left.push(format!("shard {from} may still refuse writes there: SHARD UNFENCE RANGE {lo:#x} {hi:#x} on it ({e})"));
        }
    } else {
        for (table, filter) in filters {
            let sql = match delete_sql(table, filter) {
                Ok(sql) => sql,
                Err(e) => {
                    left.push(format!("{table}: {e}"));
                    continue;
                }
            };
            // A table never copied has no rows there, or no table.
            if let Err(e) = dst.run(&sql).await
                && !e.to_string().contains("does not exist")
                && !e.to_string().contains("not found")
            {
                left.push(format!("shard {to} still holds {table}'s copied rows ({e})"));
            }
        }
    }
    if left.is_empty() {
        format!("{error}. The move was undone: shard {to}'s copy was given back and shard {from} unfenced; nothing moved")
    } else {
        format!("{error}. The move was undone only in part: {}", left.join("; "))
    }
}

/// A test's failure injected at `point` for `what`
/// (`RDB_SHARD_FAIL=<point>:<what>[:exit|:sleep<ms>]`): an error; with
/// `:exit` the process gone at once, as if killed, with nothing undone;
/// with `:sleep<ms>` a pause there and nothing else. Only with the
/// `fault_points` feature, which no release build has; otherwise nothing.
#[cfg(not(feature = "fault_points"))]
fn fail_point(_point: &str, _what: &str) -> std::result::Result<(), String> {
    Ok(())
}

#[cfg(feature = "fault_points")]
fn fail_point(point: &str, what: &str) -> std::result::Result<(), String> {
    let Ok(spec) = std::env::var("RDB_SHARD_FAIL") else {
        return Ok(());
    };
    let mut it = spec.splitn(3, ':');
    if it.next() != Some(point) || it.next() != Some(what) {
        return Ok(());
    }
    match it.next() {
        Some("exit") => {
            eprintln!("rdb-shard: RDB_SHARD_FAIL={spec}: exiting");
            std::process::exit(9);
        }
        Some(pause) if pause.starts_with("sleep") => {
            let ms: u64 = pause["sleep".len()..].parse().map_err(|_| format!("RDB_SHARD_FAIL={spec}: sleep<ms>"))?;
            std::thread::sleep(std::time::Duration::from_millis(ms));
            return Ok(());
        }
        _ => {}
    }
    Err(format!("RDB_SHARD_FAIL={spec}: failing on purpose"))
}

/// Before a copy into `dst` of blocks `[lo, hi)` from `src`, on shards: the
/// source's writes there fenced, the destination's span taken in (B2).
/// Plain servers need the operator's `--fenced`.
async fn begin_move(
    args: &Args,
    src: &Client,
    dst: &Client,
    tables: &[(String, String)],
    lo: u64,
    hi: u64,
) -> std::result::Result<bool, String> {
    let engine = is_shard(src).await && is_shard(dst).await;
    if args.has("online") {
        // B4.4: the destination takes the range at once and the source keeps
        // taking writes; it is fenced only for the last difference
        // (`online_tail`).
        if !engine {
            return Err("--online needs both servers to be shards (--role shard)".to_string());
        }
        clear_leftovers(dst, lo, hi).await?;
        dst.run(&format!("SHARD TAKE RANGE {lo:#x} {hi:#x}")).await.map_err(|e| format!("taking the range on the destination: {e}"))?;
        return Ok(true);
    }
    if engine {
        clear_leftovers(dst, lo, hi).await?;
        src.run(&format!("SHARD FENCE RANGE {lo:#x} {hi:#x}")).await.map_err(|e| format!("fencing the source: {e}"))?;
        drain_writers(src).await?;
        none_made_since(src, tables).await?;
        if let Err(e) = dst.run(&format!("SHARD TAKE RANGE {lo:#x} {hi:#x}")).await {
            let _ = src.run(&format!("SHARD UNFENCE RANGE {lo:#x} {hi:#x}")).await;
            return Err(format!("taking the range on the destination: {e}"));
        }
    } else if !args.has("fenced") {
        return Err("these servers are not shards (--role shard): fence the moved rows' writes in the application \
                    first, then say --fenced"
            .to_string());
    }
    Ok(engine)
}

/// How long [`drain_writers`] waits for the source's transactions to end.
const DRAIN_WRITERS: std::time::Duration = std::time::Duration::from_secs(10);

/// After the source is fenced: every transaction that was running there
/// waited out. The fence refuses a row's stamp, so a transaction that
/// stamped one in the blocks before it may still commit after it; one
/// that commits after the last round's read had its row left on the
/// source, unread once the span is given up. A transaction begun after
/// the fence cannot stamp there, so waiting until the oldest running one
/// is newer than the fence (`SHOW DATABASE STATS`: `next_transaction_id`
/// read once, `oldest_active_transaction` until it passes it) is enough.
/// Each read is a statement of its own, younger than that mark, so it
/// never waits for itself. Asked here rather than inside `SHARD FENCE`,
/// whose own transaction runs until it answers.
async fn drain_writers(src: &Client) -> std::result::Result<(), String> {
    let stat = |name: &'static str| async move {
        let rows = src.run("SHOW DATABASE STATS").await.map_err(|e| format!("reading the source's transactions: {e}"))?;
        for r in rows.iter() {
            if r.get::<String>(0).is_ok_and(|m| m == name) {
                let v: String = r.get(1).map_err(|e| e.to_string())?;
                return v.trim().parse::<u64>().map_err(|_| format!("the source's {name} is {v:?}"));
            }
        }
        Err(format!("the source's SHOW DATABASE STATS has no {name}"))
    };
    let mark = stat("next_transaction_id").await?;
    let deadline = std::time::Instant::now() + DRAIN_WRITERS;
    loop {
        let oldest = stat("oldest_active_transaction").await?;
        if oldest >= mark {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "transaction {oldest} on the source was still running {}s after the fence, and may have written to the \
                 moved blocks: end it and retry",
                DRAIN_WRITERS.as_secs()
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
}

/// With the source fenced: no partitioned table was made there since the
/// move listed the ones it copies. The hand-off gives the blocks up in every
/// one, and rows written to a new table before the fence would be left behind
/// on the source, where nothing reads them.
async fn none_made_since(src: &Client, tables: &[(String, String)]) -> std::result::Result<(), String> {
    match partitioned_names(src).await?.into_iter().find(|name| !tables.iter().any(|(t, _)| t == name)) {
        Some(name) => Err(format!("{name} was made while the move ran, and is not among the tables it copies: run the move again")),
        None => Ok(()),
    }
}

/// How many changed rows an unfenced round may still find before the
/// source is fenced for the last one.
const ONLINE_CONVERGED: u64 = 256;
/// At most this many unfenced rounds; a source changing faster than a round
/// copies is fenced anyway.
const ONLINE_ROUNDS: usize = 8;

/// An online move's tail (B4.4), after the snapshot copy: unfenced rounds
/// that bring the destination up to the source's moving rows until few
/// change between two, then the source fenced for the last round, and
/// both sides' rows compared. The fence holds only for that last round.
async fn online_tail(src: &Client, dst: &Client, tables: &[(String, String)], lo: u64, hi: u64) -> std::result::Result<(), String> {
    for round in 1..=ONLINE_ROUNDS {
        let mut changed = 0;
        for (table, filter) in tables {
            changed += sync_table(src, dst, table, filter).await?;
        }
        println!("online round {round}: {changed} rows brought up to date");
        if changed <= ONLINE_CONVERGED {
            break;
        }
    }
    let started = std::time::Instant::now();
    src.run(&format!("SHARD FENCE RANGE {lo:#x} {hi:#x}")).await.map_err(|e| format!("fencing the source: {e}"))?;
    let finish = async {
        drain_writers(src).await?;
        none_made_since(src, tables).await?;
        let mut changed = 0;
        for (table, filter) in tables {
            changed += sync_table(src, dst, table, filter).await?;
            let cols = columns(src, table).await.map_err(|e| e.to_string())?;
            let sql = select_sql(table, &cols, filter)?;
            let a = digest(&src.run(&sql).await.map_err(|e| e.to_string())?, cols.len()).map_err(|e| e.to_string())?;
            let b = digest(&dst.run(&sql).await.map_err(|e| e.to_string())?, cols.len()).map_err(|e| e.to_string())?;
            if a != b {
                return Err(format!("{table}: the copy does not verify after the fenced round ({a:?} against {b:?})"));
            }
        }
        Ok::<u64, String>(changed)
    };
    match finish.await {
        Ok(changed) => {
            println!("fenced round: {changed} rows, writes held {} ms", started.elapsed().as_millis());
            Ok(())
        }
        Err(e) => {
            let _ = src.run(&format!("SHARD UNFENCE RANGE {lo:#x} {hi:#x}")).await;
            Err(e)
        }
    }
}

/// Makes the destination's rows of `table` under `filter` equal to the
/// source's, as a multiset of whole rows (a table needs no primary key):
/// surplus copies deleted by matching every column, missing ones inserted.
/// Returns how many rows changed.
async fn sync_table(src: &Client, dst: &Client, table: &str, filter: &str) -> std::result::Result<u64, String> {
    let cols = columns(src, table).await.map_err(|e| format!("{table}: {e}"))?;
    let sql = select_sql(table, &cols, filter)?;
    let read = |rows: rasterizeddb_client::Rows| -> std::result::Result<BTreeMap<String, (Vec<Value>, i64)>, String> {
        let mut out: BTreeMap<String, (Vec<Value>, i64)> = BTreeMap::new();
        for r in rows.iter() {
            let vals: Vec<Value> = (0..cols.len()).map(|i| r.get::<Value>(i)).collect::<Result<_>>().map_err(|e| e.to_string())?;
            let key: String = vals.iter().map(|v| format!("{v:?}\u{1f}")).collect();
            out.entry(key).or_insert_with(|| (vals, 0)).1 += 1;
        }
        Ok(out)
    };
    let want = read(src.run(&sql).await.map_err(|e| format!("{table} on the source: {e}"))?)?;
    let have = read(dst.run(&sql).await.map_err(|e| format!("{table} on the destination: {e}"))?)?;
    let quoted = rasterizeddb_client::quote_ident(table).map_err(|e| e.to_string())?;
    let mut changed = 0u64;
    let tx = dst.begin().await.map_err(|e| e.to_string())?;
    // Every row that goes, before any that comes: an updated row is both,
    // under one primary key, and its new version cannot go in beside the old.
    let keys: std::collections::BTreeSet<&String> = want.keys().chain(have.keys()).collect();
    for (key, removing) in keys.iter().map(|k| (*k, true)).chain(keys.iter().map(|k| (*k, false))) {
        let w = want.get(key).map_or(0, |(_, n)| *n);
        let h = have.get(key).map_or(0, |(_, n)| *n);
        if w == h {
            continue;
        }
        let vals = &want.get(key).or(have.get(key)).expect("in one of them").0;
        // Every copy of the row out, then as many in as the source has.
        if removing && h > 0 {
            let mut pred = Vec::new();
            for (c, v) in cols.iter().zip(vals) {
                let qc = rasterizeddb_client::quote_ident(c).map_err(|e| e.to_string())?;
                if matches!(v, Value::Null) {
                    pred.push(format!("{qc} IS NULL"));
                } else {
                    pred.push(rasterizeddb_client::render_dyn(&format!("{qc} = $1"), &[v as &dyn ToSql]).map_err(|e| e.to_string())?);
                }
            }
            let mut del = format!("DELETE FROM {quoted} WHERE {}", pred.join(" AND "));
            if !filter.is_empty() {
                del.push_str(&format!(" AND ({filter})"));
            }
            tx.run(&del).await.map_err(|e| format!("{table} on the destination: {e}"))?;
        }
        if removing {
            changed += (w - h).unsigned_abs().max(1) as u64;
        } else if w > 0 {
            let col_list = cols.iter().map(|c| rasterizeddb_client::quote_ident(c)).collect::<Result<Vec<_>>>().map_err(|e| e.to_string())?.join(", ");
            let placeholders: Vec<String> = (1..=vals.len()).map(|i| format!("${i}")).collect();
            let params: Vec<&dyn ToSql> = vals.iter().map(|v| v as &dyn ToSql).collect();
            let tuple = rasterizeddb_client::render_dyn(&format!("({})", placeholders.join(", ")), &params).map_err(|e| e.to_string())?;
            for _ in 0..w {
                tx.run(&format!("INSERT INTO {quoted} ({col_list}) VALUES {tuple}")).await.map_err(|e| format!("{table} into the destination: {e}"))?;
            }
        }
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(changed)
}

/// A move state's status between its verified copy and the end of its
/// hand-off: recorded before the first map install, so a run that stops
/// anywhere in the hand-off leaves it to be finished
/// ([`resume_hand_off`]), never a map on some shards and not others for
/// good.
const HANDING_OFF: &str = "handing-off";

/// Where a hand-off's new map (and its signature) is kept beside its state.
fn handoff_map(state_path: &str) -> String {
    format!("{state_path}.map")
}

/// A hand-off error, with how to finish it.
fn unfinished(e: &str, state_path: &str) -> String {
    format!(
        "{e}. The copy is verified and the source still fenced, so the hand-off can be finished: run \
         `rdb-shard resume --state {state_path}` (or the same command again, which finishes it first)"
    )
}

/// The map epoch shard `c` has installed (its `SHOW SHARDS` row).
async fn installed_epoch(c: &Client) -> std::result::Result<u64, String> {
    let rows = c.run("SHOW SHARDS").await.map_err(|e| e.to_string())?;
    for r in rows.iter() {
        if r.get::<bool>(1).unwrap_or(false) {
            let epoch: i64 = r.get(6).map_err(|e| e.to_string())?;
            return Ok(epoch as u64);
        }
    }
    Err("SHOW SHARDS has no row for the shard itself".to_string())
}

/// Installs `next` on `c` unless it already has it. A shard past it means
/// a later map was made after this hand-off began: finishing it now would
/// undo that one, so it is refused.
async fn install_once(c: &Client, who: &str, next: &ShardMap, signed: &str) -> std::result::Result<(), String> {
    let at = installed_epoch(c).await.map_err(|e| format!("reading the {who}'s map epoch: {e}"))?;
    if at > next.epoch() {
        return Err(format!(
            "the {who} is at map epoch {at}, past this hand-off's {}: a later move overtook it; check the cluster by hand",
            next.epoch()
        ));
    }
    if at == next.epoch() {
        return Ok(());
    }
    let text = next.to_text().replace('\'', "''");
    c.run(&format!("SHARD MAP INSTALL '{text}'{signed}")).await.map(drop).map_err(|e| format!("installing the map on the {who}: {e}"))
}

/// After a verified copy, on shards: the new map installed on the
/// destination, then the source, then every other shard; then the source's
/// span given up (its rows kept, unread) and its fence lifted.
/// Each step is done only if it is not already, so a hand-off that stopped
/// anywhere is finished by running this again ([`resume_hand_off`]).
async fn hand_off(
    next: &ShardMap,
    signature: Option<&str>,
    options: &Options,
    (from, to): (ShardId, ShardId),
    lo: u64,
    hi: u64,
) -> std::result::Result<(), String> {
    let signed = signature.map(|s| format!(" SIGNATURE '{s}'")).unwrap_or_default();
    let dst = connect(next, to, options).await?;
    let src = connect(next, from, options).await?;
    install_once(&dst, "destination", next, &signed).await?;
    fail_point("after-install", "destination")?;
    install_once(&src, "source", next, &signed).await?;
    // Every shard on the new map before the source's span closes: until the
    // last has it, a gateway that has it is refused there and waits, so
    // the span's reopen (one per partitioned table) is kept out of that
    // window. The source no longer owns the blocks by its map, so its
    // fan-out parts skip them from its install on.
    install_on_the_rest(next, signature, options, &[from, to]).await?;
    src.run(&format!("SHARD GIVE RANGE {lo:#x} {hi:#x}")).await.map_err(|e| format!("giving up the source's span: {e}"))?;
    src.run(&format!("SHARD UNFENCE RANGE {lo:#x} {hi:#x}")).await.map_err(|e| format!("unfencing the source: {e}"))?;
    Ok(())
}

/// Finishes the hand-off recorded in `state_path` (status `handing-off`):
/// its map (kept beside the state) on every shard, the source's span given
/// up and unfenced. Rolled forward, never back: the copy was verified with
/// the source fenced, and the fence holds until this lifts it, so the
/// destination's rows are the source's. Returns the map now in force.
async fn resume_hand_off(state_path: &str, options: &Options) -> std::result::Result<ShardMap, String> {
    let mut state = MoveState::read(state_path)?;
    if state.get("status")? != HANDING_OFF {
        return Err(format!("{state_path}: the move is {}, not a hand-off to finish", state.get("status")?));
    }
    let map_path = handoff_map(state_path);
    let next = read_map(&map_path)?;
    let signature = std::fs::read_to_string(format!("{map_path}.sig")).ok().map(|s| s.trim().to_string());
    let (_, lo, hi) = state.selection()?;
    let (from, to) = (state.shard("from")?, state.shard("to")?);
    println!("finishing the hand-off in {state_path}: blocks [{lo:#x}, {hi:#x}) from shard {from} to shard {to}, map epoch {}", next.epoch());
    hand_off(&next, signature.as_deref(), options, (from, to), lo, hi).await.map_err(|e| unfinished(&e, state_path))?;
    if state.fields.contains_key("clone") {
        finish_clone(&next, options, (from, to), (lo, hi)).await.map_err(|e| unfinished(&e, state_path))?;
    }
    state.fields.insert("status".to_string(), "moved".to_string());
    state.write(state_path)?;
    Ok(next)
}

/// `resume --state STATE`: finishes a hand-off a move left half done.
async fn resume(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let state_path = args.one("state")?;
    let next = resume_hand_off(state_path, options).await?;
    if let Some(out) = args.opt("out") {
        write_map(out, &next)?;
    }
    println!("hand-off finished: map epoch {} on every shard", next.epoch());
    Ok(())
}

/// After a move, the new map on every shard but the two that took part
/// (which [`hand_off`] gave it): a shard on the old map routes the moved
/// range, and coordinates, as if nothing had moved, and a gateway whose home
/// it is learns nothing from it. One that cannot be reached is named, not
/// skipped: the move is done, and the map must still reach it.
async fn install_on_the_rest(next: &ShardMap, signature: Option<&str>, options: &Options, done: &[ShardId]) -> std::result::Result<(), String> {
    let signed = signature.map(|s| format!(" SIGNATURE '{s}'")).unwrap_or_default();
    let mut missed = Vec::new();
    for info in next.shards().iter().filter(|i| !done.contains(&i.id)) {
        // Once: a hand-off finished again finds most of them at it already.
        let installed = match connect(next, info.id, options).await {
            Ok(c) => install_once(&c, &format!("shard {}", info.id), next, &signed).await,
            Err(e) => Err(e),
        };
        if let Err(e) = installed {
            missed.push(format!("shard {}: {e}", info.id));
        }
    }
    if missed.is_empty() {
        return Ok(());
    }
    Err(format!(
        "the move is done, but map epoch {} did not reach every shard ({}); install it there (rdb-shard show lists each shard's epoch)",
        next.epoch(),
        missed.join("; ")
    ))
}

/// `exec` (EXECUTE ON EACH SHARD, sharding-plan.md B2): the statement on
/// every shard as that shard's own transaction, in shard order. Each shard
/// answers for its own rows only (its guard refuses the rest), so an
/// `UPDATE`/`DELETE` without a key touches every row exactly once. Not
/// atomic across shards: a failure names the shards that already applied.
async fn exec_each(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let sql = args.one("sql")?;
    let mut applied: Vec<ShardId> = Vec::new();
    let mut total = 0u64;
    for info in map.shards() {
        let c = connect(&map, info.id, options).await?;
        match c.run(sql).await {
            Ok(r) => {
                let n = r.rows_affected().unwrap_or(r.len() as u64);
                total += n;
                applied.push(info.id);
                println!("shard {}: {n}", info.id);
            }
            Err(e) => {
                return Err(format!("shard {}: {e}. Already applied on shards {applied:?}", info.id));
            }
        }
    }
    println!("{total} on {} shards", applied.len());
    Ok(())
}

/// `rebalance --every SECS` (sharding-plan.md §4.6b, B6's automatic
/// balancing): a round every SECS seconds against the map the last round
/// wrote (`--out`), applied when `--apply` is given. Stops at the first
/// round that fails, so a failed move is looked at, not retried over.
async fn rebalance_forever(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let secs: u64 = args.one("every")?.parse().map_err(|_| "--every takes seconds".to_string())?;
    let out = args.opt("out").map(str::to_string);
    let mut round = 0u64;
    loop {
        round += 1;
        println!("round {round}");
        // From the second round on, plan from the map the previous wrote.
        let mut a = Args { command: args.command.clone(), flags: args.flags.clone(), switches: args.switches.clone() };
        if round > 1
            && let Some(o) = &out
            && std::path::Path::new(o).exists()
        {
            a.flags.insert("map".to_string(), vec![o.clone()]);
        }
        rebalance(&a, options).await.map_err(|e| format!("round {round}: {e}"))?;
        tokio::time::sleep(std::time::Duration::from_secs(secs.max(1))).await;
    }
}

/// `resolve` (sharding-plan.md B5): every transaction a gateway left
/// prepared on a shard, finished by the anchor's decision: committed when it
/// says commit, rolled back when it says abort, and, with no decision and
/// older than `--grace` seconds (300), decided abort on the anchor first
/// (presumed abort), so a late gateway cannot commit it, then rolled back.
/// What is read of a row of `SHOW BACKUPS`: its kind, when it was taken and
/// its last LSN.
type BackupRow = (String, String, i64);

/// The rows of `SHOW BACKUPS` on shard `id`. Read by place, not as a tuple of
/// the whole row: a newer server's rows have columns after these.
async fn backup_rows(c: &Client, id: ShardId) -> std::result::Result<Vec<BackupRow>, String> {
    let failed = |e: &dyn std::fmt::Display| format!("shard {id}: SHOW BACKUPS: {e}");
    let rows = c.run("SHOW BACKUPS").await.map_err(|e| failed(&e))?;
    let mut out = Vec::new();
    for r in rows.iter() {
        out.push((r.get(0).map_err(|e| failed(&e))?, r.get(2).map_err(|e| failed(&e))?, r.get(4).map_err(|e| failed(&e))?));
    }
    Ok(out)
}

/// The newest log flush a shard's archive holds: (its time, RFC 3339, as the
/// shard's clock wrote it; its last LSN).
async fn newest_flush(c: &Client, id: ShardId) -> std::result::Result<Option<(String, i64)>, String> {
    Ok(backup_rows(c, id).await?.into_iter().find(|r| r.0 == "wal").map(|r| (r.1, r.2)))
}

async fn cluster_backup(args: &Args, options: &Options) -> std::result::Result<(), String> {
    use std::time::Duration;
    if let Some(name) = args.opt("mark") {
        return backup_mark(name, args, options).await;
    }
    let map_path = args.one("map")?;
    let map = read_map(map_path)?;
    let out = args.one("out")?;
    let home: ShardId = match args.opt("home") {
        Some(h) => h.parse().map_err(|_| "--home takes a shard id".to_string())?,
        None => map.shards().first().map(|s| s.id).ok_or("the map has no shards")?,
    };
    let mut shards = Vec::new();
    for info in map.shards() {
        shards.push((info.id, connect(&map, info.id, options).await?));
    }
    // A connection of its own: the hold is renewed while the others work.
    let anchor = connect(&map, home, options).await?;
    if args.has("snapshot") {
        for (id, c) in &shards {
            c.run("BACKUP DATABASE").await.map_err(|e| format!("shard {id}: BACKUP DATABASE: {e}"))?;
            println!("shard {id}: snapshot taken");
        }
    }
    let parts = parts_of(&map, &shards, options).await;
    // The backlog first, without holding anything, so the flushes under the
    // hold are short.
    for (id, c) in &shards {
        c.run("BACKUP WAL").await.map_err(|e| format!("shard {id}: BACKUP WAL: {e}"))?;
    }
    let mut hold = Hold::take(anchor, home).await?;
    let cut = async {
        hold.settle(&parts).await?;
        let mut points = Vec::new();
        for (id, c) in &shards {
            hold.renew().await?;
            c.run("BACKUP WAL").await.map_err(|e| format!("shard {id}: BACKUP WAL: {e}"))?;
            let Some(point) = newest_flush(c, *id).await? else {
                return Err(format!("shard {id}'s archive holds no log flush: is it started with --s3-bucket?"));
            };
            points.push((*id, point));
        }
        hold.renew().await?;
        // Out of the second of every point before letting decisions go: a
        // restore to a time takes every flush at or before it.
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        hold.renew().await?;
        Ok::<_, String>(points)
    }
    .await;
    hold.release().await;
    let points = cut?;
    let map_copy = format!("{out}.map");
    std::fs::write(&map_copy, map.to_text()).map_err(|e| format!("{map_copy}: {e}"))?;
    let created = points.iter().map(|(_, (at, _))| at.as_str()).max().unwrap_or("");
    let mut text = format!(
        "# rdb-shard cluster backup: restore with `rdb-shard restore --manifest {out}`\nformat = rdb-cluster-backup 1\ncluster = {:032x}\nmap_epoch = {}\nmap = {map_copy}\nanchor = {home}\ncreated = {created}\n",
        map.cluster_id(),
        map.epoch()
    );
    for (id, (at, lsn)) in &points {
        text.push_str(&format!("shard {id} = {at} lsn {lsn}\n"));
        println!("shard {id}: point {at} (lsn {lsn})");
    }
    let tmp = format!("{out}.tmp");
    std::fs::write(&tmp, &text).map_err(|e| format!("{tmp}: {e}"))?;
    std::fs::rename(&tmp, out).map_err(|e| format!("{out}: {e}"))?;
    println!("cluster backup written to {out}");
    Ok(())
}

/// Where a shard's prepared transactions are read, of every database its
/// backup holds ([`Hold::settle`]).
enum Parts<'a> {
    /// `SHOW CLUSTER PREPARED` lists them all.
    Shard(&'a Client),
    /// A server older than 1.2.10 lists those of the connection's database
    /// alone: the tool's own, and a connection to each of the others.
    Databases(&'a Client, Vec<(String, Client)>),
}

impl Parts<'_> {
    /// Each one's global id, and ` in database …` where that is known.
    /// `hold` is renewed before each statement: a server's databases may be
    /// many, and each one's answer takes a round trip.
    async fn prepared(&self, hold: &mut Hold) -> std::result::Result<Vec<(String, String)>, String> {
        let said = |e: Error| e.to_string();
        let mut out = Vec::new();
        match self {
            Parts::Shard(c) => {
                hold.renew().await?;
                for r in c.run("SHOW CLUSTER PREPARED").await.map_err(said)?.iter() {
                    if let Some(gid) = r.get::<Option<String>>(1).map_err(said)? {
                        out.push((gid, format!(" in database {}", r.get::<String>(0).map_err(said)?)));
                    }
                }
            }
            Parts::Databases(own, others) => {
                let others = others.iter().map(|(name, c)| (c, format!(" in database {name}")));
                for (c, place) in std::iter::once((*own, String::new())).chain(others) {
                    hold.renew().await?;
                    let prepared: Vec<(String, i64)> =
                        c.fetch_all("SHOW PREPARED TRANSACTIONS", &[]).await.map_err(|e| format!("{e}{place}"))?;
                    out.extend(prepared.into_iter().map(|(gid, _)| (gid, place.clone())));
                }
            }
        }
        Ok(out)
    }
}

/// How to read the prepared transactions of each of `shards`. Asked before
/// commits are held: connections take their time. What an older server does
/// not let the tool read is said, and does not keep it from being backed up.
async fn parts_of<'a>(map: &ShardMap, shards: &'a [(ShardId, Client)], options: &Options) -> Vec<(ShardId, Parts<'a>)> {
    let mut out = Vec::new();
    for (id, c) in shards {
        // Every database has a row, so an answer without one is of a server
        // that does not know the statement.
        if c.run("SHOW CLUSTER PREPARED").await.is_ok_and(|rows| rows.get(0).is_some_and(|r| r.len() >= 2)) {
            out.push((*id, Parts::Shard(c)));
            continue;
        }
        let (others, shut) = match other_databases(c).await {
            Ok(names) => {
                open_each(names, async |name: String| open_database(map, *id, options, name).await).await
            }
            Err(e) => (Vec::new(), vec![format!("every database but the one connected to (SHOW DATABASES: {e})")]),
        };
        if !shut.is_empty() {
            eprintln!(
                "rdb-shard: warning: shard {id} does not list the prepared transactions of all its databases (a server older than \
                 1.2.10), and these could not be asked: {}. A transaction over several shards that commits there during the backup \
                 may be in it on some shards only",
                shut.join("; ")
            );
        }
        out.push((*id, Parts::Databases(c, others)));
    }
    out
}

/// A connection to database `name` of shard `id`, whose prepared transactions
/// the login may read there: one it may not is of those that are warned of,
/// and does not end the backup later.
async fn open_database(map: &ShardMap, id: ShardId, options: &Options, name: String) -> std::result::Result<Client, String> {
    let mut o = options.clone();
    o.database = Some(name);
    let c = connect(map, id, &o).await?;
    c.run("SHOW PREPARED TRANSACTIONS").await.map_err(|e| e.to_string())?;
    Ok(c)
}

/// The server's databases but the one `c` is connected to.
async fn other_databases(c: &Client) -> Result<Vec<String>> {
    let rows = c.run("SHOW DATABASES").await?;
    let mut names = Vec::new();
    for r in rows.iter() {
        // Its last column: whether it is this connection's.
        if !r.get::<bool>(5)? {
            names.push(r.get(0)?);
        }
    }
    Ok(names)
}

/// Opens every one of `names`: those that opened, and what kept the others
/// shut.
async fn open_each<C, E: std::fmt::Display>(
    names: Vec<String>,
    mut open: impl AsyncFnMut(String) -> std::result::Result<C, E>,
) -> (Vec<(String, C)>, Vec<String>) {
    let (mut opened, mut shut) = (Vec::new(), Vec::new());
    for name in names {
        match open(name.clone()).await {
            Ok(c) => opened.push((name, c)),
            Err(e) => shut.push(format!("{name} ({e})")),
        }
    }
    (opened, shut)
}

/// Commit decisions held on the anchor shard (`SHARD HOLD COMMITS`), over a
/// connection of its own, and renewed while the shards take their points.
struct Hold {
    anchor: Client,
    home: ShardId,
    began: std::time::Instant,
    since: std::time::Instant,
}

impl Hold {
    const MS: u64 = 5_000;

    async fn take(anchor: Client, home: ShardId) -> std::result::Result<Hold, String> {
        // Counted from before the request: the anchor's own count starts later.
        let since = std::time::Instant::now();
        anchor.run(&format!("SHARD HOLD COMMITS {}", Self::MS)).await.map_err(|e| format!("anchor shard {home}: {e}"))?;
        Ok(Hold { anchor, home, began: since, since })
    }

    /// Whether the hold still stood, and it renewed well before it lapses. A
    /// lapse means a decision may have landed between two shards' points,
    /// and the cut is refused.
    async fn renew(&mut self) -> std::result::Result<(), String> {
        const LAPSED: &str = "the commit hold lapsed before every shard had its point; run the backup again";
        if self.since.elapsed() >= std::time::Duration::from_millis(1_500) {
            let since = std::time::Instant::now();
            self.anchor
                .run(&format!("SHARD HOLD COMMITS {}", Self::MS))
                .await
                .map_err(|e| format!("anchor shard {}: {e}", self.home))?;
            // The answer says the hold stands from now on; the old one must
            // have stood until the request arrived, which is before now.
            if self.since.elapsed() >= std::time::Duration::from_millis(Self::MS) {
                return Err(LAPSED.to_string());
            }
            self.since = since;
        }
        Ok(())
    }

    /// Waits until every commit already decided is finished on every shard, in
    /// every database `parts` reads.
    async fn settle(&mut self, parts: &[(ShardId, Parts<'_>)]) -> std::result::Result<(), String> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
        loop {
            let mut in_flight = Vec::new();
            for (id, of) in parts {
                for (gid, place) in of.prepared(self).await.map_err(|e| format!("shard {id}: {e}"))? {
                    let quoted = gid.replace('\'', "''");
                    let decided: Vec<(String,)> = self
                        .anchor
                        .fetch_all(&format!("SHOW SHARD DECISION '{quoted}'"), &[])
                        .await
                        .map_err(|e| format!("anchor shard {}: {e}", self.home))?;
                    if decided.first().is_some_and(|(d,)| d == "commit") {
                        in_flight.push(format!("{gid} on shard {id}{place}"));
                    }
                }
            }
            if in_flight.is_empty() {
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!("decided commits did not finish on every shard: {}; run the backup again", in_flight.join(", ")));
            }
            self.renew().await?;
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// As [`Hold::renew`], whatever the age: the last look after the last point.
    async fn renew_now(&mut self) -> std::result::Result<(), String> {
        if self.since.elapsed() >= std::time::Duration::from_millis(Self::MS) {
            return Err("the commit hold lapsed before every shard had its point; run the backup again".to_string());
        }
        Ok(())
    }

    async fn release(self) {
        let _ = self.anchor.run("SHARD RELEASE COMMITS").await;
    }
}

/// `SHOW CLUSTER MARKS`' rows, and `CLUSTER BACKUP MARK`'s: name, taken at,
/// state, restorable, shard, map epoch, map digest, prepared, points, map.
type MarkRow = (String, String, String, String, Option<i64>, Option<i64>, Option<String>, i64, String, Option<String>);

async fn marks_of(c: &Client, id: ShardId) -> std::result::Result<Vec<MarkRow>, String> {
    c.fetch_all("SHOW CLUSTER MARKS", &[]).await.map_err(|e| format!("shard {id}: SHOW CLUSTER MARKS: {e}"))
}

/// The mark's row of every shard of `rows`, if together they are one point
/// of the cluster: every shard has it archived and restorable, taken as the
/// shard the map says, under one map.
fn one_point<'a>(name: &str, rows: &'a [(ShardId, Vec<MarkRow>)]) -> std::result::Result<Vec<(ShardId, &'a MarkRow)>, String> {
    let mut out: Vec<(ShardId, &MarkRow)> = Vec::new();
    let mut wrong = Vec::new();
    for (id, marks) in rows {
        match marks.iter().find(|m| m.0 == name) {
            None => wrong.push(format!("shard {id} has no such mark")),
            Some(m) if m.4 != Some(*id as i64) => wrong.push(format!("shard {id}'s was taken by {}", m.4.map_or("no shard".to_string(), |s| format!("shard {s}")))),
            Some(m) if m.2 != "archived" => wrong.push(format!("shard {id}'s is not archived yet")),
            Some(m) if m.3 != "yes" => wrong.push(format!("shard {id} keeps no snapshot from before it")),
            Some(m) => out.push((*id, m)),
        }
    }
    if let Some((first, a)) = out.first()
        && let Some((other, b)) = out.iter().find(|(_, m)| (m.5, &m.6) != (a.5, &a.6))
    {
        wrong.push(format!("shard {first} took it at map epoch {} and shard {other} at {}", a.5.unwrap_or(0), b.5.unwrap_or(0)));
    }
    if wrong.is_empty() { Ok(out) } else { Err(format!("the mark {name:?} is not a point of the whole cluster: {}", wrong.join("; "))) }
}

/// `backup --mark NAME`: every shard's logs marked while commit decisions
/// are held, then archived without holding anything.
async fn backup_mark(name: &str, args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let home: ShardId = match args.opt("home") {
        Some(h) => h.parse().map_err(|_| "--home takes a shard id".to_string())?,
        None => map.shards().first().map(|s| s.id).ok_or("the map has no shards")?,
    };
    let quoted = name.replace('\'', "''");
    let mut shards = Vec::new();
    for info in map.shards() {
        shards.push((info.id, connect(&map, info.id, options).await?));
    }
    // Refused before anything is taken, so that undoing a failure below
    // never drops a mark an earlier run made.
    for (id, c) in &shards {
        if marks_of(c, *id).await?.iter().any(|m| m.0 == name) {
            return Err(format!("shard {id} already has a mark {name:?}; drop it (`rdb-shard drop-mark`) or take another name"));
        }
    }
    if args.has("snapshot") {
        for (id, c) in &shards {
            c.run("BACKUP DATABASE").await.map_err(|e| format!("shard {id}: BACKUP DATABASE: {e}"))?;
            println!("shard {id}: snapshot taken");
        }
    }
    let parts = parts_of(&map, &shards, options).await;
    let mut hold = Hold::take(connect(&map, home, options).await?, home).await?;
    let taken = async {
        hold.settle(&parts).await?;
        for (id, c) in &shards {
            hold.renew().await?;
            c.run(&format!("CLUSTER BACKUP MARK '{quoted}' EPOCH {} NOWAIT", map.epoch()))
                .await
                .map_err(|e| format!("shard {id}: {e}"))?;
        }
        // Held to the last point.
        hold.renew_now().await
    }
    .await;
    let held = hold.began.elapsed();
    hold.release().await;
    let archived = async {
        taken?;
        println!("every shard marked; commit decisions were held for {} ms", held.as_millis());
        let mut rows = Vec::new();
        for (id, c) in &shards {
            c.run("BACKUP WAL").await.map_err(|e| format!("shard {id}: BACKUP WAL: {e}"))?;
            rows.push((*id, marks_of(c, *id).await?));
        }
        for (id, m) in one_point(name, &rows)? {
            println!("shard {id}: {} (map epoch {}, {} prepared)", m.8, m.5.unwrap_or(0), m.7);
        }
        Ok::<_, String>(())
    }
    .await;
    if let Err(e) = archived {
        // Part of a mark is no point of the cluster.
        let left = drop_everywhere(&quoted, &shards).await;
        return Err(if left.is_empty() {
            format!("{e}; the mark was dropped again")
        } else {
            format!("{e}; the mark could not be dropped again: {} (`rdb-shard drop-mark`)", left.join("; "))
        });
    }
    println!("mark {name:?} archived on every shard; restore with `rdb-shard restore --mark`");
    Ok(())
}

/// Drops the mark on every shard that has it; what failed.
async fn drop_everywhere(quoted: &str, shards: &[(ShardId, Client)]) -> Vec<String> {
    let mut left = Vec::new();
    for (id, c) in shards {
        match c.run(&format!("CLUSTER BACKUP DROP MARK '{quoted}'")).await {
            Ok(_) => {}
            Err(e) if e.to_string().contains("there is no backup mark") => {}
            Err(e) => left.push(format!("shard {id}: {e}")),
        }
    }
    left
}

/// `marks --map MAP`: the cluster's marks, and what keeps one from being
/// restored.
async fn list_marks(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let rows = marks_everywhere(&read_map(args.one("map")?)?, options).await?;
    let mut names: Vec<(&str, &str)> = rows.iter().flat_map(|(_, m)| m).map(|m| (m.1.as_str(), m.0.as_str())).collect();
    names.sort();
    let mut seen = std::collections::BTreeSet::new();
    for (at, name) in names {
        if seen.insert(name) {
            match one_point(name, &rows) {
                Ok(points) => println!("{name}  {at}  restorable, map epoch {}", points.first().and_then(|(_, m)| m.5).unwrap_or(0)),
                Err(e) => println!("{name}  {at}  NOT restorable: {e}"),
            }
        }
    }
    Ok(())
}

async fn marks_everywhere(map: &ShardMap, options: &Options) -> std::result::Result<Vec<(ShardId, Vec<MarkRow>)>, String> {
    let mut rows = Vec::new();
    for info in map.shards() {
        let c = connect(map, info.id, options).await?;
        rows.push((info.id, marks_of(&c, info.id).await?));
    }
    Ok(rows)
}

/// `drop-mark --map MAP --mark NAME`.
async fn drop_mark(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let name = args.one("mark")?;
    let mut shards = Vec::new();
    for info in map.shards() {
        shards.push((info.id, connect(&map, info.id, options).await?));
    }
    let left = drop_everywhere(&name.replace('\'', "''"), &shards).await;
    if left.is_empty() { Ok(()) } else { Err(left.join("; ")) }
}

/// `restore --mark NAME`: checks the mark is one point of every shard, writes
/// the map it was taken under, and prints what to run.
async fn restore_mark(name: &str, args: &Args, options: &Options) -> std::result::Result<(), String> {
    let out = args.one("out")?;
    let now = read_map(args.one("map")?)?;
    // A shard the cluster has gained since has no part in the mark; the
    // mark's own map says which must have it.
    let mut rows = marks_everywhere(&now, options).await?;
    let text = rows
        .iter()
        .flat_map(|(_, m)| m)
        .find(|m| m.0 == name)
        .and_then(|m| m.9.clone())
        .ok_or_else(|| format!("no shard has a mark {name:?} (`rdb-shard marks` lists them)"))?;
    let then = ShardMap::from_text(&text).map_err(|e| format!("the mark's map: {e}"))?;
    if then.cluster_id() != now.cluster_id() {
        return Err(format!("the mark is of cluster {:032x}, not {:032x}", then.cluster_id(), now.cluster_id()));
    }
    if let Some(gone) = then.shards().iter().find(|s| now.shard(s.id).is_none()) {
        return Err(format!(
            "shard {} was in the cluster at the mark and is not in the map given, so its archive cannot be checked; add it to the map",
            gone.id
        ));
    }
    rows.retain(|(id, _)| then.shard(*id).is_some());
    let points = one_point(name, &rows)?;
    write_signed(args, out, &then)?;
    let q = name.replace('\'', "'\\''");
    println!("Every shard's archive holds the mark {name:?}. To restore the cluster to it:");
    println!("  1. Stop every gateway, then every shard.");
    println!("  2. Restore each shard into a new directory, with its usual --s3-* flags (its current prefix) and:");
    for (id, _) in &points {
        println!("       shard {id}: --restore-to <new dir> --restore-at-mark '{q}'");
    }
    println!("  3. Start each shard on its new directory (--location) with the map of the mark, {out}, and a NEW");
    println!("     --s3-prefix: the restore is a new timeline, and the old prefix also holds what came after the mark.");
    println!("     Where an address changed since, edit it there and raise the map's epoch by one.");
    println!("     A shard that is a Raft group: copy the restored directory to every member before starting any, and");
    println!("     start them all as a new group.");
    if then.shards().len() < now.shards().len() {
        println!("     Shards added since the mark have no rows in it: leave them stopped, and out of the gateways' map.");
    }
    println!("  4. Roll back what was prepared and undecided at the mark: rdb-shard resolve --map {out} --home <anchor> --grace 0, and again with --database NAME for each other database");
    println!("  5. Start the gateways, with the same map.");
    Ok(())
}

/// A manifest `backup` wrote: the map's path, and each shard's point.
fn read_manifest(path: &str) -> std::result::Result<(String, Vec<(ShardId, String)>), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    let mut map = None;
    let mut points = Vec::new();
    let mut format_ok = false;
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#')) {
        let (k, v) = line.split_once('=').map(|(k, v)| (k.trim(), v.trim())).ok_or_else(|| format!("{path}: {line:?} is not key = value"))?;
        match k {
            "format" => format_ok = v == "rdb-cluster-backup 1",
            "map" => map = Some(v.to_string()),
            _ if k.starts_with("shard ") => {
                let id: ShardId = k[6..].trim().parse().map_err(|_| format!("{path}: {k:?} is not a shard id"))?;
                let at = v.split_whitespace().next().ok_or_else(|| format!("{path}: shard {id} has no point"))?;
                points.push((id, at.to_string()));
            }
            _ => {}
        }
    }
    if !format_ok {
        return Err(format!("{path} is not an rdb-shard cluster backup manifest"));
    }
    Ok((map.ok_or_else(|| format!("{path} names no map"))?, points))
}

async fn cluster_restore(args: &Args, options: &Options) -> std::result::Result<(), String> {
    if let Some(name) = args.opt("mark") {
        return restore_mark(name, args, options).await;
    }
    let manifest = args.one("manifest")?;
    let (map_path, points) = read_manifest(manifest)?;
    let map_path = args.opt("map").map(str::to_string).unwrap_or(map_path);
    let map = read_map(&map_path)?;
    // Each shard's archive must still hold its point; checked while they run.
    let mut missing = Vec::new();
    for (id, at) in &points {
        let c = connect(&map, *id, options).await?;
        let rows = backup_rows(&c, *id).await?;
        let flushed = rows.iter().any(|r| r.0 == "wal" && r.1 == *at);
        let snapshot_before = rows.iter().any(|r| r.0 == "snapshot" && r.1.as_str() <= at.as_str());
        if !flushed || !snapshot_before {
            missing.push(format!(
                "shard {id}: {}",
                if !flushed { format!("no log flush at {at} (pruned, or another prefix?)") } else { format!("no snapshot at or before {at}") }
            ));
        }
    }
    if !missing.is_empty() {
        return Err(format!("the archives cannot restore this backup:\n  {}", missing.join("\n  ")));
    }
    println!("Every shard's archive holds its point. To restore the cluster to it:");
    println!("  1. Stop every gateway, then every shard.");
    println!("  2. Restore each shard into a new directory, with its usual --s3-* flags (its current prefix) and:");
    for (id, at) in &points {
        println!("       shard {id}: --restore-to <new dir> --restore-at-time '{at}'");
    }
    println!("  3. Start each shard on its new directory (--location) with a NEW --s3-prefix: the restore is a new");
    println!("     timeline, and the old prefix also holds what came after the point.");
    println!("  4. Roll back what was prepared and undecided at the cut: rdb-shard resolve --map {map_path} --grace 0, and again with --database NAME for each other database");
    println!("  5. Start the gateways.");
    Ok(())
}

/// Ends the prepared transactions of `shard`, each as decided (`true`:
/// commit), through `run`, and answers what could not be ended. One that
/// cannot does not keep the others waiting, which hold their locks until
/// they are ended.
async fn end_prepared<E: std::fmt::Display>(
    shard: ShardId,
    decided: &[(String, bool)],
    mut run: impl AsyncFnMut(String) -> std::result::Result<(), E>,
) -> Vec<String> {
    let mut left = Vec::new();
    for (gid, commit) in decided {
        let quoted = gid.replace('\'', "''");
        let sql = if *commit { format!("COMMIT PREPARED '{quoted}'") } else { format!("ROLLBACK PREPARED '{quoted}'") };
        let said = match run(sql).await {
            Ok(()) => {
                println!("shard {shard}: {gid} {}", if *commit { "committed" } else { "rolled back" });
                continue;
            }
            Err(e) => e.to_string(),
        };
        // Under strict replication: done here, and its identifier is gone
        // (`Database::publish_ended`).
        if *commit && said.contains("committed on this node, but only") {
            println!("shard {shard}: {gid} committed; its replication peers have not all acknowledged it yet: {said}");
            continue;
        }
        // What the shard says of one it can never commit
        // (`Database::finish_prepared`).
        left.push(if *commit && said.contains("ROLLBACK PREPARED ends it") {
            format!(
                "shard {shard}: {gid} was decided commit, and this shard cannot commit its part: {said}. The other shards' parts \
                 are committed and this one is lost: write its rows again if they are needed, and end it on this shard \
                 with ROLLBACK PREPARED '{quoted}'"
            )
        } else {
            format!("shard {shard}: {gid} was decided {}, and is still prepared: {said}", if *commit { "commit" } else { "abort" })
        });
    }
    left
}

async fn resolve(args: &Args, options: &Options) -> std::result::Result<(), String> {
    let map = read_map(args.one("map")?)?;
    let home: ShardId = match args.opt("home") {
        Some(h) => h.parse().map_err(|_| "--home takes a shard id".to_string())?,
        None => map.shards().first().map(|s| s.id).ok_or("the map has no shards")?,
    };
    let grace: u64 = args.opt("grace").unwrap_or("300").parse().map_err(|_| "--grace takes seconds".to_string())?;
    let anchor = connect(&map, home, options).await?;
    let now_ns = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
    let mut left: Vec<String> = Vec::new();
    for info in map.shards() {
        // A shard that does not answer keeps no other from being resolved.
        let c = match connect(&map, info.id, options).await {
            Ok(c) => c,
            Err(e) => {
                left.push(e);
                continue;
            }
        };
        let prepared: Vec<(String, i64)> = match c.fetch_all("SHOW PREPARED TRANSACTIONS", &[]).await {
            Ok(prepared) => prepared,
            Err(e) => {
                left.push(format!("shard {}: {e}", info.id));
                continue;
            }
        };
        let mut ends = Vec::new();
        for (gid, _) in prepared {
            if !gid.starts_with("rdb2pc:") {
                println!("shard {}: {gid} is not a gateway's; left alone", info.id);
                continue;
            }
            let quoted = gid.replace('\'', "''");
            let decided: Vec<(String,)> = anchor
                .fetch_all(&format!("SHOW SHARD DECISION '{quoted}'"), &[])
                .await
                .map_err(|e| format!("anchor shard {home}: {e}"))?;
            let commit = match decided.first().map(|(d,)| d.as_str()) {
                Some("commit") => true,
                Some(_) => false,
                None => {
                    // rdb2pc:<gateway>:<nanos hex>:<n>
                    let born = gid.split(':').nth(2).and_then(|h| u128::from_str_radix(h, 16).ok()).unwrap_or(0);
                    let age = now_ns.saturating_sub(born) / 1_000_000_000;
                    if age < grace as u128 {
                        println!("shard {}: {gid} is undecided and {age}s old; left for its gateway", info.id);
                        continue;
                    }
                    // Refused when a commit was decided first: the re-read
                    // below then says so.
                    let _ = anchor.run(&format!("SHARD DECIDE '{quoted}' ABORT")).await;
                    // Re-read: a gateway may have decided commit first.
                    let again: Vec<(String,)> = anchor
                        .fetch_all(&format!("SHOW SHARD DECISION '{quoted}'"), &[])
                        .await
                        .map_err(|e| format!("anchor shard {home}: {e}"))?;
                    again.first().is_some_and(|(d,)| d == "commit")
                }
            };
            ends.push((gid, commit));
        }
        left.extend(end_prepared(info.id, &ends, async |sql: String| c.run(&sql).await.map(drop)).await);
    }
    if left.is_empty() { Ok(()) } else { Err(format!("not everything was resolved:\n  {}", left.join("\n  "))) }
}

#[cfg(test)]
mod tests {
    use super::{end_prepared, open_each};

    #[tokio::test]
    async fn a_database_that_does_not_take_the_login_is_named_and_keeps_no_other_from_being_asked() {
        let names = ["a", "shut", "z"].map(str::to_string).to_vec();
        let (opened, shut) = open_each(names, async |name: String| if name == "shut" { Err("no such role") } else { Ok(name.len()) }).await;
        assert_eq!(opened, [("a".to_string(), 1), ("z".to_string(), 1)]);
        assert_eq!(shut, ["shut (no such role)"]);
    }

    #[tokio::test]
    async fn one_that_cannot_be_ended_does_not_keep_the_others_waiting() {
        let decided = [("rdb2pc:g:1:1", true), ("rdb2pc:g:1:2", true), ("rdb2pc:g:1:3", false), ("rdb2pc:g:1:4", true), ("rdb2pc:g:1:5", true)]
            .map(|(gid, commit)| (gid.to_string(), commit));
        let mut sent = Vec::new();
        let left = end_prepared(7, &decided, async |sql: String| {
            sent.push(sql.clone());
            match sql.as_str() {
                "COMMIT PREPARED 'rdb2pc:g:1:1'" => Err("server: it was rolled back and cannot be committed; ROLLBACK PREPARED ends it"),
                "COMMIT PREPARED 'rdb2pc:g:1:2'" => Err("server: whether the Raft group has committed it is not known"),
                "COMMIT PREPARED 'rdb2pc:g:1:4'" => Err("server: transaction 1:5 committed on this node, but only 0 of the 1 peer acknowledgement(s)"),
                _ => Ok(()),
            }
        })
        .await;
        assert_eq!(sent[2..], ["ROLLBACK PREPARED 'rdb2pc:g:1:3'", "COMMIT PREPARED 'rdb2pc:g:1:4'", "COMMIT PREPARED 'rdb2pc:g:1:5'"]);
        assert_eq!(left.len(), 2, "what is committed is not left, its peers behind or not: {left:?}");
        assert!(left[0].contains("is lost") && left[0].ends_with("ROLLBACK PREPARED 'rdb2pc:g:1:1'"), "{}", left[0]);
        assert!(left[1].contains("still prepared") && !left[1].contains("lost"), "{}", left[1]);
    }
}
