//! Starting a node as a shard (sharding-plan.md B1a.1, B1a.3, B0.8).
//!
//! `--role shard --cluster-map FILE --shard-id N [--cluster-id HEX]`:
//! 1. the WAL must be on (a shard's ownership and its moves are logged);
//! 2. the map file (text or binary form, `rasterizeddb_router::ShardMap`)
//!    must name this cluster and this shard;
//! 3. its epoch must be at least the highest this data directory has seen,
//!    and at an equal epoch its digest must match: two maps under one epoch
//!    mean someone edited one without raising it, and serving either could
//!    route a row two ways;
//! 4. the directory is marked `shard_v1` (`incompat_features`), so a build
//!    without `sharding` refuses it instead of serving every range;
//! 5. the shard's ranges are installed as its [`Ownership`].
//!
//! A map installed at runtime (`SHARD MAP INSTALL`) is kept in the data
//! directory ([`INSTALLED_MAP_FILE`], with its signature), and a start takes
//! the newer of it and `--cluster-map`: the epoch file alone would make a
//! restart after any map change refuse the configured, older map for good.

use std::path::{Path, PathBuf};

use rasterizeddb_router::ShardMap;

use super::ownership::{self, Ownership};

/// What a start was given.
#[derive(Clone, Debug)]
pub struct ShardConfig {
    /// The data directory: where the epoch file and the marker live.
    pub data_dir: PathBuf,
    pub map_file: PathBuf,
    pub shard_id: u32,
    /// When given, the map must name this cluster.
    pub cluster_id: Option<u128>,
    /// When given, maps must carry this authority's signature (ML-DSA-65,
    /// or Ed25519 for an older key).
    pub authority_key: Option<Vec<u8>>,
}

/// A started shard.
#[derive(Clone, Debug)]
pub struct ShardStarted {
    pub map: ShardMap,
    pub shard_id: u32,
}

/// The file recording the highest map epoch, and its digest, this directory
/// has served under.
pub const EPOCH_FILE: &str = "rdb_shard_epoch";

/// The last map installed at runtime, in binary form, and its signature
/// (`<file>.sig`, hex) when it came with one.
pub const INSTALLED_MAP_FILE: &str = "rdb_shard_map";

/// Keeps a map installed at runtime, durably, for the next start: its
/// signature first, then the map, each written beside, synced and renamed
/// over. A signature left from an older map with no new one is removed.
pub fn keep_installed(dir: &Path, map: &ShardMap, signature: Option<&[u8]>) -> Result<(), String> {
    use std::io::Write;
    let write = |name: &str, bytes: &[u8]| -> Result<(), String> {
        let path = dir.join(name);
        let tmp = dir.join(format!("{name}.tmp"));
        let io = |e: std::io::Error| format!("cannot keep the installed map in {}: {e}", path.display());
        let mut f = std::fs::File::create(&tmp).map_err(io)?;
        f.write_all(bytes).map_err(io)?;
        f.sync_all().map_err(io)?;
        drop(f);
        std::fs::rename(&tmp, &path).map_err(io)
    };
    let sig_name = format!("{INSTALLED_MAP_FILE}.sig");
    match signature {
        Some(sig) => write(&sig_name, sig.iter().map(|b| format!("{b:02x}")).collect::<String>().as_bytes())?,
        None => match std::fs::remove_file(dir.join(&sig_name)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("cannot remove the old map signature: {e}")),
        },
    }
    write(INSTALLED_MAP_FILE, &map.to_binary())?;
    crate::core::sync_path::sync_dir(dir).map(|_| ()).map_err(|e| format!("cannot sync {}: {e}", dir.display()))
}

/// The map a start serves, and the file it came from: `--cluster-map`, or
/// the one kept from a runtime install when that is at a higher epoch.
pub fn map_to_serve(config: &ShardConfig) -> Result<(ShardMap, PathBuf), String> {
    let configured = read_map(&config.map_file)?;
    let kept_path = config.data_dir.join(INSTALLED_MAP_FILE);
    if !kept_path.exists() {
        return Ok((configured, config.map_file.clone()));
    }
    let kept = read_map(&kept_path)?;
    if kept.epoch() > configured.epoch() {
        log::warn!(
            "the cluster map {} is at epoch {}; serving the map installed here since, at epoch {} ({})",
            config.map_file.display(),
            configured.epoch(),
            kept.epoch(),
            kept_path.display()
        );
        Ok((kept, kept_path))
    } else {
        Ok((configured, config.map_file.clone()))
    }
}

/// Reads a map in either form, by its first bytes.
pub fn read_map(path: &Path) -> Result<ShardMap, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("cannot read the cluster map {}: {e}", path.display()))?;
    if bytes.starts_with(&rasterizeddb_router::shard_map::BINARY_MAGIC) {
        ShardMap::from_binary(&bytes)
    } else {
        let text = String::from_utf8(bytes).map_err(|_| format!("the cluster map {} is not UTF-8 text", path.display()))?;
        ShardMap::from_text(&text)
    }
    .map_err(|e| format!("the cluster map {}: {e}", path.display()))
}

/// The highest `(epoch, digest)` recorded in `dir`, if any.
pub fn recorded_epoch(dir: &Path) -> Result<Option<(u64, u64)>, String> {
    let path = dir.join(EPOCH_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
    };
    let mut words = text.split_whitespace();
    let epoch = words.next().and_then(|w| w.parse::<u64>().ok());
    let digest = words.next().and_then(|w| u64::from_str_radix(w, 16).ok());
    match (epoch, digest) {
        (Some(e), Some(d)) => Ok(Some((e, d))),
        _ => Err(format!("{} is malformed; it holds `<epoch> <digest hex>`", path.display())),
    }
}

/// Records `(epoch, digest)` durably: written beside, synced, renamed over,
/// and the directory synced.
pub fn record_epoch(dir: &Path, epoch: u64, digest: u64) -> Result<(), String> {
    use std::io::Write;
    let path = dir.join(EPOCH_FILE);
    let tmp = dir.join(format!("{EPOCH_FILE}.tmp"));
    let io = |e: std::io::Error| format!("cannot record the map epoch in {}: {e}", path.display());
    let mut f = std::fs::File::create(&tmp).map_err(io)?;
    f.write_all(format!("{epoch} {digest:016x}\n").as_bytes()).map_err(io)?;
    f.sync_all().map_err(io)?;
    drop(f);
    std::fs::rename(&tmp, &path).map_err(io)?;
    crate::core::sync_path::sync_dir(dir).map_err(io)?;
    Ok(())
}

/// Checks `map` against what `dir` has served: never a lower epoch, never a
/// different map under the same one.
pub fn check_epoch(dir: &Path, map: &ShardMap) -> Result<(), String> {
    if let Some((epoch, digest)) = recorded_epoch(dir)? {
        if map.epoch() < epoch {
            return Err(format!(
                "57P03: the cluster map is at epoch {}, but this shard has served epoch {epoch}; reload a current map",
                map.epoch()
            ));
        }
        if map.epoch() == epoch && map.digest() != digest {
            return Err(format!(
                "57P03: the cluster map at epoch {epoch} has digest {:016x}, but this shard served epoch {epoch} with digest {digest:016x}; a changed map must raise its epoch",
                map.digest()
            ));
        }
    }
    Ok(())
}

/// Starts this node as a shard (module docs).
pub fn start(config: &ShardConfig) -> Result<ShardStarted, String> {
    if !crate::wal_enabled() {
        return Err("--role shard needs the write-ahead log, which is turned off".to_string());
    }
    let (map, map_path) = map_to_serve(config)?;
    if let Some(key) = &config.authority_key {
        super::signing::set_authority(key.clone());
    }
    // The map chosen is checked as fully as a configured one: its signature,
    // cluster, placement and epoch.
    let signature = super::signing::read_signature(&map_path)?;
    super::signing::check(&map, signature.as_deref())?;
    if let Some(cluster) = config.cluster_id
        && cluster != map.cluster_id()
    {
        return Err(format!(
            "the cluster map is for cluster {:032x}, not {cluster:032x}",
            map.cluster_id()
        ));
    }
    // A shard id the map does not name yet is a node joining the cluster
    // (`rdb-shard split` adds it to the map, then moves a range to it). It
    // owns nothing until then: every partition is another shard's, so it
    // refuses every keyed statement rather than hold rows of its own.
    if map.shard(config.shard_id).is_none() {
        log::warn!(
            "the cluster map (epoch {}) has no shard {}: starting as a joining shard that owns no range until a map naming it is installed",
            map.epoch(),
            config.shard_id
        );
    }
    for (lo, hi) in map.ranges_of(config.shard_id) {
        crate::core::policy_hooks::placement().may_place(lo, hi, config.shard_id, &[])?;
    }
    std::fs::create_dir_all(&config.data_dir)
        .map_err(|e| format!("cannot create {}: {e}", config.data_dir.display()))?;
    check_epoch(&config.data_dir, &map)?;
    #[cfg(feature = "s3_backup")]
    crate::core::backup::marks::check_first_map(&config.data_dir, &map, config.shard_id)?;
    crate::core::database::incompat::require(&config.data_dir, crate::core::database::incompat::SHARD_V1)
        .map_err(|e| format!("cannot mark {} as a shard: {e}", config.data_dir.display()))?;
    record_epoch(&config.data_dir, map.epoch(), map.digest())?;
    let kept = ownership::read_state(&config.data_dir)?;
    ownership::set_data_dir(config.data_dir.clone());
    ownership::install(Ownership {
        shard_id: config.shard_id,
        map_epoch: map.epoch(),
        owned: map.ranges_of(config.shard_id),
        ..kept
    });
    super::map_state::install(map.clone(), config.shard_id, signature);
    Ok(ShardStarted { map, shard_id: config.shard_id })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rasterizeddb_router::shard_map::ShardInfo;

    fn map() -> ShardMap {
        let shards = (0..2).map(|i| ShardInfo { id: i, addr: format!("shard{i}:7700"), standbys: vec![] }).collect();
        ShardMap::initial(0xabc, shards).unwrap()
    }

    fn config(dir: &Path) -> ShardConfig {
        ShardConfig { data_dir: dir.join("data"), map_file: dir.join("cluster.map"), shard_id: 1, cluster_id: None, authority_key: None }
    }

    /// A restart after a runtime map install serves the installed map: the
    /// configured file is older, and the epoch file would refuse it.
    #[test]
    fn a_restart_serves_the_map_installed_since_not_the_older_configured_one() {
        let dir = tempfile::tempdir().unwrap();
        let c = config(dir.path());
        std::fs::create_dir_all(&c.data_dir).unwrap();
        let first = map();
        std::fs::write(&c.map_file, first.to_text()).unwrap();
        record_epoch(&c.data_dir, first.epoch(), first.digest()).unwrap();

        // At runtime: a newer map, kept, then its epoch recorded (the order
        // SHARD MAP INSTALL uses).
        let second = first.reassign(0, 16, 1).unwrap();
        assert!(second.epoch() > first.epoch());
        keep_installed(&c.data_dir, &second, Some(&[0xde, 0xad])).unwrap();
        record_epoch(&c.data_dir, second.epoch(), second.digest()).unwrap();
        // What the start would have done before: refused for good.
        assert!(check_epoch(&c.data_dir, &first).unwrap_err().contains("has served epoch"));

        let (served, from) = map_to_serve(&c).unwrap();
        assert_eq!((served.epoch(), served.digest()), (second.epoch(), second.digest()));
        assert_eq!(from, c.data_dir.join(INSTALLED_MAP_FILE));
        check_epoch(&c.data_dir, &served).unwrap();
        // Its signature is kept beside it, where the start reads it.
        assert_eq!(super::super::signing::read_signature(&from).unwrap(), Some(vec![0xde, 0xad]));

        // A configured map newer still wins over the kept one.
        let third = second.reassign(16, 32, 1).unwrap();
        std::fs::write(&c.map_file, third.to_text()).unwrap();
        let (served, from) = map_to_serve(&c).unwrap();
        assert_eq!(served.epoch(), third.epoch());
        assert_eq!(from, c.map_file);

        // A map installed without a signature drops the old one's.
        keep_installed(&c.data_dir, &third, None).unwrap();
        assert_eq!(super::super::signing::read_signature(&c.data_dir.join(INSTALLED_MAP_FILE)).unwrap(), None);
    }

    /// No installed map: the configured one, as before.
    #[test]
    fn without_an_installed_map_the_configured_one_is_served() {
        let dir = tempfile::tempdir().unwrap();
        let c = config(dir.path());
        std::fs::create_dir_all(&c.data_dir).unwrap();
        std::fs::write(&c.map_file, map().to_text()).unwrap();
        let (served, from) = map_to_serve(&c).unwrap();
        assert_eq!(served.digest(), map().digest());
        assert_eq!(from, c.map_file);
    }
}
