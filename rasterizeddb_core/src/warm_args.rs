//! What a clean stop hands to the next start (`core::warm_file`).

#[derive(clap::Args, Debug, Clone)]
pub struct WarmArgs {
    /// Keep the key/value store (`--kv-port`, `KV …`) over a clean stop: it is
    /// written to `kv.warm` in each database's directory as the server ends,
    /// and read once by the next start. After a crash, or once another start
    /// came in between, the store is empty as without this. Off by default: a
    /// stop takes the time to write it and a start the time to read it. With
    /// `--kv-persist`, which saves at a stop too, this does nothing.
    #[cfg(feature = "kv_cache")]
    #[arg(long = "kv-warm-restart", default_value_t = false)]
    pub kv_warm_restart: bool,

    /// Keep the totals per statement (`SHOW QUERY STATS`,
    /// `pg_stat_statements`) over a clean stop, in `stats.warm` in each
    /// database's directory. A crash loses them.
    #[cfg(feature = "query_stats")]
    #[arg(long = "stats-warm-restart", value_name = "on|off", default_value = "on")]
    pub stats_warm_restart: String,
}

impl WarmArgs {
    /// Before any database opens: an open reads the files.
    pub fn apply(&self) -> Result<(), String> {
        #[cfg(feature = "kv_cache")]
        rasterizeddb_core::core::kv_cache::set_warm_restart(self.kv_warm_restart);
        #[cfg(feature = "query_stats")]
        rasterizeddb_core::core::query_stats::set_warm_restart(
            rasterizeddb_core::core::introspect::parse_bool(&self.stats_warm_restart)
                .map_err(|e| format!("--stats-warm-restart: {e}"))?,
        );
        Ok(())
    }
}
