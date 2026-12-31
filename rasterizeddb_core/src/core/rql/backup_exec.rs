//! Running the `BACKUP` / `RESTORE` / `SHOW BACKUPS` statements.
//!
//! Kept out of `executor.rs` so that enabling the feature adds a module rather
//! than threading conditional compilation through the main statement dispatch.

use std::sync::Arc;

use log::{error, info};
use smallvec::SmallVec;

use crate::core::backup::manifest::RecoveryTarget;
use crate::core::backup::{self, BackupService};
use crate::core::db_type::DbType;
use crate::core::row::row::{Column, Row};
use crate::memory_pool::MEMORY_POOL;

use super::lexer_backup::BackupStatement;

/// Column metadata a statement's result set carries, or `None` when it reports
/// a count rather than rows.
pub fn result_fields(statement: &BackupStatement) -> Option<Vec<(String, DbType)>> {
    match statement {
        BackupStatement::Show => Some(vec![
            ("kind".to_string(), DbType::STRING),
            ("id".to_string(), DbType::STRING),
            ("created_at".to_string(), DbType::STRING),
            ("start_lsn".to_string(), DbType::I64),
            ("end_lsn".to_string(), DbType::I64),
            ("uncompressed_bytes".to_string(), DbType::I64),
            ("compressed_bytes".to_string(), DbType::I64),
            ("detail".to_string(), DbType::STRING),
            // `full` or `incremental` for a snapshot, `log` for a bundle.
            ("backup_type".to_string(), DbType::STRING),
            // What this backup itself put into the bucket: an incremental
            // one's objects of earlier snapshots are not in it.
            ("stored_bytes".to_string(), DbType::I64),
            // What a restore writes from it, reused objects included.
            ("restored_bytes".to_string(), DbType::I64),
            // Whether every object it names is encrypted before upload.
            ("sealed".to_string(), DbType::BOOL),
            // Whether the second copy has all of it. NULL without one, or
            // when it does not answer.
            ("in_second_copy".to_string(), DbType::BOOL),
        ]),
        BackupStatement::Mark { .. } | BackupStatement::ShowMarks => Some(vec![
            ("name".to_string(), DbType::STRING),
            ("taken_at".to_string(), DbType::STRING),
            // `archived`, or `pending` until the next log flush.
            ("state".to_string(), DbType::STRING),
            // Whether a snapshot in the catalogue can be restored to it.
            ("restorable".to_string(), DbType::STRING),
            // NULL outside a cluster, as the epoch and digest are.
            ("shard".to_string(), DbType::I64),
            ("map_epoch".to_string(), DbType::I64),
            ("map_digest".to_string(), DbType::STRING),
            ("prepared".to_string(), DbType::I64),
            ("points".to_string(), DbType::STRING),
            // The cluster map the shard served, in text form.
            ("map".to_string(), DbType::STRING),
        ]),
        BackupStatement::ShowPrepared => Some(vec![
            ("database".to_string(), DbType::STRING),
            // NULL in the one row of a database that has none.
            ("gid".to_string(), DbType::STRING),
        ]),
        BackupStatement::Restore { .. } => Some(vec![
            ("snapshot_id".to_string(), DbType::STRING),
            ("target_dir".to_string(), DbType::STRING),
            ("recovered_to_lsn".to_string(), DbType::STRING),
            ("files_restored".to_string(), DbType::I64),
            ("bytes_restored".to_string(), DbType::I64),
            ("segments_replayed".to_string(), DbType::I64),
            ("records_applied".to_string(), DbType::I64),
            ("records_discarded".to_string(), DbType::I64),
        ]),
        BackupStatement::VerifyBackup { .. } => Some(
            crate::core::verify::COLUMNS
                .iter()
                .map(|c| (c.to_string(), DbType::STRING))
                .chain([("snapshot_id".to_string(), DbType::STRING)])
                .collect(),
        ),
        BackupStatement::StandbyStatus
        | BackupStatement::StandbyFollow { .. }
        | BackupStatement::StandbyReseed(_) => Some(standby_fields()),
        BackupStatement::RotateKey => Some(vec![("key_id".to_string(), DbType::STRING)]),
        BackupStatement::StandbyPromote(_) => Some(vec![("promoted".to_string(), DbType::STRING)]),
        _ => None,
    }
}

pub async fn execute(statement: BackupStatement) -> Vec<u8> {
    match statement {
        BackupStatement::Snapshot | BackupStatement::SnapshotFull => match require_service() {
            Err(response) => response,
            Ok(service) => match if statement == BackupStatement::SnapshotFull {
                service.snapshot_full().await
            } else {
                service.snapshot_now().await
            } {
                Ok(report) => {
                    info!(
                        "BACKUP DATABASE produced {} ({} bytes compressed)",
                        report.id, report.compressed_bytes
                    );
                    count(report.compressed_bytes)
                }
                Err(e) => {
                    error!("BACKUP DATABASE failed: {e}");
                    failure(&format!("BACKUP DATABASE failed: {e}"))
                }
            },
        },

        BackupStatement::Copy => match require_service() {
            Err(response) => response,
            Ok(service) => match service.copy_now().await {
                Ok(report) => count(report.copied),
                Err(e) => {
                    error!("BACKUP COPY failed: {e}");
                    failure(&format!("BACKUP COPY failed: {e}"))
                }
            },
        },

        BackupStatement::RotateKey => match require_service() {
            Err(response) => response,
            Ok(service) => match service.rotate_encryption_key().await {
                Ok(id) => rows(vec![row(&[Cell::Text(id)])]),
                Err(e) => {
                    error!("BACKUP ROTATE KEY failed: {e}");
                    failure(&format!("BACKUP ROTATE KEY failed: {e}"))
                }
            },
        },

        BackupStatement::ArchiveWal => match require_service() {
            Err(response) => response,
            Ok(service) => match service.archive_wal_barrier().await {
                Ok(report) => count(report.compressed_bytes),
                Err(e) => {
                    error!("BACKUP WAL failed: {e}");
                    failure(&format!("BACKUP WAL failed: {e}"))
                }
            },
        },

        BackupStatement::Prune => match require_service() {
            Err(response) => response,
            Ok(service) => match service.prune().await {
                Ok(removed) => count(removed as u64),
                Err(e) => {
                    error!("BACKUP PRUNE failed: {e}");
                    failure(&format!("BACKUP PRUNE failed: {e}"))
                }
            },
        },

        BackupStatement::Rollover => match require_service() {
            Err(response) => response,
            Ok(service) => match service.rollover_now().await {
                Ok((report, removed)) => {
                    info!(
                        "BACKUP ROLLOVER produced {} and removed {} object(s) from earlier \
                         generations",
                        report.id, removed
                    );
                    count(removed as u64)
                }
                Err(e) => {
                    error!("BACKUP ROLLOVER failed: {e}");
                    failure(&format!("BACKUP ROLLOVER failed: {e}"))
                }
            },
        },

        BackupStatement::Show => match require_service() {
            Err(response) => response,
            // The catalogue a start without the bucket runs on is an empty
            // placeholder; listing it would read as "no backups exist".
            Ok(service) => match service.catalogue_state() {
                backup::CatalogueState::Loaded => rows(show_rows(&service).await),
                _ => failure(&format!(
                    "SHOW BACKUPS cannot list the catalogue: it has not been read from the bucket \
                     ({}). SHOW BACKUP STATUS says why.",
                    match service.catalogue_state() {
                        backup::CatalogueState::Refused { reason, .. } => reason,
                        backup::CatalogueState::Unreachable { last_error, .. } => last_error,
                        backup::CatalogueState::Loaded => String::new(),
                    }
                )),
            },
        },

        BackupStatement::Mark { name, epoch, wait } => match require_service() {
            Err(response) => response,
            Ok(service) => match take_mark(&service, &name, epoch, wait).await {
                Ok(row) => rows(vec![row]),
                Err(e) => failure(&e),
            },
        },

        BackupStatement::DropMark(name) => match require_service() {
            Err(response) => response,
            Ok(service) => match service.drop_mark(&name).await {
                Ok(true) => count(1),
                Ok(false) => failure(&format!("42704: there is no backup mark \"{name}\"")),
                Err(e) => failure(&e.to_string()),
            },
        },

        BackupStatement::ShowMarks => match require_service() {
            Err(response) => response,
            Ok(service) => match service.marks().await {
                Ok(all) => rows(all.iter().map(|(m, archived, restorable)| mark_row(m, *archived, *restorable)).collect()),
                Err(e) => failure(&format!("SHOW CLUSTER MARKS: {e}")),
            },
        },

        BackupStatement::ShowPrepared => match require_service() {
            Err(response) => response,
            Ok(service) => match service.prepared_everywhere() {
                Ok(all) => rows(
                    all.into_iter()
                        .map(|(database, gid)| row(&[Cell::Text(database), gid.map_or(Cell::Null, Cell::Text)]))
                        .collect(),
                ),
                Err(e) => failure(&format!("SHOW CLUSTER PREPARED: {e}")),
            },
        },

        BackupStatement::Restore { target_dir, target, origin } => match require_service() {
            Err(response) => response,
            Ok(service) => restore(&service, &target_dir, target, origin).await,
        },

        BackupStatement::VerifyBackup { scratch_dir, target, origin } => match require_service() {
            Err(response) => response,
            Ok(service) => verify_backup(&service, scratch_dir, target, origin).await,
        },

        BackupStatement::StandbyFollow { name, prefix } => match require_standby() {
            Err(response) => response,
            Ok(standby) => match standby.follow(&name, &prefix).await {
                Ok(status) => rows(vec![standby_row(&status)]),
                Err(e) => {
                    error!("STANDBY FOLLOW DATABASE {name} failed: {e}");
                    failure(&format!("STANDBY FOLLOW DATABASE {name} failed: {e}"))
                }
            },
        },
        BackupStatement::StandbyStop(name) => match require_standby() {
            Err(response) => response,
            Ok(standby) => match standby.stop(&name).await {
                Ok(()) => count(1),
                Err(e) => failure(&format!("STANDBY STOP {name} failed: {e}")),
            },
        },
        BackupStatement::StandbyPromote(name) => match require_standby() {
            Err(response) => response,
            Ok(standby) => match standby.promote(&name).await {
                Ok(message) => rows(vec![row(&[Cell::Text(message)])]),
                Err(e) => {
                    error!("STANDBY PROMOTE {name} failed: {e}");
                    failure(&format!("STANDBY PROMOTE {name} failed: {e}"))
                }
            },
        },
        BackupStatement::StandbyReseed(name) => match require_standby() {
            Err(response) => response,
            Ok(standby) => match standby.reseed(&name).await {
                Ok(status) => rows(vec![standby_row(&status)]),
                Err(e) => {
                    error!("STANDBY RESEED {name} failed: {e}");
                    failure(&format!("STANDBY RESEED {name} failed: {e}"))
                }
            },
        },
        BackupStatement::StandbyStatus => match require_standby() {
            Err(response) => response,
            Ok(standby) => rows(standby.status().iter().map(standby_row).collect()),
        },
    }
}

fn standby_fields() -> Vec<(String, DbType)> {
    vec![
        ("name".to_string(), DbType::STRING),
        ("source_prefix".to_string(), DbType::STRING),
        ("state".to_string(), DbType::STRING),
        ("applied_lsn".to_string(), DbType::I64),
        ("primary_lsn".to_string(), DbType::I64),
        ("lag_secs".to_string(), DbType::STRING),
        ("last_round_at".to_string(), DbType::STRING),
        ("last_error".to_string(), DbType::STRING),
    ]
}

/// One row of `SHOW STANDBY STATUS`. `lag_secs` is text so that "no bundle
/// yet" can be told from "no lag": an empty cell, not a zero.
fn standby_row(status: &backup::standby::StandbyStatus) -> Row {
    row(&[
        Cell::Text(status.name.clone()),
        Cell::Text(status.prefix.clone()),
        Cell::Text(status.state.clone()),
        Cell::Number(status.applied_lsn),
        Cell::Number(status.primary_lsn),
        Cell::Text(status.lag_secs.map(|s| s.to_string()).unwrap_or_default()),
        Cell::Text(
            status
                .last_round_at
                .map(backup::timeutil::format_rfc3339)
                .unwrap_or_default(),
        ),
        Cell::Text(status.last_error.clone().unwrap_or_default()),
    ])
}

fn require_standby() -> Result<Arc<backup::standby::StandbyService>, Vec<u8>> {
    backup::standby::service().ok_or_else(|| {
        failure(
            "standby needs a backup destination: start the server with --s3-bucket (the \
             source's prefix is read with this server's bucket, endpoint and credentials)",
        )
    })
}

async fn restore(
    service: &Arc<BackupService>,
    target_dir: &str,
    target: RecoveryTarget,
    origin: backup::Origin,
) -> Vec<u8> {
    let path = std::path::Path::new(target_dir);

    // Restoring into the directory the server is serving from would swap files
    // underneath every open table. The check is on the resolved path so a
    // relative or symlinked spelling of the same directory is caught too.
    if same_directory(path, std::path::Path::new(service.location())) {
        return failure(
            "RESTORE cannot write into the directory this server is running from. \
             Restore into a new directory, or stop the server and start it with \
             --restore-from-s3 to replace the live database in place.",
        );
    }

    let config = match service.config_of(origin) {
        Ok(config) => config,
        Err(e) => return failure(&format!("RESTORE failed: {e}")),
    };
    match backup::restore_from(&config, path, target).await {
        Ok(report) => {
            info!(
                "RESTORE rebuilt {} from snapshot {}",
                report.target_dir.display(),
                report.snapshot_id
            );
            rows(vec![row(&[
                Cell::Text(report.snapshot_id.clone()),
                Cell::Text(report.target_dir.display().to_string()),
                Cell::Text(
                    report
                        .recovered_to_lsn
                        .map(|l| l.to_string())
                        .unwrap_or_else(|| "end of archive".to_string()),
                ),
                Cell::Number(report.files_restored as u64),
                Cell::Number(report.bytes_restored),
                Cell::Number(report.segments_replayed as u64),
                Cell::Number(report.records_applied),
                Cell::Number(report.records_discarded),
            ])])
        }
        Err(e) => {
            error!("RESTORE failed: {e}");
            failure(&format!("RESTORE failed: {e}"))
        }
    }
}

/// `VERIFY BACKUP` (`BackupService::verify_now`): one row per table, and the
/// statement fails if the restore or any table did, so a scheduled job only
/// has to check that it succeeded.
async fn verify_backup(
    service: &Arc<BackupService>,
    scratch_dir: Option<String>,
    target: RecoveryTarget,
    origin: backup::Origin,
) -> Vec<u8> {
    match service.verify_from(scratch_dir.map(std::path::PathBuf::from), target, origin).await {
        Ok(v) => {
            info!(
                "VERIFY BACKUP: snapshot {} restored ({} files, {} log records applied) and {} table(s) verified",
                v.snapshot_id,
                v.files_restored,
                v.records_applied,
                v.verdicts.len()
            );
            rows(
                v.verdicts
                    .iter()
                    .map(|t| {
                        row(&[
                            Cell::Text(t.table.clone()),
                            Cell::Text(t.rows_decoded.to_string()),
                            Cell::Text(t.columns.to_string()),
                            Cell::Text(t.index_result.clone()),
                            Cell::Text(t.checksum_result.clone()),
                            Cell::Text(t.result()),
                            Cell::Text(v.snapshot_id.clone()),
                        ])
                    })
                    .collect(),
            )
        }
        Err(e) => {
            error!("VERIFY BACKUP failed: {e}");
            failure(&format!("VERIFY BACKUP failed: {e}"))
        }
    }
}

/// `CLUSTER BACKUP MARK`: this server's part. In a cluster of several
/// shards one shard's part alone is no point of the cluster, so it is only
/// taken with the map epoch `rdb-shard backup --mark` names to every shard.
async fn take_mark(service: &Arc<BackupService>, name: &str, epoch: Option<u64>, wait: bool) -> Result<Row, String> {
    #[cfg(feature = "sharding")]
    let shard = match crate::core::shard::map_state::current() {
        None => None,
        Some(served) => {
            let at = served.map.epoch();
            match epoch {
                None if served.map.shards().len() > 1 => {
                    return Err("0A000: this shard is one of several, and a mark has to be taken on all of them at one point: run \
                                `rdb-shard backup --mark <name>`"
                        .to_string());
                }
                Some(e) if e != at => {
                    return Err(format!("40001: this shard serves map epoch {at}, not {e}: a move changed the map; take the mark again"));
                }
                _ => {}
            }
            if crate::core::shard::ownership::current().is_some_and(|o| !o.fenced.is_empty()) {
                return Err("55006: a range of this shard is fenced for a move; take the mark after it".to_string());
            }
            Some(backup::marks::ShardAt {
                shard: served.shard_id,
                map_epoch: at,
                map_digest: format!("{:016x}", served.map.digest()),
                map: served.map.to_text(),
                signature: served.signature.as_ref().map(|s| s.iter().map(|b| format!("{b:02x}")).collect()),
            })
        }
    };
    #[cfg(not(feature = "sharding"))]
    let shard = None;
    if epoch.is_some() && shard.is_none() {
        return Err("55000: this server is not a shard (--role shard), so it serves no map epoch".to_string());
    }
    #[cfg(feature = "sharding_raft")]
    if !crate::core::shard::raft_apply::answers_for_shard() {
        return Err("25006: a mark is taken on the leader of a shard's Raft group".to_string());
    }
    let mark = service.take_mark(name, shard).await.map_err(|e| e.to_string())?;
    // The map may have moved on between the look above and the point.
    #[cfg(feature = "sharding")]
    if let Some(at) = &mark.shard
        && (crate::core::shard::map_state::current().is_none_or(|s| s.map.epoch() != at.map_epoch)
            || crate::core::shard::ownership::current().is_some_and(|o| !o.fenced.is_empty()))
    {
        let _ = service.drop_mark(name).await;
        return Err("40001: a move changed the map while the mark was taken; take it again".to_string());
    }
    if wait {
        service.archive_wal_barrier().await.map_err(|e| format!("the mark is taken but not archived yet: {e}"))?;
    }
    let all = service.marks().await.map_err(|e| e.to_string())?;
    let (archived, restorable) = all.iter().find(|(m, _, _)| m.name == name).map_or((false, false), |(_, a, r)| (*a, *r));
    Ok(mark_row(&mark, archived, restorable))
}

fn mark_row(m: &backup::marks::BackupMark, archived: bool, restorable: bool) -> Row {
    let shard = m.shard.as_ref();
    let number = |n: Option<u64>| n.map_or(Cell::Null, Cell::Number);
    row(&[
        Cell::Text(m.name.clone()),
        Cell::Text(backup::timeutil::format_rfc3339(m.taken_at)),
        Cell::Text(if archived { "archived" } else { "pending" }.to_string()),
        Cell::Text(if restorable { "yes" } else { "no" }.to_string()),
        number(shard.map(|s| s.shard as u64)),
        number(shard.map(|s| s.map_epoch)),
        shard.map_or(Cell::Null, |s| Cell::Text(s.map_digest.clone())),
        Cell::Number(m.prepared.len() as u64),
        Cell::Text(m.points()),
        shard.map_or(Cell::Null, |s| Cell::Text(s.map.clone())),
    ])
}

pub(crate) async fn show_rows(service: &Arc<BackupService>) -> Vec<Row> {
    use backup::copy::CopyHolds;
    // Both at once: neither waits for the other.
    let (copied, manifest) = tokio::join!(service.copy_holds(), service.manifest_snapshot());
    let in_copy = |keys: Vec<&str>| match &copied {
        CopyHolds::Objects(held) => Cell::Flag(keys.iter().all(|key| held.contains(*key))),
        CopyHolds::NotConfigured | CopyHolds::Unknown(_) => Cell::Null,
    };
    // Said in the row, or its NULL would read as if there were no copy.
    let silent = match &copied {
        CopyHolds::Unknown(why) => format!("; {why}"),
        _ => String::new(),
    };
    let sealed = |key: &str| backup::crypt::key_id_of(key).is_some();
    let mut out = Vec::with_capacity(manifest.snapshots.len() + manifest.segments.len());

    for snapshot in manifest.snapshots_newest_first() {
        out.push(row(&[
            Cell::Text("snapshot".to_string()),
            Cell::Text(snapshot.id.clone()),
            Cell::Text(backup::timeutil::format_rfc3339(snapshot.finished_at)),
            Cell::Number(snapshot.start_lsn),
            Cell::Number(snapshot.end_lsn),
            Cell::Number(snapshot.uncompressed_bytes),
            Cell::Number(snapshot.compressed_bytes),
            Cell::Text(format!(
                "{}{}{} files, zstd level {}, s3://{}/{}{}{silent}",
                coverage_warning(snapshot),
                reuse_note(snapshot),
                snapshot.file_count,
                snapshot.compression_level,
                service.config().bucket,
                snapshot.key,
                cold_note(snapshot)
            )),
            Cell::Text(if snapshot.reuses().is_empty() { "full" } else { "incremental" }.to_string()),
            Cell::Number(snapshot.compressed_bytes),
            Cell::Number(snapshot.uncompressed_bytes),
            Cell::Flag(snapshot.keys().all(sealed)),
            in_copy(snapshot.keys().collect()),
        ]));
    }

    for segment in manifest.segments_ordered().into_iter().rev() {
        out.push(row(&[
            Cell::Text("wal".to_string()),
            Cell::Text(format!("{:016x}", segment.sequence)),
            Cell::Text(backup::timeutil::format_rfc3339(segment.archived_at)),
            Cell::Number(segment.first_lsn),
            Cell::Number(segment.last_lsn),
            Cell::Number(segment.uncompressed_bytes),
            Cell::Number(segment.compressed_bytes),
            Cell::Text(format!(
                "{} segments, s3://{}/{}{silent}",
                segment.segment_count,
                service.config().bucket,
                segment.key
            )),
            Cell::Text("log".to_string()),
            Cell::Number(segment.compressed_bytes),
            Cell::Number(segment.uncompressed_bytes),
            Cell::Flag(sealed(&segment.key)),
            in_copy(vec![segment.key.as_str()]),
        ]));
    }

    out
}

/// Leads a snapshot's detail when it is not a complete backup: a restore of
/// it brings these tables back as missing, and a row that reads like every
/// other would let that go unseen until then.
pub fn coverage_warning(snapshot: &backup::manifest::SnapshotEntry) -> String {
    if snapshot.uncovered.is_empty() {
        return String::new();
    }
    format!(
        "INCOMPLETE: {} table(s) not in this snapshot: {}. ",
        snapshot.uncovered.len(),
        snapshot
            .uncovered
            .iter()
            .map(|u| format!("{} ({})", u.qualified(), u.reason))
            .collect::<Vec<_>>()
            .join("; ")
    )
}

/// Says of an incremental snapshot what it rests on.
fn reuse_note(snapshot: &backup::manifest::SnapshotEntry) -> String {
    match snapshot.reuses().len() {
        0 => String::new(),
        n => format!("incremental, with objects of {n} earlier snapshot(s); "),
    }
}

/// What a snapshot holds of tables on a key/value store, which come back as
/// of their copy rather than the restore's target.
fn cold_note(snapshot: &backup::manifest::SnapshotEntry) -> String {
    match snapshot.cold_copied_at {
        Some(at) if !snapshot.cold_tables.is_empty() => format!(
            "; {} key/value table(s) copied at {}, restored as of then",
            snapshot.cold_tables.len(),
            backup::timeutil::format_rfc3339(at)
        ),
        _ => String::new(),
    }
}

/// Two paths naming the same directory, as far as the filesystem is concerned.
///
/// Falls back to a textual comparison for a path that does not exist yet, which
/// is the normal case for a restore destination.
fn same_directory(a: &std::path::Path, b: &std::path::Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

fn require_service() -> Result<Arc<BackupService>, Vec<u8>> {
    backup::service().ok_or_else(|| {
        failure(
            "no backup destination is configured. Start the server with --s3-bucket \
             (and --s3-region / --s3-endpoint as needed) to enable backups.",
        )
    })
}

// ---- result encoding -------------------------------------------------------

enum Cell {
    Text(String),
    Number(u64),
    Flag(bool),
    Null,
}

fn row(cells: &[Cell]) -> Row {
    let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
    for (index, cell) in cells.iter().enumerate() {
        let (bytes, column_type): (Vec<u8>, DbType) = match cell {
            Cell::Text(text) => (text.as_bytes().to_vec(), DbType::STRING),
            Cell::Number(n) => (
                crate::core::value_codec::count_as_bigint(*n).to_le_bytes().to_vec(),
                DbType::I64,
            ),
            Cell::Flag(b) => (vec![u8::from(*b)], DbType::BOOL),
            Cell::Null => (Vec::new(), DbType::NULL),
        };
        let mut block = MEMORY_POOL.acquire(bytes.len());
        block.into_slice_mut().copy_from_slice(&bytes);
        columns.push(Column {
            schema_id: crate::core::row::row::schema_id_of(index as u64),
            data: block,
            column_type,
        });
    }

    let length = columns.iter().map(|c| c.data.len()).sum::<usize>();
    Row {
        position: 0,
        columns,
        #[cfg(feature = "enable_long_row")]
        length: length as u64,
        #[cfg(not(feature = "enable_long_row"))]
        length: length as u32,
    }
}

fn rows(rows: Vec<Row>) -> Vec<u8> {
    let mut out = vec![2u8];
    for row in &rows {
        row.extend_serialized(&mut out);
    }
    out
}

fn count(n: u64) -> Vec<u8> {
    let mut out = vec![0u8];
    out.extend_from_slice(&n.to_le_bytes());
    out
}

fn failure(message: &str) -> Vec<u8> {
    let mut out = vec![3u8];
    out.extend_from_slice(message.as_bytes());
    out
}
