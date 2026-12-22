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

async fn show_rows(service: &Arc<BackupService>) -> Vec<Row> {
    let manifest = service.manifest_snapshot().await;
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
                "{}{}{} files, zstd level {}, s3://{}/{}{}",
                coverage_warning(snapshot),
                reuse_note(snapshot),
                snapshot.file_count,
                snapshot.compression_level,
                service.config().bucket,
                snapshot.key,
                cold_note(snapshot)
            )),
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
                "{} segments, s3://{}/{}",
                segment.segment_count,
                service.config().bucket,
                segment.key
            )),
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
