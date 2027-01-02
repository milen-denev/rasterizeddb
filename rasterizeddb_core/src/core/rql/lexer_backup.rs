//! `BACKUP`, `RESTORE` and `SHOW BACKUPS`.
//!
//! These are the same operations the CLI flags drive, reachable over the wire
//! so an operator does not need shell access to the database host to take a
//! snapshot or inspect what has been archived.
//!
//! One thing is deliberately *not* reachable from SQL: restoring over the live
//! directory. A statement that swapped the files underneath the server that was
//! executing it would leave every open table reading storage that no longer
//! describes what it thinks it does. `RESTORE ... TO '<dir>'` therefore always
//! writes somewhere new — which is enough for cloning, for verifying a backup,
//! and for recovering onto a fresh host — and restoring in place is the CLI's
//! `--restore-from-s3`, which runs before any table is opened.

use crate::core::backup::Origin;
use crate::core::backup::manifest::RecoveryTarget;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackupStatement {
    /// Full snapshot, followed by an archive flush so it is immediately
    /// restorable.
    Snapshot,
    /// `BACKUP DATABASE FULL`: a snapshot that reuses nothing an earlier one
    /// stored.
    SnapshotFull,
    /// `BACKUP COPY`: bring the second copy up to date now.
    Copy,
    /// `BACKUP ROTATE KEY`: seal from now on under a new data key.
    RotateKey,
    /// Cut the log and upload everything staged. The point-in-time barrier.
    ArchiveWal,
    /// List what the catalogue holds.
    Show,
    /// `CLUSTER BACKUP MARK '<name>' [EPOCH <n>] [NOWAIT]`: name this
    /// instant as a point a restore can stop at (`core::backup::marks`).
    /// `epoch`: the cluster map every shard must serve for it, given by
    /// `rdb-shard backup --mark`, which sends this to each. `NOWAIT` leaves
    /// archiving it to the next flush.
    Mark { name: String, epoch: Option<u64>, wait: bool },
    /// `CLUSTER BACKUP DROP MARK '<name>'`.
    DropMark(String),
    /// `SHOW CLUSTER MARKS`.
    ShowMarks,
    /// `SHOW CLUSTER PREPARED`: the prepared transactions of every database
    /// the backup holds, which `rdb-shard backup` waits for.
    ShowPrepared,
    /// Apply the retention policy now.
    Prune,
    /// Take a fresh full snapshot and delete every earlier generation.
    ///
    /// The manual form of the scheduled rollover, and the way to test that the
    /// schedule will do what it says without waiting hours for it.
    Rollover,
    /// Rebuild into a directory that is not the live one.
    Restore {
        target_dir: String,
        target: RecoveryTarget,
        /// The backup, or with `FROM COPY` its second copy.
        origin: Origin,
    },
    /// `VERIFY BACKUP [FROM SNAPSHOT '<id>' | AT LSN n | AT TIME '<t>' |
    /// LATEST] [TO '<scratch dir>']`: restore into a scratch directory (every
    /// archive checksum read to its end), open it, verify every table
    /// (`core::verify`), and remove it. The scratch directory defaults to a
    /// sibling of the data directory.
    VerifyBackup {
        scratch_dir: Option<String>,
        target: RecoveryTarget,
        origin: Origin,
    },
    /// `STANDBY FOLLOW DATABASE <name> FROM S3 PREFIX '<prefix>'`: keep a
    /// closed copy of another server's database from its backup prefix, in
    /// this server's bucket (`core::backup::standby`).
    StandbyFollow { name: String, prefix: String },
    /// `STANDBY STOP <name>`: stop following and remove the copy.
    StandbyStop(String),
    /// `STANDBY PROMOTE <name>`: a last round, then a database of this server.
    StandbyPromote(String),
    /// `STANDBY RESEED <name>`: a new copy from the newest snapshot.
    StandbyReseed(String),
    /// `SHOW STANDBY STATUS`.
    StandbyStatus,
}

/// Parses a backup statement, or returns why it could not.
///
/// Returns `Ok(None)` when the text is not a backup statement at all, so the
/// caller can go on trying other grammars.
pub fn parse(sql: &str) -> Result<Option<BackupStatement>, String> {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    // Asked of every statement, whose words may be millions: the first one
    // says whether it can be one of these.
    let first = trimmed.split_whitespace().next().unwrap_or("");
    if !["BACKUP", "RESTORE", "VERIFY", "CLUSTER", "SHOW", "STANDBY"].iter().any(|w| first.eq_ignore_ascii_case(w)) {
        return Ok(None);
    }
    let words = tokenize(trimmed);
    if words.is_empty() {
        return Ok(None);
    }

    match words[0].to_ascii_uppercase().as_str() {
        "BACKUP" => parse_backup(&words).map(Some),
        "RESTORE" => parse_restore(&words).map(Some),
        "CLUSTER" if words.get(1).is_some_and(|w| w.eq_ignore_ascii_case("BACKUP")) => parse_mark(&words).map(Some),
        "SHOW" if words.len() == 3 && words[1].eq_ignore_ascii_case("CLUSTER") && words[2].eq_ignore_ascii_case("MARKS") => {
            Ok(Some(BackupStatement::ShowMarks))
        }
        "SHOW" if words.len() == 3 && words[1].eq_ignore_ascii_case("CLUSTER") && words[2].eq_ignore_ascii_case("PREPARED") => {
            Ok(Some(BackupStatement::ShowPrepared))
        }
        "VERIFY" if words.len() >= 2 && words[1].eq_ignore_ascii_case("BACKUP") => {
            parse_verify_backup(&words).map(Some)
        }
        "SHOW" if words.len() >= 2 && words[1].eq_ignore_ascii_case("BACKUPS") => {
            Ok(Some(BackupStatement::Show))
        }
        "SHOW" if words.len() >= 2 && words[1].eq_ignore_ascii_case("STANDBY") => {
            match words.get(2) {
                None if words.len() == 2 => Ok(Some(BackupStatement::StandbyStatus)),
                Some(w) if w.eq_ignore_ascii_case("STATUS") && words.len() == 3 => {
                    Ok(Some(BackupStatement::StandbyStatus))
                }
                _ => Err("the statement is SHOW STANDBY STATUS".to_string()),
            }
        }
        "STANDBY" => parse_standby(&words).map(Some),
        _ => Ok(None),
    }
}

fn parse_backup(words: &[String]) -> Result<BackupStatement, String> {
    let Some(what) = words.get(1) else {
        return Err(
            "BACKUP needs a subject: BACKUP DATABASE, BACKUP WAL, or BACKUP PRUNE".to_string(),
        );
    };

    match what.to_ascii_uppercase().as_str() {
        // `TO S3` is accepted and ignored: there is one configured destination
        // and naming it reads better in a runbook than leaving it implicit.
        "DATABASE" | "SNAPSHOT" => match words.get(2) {
            Some(w) if w.eq_ignore_ascii_case("FULL") => Ok(BackupStatement::SnapshotFull),
            _ => Ok(BackupStatement::Snapshot),
        },
        "COPY" => Ok(BackupStatement::Copy),
        "ROTATE" if words.get(2).is_some_and(|w| w.eq_ignore_ascii_case("KEY")) => Ok(BackupStatement::RotateKey),
        "WAL" | "LOG" => Ok(BackupStatement::ArchiveWal),
        "PRUNE" => Ok(BackupStatement::Prune),
        "ROLLOVER" => Ok(BackupStatement::Rollover),
        other => Err(format!(
            "BACKUP {other} is not something this engine backs up; \
             expected DATABASE [FULL], WAL, PRUNE, ROLLOVER, COPY or ROTATE KEY"
        )),
    }
}

/// The marks' statements ([`BackupStatement::Mark`]).
fn parse_mark(words: &[String]) -> Result<BackupStatement, String> {
    const FORMS: &str = "CLUSTER BACKUP MARK '<name>' [EPOCH <n>] [NOWAIT] or CLUSTER BACKUP DROP MARK '<name>'";
    let is = |at: usize, k: &str| words.get(at).is_some_and(|w| w.eq_ignore_ascii_case(k));
    let quoted = |at: usize| words.get(at).filter(|w| w.starts_with('\'')).map(|w| unquote(w)).ok_or(format!("the statement is {FORMS}"));
    if is(2, "DROP") && is(3, "MARK") && words.len() == 5 {
        return Ok(BackupStatement::DropMark(quoted(4)?));
    }
    if !is(2, "MARK") {
        return Err(format!("the statement is {FORMS}"));
    }
    let name = quoted(3)?;
    let mut at = 4;
    let mut epoch = None;
    if is(at, "EPOCH") {
        epoch = Some(words.get(at + 1).and_then(|w| w.parse().ok()).ok_or(format!("EPOCH takes a map epoch: {FORMS}"))?);
        at += 2;
    }
    let wait = !is(at, "NOWAIT");
    if !wait {
        at += 1;
    }
    if at != words.len() {
        return Err(format!("the statement is {FORMS}"));
    }
    Ok(BackupStatement::Mark { name, epoch, wait })
}

/// `STANDBY FOLLOW DATABASE <name> FROM S3 PREFIX '<prefix>'`, and
/// `STANDBY STOP|PROMOTE|RESEED [DATABASE] <name>`.
fn parse_standby(words: &[String]) -> Result<BackupStatement, String> {
    const FORMS: &str = "STANDBY FOLLOW DATABASE <name> FROM S3 PREFIX '<prefix>', \
                         STANDBY STOP <name>, STANDBY PROMOTE <name> or STANDBY RESEED <name>";
    let keyword = |at: usize, expected: &str| {
        words.get(at).is_some_and(|w| w.eq_ignore_ascii_case(expected))
    };
    let verb = words
        .get(1)
        .map(|w| w.to_ascii_uppercase())
        .ok_or_else(|| format!("STANDBY needs a verb: {FORMS}"))?;
    match verb.as_str() {
        "FOLLOW" => {
            if !keyword(2, "DATABASE") {
                return Err(format!("expected STANDBY FOLLOW DATABASE <name> ...; {FORMS}"));
            }
            let name = words
                .get(3)
                .map(|w| unquote(w))
                .filter(|n| !n.is_empty())
                .ok_or("STANDBY FOLLOW DATABASE needs the database's name")?;
            if !(keyword(4, "FROM") && keyword(5, "S3") && keyword(6, "PREFIX")) {
                return Err(format!(
                    "STANDBY FOLLOW DATABASE {name} needs FROM S3 PREFIX '<prefix>': the source's \
                     backup prefix in this server's bucket"
                ));
            }
            let raw = words
                .get(7)
                .ok_or("FROM S3 PREFIX needs the prefix, as in FROM S3 PREFIX 'shards/shard-07'")?;
            if words.len() > 8 {
                return Err(format!("unexpected '{}' after the prefix", words[8]));
            }
            Ok(BackupStatement::StandbyFollow {
                name,
                prefix: unquote(raw),
            })
        }
        "STOP" | "PROMOTE" | "RESEED" => {
            let at = if keyword(2, "DATABASE") { 3 } else { 2 };
            let name = words
                .get(at)
                .map(|w| unquote(w))
                .filter(|n| !n.is_empty())
                .ok_or_else(|| format!("STANDBY {verb} needs the database's name"))?;
            if words.len() > at + 1 {
                return Err(format!("unexpected '{}' after STANDBY {verb} {name}", words[at + 1]));
            }
            Ok(match verb.as_str() {
                "STOP" => BackupStatement::StandbyStop(name),
                "PROMOTE" => BackupStatement::StandbyPromote(name),
                _ => BackupStatement::StandbyReseed(name),
            })
        }
        other => Err(format!("STANDBY {other} is not a standby statement; {FORMS}")),
    }
}

fn parse_restore(words: &[String]) -> Result<BackupStatement, String> {
    if !words
        .get(1)
        .is_some_and(|w| w.eq_ignore_ascii_case("DATABASE"))
    {
        return Err("RESTORE only takes DATABASE: RESTORE DATABASE ... TO '<dir>'".to_string());
    }

    let (target_dir, target, origin) = parse_restore_clauses(words, "RESTORE DATABASE")?;

    let target_dir = target_dir.ok_or(
        "RESTORE DATABASE needs a destination: RESTORE DATABASE FROM S3 TO '/path/to/new/dir'. \
         Restoring over the live database is the server's --restore-from-s3 flag, because the \
         files cannot be swapped while tables are open.",
    )?;

    Ok(BackupStatement::Restore {
        target_dir,
        target: target.unwrap_or(RecoveryTarget::Latest),
        origin,
    })
}

fn parse_verify_backup(words: &[String]) -> Result<BackupStatement, String> {
    let (scratch_dir, target, origin) = parse_restore_clauses(words, "VERIFY BACKUP")?;
    Ok(BackupStatement::VerifyBackup {
        scratch_dir,
        target: target.unwrap_or(RecoveryTarget::Latest),
        origin,
    })
}

/// The clauses after `RESTORE DATABASE` / `VERIFY BACKUP`: where to, and to
/// which point.
fn parse_restore_clauses(
    words: &[String],
    statement: &str,
) -> Result<(Option<String>, Option<RecoveryTarget>, Origin), String> {
    let mut target_dir: Option<String> = None;
    let mut target: Option<RecoveryTarget> = None;
    let mut origin = Origin::Backup;
    let mut index = 2;

    while index < words.len() {
        let keyword = words[index].to_ascii_uppercase();
        match keyword.as_str() {
            // `FROM S3` names the destination; `FROM SNAPSHOT '<id>'` pins one.
            "FROM" => {
                let next = words.get(index + 1).map(|w| w.to_ascii_uppercase());
                match next.as_deref() {
                    Some("S3") => index += 2,
                    Some("COPY") => {
                        origin = Origin::Copy;
                        index += 2;
                    }
                    Some("SNAPSHOT") => {
                        let id = unquote(words.get(index + 2).ok_or(
                            "FROM SNAPSHOT needs a snapshot id, as in FROM SNAPSHOT 'snap-...'",
                        )?);
                        set_once(&mut target, RecoveryTarget::Snapshot(id))?;
                        index += 3;
                    }
                    _ => {
                        return Err("FROM must be followed by S3, COPY or SNAPSHOT '<id>'".to_string());
                    }
                }
            }
            "TO" => {
                let raw = words
                    .get(index + 1)
                    .ok_or("TO needs a directory, as in TO '/var/lib/rasterized-restored'")?;
                let dir = unquote(raw);
                if dir.is_empty() {
                    return Err("TO needs a non-empty directory path".to_string());
                }
                target_dir = Some(dir);
                index += 2;
            }
            "AT" => {
                let kind = words
                    .get(index + 1)
                    .map(|w| w.to_ascii_uppercase())
                    .ok_or("AT must be followed by LSN or TIME")?;
                let value = words.get(index + 2).ok_or(
                    "AT needs a value, as in AT LSN 918273 or AT TIME '2026-08-20 10:00:00'",
                )?;
                match kind.as_str() {
                    "LSN" => {
                        let lsn: u64 = unquote(value)
                            .parse()
                            .map_err(|_| format!("'{value}' is not a commit sequence"))?;
                        set_once(&mut target, RecoveryTarget::Lsn(lsn))?;
                    }
                    "TIME" | "TIMESTAMP" => {
                        let text = unquote(value);
                        let unix = crate::core::backup::timeutil::parse_rfc3339(&text).ok_or_else(
                            || {
                                format!(
                                    "'{text}' is not a timestamp; expected something like \
                                     '2026-08-20T10:00:00Z' or '2026-08-20 10:00:00'"
                                )
                            },
                        )?;
                        set_once(&mut target, RecoveryTarget::Time(unix))?;
                    }
                    "MARK" => set_once(&mut target, RecoveryTarget::Mark(unquote(value)))?,
                    other => {
                        return Err(format!(
                            "AT {other} is not a recovery target; use LSN, TIME or MARK"
                        ));
                    }
                }
                index += 3;
            }
            "LATEST" => {
                set_once(&mut target, RecoveryTarget::Latest)?;
                index += 1;
            }
            other => {
                return Err(format!("unexpected '{other}' in {statement}"));
            }
        }
    }
    Ok((target_dir, target, origin))
}

/// Rejects a second recovery target rather than letting the last one silently
/// win — a restore that stops somewhere other than where it was told to is not
/// a mistake anyone notices in time.
fn set_once(slot: &mut Option<RecoveryTarget>, value: RecoveryTarget) -> Result<(), String> {
    if slot.is_some() {
        return Err("RESTORE DATABASE takes one recovery target, not several".to_string());
    }
    *slot = Some(value);
    Ok(())
}

/// Splits on whitespace, keeping quoted strings whole.
fn tokenize(sql: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;

    for c in sql.chars() {
        match quote {
            Some(q) => {
                current.push(c);
                if c == q {
                    quote = None;
                }
            }
            None if c == '\'' || c == '"' => {
                current.push(c);
                quote = Some(c);
            }
            None if c.is_whitespace() => {
                if !current.is_empty() {
                    words.push(std::mem::take(&mut current));
                }
            }
            None => current.push(c),
        }
    }
    if !current.is_empty() {
        words.push(current);
    }
    words
}

fn unquote(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches(',');
    if trimmed.len() >= 2 {
        let bytes = trimmed.as_bytes();
        let first = bytes[0];
        if (first == b'\'' || first == b'"') && bytes[bytes.len() - 1] == first {
            return trimmed[1..trimmed.len() - 1].to_string();
        }
    }
    trimmed.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(sql: &str) -> BackupStatement {
        parse(sql).unwrap().unwrap()
    }

    #[test]
    fn verify_backup_takes_restore_targets_and_an_optional_scratch_directory() {
        assert_eq!(
            ok("VERIFY BACKUP"),
            BackupStatement::VerifyBackup { scratch_dir: None, target: RecoveryTarget::Latest, origin: Origin::Backup }
        );
        assert_eq!(
            ok("verify backup at lsn 42 to '/var/tmp/v';"),
            BackupStatement::VerifyBackup { scratch_dir: Some("/var/tmp/v".into()), target: RecoveryTarget::Lsn(42), origin: Origin::Backup }
        );
        assert_eq!(
            ok("VERIFY BACKUP FROM SNAPSHOT 'snap-1'"),
            BackupStatement::VerifyBackup { scratch_dir: None, target: RecoveryTarget::Snapshot("snap-1".into()), origin: Origin::Backup }
        );
        assert!(parse("VERIFY BACKUP AT LSN 1 AT LSN 2").is_err());
        assert!(parse("VERIFY BACKUP sideways").unwrap_err().contains("VERIFY BACKUP"));
        // VERIFY LEDGER is the ledger's, not this grammar's.
        assert_eq!(parse("VERIFY LEDGER").unwrap(), None);
    }

    #[test]
    fn recognises_the_simple_forms() {
        assert_eq!(ok("BACKUP DATABASE"), BackupStatement::Snapshot);
        assert_eq!(ok("backup database to s3;"), BackupStatement::Snapshot);
        assert_eq!(ok("BACKUP WAL"), BackupStatement::ArchiveWal);
        assert_eq!(ok("BACKUP LOG"), BackupStatement::ArchiveWal);
        assert_eq!(ok("BACKUP PRUNE"), BackupStatement::Prune);
        assert_eq!(ok("SHOW BACKUPS"), BackupStatement::Show);
        assert_eq!(ok("BACKUP DATABASE FULL"), BackupStatement::SnapshotFull);
        assert_eq!(ok("backup copy;"), BackupStatement::Copy);
        assert_eq!(ok("BACKUP ROTATE KEY"), BackupStatement::RotateKey);
        assert!(parse("BACKUP ROTATE").is_err());
        assert!(matches!(
            ok("RESTORE DATABASE FROM COPY TO '/tmp/x' AT LSN 3"),
            BackupStatement::Restore { origin: Origin::Copy, target: RecoveryTarget::Lsn(3), .. }
        ));
        assert!(matches!(ok("VERIFY BACKUP FROM COPY"), BackupStatement::VerifyBackup { origin: Origin::Copy, .. }));
        assert_eq!(
            ok("cluster backup mark 'before the move' epoch 7 nowait;"),
            BackupStatement::Mark { name: "before the move".into(), epoch: Some(7), wait: false }
        );
        assert_eq!(ok("CLUSTER BACKUP MARK 'm'"), BackupStatement::Mark { name: "m".into(), epoch: None, wait: true });
        assert_eq!(ok("CLUSTER BACKUP DROP MARK 'm'"), BackupStatement::DropMark("m".into()));
        assert_eq!(ok("SHOW CLUSTER MARKS"), BackupStatement::ShowMarks);
        assert_eq!(ok("show cluster prepared;"), BackupStatement::ShowPrepared);
        assert!(parse("CLUSTER BACKUP MARK m").is_err());
        assert!(parse("CLUSTER BACKUP MARK 'm' EPOCH x").is_err());
        assert!(parse("CLUSTER orders USING orders_pkey").unwrap().is_none());
        assert_eq!(
            ok("RESTORE DATABASE TO '/tmp/x' AT MARK 'm'"),
            BackupStatement::Restore { target_dir: "/tmp/x".into(), target: RecoveryTarget::Mark("m".into()), origin: Origin::Backup }
        );
    }

    #[test]
    fn ignores_unrelated_statements() {
        assert!(parse("SELECT * FROM users").unwrap().is_none());
        assert!(parse("SHOW TABLES").unwrap().is_none());
        assert!(parse("").unwrap().is_none());
    }

    #[test]
    fn restores_to_a_directory() {
        assert_eq!(
            ok("RESTORE DATABASE FROM S3 TO '/var/lib/rdb-restored'"),
            BackupStatement::Restore {
                target_dir: "/var/lib/rdb-restored".to_string(),
                target: RecoveryTarget::Latest,
                origin: Origin::Backup,
            }
        );
    }

    #[test]
    fn restores_at_an_lsn() {
        assert_eq!(
            ok("RESTORE DATABASE FROM S3 TO '/tmp/x' AT LSN 918273"),
            BackupStatement::Restore {
                target_dir: "/tmp/x".to_string(),
                target: RecoveryTarget::Lsn(918_273),
                origin: Origin::Backup,
            }
        );
    }

    #[test]
    fn restores_at_a_time() {
        let BackupStatement::Restore { target, .. } =
            ok("RESTORE DATABASE TO '/tmp/x' AT TIME '2026-08-20T10:00:00Z'")
        else {
            panic!("expected a restore");
        };
        assert_eq!(
            target,
            RecoveryTarget::Time(
                crate::core::backup::timeutil::parse_rfc3339("2026-08-20T10:00:00Z").unwrap()
            )
        );
    }

    #[test]
    fn restores_a_named_snapshot() {
        assert_eq!(
            ok("RESTORE DATABASE FROM SNAPSHOT 'snap-20260820T100000Z-deadbeef' TO '/tmp/x'"),
            BackupStatement::Restore {
                target_dir: "/tmp/x".to_string(),
                target: RecoveryTarget::Snapshot("snap-20260820T100000Z-deadbeef".to_string()),
                origin: Origin::Backup,
            }
        );
    }

    #[test]
    fn a_path_with_spaces_survives_quoting() {
        let BackupStatement::Restore { target_dir, .. } =
            ok("RESTORE DATABASE TO '/var/lib/my database/restore'")
        else {
            panic!("expected a restore");
        };
        assert_eq!(target_dir, "/var/lib/my database/restore");
    }

    #[test]
    fn a_restore_without_a_destination_says_why() {
        let err = parse("RESTORE DATABASE FROM S3").unwrap_err();
        assert!(err.contains("--restore-from-s3"), "{err}");
    }

    #[test]
    fn two_recovery_targets_are_rejected() {
        let err = parse("RESTORE DATABASE TO '/tmp/x' AT LSN 1 AT LSN 2").unwrap_err();
        assert!(err.contains("one recovery target"), "{err}");
    }

    #[test]
    fn a_bad_timestamp_says_what_was_expected() {
        let err = parse("RESTORE DATABASE TO '/tmp/x' AT TIME 'yesterday'").unwrap_err();
        assert!(err.contains("not a timestamp"), "{err}");
    }

    #[test]
    fn a_bad_lsn_is_rejected() {
        let err = parse("RESTORE DATABASE TO '/tmp/x' AT LSN abc").unwrap_err();
        assert!(err.contains("not a commit sequence"), "{err}");
    }

    #[test]
    fn an_unknown_backup_subject_is_rejected() {
        let err = parse("BACKUP TABLE users").unwrap_err();
        assert!(
            err.contains("expected DATABASE [FULL], WAL, PRUNE, ROLLOVER, COPY or ROTATE KEY"),
            "{err}"
        );
    }

    #[test]
    fn standby_statements_are_parsed() {
        assert_eq!(
            ok("STANDBY FOLLOW DATABASE shop FROM S3 PREFIX 'shards/shard-07'"),
            BackupStatement::StandbyFollow {
                name: "shop".to_string(),
                prefix: "shards/shard-07".to_string(),
            }
        );
        assert_eq!(
            ok("standby follow database shop from s3 prefix 'a/b';"),
            BackupStatement::StandbyFollow {
                name: "shop".to_string(),
                prefix: "a/b".to_string(),
            }
        );
        assert_eq!(ok("STANDBY STOP shop"), BackupStatement::StandbyStop("shop".to_string()));
        assert_eq!(ok("STANDBY PROMOTE DATABASE shop"), BackupStatement::StandbyPromote("shop".to_string()));
        assert_eq!(ok("STANDBY RESEED shop"), BackupStatement::StandbyReseed("shop".to_string()));
        assert_eq!(ok("SHOW STANDBY STATUS"), BackupStatement::StandbyStatus);
        assert_eq!(ok("show standby"), BackupStatement::StandbyStatus);
    }

    #[test]
    fn a_malformed_standby_statement_says_what_was_expected() {
        assert!(parse("STANDBY FOLLOW DATABASE shop").unwrap_err().contains("FROM S3 PREFIX"));
        assert!(parse("STANDBY FOLLOW shop FROM S3 PREFIX 'x'").unwrap_err().contains("FOLLOW DATABASE"));
        assert!(parse("STANDBY FOLLOW DATABASE shop FROM S3 PREFIX").unwrap_err().contains("prefix"));
        assert!(parse("STANDBY PROMOTE").unwrap_err().contains("name"));
        assert!(parse("STANDBY PROMOTE a b").unwrap_err().contains("unexpected"));
        assert!(parse("STANDBY START shop").unwrap_err().contains("not a standby statement"));
        assert!(parse("SHOW STANDBY STATS").unwrap_err().contains("SHOW STANDBY STATUS"));
    }

    #[test]
    fn a_rollover_is_parsed() {
        assert!(matches!(
            parse("BACKUP ROLLOVER"),
            Ok(Some(BackupStatement::Rollover))
        ));
        assert!(matches!(
            parse("backup rollover"),
            Ok(Some(BackupStatement::Rollover))
        ));
    }
}
