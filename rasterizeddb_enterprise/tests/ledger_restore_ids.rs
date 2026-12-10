//! A restore to a point in time gets the ledger's newest chain (the backup
//! lays the newest sidecar files over the copy, so no purged key comes
//! back), and that chain names transactions past the point: ids the
//! restored database never committed. Its next transactions took those ids
//! again, and VERIFY found a chain entry whose id had committed with other
//! rows: the new rows read as tampered with. The database now starts its
//! ids above the highest one its chain names.

use rasterizeddb_embedded::{Builder, Client};

async fn lines(c: &Client, sql: &str) -> Vec<String> {
    let rows = c.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.iter().filter_map(|r| r.get::<Option<String>>(0).unwrap()).collect()
}

async fn run(c: &Client, sql: &str) {
    c.execute(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restored_chain_s_later_ids_are_not_taken_again() {
    rasterizeddb_enterprise::install_always().unwrap();
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let restored = root.path().join("restored");
    {
        let db = Builder::open(&data).worker_threads(2).password("admin", "adminpw").start().await.unwrap();
        let admin = db.connect().await.unwrap();
        run(&admin, "CREATE LEDGER TABLE lr (id BIGINT NOT NULL, note TEXT) NO DELETE UNTIL 1 DAY AFTER INSERT").await;
        run(&admin, "INSERT INTO lr (id, note) VALUES (1, 'before the point')").await;
        drop(admin);
        db.shutdown().await.unwrap();
    }
    // The point restored to.
    copy_dir(&data, &restored);
    {
        let db = Builder::open(&data).worker_threads(2).password("admin", "adminpw").start().await.unwrap();
        let admin = db.connect().await.unwrap();
        for i in 2..=6 {
            run(&admin, &format!("INSERT INTO lr (id, note) VALUES ({i}, 'after the point')")).await;
        }
        drop(admin);
        db.shutdown().await.unwrap();
    }
    // What the restore lays over the copy: the newest sidecar files.
    let sidecars = rasterizeddb_core::core::ledger_hooks::SIDECAR_SUBDIR;
    std::fs::remove_dir_all(restored.join(sidecars)).unwrap();
    copy_dir(&data.join(sidecars), &restored.join(sidecars));

    let db = Builder::open(&restored).worker_threads(2).password("admin", "adminpw").start().await.unwrap();
    let admin = db.connect().await.unwrap();
    let ids = lines(&admin, "SELECT CAST(id AS TEXT) FROM lr ORDER BY id").await;
    assert_eq!(ids, ["1"], "the restored rows");
    for i in 10..=16 {
        run(&admin, &format!("INSERT INTO lr (id, note) VALUES ({i}, 'after the restore')")).await;
    }
    let verify = lines(&admin, "VERIFY LEDGER lr").await;
    assert!(
        !verify.iter().any(|l| l.starts_with("TAMPERED") || l.contains("missing") || l.contains("not in the chain")),
        "{verify:?}"
    );
    drop(admin);
    db.shutdown().await.unwrap();
}
