use std::fs;
use std::path::Path;
use std::process::Command;

use redb::{ReadableDatabase, ReadableTable};
use tempfile::tempdir;

fn run(path: &Path, apply: bool, success: bool) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_redb_upgrade"));
    cmd.arg(path);
    if apply {
        cmd.arg("--apply");
    }
    let output = cmd.output().unwrap();
    let expected = if success { 0 } else { 1 };
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
}

fn create_v2(path: &Path) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = redb_v2::Database::create(path).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(redb_v2::TableDefinition::<&[u8], &[u8]>::new("$default"))
        .unwrap()
        .insert(b"key".as_slice(), b"\0value\xff".as_slice())
        .unwrap();
    tx.commit().unwrap();
}

#[test]
fn check_is_read_only_and_upgrade_preserves_data() {
    let root = tempdir().unwrap();
    let file = root.path().join("table.dat");
    create_v2(&file);
    let original = fs::read(&file).unwrap();
    run(&file, false, true);
    assert_eq!(fs::read(&file).unwrap(), original);
    assert!(matches!(
        redb::ReadOnlyDatabase::open(&file),
        Err(redb::DatabaseError::UpgradeRequired(2))
    ));

    run(&file, true, true);
    let upgraded = fs::read(&file).unwrap();
    run(root.path(), true, true);
    assert_eq!(fs::read(&file).unwrap(), upgraded);
    let db = redb::Database::open(&file).unwrap();
    let tx = db.begin_read().unwrap();
    let table = tx
        .open_table(redb::TableDefinition::<&[u8], &[u8]>::new("$default"))
        .unwrap();
    assert_eq!(
        table.get(b"key".as_slice()).unwrap().unwrap().value(),
        b"\0value\xff"
    );
}

#[test]
fn batch_only_upgrades_v2_under_tables() {
    let root = tempdir().unwrap();
    let tables = root.path().join(".tables");
    let legacy = tables.join("group/a/table.dat");
    let empty = tables.join("b/table.dat");
    let current = tables.join("c/table.dat");
    let backup = root.path().join("backup/table.dat");
    create_v2(&legacy);
    create_v2(&backup);
    fs::create_dir_all(empty.parent().unwrap()).unwrap();
    fs::create_dir_all(current.parent().unwrap()).unwrap();
    drop(redb_v2::Database::create(&empty).unwrap());
    drop(redb::Database::create(&current).unwrap());
    let before = fs::read(&current).unwrap();
    let original = fs::read(&backup).unwrap();
    fs::write(tables.join("unrelated.log"), b"log").unwrap();

    run(root.path(), true, true);
    redb::ReadOnlyDatabase::open(legacy).unwrap();
    redb::ReadOnlyDatabase::open(empty).unwrap();
    assert_eq!(fs::read(current).unwrap(), before);
    assert_eq!(fs::read(backup).unwrap(), original);
}

#[test]
fn invalid_input_stops_batch_before_any_write() {
    let root = tempdir().unwrap();
    let tables = root.path().join(".tables");
    let legacy = tables.join("a/table.dat");
    let invalid = tables.join("z/table.dat");
    create_v2(&legacy);
    let original = fs::read(&legacy).unwrap();
    run(&invalid, true, false);
    assert!(!invalid.exists());
    fs::create_dir_all(invalid.parent().unwrap()).unwrap();
    fs::write(&invalid, b"invalid").unwrap();
    run(&tables, true, false);
    assert_eq!(fs::read(legacy).unwrap(), original);
    assert_eq!(fs::read(invalid).unwrap(), b"invalid");
}

#[test]
fn busy_v2_file_cannot_be_upgraded() {
    let root = tempdir().unwrap();
    let file = root.path().join("table.dat");
    create_v2(&file);
    let db = redb_v2::Database::open(&file).unwrap();
    run(&file, true, false);
    drop(db);
    assert!(matches!(
        redb::ReadOnlyDatabase::open(&file),
        Err(redb::DatabaseError::UpgradeRequired(2))
    ));
}

#[test]
fn persistent_savepoint_is_not_deleted() {
    let root = tempdir().unwrap();
    let file = root.path().join("table.dat");
    create_v2(&file);
    let db = redb_v2::Database::open(&file).unwrap();
    let tx = db.begin_write().unwrap();
    let id = tx.persistent_savepoint().unwrap();
    tx.commit().unwrap();
    drop(db);
    run(&file, true, false);
    let db = redb_v2::Database::open(file).unwrap();
    let tx = db.begin_write().unwrap();
    assert_eq!(tx.list_persistent_savepoints().unwrap().next(), Some(id));
}

fn parallel(path: &Path, flags: &[&str], expected: i32) -> String {
    run_parallel(path, flags, expected, 4, 8)
}

fn run_parallel(
    path: &Path,
    flags: &[&str],
    expected: i32,
    jobs: usize,
    cache_mb: usize,
) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_redb_upgrade"))
        .arg(path)
        .arg("--jobs")
        .arg(jobs.to_string())
        .arg("--cache-mb")
        .arg(cache_mb.to_string())
        .args(flags)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn parallel_upgrade_is_repeatable() {
    verify_batch(12, 4, 8);
}

#[test]
#[ignore = "生成 565 个临时 redb 文件，需要约 2.5 GiB 临时空间"]
fn generated_565_tables() {
    verify_batch(565, 8, 64);
}

fn verify_batch(count: usize, jobs: usize, cache_mb: usize) {
    let root = tempdir().unwrap();
    let tables = root.path().join(".tables");
    let template = root.path().join("template.dat");
    create_v2(&template);
    for index in 0..count {
        let dir = tables.join(index.to_string());
        fs::create_dir_all(&dir).unwrap();
        fs::copy(&template, dir.join("table.dat")).unwrap();
    }
    let output = run_parallel(root.path(), &["--apply"], 0, jobs, cache_mb);
    assert_eq!(output.matches("[成功]").count(), count);
    for index in 0..count {
        let dir = tables.join(index.to_string());
        assert!(!dir.join("table.dat.redb-upgrade-pending").exists());
        let db = redb::ReadOnlyDatabase::open(dir.join("table.dat")).unwrap();
        let tx = db.begin_read().unwrap();
        let table = tx
            .open_table(redb::TableDefinition::<&[u8], &[u8]>::new("$default"))
            .unwrap();
        assert_eq!(
            table.get(b"key".as_slice()).unwrap().unwrap().value(),
            b"\0value\xff"
        );
    }
    let again = run_parallel(root.path(), &["--apply"], 0, jobs, cache_mb);
    assert!(again.contains(&format!("跳过 {count}")));
    assert!(!again.contains("[成功]"));
}

#[test]
fn hard_links_fail_before_dispatch() {
    let root = tempdir().unwrap();
    let tables = root.path().join(".tables");
    let path = tables.join("a/table.dat");
    create_v2(&path);
    fs::create_dir_all(tables.join("b")).unwrap();
    fs::hard_link(&path, tables.join("b/table.dat")).unwrap();
    let original = fs::read(&path).unwrap();
    parallel(root.path(), &["--apply"], 1);
    assert_eq!(fs::read(path).unwrap(), original);
}

#[test]
fn unmarked_repair_requires_opt_in() {
    let root = tempdir().unwrap();
    let path = root.path().join("table.dat");
    create_v2(&path);
    assert!(redb_v2::Database::open(&path).unwrap().upgrade().unwrap());
    let original = fs::read(&path).unwrap();
    parallel(&path, &["--apply"], 1);
    parallel(&path, &["--resume"], 0);
    assert_eq!(fs::read(&path).unwrap(), original);
    let output = parallel(&path, &["--resume", "--apply"], 0);
    assert!(output.contains("恢复 1"));
    redb::ReadOnlyDatabase::open(&path).unwrap();
}

#[test]
fn failed_integrity_check_is_retried_even_after_format_change() {
    let root = tempdir().unwrap();
    let path = root.path().join("table.dat");
    let marker = root.path().join("table.dat.redb-upgrade-pending");
    create_v2(&path);
    let mut bytes = fs::read(&path).unwrap();
    let value = b"\0value\xff";
    let offset = bytes.windows(value.len()).position(|w| w == value).unwrap();
    bytes[offset + 1] ^= 1;
    fs::write(&path, bytes).unwrap();
    parallel(&path, &["--apply"], 1);
    assert!(marker.exists());
    assert!(parallel(&path, &[], 0).contains("v3 待恢复校验"));
    parallel(&path, &["--apply"], 1);
    assert!(marker.exists());
    let clean = root.path().join("clean.dat");
    drop(redb::Database::create(&clean).unwrap());
    fs::copy(clean, &path).unwrap();
    assert!(parallel(&path, &["--apply"], 0).contains("恢复 1"));
    assert!(!marker.exists());
}

#[test]
fn zero_jobs_and_cache_are_rejected() {
    for option in ["--jobs", "--cache-mb"] {
        let output = Command::new(env!("CARGO_BIN_EXE_redb_upgrade"))
            .args([".", option, "0"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
    }
}

#[test]
fn fast_converts_without_recovery_then_basic_finishes_it() {
    let root = tempdir().unwrap();
    let path = root.path().join("table.dat");
    let marker = root.path().join("table.dat.redb-upgrade-pending");
    create_v2(&path);
    let original = fs::read(&path).unwrap();
    parallel(&path, &["--mode", "fast"], 0);
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!marker.exists());

    let output = parallel(&path, &["--mode", "fast", "--apply"], 0);
    assert!(output.contains("仅转换格式，未校验"));
    assert!(!output.contains("校验通过"));
    assert!(marker.exists());
    assert!(matches!(
        redb::ReadOnlyDatabase::open(&path),
        Err(redb::DatabaseError::RepairAborted)
    ));
    let converted = fs::read(&path).unwrap();
    assert!(parallel(&path, &["--mode", "fast", "--apply"], 0).contains("跳过 1"));
    parallel(&path, &["--mode", "strict", "--apply"], 1);
    assert_eq!(fs::read(&path).unwrap(), converted);

    let output = parallel(&path, &["--mode", "basic", "--apply"], 0);
    assert!(output.contains("恢复 1"));
    assert!(!marker.exists());
    redb::ReadOnlyDatabase::open(path).unwrap();
}

#[test]
fn strict_supports_empty_pi_db_and_rejects_incompatible_types() {
    let root = tempdir().unwrap();
    let path = root.path().join("table.dat");
    drop(redb_v2::Database::create(&path).unwrap());
    let output = parallel(&path, &["--mode", "strict", "--apply"], 0);
    assert!(output.contains("严格比对通过  记录 0"));
    assert!(!root.path().join("table.dat.redb-upgrade-pending").exists());

    let wrong = root.path().join("wrong.dat");
    create_v2(&wrong);
    parallel(&wrong, &["--mode", "strict", "--apply"], 1);
    assert!(matches!(
        redb::ReadOnlyDatabase::open(&wrong),
        Err(redb::DatabaseError::UpgradeRequired(2))
    ));
}
