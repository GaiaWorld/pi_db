use std::fs;
use std::path::Path;
use std::process::Command;

const TOOL: &str = env!("CARGO_BIN_EXE_pi_db_table_conversion");

fn rejected_file(create: impl FnOnce(&Path), expected: &str) {
    let root = tempfile::tempdir().unwrap();
    let src = root.path().join("src");
    fs::create_dir_all(src.join(".tables_meta")).unwrap();
    let dir = src.join(".tables/group/shop");
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join("table.dat");
    create(&file);
    let before = fs::read(&file).unwrap();
    let output = Command::new(TOOL)
        .current_dir(root.path())
        .args(["btreefile2logfile", "src", "out"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains(expected), "{error}");
    assert_eq!(before, fs::read(file).unwrap());
    assert!(!root.path().join("out").exists());
    assert!(!src.join(".commit_log").exists());
}

#[test]
fn v2_requires_explicit_upgrade() {
    rejected_file(
        |file| {
            redb_v2::Database::create(file).unwrap();
        },
        "redb_upgrade",
    );
}

#[test]
fn incompatible_v3_types_are_not_silently_skipped() {
    rejected_file(
        |file| {
            let db = redb::Database::create(file).unwrap();
            let tx = db.begin_write().unwrap();
            tx.open_table(redb::TableDefinition::<u64, u64>::new("$default"))
                .unwrap();
            tx.commit().unwrap();
        },
        "$default",
    );
}

#[test]
fn zero_batch_is_invalid() {
    let root = tempfile::tempdir().unwrap();
    let output = Command::new(TOOL)
        .current_dir(root.path())
        .args(["logfile2btreefile", "src", "out", "--batch", "0"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("--batch"));
    assert!(!root.path().join("out").exists());
}

#[test]
fn empty_database_and_same_path() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(root.path().join("src/.tables_meta")).unwrap();
    let run = |args: &[&str]| {
        Command::new(TOOL)
            .current_dir(root.path())
            .args(args)
            .output()
            .unwrap()
    };
    let same = run(&["logfile2btreefile", "src", "src/."]);
    assert!(!same.status.success());
    assert!(!root.path().join("src/.commit_log").exists());
    let empty = run(&["logfile2btreefile", "src", "out"]);
    assert!(empty.status.success(), "{empty:?}");
    assert!(root.path().join("out/.tables_meta").is_dir());
}

#[test]
fn inspection_keeps_missing_path_message() {
    let root = tempfile::tempdir().unwrap();
    let output = Command::new(TOOL)
        .current_dir(root.path())
        .args(["test", "missing"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        r#"path:"missing" not exist"#
    );
    assert!(!root.path().join("missing").exists());
}
