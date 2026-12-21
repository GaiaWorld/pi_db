use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use futures::StreamExt;
use pi_async_rt::rt::{multi_thread::MultiTaskRuntimeBuilder, startup_global_time_loop};
use pi_async_transaction::{AsyncCommitLog, manager_2pc::Transaction2PcManager};
use pi_atom::Atom;
use pi_bon::{Encode, WriteBuffer};
use pi_db::{
    Binary, KVDBTableType, KVTableMeta,
    db::{KVDBManager, KVDBManagerBuilder},
    tables::TableKV,
};
use pi_guid::GuidGen;
use pi_sinfo::EnumType;
use pi_store::commit_logger::{CommitLogger, CommitLoggerBuilder};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};

const TOOL: &str = env!("CARGO_BIN_EXE_pi_db_table_conversion");
const TABLES: [(&str, u64); 2] = [("group/even", 4), ("odd", 3)];

fn binary(n: u64) -> Binary {
    let mut w = WriteBuffer::new();
    n.encode(&mut w);
    Binary::new(w.bytes)
}

// 独立进程创建和校验日志库，确保每次打开时上个进程已释放所有表和 WAL。
enum Stage {
    Seed,
    Pending,
    Verify,
}

fn log_database(path: &Path, stage: Stage) {
    let _clock = startup_global_time_loop(100);
    let rt = MultiTaskRuntimeBuilder::default().build();
    futures::executor::block_on(async {
        let logger = CommitLoggerBuilder::new(rt.clone(), path.join(".commit_log"))
            .build()
            .await
            .unwrap();
        let manager = Transaction2PcManager::new(rt.clone(), GuidGen::new(0, 0), logger.clone());
        let db: KVDBManager<usize, CommitLogger> = KVDBManagerBuilder::new(rt, manager, path)
            .startup(true)
            .await
            .unwrap();
        if !matches!(stage, Stage::Verify) {
            let tx = db
                .transaction(Atom::from("create"), true, 10000, 10000)
                .unwrap();
            for (name, _) in TABLES {
                let meta =
                    KVTableMeta::new(KVDBTableType::LogOrdTab, true, EnumType::U64, EnumType::U64);
                tx.create_table(Atom::from(name), meta, true).await.unwrap();
            }
            let token = tx.prepare_modified().await.unwrap();
            tx.commit_modified(token).await.unwrap();
            let tx = db
                .transaction(Atom::from("seed"), true, 10000, 10000)
                .unwrap();
            for (name, count) in TABLES {
                let rows = (1..=count)
                    .map(|n| TableKV {
                        table: Atom::from(name),
                        key: binary(n),
                        value: Some(binary(1000 + n)),
                    })
                    .collect();
                tx.upsert(rows).await.unwrap();
            }
            let token = tx.prepare_modified().await.unwrap();
            tx.commit_modified(token).await.unwrap();
            if matches!(stage, Stage::Pending) {
                // 根 WAL 已提交，表文件尚未确认。让下一进程走正常启动重放路径。
                assert!(logger.waiting_confirm_count().await > 0);
                return;
            }
            let start = Instant::now();
            while logger.waiting_confirm_count().await != 0 {
                assert!(start.elapsed() < Duration::from_secs(150));
                std::thread::sleep(Duration::from_millis(100));
            }
        } else {
            let tx = db
                .transaction(Atom::from("verify"), false, 10000, 10000)
                .unwrap();
            for (name, count) in TABLES {
                let name = Atom::from(name);
                let meta = tx.table_meta(name.clone()).await.unwrap();
                assert_eq!(meta.table_type(), &KVDBTableType::LogOrdTab);
                let mut rows = tx.values(name, None, false).await.unwrap();
                for n in 1..=count {
                    let (key, value) = rows.next().await.unwrap();
                    assert_eq!(key.as_ref(), binary(n).as_ref());
                    assert_eq!(value.as_ref(), binary(1000 + n).as_ref());
                }
                assert!(rows.next().await.is_none());
            }
        }
    });
}

fn assert_inspection(root: &Path, db: &str) {
    // 旧版 test 由事务事件决定退出。只验证逐表输出，读完后结束本测试的子进程。
    let output = root.join("inspection.log");
    let mut child = Command::new(TOOL)
        .current_dir(root)
        .args(["test", db])
        .stdout(std::fs::File::create(&output).unwrap())
        .spawn()
        .unwrap();
    let start = Instant::now();
    loop {
        let stdout = std::fs::read_to_string(&output).unwrap();
        let printed = TABLES.iter().all(|(name, count)| {
            stdout
                .lines()
                .any(|line| line == format!("tab_name:{name}, size:{count}"))
        });
        if printed
            || child.try_wait().unwrap().is_some()
            || start.elapsed() > Duration::from_secs(15)
        {
            let _ = child.kill();
            child.wait().unwrap();
            assert!(printed, "未收到完整表统计 {stdout}");
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn inspection_replays_pending_wal() {
    const SEED: &str = "PI_DB_TEST_PENDING_WAL_SEED";
    if std::env::var_os(SEED).is_some() {
        return log_database(Path::new("pending"), Stage::Pending);
    }
    let root = tempfile::tempdir().unwrap();
    assert!(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "inspection_replays_pending_wal"])
            .current_dir(root.path())
            .env(SEED, "1")
            .status()
            .unwrap()
            .success()
    );
    assert_inspection(root.path(), "pending");
}

#[test]
#[ignore = "等待真实数据库定时落盘，约需三分钟"]
fn round_trip() {
    const STAGE: &str = "PI_DB_CONVERSION_TEST_STAGE";
    match std::env::var(STAGE).as_deref() {
        Ok("seed") => return log_database(Path::new("seed"), Stage::Seed),
        Ok("result") => return log_database(Path::new("result"), Stage::Verify),
        _ => {}
    }
    let root = tempfile::tempdir().unwrap();
    let run_stage = |stage| {
        assert!(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "round_trip", "--nocapture"])
                .current_dir(root.path())
                .env(STAGE, stage)
                .status()
                .unwrap()
                .success()
        );
    };
    run_stage("seed");
    let run = |args: &[&str]| {
        assert!(
            Command::new(TOOL)
                .current_dir(root.path())
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    };
    run(&["logfile2btreefile", "seed", "btree", "--batch", "2"]);
    assert_inspection(root.path(), "btree");
    run(&["btreefile2logfile", "btree", "result", "-b", "2"]);
    for (name, count) in TABLES {
        let path = root
            .path()
            .join("btree/.tables")
            .join(name)
            .join("table.dat");
        // pi_db 的后台任务会持有表到进程退出，按正常读写启动路径加载分配器状态。
        let db = redb::Database::open(path).unwrap();
        let tx = db.begin_read().unwrap();
        let table = tx
            .open_table(TableDefinition::<Binary, Binary>::new("$default"))
            .unwrap();
        assert_eq!(table.len().unwrap(), count);
        for (n, row) in (1..=count).zip(table.iter().unwrap()) {
            let (k, v) = row.unwrap();
            assert_eq!(k.value().as_ref(), binary(n).as_ref());
            assert_eq!(v.value().as_ref(), binary(1000 + n).as_ref());
        }
    }
    run_stage("result");
}
