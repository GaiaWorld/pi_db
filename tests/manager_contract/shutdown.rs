//! 使用真实管理器、物理文件及原始根前导日志（WAL）检验关闭结果。

use super::*;
use std::collections::BTreeMap;
use futures::StreamExt;
use pi_db::db::CloseStatus;
use pi_db::recorded_log::{load_recorded_transaction, visit_recorded_log_locations, RecordedLogArchive, RecordedLogLimits};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};

type Rows = BTreeMap<(String, Vec<u8>), Option<Vec<u8>>>;
type Records = BTreeMap<(u128, u128), Rows>;
const FILE_TABLE: TableDefinition<Binary, Binary> = TableDefinition::new("$default");

/// 单工作线程上取消正在开表的调用。已受理的文件工作可以完成，但不应注册业务表或追加根日志。
#[test]
fn single_worker_drains_cancelled_opens_before_close() {
    use futures::FutureExt;
    let temp = TempRoot::new("single_worker_cancelled_opens").unwrap();
    let path = temp.path().to_owned();
    let _clock = startup_global_time_loop(10);
    let rt = MultiTaskRuntimeBuilder::default().init_worker_size(1).set_worker_limit(1, 1).build();
    let worker = rt.clone();
    let (send, recv) = bounded(1);
    rt.spawn(async move {
        let result: TestResult<()> = async {
            let f = build_database(&worker, &path).await?;
            let tables = f.db.tables_path().to_owned();
            let name = Atom::from("cancelled_tree");
            let root = transaction(&f.db, "cancelled open", true, 0, 0)?;
            assert!(root.create_table(name.clone(), table_meta(KVDBTableType::BtreeOrdTab, true), false)
                .now_or_never().is_none());
            drop(root);
            assert!(!f.db.is_exist(&name).await);
            assert!(f.db.close(None).await.map_err(|e| e.to_string())?);
            let tree = tables.join("cancelled_tree");
            assert!(tree.is_dir());
            assert!(!tree.join("table.dat").exists());
            assert!(!f.db.is_exist(&name).await);
            assert_eq!((f.logger.append_total_count(), f.logger.confirm_total_count()), (0, 0));
            Ok(())
        }.await;
        let _ = send.send(result);
    }).unwrap();
    recv.recv_timeout(TEST_TIMEOUT).unwrap().unwrap();
}

/// 创建有序日志表已取得注册表写锁并进入文件操作。停轮询该调用，B 树仍须能单独关闭。
#[test]
fn paused_log_table_creation_does_not_hold_btree_close() {
    use futures::FutureExt;
    let temp = TempRoot::new("independent-log-open").unwrap();
    let path = temp.path().to_owned();
    let _clock = startup_global_time_loop(1);
    let rt = MultiTaskRuntimeBuilder::default().init_worker_size(1).set_worker_limit(1, 1).build();
    let worker = rt.clone();
    let (send, recv) = bounded(1);
    rt.spawn(async move {
        let outcome: TestResult<()> = async {
            let f = build_database(&worker, &path).await?;
            let tree = Atom::from(BTREE);
            let ddl = transaction(&f.db, "open one physical tree", true, 0, 0)?;
            ddl.create_table(tree.clone(), table_meta(KVDBTableType::BtreeOrdTab, true), false).await.unwrap();
            commit_transaction(&ddl, "create one physical tree").await?;
            let file = f.db.table_path(&tree).await.unwrap();
            let other = transaction(&f.db, "open only a log table", true, 0, 0)?;
            let mut opening = Box::pin(other.create_table(Atom::from(LOG_ORDERED), table_meta(KVDBTableType::LogOrdTab, true), false));
            assert!(opening.as_mut().now_or_never().is_none());
            assert!(f.db.tables().now_or_never().is_none(), "建表已经取得注册表写锁");
            let ended = f.db.close(Some(Duration::from_millis(800))).await.unwrap();
            let file_status = redb::Database::open(&file).and_then(|db| db.close());
            opening.await.map_err(|e| e.to_string())?;
            assert!(ended, "只创建日志表的调用不应保活另一个 B 树文件");
            file_status.map_err(|e| e.to_string())?;
            assert!(other.prepare_modified().await.is_err());
            assert_eq!(f.logger.append_total_count(), 1);
            Ok(())
        }.await;
        let _ = send.send(outcome);
    }).unwrap();
    recv.recv_timeout(TEST_TIMEOUT).unwrap().unwrap();
}

/// 同一轮关闭交给另一个运行时（runtime）等待。短时限只结束自己的等待，超长时限以实际终态结束。
#[test]
fn independent_runtime_can_wait_for_timeout_and_terminal_result() {
    use futures::FutureExt;
    let temp = TempRoot::new("foreign_close_wait").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let root = transaction(&f.db, "hold close", true, 0, 0)?;
        root.create_table(Atom::from(BTREE), table_meta(KVDBTableType::BtreeOrdTab, true), false)
            .await.map_err(|e| e.to_string())?;
        let prepared = root.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        let mut unlimited_budget = Box::pin(f.db.close(Some(Duration::MAX)));
        let peer = MultiTaskRuntimeBuilder::default().init_worker_size(1).set_worker_limit(1, 1).build();
        let peer_db = f.db.clone();
        let (tx, short) = async_channel::bounded(1);
        let (done, result) = async_channel::bounded(1);
        peer.spawn(async move {
            let long_pending = unlimited_budget.as_mut().now_or_never().is_none();
            let mut timed = Box::pin(peer_db.close(Some(Duration::from_millis(250))));
            let short_pending = timed.as_mut().now_or_never().is_none();
            let _ = tx.send((long_pending, short_pending, timed.await)).await;
            let _ = done.send(unlimited_budget.await).await;
        }).map_err(|e| e.to_string())?;
        let (long_pending, short_pending, answer) = short.recv().await.map_err(|e| e.to_string())?;
        assert!(long_pending && short_pending, "两个等待都须在对端先挂起");
        assert!(!answer.map_err(|e| e.to_string())?);
        assert!(matches!(f.db.close_status(), CloseStatus::Closing));
        root.commit_modified(prepared).await.map_err(|e| format!("{e:?}"))?;
        assert!(result.recv().await.map_err(|e| e.to_string())?.map_err(|e| e.to_string())?);
        assert!(matches!(f.db.close_status(), CloseStatus::Closed));
        Ok(())
    }).unwrap();
}

/// 关闭前已预提交的持久化写根可以收尾；同一句柄的业务读写及数据库观察均立即拒绝。
#[test]
fn shutdown_gate_preserves_only_enrolled_completion() {
    use futures::FutureExt;
    let temp = TempRoot::new("closing-business-gate").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let table = Atom::from(BTREE);
        let root = transaction(&f.db, "enrolled writer", true, 0, 0)?;
        root.create_table(table.clone(), table_meta(KVDBTableType::BtreeOrdTab, true), false)
            .await.map_err(|e| e.to_string())?;
        let prepared = root.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        let idle = transaction(&f.db, "idle writer", true, 0, 0)?;
        let read = transaction(&f.db, "idle reader", false, 0, 0)?;
        let file = f.db.tables_path().join(BTREE).join("table.dat");
        let done = f.db.close(None);
        for phase in ["正在关闭", "关闭成功"] {
            assert_eq!(f.db.is_exist(&table).now_or_never(), Some(false), "{phase}");
            assert_eq!(f.db.tables().now_or_never(), Some(vec![]));
            assert_eq!(f.db.table_size().now_or_never(), Some(0));
            assert_eq!(f.db.table_path(&table).now_or_never(), Some(None));
            assert!(idle.table_meta(table.clone()).now_or_never().unwrap().is_none());
            assert!(idle.keys(table.clone(), None, false).now_or_never().unwrap().is_none());
            assert!(read.values(table.clone(), None, true).now_or_never().unwrap().is_none());
            let denied = || vec![TableKV::new(table.clone(), encode_usize(9), Some(encode_usize(17)))];
            assert_eq!(root.query(denied()).now_or_never(), Some(vec![None]));
            let error = root.upsert(denied()).now_or_never().unwrap().unwrap_err();
            assert!(format!("{error:?}").contains(phase));
            assert!(idle.prepare_modified().now_or_never().unwrap().is_err());
            assert!(read.rollback_modified().now_or_never().unwrap().is_err());
            assert!(f.db.transaction(Atom::from("late"), true, 0, 0).is_none());
            if phase == "正在关闭" {
                assert!(!f.db.close(Some(Duration::from_millis(2))).await.unwrap());
                root.commit_modified(prepared.clone()).await.map_err(|e| format!("{e:?}"))?;
                assert!(f.db.close(Some(Duration::from_secs(5))).await.unwrap());
            }
        }
        assert!(done.await.unwrap());
        redb::Database::open(file).and_then(|db| db.close()).map_err(|e| e.to_string())?;
        assert_eq!(f.logger.append_total_count(), 1);
        assert_eq!(confirmation_accounting_snapshot(&f.logger).await?, 1);
        Ok(())
    }).unwrap();
}

fn row(table: &str, k: &Binary, v: Option<&Binary>) -> ((String, Vec<u8>), Option<Vec<u8>>) {
    ((table.into(), k.as_ref().to_vec()), v.map(|x| x.as_ref().to_vec()))
}

async fn commit(tr: &RealTransaction, expected: Rows, log: &mut Records) -> TestResult<()> {
    let token = tr.prepare_modified().await.map_err(|e| format!("prepare: {e:?}"))?;
    let ids = (tr.get_transaction_uid().unwrap().0, tr.get_commit_uid().unwrap().0);
    tr.commit_modified(token).await.map_err(|e| format!("commit: {e:?}"))?;
    assert!(log.insert(ids, expected).is_none());
    Ok(())
}

fn ddl_row(name: &str, meta: Option<KVTableMeta>) -> ((String, Vec<u8>), Option<Vec<u8>>) {
    let mut bytes = WriteBuffer::new();
    Atom::from(name).encode(&mut bytes);
    row(META_TABLE, &Binary::new(bytes.bytes), meta.map(Binary::from).as_ref())
}

/// 文件名和块边界由真实 WAL 提供，身份和每一项内容则与业务输入独立比对。
fn check_wal(root: &Path, mut expected: Records) -> TestResult<()> {
    let archive = RecordedLogArchive { instance_id: [7; 16], root: root.to_owned() };
    let limits = RecordedLogLimits { max_block_bytes: 4 << 20, max_actions: 32, max_value_bytes: 1 << 20 };
    for entry in fs::read_dir(root).map_err(|e| e.to_string())? {
        let name = PathBuf::from(entry.map_err(|e| e.to_string())?.file_name());
        let mut locations = Vec::new();
        visit_recorded_log_locations(&archive, &name, limits, |location| { locations.push(location); Ok(()) })
            .map_err(|e| e.to_string())?;
        for location in locations {
            let record = load_recorded_transaction(&archive, &location, limits).map_err(|e| e.to_string())?;
            let mut rows = expected.remove(&(record.tid, record.cid)).ok_or_else(|| format!("意外或重复的 WAL 身份：{} / {}", record.tid, record.cid))?;
            assert_eq!(record.writes.len(), rows.len());
            for item in record.writes {
                assert_eq!(rows.remove(&(item.table.as_str().into(), item.key)), Some(item.value));
            }
            assert!(rows.is_empty());
        }
    }
    assert!(expected.is_empty(), "物理日志缺少业务记录：{expected:?}");
    Ok(())
}

fn check_file(file: &Path, key: &Binary, value: &Binary) -> TestResult<()> {
    let db = redb::ReadOnlyDatabase::open(file).map_err(|e| format!("直接只读打开 {file:?}：{e}"))?;
    {
        let tx = db.begin_read().map_err(|e| e.to_string())?;
        let table = tx.open_table(FILE_TABLE).map_err(|e| e.to_string())?;
        assert_eq!(table.len().map_err(|e| e.to_string())?, 1);
        assert_eq!(table.get(key).map_err(|e| e.to_string())?.unwrap().value().as_ref(), value.as_ref());
    }
    db.close().map_err(|e| e.to_string())
}

#[test]
fn close_rejects_old_streams_and_drains_small_writes_then_reopens_without_wal() {
    let root = TempRoot::new("graceful-data").unwrap();
    let path = root.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        // 同一运行时和同一个外部日志器，乙库已取得的根不能阻塞甲库。
        let sibling = KVDBManagerBuilder::new(rt.clone(), f.tr_manager.clone(), path.join("sibling"))
            .startup(false).await.map_err(|e| e.to_string())?;
        let other_root = transaction(&sibling, "sibling keeps working", false, 0, 0)?;
        let mut log = Records::new();
        let ddl = transaction(&f.db, "three tables", true, 0, 0)?;
        let mut ddl_rows = Rows::new();
        for (name, kind) in [(BTREE, KVDBTableType::BtreeOrdTab), (LOG_ORDERED, KVDBTableType::LogOrdTab), (MEMORY_WAL, KVDBTableType::MemOrdTab)] {
            let meta = table_meta(kind, true);
            ddl.create_table(Atom::from(name), meta.clone(), false).await.map_err(|e| e.to_string())?;
            let (k, v) = ddl_row(name, Some(meta)); ddl_rows.insert(k, v);
        }
        commit(&ddl, ddl_rows, &mut log).await?;
        let key = encode_usize(17);
        let value = encode_usize(801);
        let writer = transaction(&f.db, "three small final writes", true, 0, 0)?;
        let mut writes = Vec::new(); let mut reads = Vec::new(); let mut expected = Rows::new();
        for name in [BTREE, LOG_ORDERED, MEMORY_WAL] {
            let (old, version) = f.db.query_with_version(Atom::from(name), key.clone()).await.map_err(|e| format!("{e:?}"))?;
            assert!(old.is_none() && matches!(version, Version::Delete(_)));
            reads.push(TableKeyVersion { table: Atom::from(name), key: key.clone(), version });
            writes.push(TableKV::new(Atom::from(name), key.clone(), Some(value.clone())));
            let (k, v) = row(name, &key, Some(&value)); expected.insert(k, v);
        }
        let token = writer.prepare_with_version(reads, writes).await.map_err(|e| format!("{e:?}"))?;
        let tid = writer.get_transaction_uid().unwrap();
        let cid = writer.get_commit_uid().unwrap();
        let receipt = writer.commit_with_version(token).await.map_err(|e| format!("{e:?}"))?;
        assert_eq!(receipt.len(), 3);
        let mut tables = BTreeSet::new();
        for item in receipt {
            assert!(tables.insert(item.table.as_str().to_owned()));
            assert_eq!(item.key.as_ref(), key.as_ref());
            assert_eq!(item.version, Version::Upsert(tid.clone()));
            let pair = f.db.query_with_version(item.table, key.clone()).await.map_err(|e| format!("{e:?}"))?;
            assert_eq!(pair, (Some(value.clone()), item.version));
        }
        assert_eq!(tables, [BTREE, LOG_ORDERED, MEMORY_WAL].map(str::to_owned).into());
        assert!(log.insert((tid.0, cid.0), expected).is_none());

        let reader = transaction(&f.db, "stream", false, 0, 0)?;
        let mut values = reader.values(Atom::from(BTREE), None, false).await.unwrap();
        let mut keys = reader.keys(Atom::from(BTREE), None, true).await.unwrap();
        assert_eq!(keys.next().await, Some(key.clone()));
        let late_ddl = transaction(&f.db, "admitted DDL", true, 0, 0)?;
        let tables = f.db.tables_path().to_owned();
        let done = f.db.close(None);
        drop(f.db.clone().close(None));
        assert!(matches!(sibling.close_status(), CloseStatus::Running));
        assert!(sibling.ready_collect_table(&Atom::from("missing")).await.is_ok());
        let new_name = "opened_after_close_started";
        let error = late_ddl.create_table(Atom::from(new_name), table_meta(KVDBTableType::BtreeOrdTab, true), false).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotConnected);
        assert!(reader.prepare_modified().await.is_err());
        assert_eq!(keys.next().await, None);
        assert!(f.db.close(Some(Duration::from_secs(5))).await.map_err(|e| e.to_string())?);
        assert!(done.await.map_err(|e| e.to_string())?);
        assert_eq!(f.logger.append_total_count(), 2);
        assert_eq!(confirmation_accounting_snapshot(&f.logger).await?, 2);
        check_wal(&path.join("root-wal"), log)?;
        check_file(&tables.join(BTREE).join("table.dat"), &key, &value)?;
        assert_eq!(values.next().await, None, "保留未消费的真实读流也可先关闭并重开文件");
        assert!(!tables.join(new_name).exists(), "拒绝建表不能创建目录");
        drop(other_root);
        assert!(sibling.close(None).await.map_err(|e| e.to_string())?);

        // 独立目录只有 B 树数据文件，直接读取验证最后一笔混合写已进入该文件。
        let cold = path.join("cold-btree.dat");
        fs::copy(tables.join(BTREE).join("table.dat"), &cold).map_err(|e| e.to_string())?;
        check_file(&cold, &key, &value)?;
        Ok(())
    }).unwrap();
}

/// 未接触 B 树的根即使已经在外部事务管理器登记，也不保活数据文件。
#[test]
fn prepared_nonpersistent_root_does_not_block_close_or_get_finished() {
    let temp = TempRoot::new("graceful-unrelated-prepared").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let tr = transaction(&f.db, "prepared without redb", true, 0, 0)?;
        tr.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        drop(f.db.close(None));
        assert!(f.db.close(Some(Duration::from_secs(5))).await.unwrap());
        assert_eq!(f.tr_manager.transaction_len(), 1);
        drop(tr);
        assert_eq!(f.tr_manager.transaction_len(), 1);
        assert_eq!(f.logger.append_total_count(), 0);
        Ok(())
    }).unwrap();
}

/// 关闭后不能用已登记的句柄新发起预提交，未向两阶段管理器登记的私有事务可直接释放。
#[test]
fn staged_writer_cannot_start_prepare_during_close() {
    use futures::FutureExt;
    let temp = TempRoot::new("closing-before-prepare").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let tr = transaction(&f.db, "staged only", true, 0, 0)?;
        tr.create_table(Atom::from(BTREE), table_meta(KVDBTableType::BtreeOrdTab, true), false)
            .await.map_err(|e| e.to_string())?;
        let done = f.db.close(None);
        assert!(!f.db.close(Some(Duration::from_millis(2))).await.unwrap());
        let error = tr.prepare_modified().now_or_never().expect("须当场拒绝").unwrap_err();
        assert!(format!("{error:?}").contains("正在关闭"));
        assert!(tr.prepare_modified_conflicts().now_or_never().unwrap().is_err());
        assert_eq!(f.tr_manager.transaction_len(), 0);
        drop(tr);
        assert!(done.await.unwrap());
        assert_eq!(f.logger.append_total_count(), 0);
        Ok(())
    }).unwrap();
}

/// 真实监听器收到请求后抛出错误，整库结果只取决于本次 B 树关闭。
#[test]
fn listener_panic_is_independent_of_close_and_its_gate() {
    let temp = TempRoot::new("listener-panic-reason").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let (manager, _) = build_transaction_manager(&rt, &path).await?;
        let (seen, callback) = async_channel::bounded(1);
        let db = KVDBManagerBuilder::new(rt, manager, path.join("database"))
            .startup_with_listener(false, Some(move |_: &RealDb, _: &RealTrManager, events: &mut Vec<KVDBEvent<Guid>>| {
                if events.iter().any(|e| e.is_report_transaction_info()) {
                    seen.try_send(()).unwrap();
                    std::panic::panic_any(std::io::Error::from_raw_os_error(5));
                }
            })).await.map_err(|e| e.to_string())?;
        db.report_transaction_info().await.map_err(|e| e.to_string())?;
        callback.recv().await.unwrap();
        assert!(db.close(None).await.unwrap());
        assert!(matches!(db.close_status(), CloseStatus::Closed));
        assert!(db.report_transaction_info().await.unwrap_err().to_string().contains("关闭成功"));
        Ok(())
    }).unwrap();
}

/// 实际操作 B 树、根的持久化、可写能力缺一时，保留句柄不会阻止原生文件重新打开。
#[test]
fn exempt_live_roots_leave_native_file_reopenable() {
    let temp = TempRoot::new("closing-exempt-roots").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let tree = Atom::from(BTREE);
        let mem = Atom::from(MEMORY_WAL);
        let ddl = transaction(&f.db, "two tables", true, 0, 0)?;
        for (table, kind) in [(tree.clone(), KVDBTableType::BtreeOrdTab), (mem.clone(), KVDBTableType::MemOrdTab)] {
            ddl.create_table(table, table_meta(kind, true), false).await.map_err(|e| e.to_string())?;
        }
        commit_transaction(&ddl, "create both tables").await?;
        let file = f.db.table_path(&tree).await.unwrap();
        let readonly = transaction(&f.db, "read only", false, 0, 0)?;
        let read_tree = transaction(&f.db, "write capable but not persistent", true, 0, 0)?;
        let other_table = transaction(&f.db, "persistent without btree", true, 0, 0)?;
        let row = || TableKV::new(tree.clone(), encode_usize(7), None);
        assert_eq!(readonly.query(vec![row()]).await, vec![None]);
        assert_eq!(read_tree.query(vec![row()]).await, vec![None]);
        other_table.upsert(vec![TableKV::new(mem, encode_usize(7), Some(encode_usize(13)))])
            .await.map_err(|e| format!("{e:?}"))?;
        let prepared = other_table.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        assert!(!prepared.is_empty());
        assert!(f.db.close(Some(Duration::from_secs(5))).await.unwrap());
        assert!(other_table.commit_modified(prepared).await.is_err());
        assert_eq!(f.tr_manager.transaction_len(), 1);
        redb::Database::open(file).and_then(|d| d.close()).map_err(|e| e.to_string())?;
        assert_eq!(f.logger.append_total_count(), 1);
        assert_eq!(confirmation_accounting_snapshot(&f.logger).await?, 1);
        drop((readonly, read_tree, other_table));
        Ok(())
    }).unwrap();
}

/// 在独立进程中保留真实的失联预提交根。释放最后一个业务句柄不能代替上游结束事务。
#[test]
fn abandoned_prepared_btree_writer_blocks_native_close() {
    const PATH: &str = "PI_DB_TEST_ABANDONED_BTREE_PATH";
    let Some(path) = std::env::var_os(PATH) else {
        let temp = TempRoot::new("graceful-abandoned-tree").unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "shutdown::abandoned_prepared_btree_writer_blocks_native_close", "--test-threads=1"])
            .env(PATH, temp.path()).status().unwrap();
        assert!(status.success());
        return;
    };
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, Path::new(&path)).await?;
        let root = transaction(&f.db, "abandoned prepared writer", true, 0, 0)?;
        let table = Atom::from(BTREE);
        root.create_table(table.clone(), table_meta(KVDBTableType::BtreeOrdTab, true), false)
            .await.map_err(|e| e.to_string())?;
        root.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        let file = f.db.table_path(&table).await.unwrap();
        drop(root);
        assert!(!f.db.close(Some(Duration::from_millis(30))).await.unwrap());
        assert!(matches!(f.db.close_status(), CloseStatus::Closing));
        assert!(matches!(redb::Database::open(file), Err(redb::DatabaseError::DatabaseAlreadyOpen)));
        assert_eq!(f.tr_manager.transaction_len(), 1);
        assert_eq!((f.logger.append_total_count(), f.logger.confirm_total_count()), (0, 0));
        Ok(())
    }).unwrap();
}

/// 监听回调可发起关闭，另外的任务可提交已准备的 B 树写并等到文件释放。
#[test]
fn listener_initiates_once_and_enrolled_writer_can_finish() {
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    let temp = TempRoot::new("graceful-listener").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let (manager, _) = build_transaction_manager(&rt, &path).await?;
        let (tx, rx) = async_channel::bounded(1);
        let reports = Arc::new(AtomicUsize::new(0));
        let observed = reports.clone();
        let db = KVDBManagerBuilder::new(rt.clone(), manager, path.join("database"))
            .startup_with_listener(false, Some(move |db: &RealDb, _: &RealTrManager, events: &mut Vec<KVDBEvent<Guid>>| {
                for event in events.drain(..) {
                    if event.is_report_transaction_info() {
                        if observed.fetch_add(1, Ordering::AcqRel) == 0 {
                            let done = db.close(None);
                            assert!(matches!(db.close_status(), CloseStatus::Closing));
                            assert!(tx.try_send(done).is_ok());
                        }
                    }
                }
            })).await.map_err(|e| e.to_string())?;
        let root = transaction(&db, "listener tail ddl", true, 0, 0)?;
        root.create_table(Atom::from("listener-tail"), table_meta(KVDBTableType::BtreeOrdTab, true), false).await.map_err(|e| e.to_string())?;
        let prepared = root.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        db.report_transaction_info().await.map_err(|e| e.to_string())?;
        let done = rx.recv().await.map_err(|e| e.to_string())?;
        root.commit_modified(prepared).await.map_err(|e| format!("{e:?}"))?;
        assert!(done.await.map_err(|e| e.to_string())?);
        assert_eq!(reports.load(Ordering::Acquire), 1);
        Ok(())
    }).unwrap();
}

#[test]
fn removed_and_replaced_btrees_remain_owned_until_explicit_close() {
    let temp = TempRoot::new("graceful-replacement").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let names = ["removed", "replaced", "retained"];
        let ddl = transaction(&f.db, "open three native files", true, 0, 0)?;
        let mut log = Records::new(); let mut rows = Rows::new();
        for n in names {
            let meta = table_meta(KVDBTableType::BtreeOrdTab, true);
            ddl.create_table(Atom::from(n), meta.clone(), false).await.map_err(|e| e.to_string())?;
            let (k, v) = ddl_row(n, Some(meta)); rows.insert(k, v);
        }
        commit(&ddl, rows, &mut log).await?;
        drop(ddl);
        let paths = names.map(|n| f.db.tables_path().join(n).join("table.dat"));
        let remove = transaction(&f.db, "remove a btree", true, 0, 0)?;
        remove.remove_table(Atom::from(names[0])).await.map_err(|e| e.to_string())?;
        commit(&remove, [ddl_row(names[0], None)].into(), &mut log).await?;
        drop(remove);
        let replace = transaction(&f.db, "replace empty btree", true, 0, 0)?;
        let meta = table_meta(KVDBTableType::MemOrdTab, false);
        replace.create_table(Atom::from(names[1]), meta.clone(), false).await.map_err(|e| e.to_string())?;
        commit(&replace, [ddl_row(names[1], Some(meta))].into(), &mut log).await?;
        drop(replace);
        assert!(!f.db.is_exist(&Atom::from(names[0])).await);
        assert!(f.db.table_path(&Atom::from(names[1])).await.is_none());
        for path in &paths { assert!(matches!(redb::Database::open(path), Err(redb::DatabaseError::DatabaseAlreadyOpen))); }
        assert!(f.db.close(None).await.map_err(|e| e.to_string())?);
        for path in paths {
            redb::ReadOnlyDatabase::open(&path).and_then(|d| d.close()).map_err(|e| format!("{path:?}: {e}"))?;
        }
        check_wal(&path.join("root-wal"), log)?;
        assert_eq!(f.logger.append_total_count(), 3);
        assert_eq!(confirmation_accounting_snapshot(&f.logger).await?, 3);
        Ok(())
    }).unwrap();
}

/// 在真实的三表写写冲突中发起关闭；全部预提交完成后才释放赢家，确保每个热点只有一份提交。
#[test]
fn close_drains_32_competing_roots_across_three_tables() {
    const TABLES: [&str; 3] = [MEMORY_WAL, LOG_ORDERED, BTREE];
    let temp = TempRoot::new("graceful-conflicts").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let ddl = transaction(&f.db, "conflict ddl", true, 0, 0)?;
        let mut log = Records::new(); let mut rows = Rows::new();
        for (name, kind) in TABLES.into_iter().zip([KVDBTableType::MemOrdTab, KVDBTableType::LogOrdTab, KVDBTableType::BtreeOrdTab]) {
            let meta = table_meta(kind, true);
            ddl.create_table(Atom::from(name), meta.clone(), false).await.map_err(|e| e.to_string())?;
            let (k, v) = ddl_row(name, Some(meta)); rows.insert(k, v);
        }
        commit(&ddl, rows, &mut log).await?;
        let read = transaction(&f.db, "after conflict observer", false, 0, 0)?;
        let mut writers = Vec::new();
        for n in 0..32 {
            let tr = transaction(&f.db, "admitted competing root", true, 0, 0)?;
            let key = encode_usize(n % 4); let value = encode_usize(1000 + n);
            tr.upsert(TABLES.map(|name| TableKV::new(Atom::from(name), key.clone(), Some(value.clone()))).into()).await
                .map_err(|e| format!("stage {n}: {e:?}"))?;
            writers.push((n, tr));
        }
        let file = f.db.table_path(&Atom::from(BTREE)).await.unwrap();
        let (results, received) = async_channel::bounded(32);
        for (n, tr) in writers {
            let results = results.clone();
            rt.spawn(async move {
                let prepared = tr.prepare_modified_conflicts().await;
                results.send((n, tr, prepared)).await.unwrap();
            }).map_err(|e| e.to_string())?;
        }
        drop(results);
        let mut prepared = Vec::new();
        while let Ok(result) = received.recv().await { prepared.push(result); }
        let closed = f.db.close(None);
        let mut winners = Vec::new(); let mut conflicts = 0;
        for (n, tr, result) in prepared {
            match result {
                Ok(token) => winners.push((n, tr, token)),
                Err(e) => {
                    let (table, key) = e.conflicts().ok_or_else(|| format!("unexpected prepare error: {e:?}"))?;
                    assert!(TABLES.contains(&table.as_str())); assert_eq!(key, &encode_usize(n % 4));
                    assert!(matches!(e.level(), ErrorLevel::Normal));
                    tr.rollback_modified().await.map_err(|e| format!("rollback {n}: {e:?}"))?;
                    conflicts += 1;
                }
            }
        }
        assert_eq!((winners.len(), conflicts), (4, 28));
        let mut model = BTreeMap::new();
        for (n, tr, token) in winners {
            let key = encode_usize(n % 4); let value = encode_usize(1000 + n);
            let ids = (tr.get_transaction_uid().unwrap().0, tr.get_commit_uid().unwrap().0);
            tr.commit_modified(token).await.map_err(|e| format!("commit {n}: {e:?}"))?;
            assert!(log.insert(ids, TABLES.map(|name| row(name, &key, Some(&value))).into()).is_none());
            assert!(model.insert(n % 4, value).is_none());
        }
        for &shard in model.keys() {
            let query = TABLES.map(|n| TableKV::new(Atom::from(n), encode_usize(shard), None));
            assert_eq!(read.query(query.into()).await, vec![None; 3]);
        }
        drop(read);
        assert!(closed.await.map_err(|e| e.to_string())?);
        assert_eq!(f.tr_manager.transaction_len(), 0);
        assert_eq!(f.logger.append_total_count(), 5);
        assert_eq!(confirmation_accounting_snapshot(&f.logger).await?, 5);
        check_wal(&path.join("root-wal"), log)?;
        let disk = redb::ReadOnlyDatabase::open(file).map_err(|e| e.to_string())?;
        let snapshot = disk.begin_read().unwrap(); let tree = snapshot.open_table(FILE_TABLE).unwrap();
        assert_eq!(tree.len().unwrap(), 4);
        for (shard, value) in model { assert_eq!(tree.get(&encode_usize(shard)).unwrap().unwrap().value(), value); }
        drop((tree, snapshot)); disk.close().map_err(|e| e.to_string())?;
        Ok(())
    }).unwrap();
}
