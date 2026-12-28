//! 使用真实管理器、物理文件及原始根前导日志（WAL）检验关闭结果。

use super::*;
use std::collections::BTreeMap;
use futures::StreamExt;
use pi_db::db::{CloseError, CloseStatus};
use pi_db::recorded_log::{load_recorded_transaction, visit_recorded_log_locations, RecordedLogArchive, RecordedLogLimits};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};

type Rows = BTreeMap<(String, Vec<u8>), Option<Vec<u8>>>;
type Records = BTreeMap<(u128, u128), Rows>;
const FILE_TABLE: TableDefinition<Binary, Binary> = TableDefinition::new("$default");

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

fn copy_fixture(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() { copy_fixture(&entry.path(), &target)?; }
        else { assert!(entry.file_type()?.is_file()); fs::copy(entry.path(), target)?; }
    }
    Ok(())
}

#[test]
fn close_drains_real_stream_and_small_writes_then_reopens_without_wal() {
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
        let late_ddl = transaction(&f.db, "admitted DDL", true, 0, 0)?;
        let short = f.db.close(Some(Duration::from_millis(1)));
        drop(f.db.clone().close(None));
        assert!(matches!(f.db.close_status(), CloseStatus::Closing));
        assert!(matches!(sibling.close_status(), CloseStatus::Running));
        assert!(sibling.ready_collect_table(&Atom::from("missing")).await.is_ok());
        let new_name = "opened_after_close_started";
        let meta = table_meta(KVDBTableType::BtreeOrdTab, true);
        late_ddl.create_table(Atom::from(new_name), meta.clone(), false).await.map_err(|e| e.to_string())?;
        commit(&late_ddl, [ddl_row(new_name, Some(meta))].into(), &mut log).await?;
        let token = reader.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        reader.commit_modified(token).await.map_err(|e| format!("{e:?}"))?;
        assert_eq!(values.next().await, Some((key.clone(), value.clone())));
        assert_eq!(keys.next().await, Some(key.clone()));
        drop(keys);
        assert!(!f.db.close(Some(Duration::from_millis(3))).await.map_err(|e| e.to_string())?);
        assert_eq!(values.next().await, None);
        let (a, b) = futures::join!(f.db.close(None), f.db.clone().close(Some(Duration::MAX)));
        assert!(a.map_err(|e| e.to_string())? && b.map_err(|e| e.to_string())?);
        assert!(!short.await.map_err(|e| e.to_string())?, "晚轮询不能把已经超时改成成功");
        assert_eq!(f.logger.append_total_count(), 3);
        assert_eq!(f.logger.confirm_total_count(), 3);
        assert_eq!(f.logger.waiting_confirm_count().await, 0);
        check_wal(&path.join("root-wal"), log)?;
        check_file(&f.db.tables_path().join(BTREE).join("table.dat"), &key, &value)?;
        redb::ReadOnlyDatabase::open(f.db.tables_path().join(new_name).join("table.dat"))
            .and_then(|d| d.close()).map_err(|e| format!("关闭中打开的文件未释放：{e}"))?;
        drop(other_root);
        assert!(sibling.close(None).await.map_err(|e| e.to_string())?);

        // 同路径正常重开，再从独立副本移走根 WAL，仅用表文件冷启动。
        drop((ddl, writer, late_ddl, reader, values, sibling, f));
        let reopen = build_database(&rt, &path).await?;
        for name in [BTREE, LOG_ORDERED] {
            let (got, _) = reopen.db.query_with_version(Atom::from(name), key.clone()).await.map_err(|e| format!("{e:?}"))?;
            assert_eq!(got, Some(value.clone()));
        }
        assert!(reopen.db.close(None).await.map_err(|e| e.to_string())?);
        let cold = path.join("cold");
        copy_fixture(reopen.db.db_path(), &cold.join("database")).map_err(|e| e.to_string())?;
        copy_fixture(&path.join("root-wal"), &cold.join("root-wal")).map_err(|e| e.to_string())?;
        fs::rename(cold.join("root-wal"), cold.join("archived-wal")).map_err(|e| e.to_string())?;
        let offline = build_database(&rt, &cold).await?;
        for name in [BTREE, LOG_ORDERED] {
            let (got, _) = offline.db.query_with_version(Atom::from(name), key.clone()).await.map_err(|e| format!("{e:?}"))?;
            assert_eq!(got, Some(value.clone()));
        }
        assert_eq!(offline.logger.append_total_count(), 0);
        assert_eq!(offline.logger.confirm_total_count(), 0);
        assert!(offline.db.close(None).await.map_err(|e| e.to_string())?);
        Ok(())
    }).unwrap();
}

#[test]
fn lost_prepared_owner_finishes_with_one_shared_error_even_without_waiters() {
    let temp = TempRoot::new("graceful-abandoned").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let f = build_database(&rt, &path).await?;
        let tr = transaction(&f.db, "abandoned prepared", true, 0, 0)?;
        tr.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        let tid = tr.get_transaction_uid().unwrap();
        let last = tr.clone();
        drop(f.db.close(None)); drop(tr);
        assert!(matches!(f.db.close_status(), CloseStatus::Closing));
        drop(last);
        let deadline = Instant::now() + OBSERVATION_TIMEOUT;
        while matches!(f.db.close_status(), CloseStatus::Closing) {
            assert!(Instant::now() < deadline, "没有等待者时关闭没有推进");
            rt.timeout(1).await;
        }
        let error = f.db.close(None).await.unwrap_err();
        assert!(matches!(error, CloseError::Failed(_)));
        assert_eq!(error.causes().len(), 1);
        assert_eq!(error.causes()[0].transaction_id, Some(tid));
        let again = f.db.close(Some(Duration::ZERO)).await.unwrap_err();
        assert!(std::ptr::eq(error.causes(), again.causes()));
        assert_eq!(f.tr_manager.transaction_len(), 1, "不能擅自替失联根 finish");
        assert_eq!(f.logger.append_total_count(), 0);
        Ok(())
    }).unwrap();
}

/// 同步监听回调可以发起关闭。由另一任务等待；该批及关闭前受理的尾批都须先返回。
#[test]
fn listener_initiates_once_and_drains_its_final_callback() {
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    let temp = TempRoot::new("graceful-listener").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let (manager, _) = build_transaction_manager(&rt, &path).await?;
        let (tx, rx) = async_channel::bounded(1);
        let reports = Arc::new(AtomicUsize::new(0));
        let confirmations = Arc::new(AtomicUsize::new(0));
        let counts = (reports.clone(), confirmations.clone());
        let db = KVDBManagerBuilder::new(rt.clone(), manager, path.join("database"))
            .startup_with_listener(false, Some(move |db: &RealDb, _: &RealTrManager, events: &mut Vec<KVDBEvent<Guid>>| {
                for event in events.drain(..) {
                    if event.is_report_transaction_info() {
                        if counts.0.fetch_add(1, Ordering::AcqRel) == 0 {
                            let done = db.close(None);
                            assert!(matches!(db.close_status(), CloseStatus::Closing));
                            assert!(tx.try_send(done).is_ok());
                        }
                    } else if event.is_confirm_commited() { counts.1.fetch_add(1, Ordering::AcqRel); }
                }
            })).await.map_err(|e| e.to_string())?;
        let root = transaction(&db, "listener tail ddl", true, 0, 0)?;
        db.report_transaction_info().await.map_err(|e| e.to_string())?;
        let done = rx.recv().await.map_err(|e| e.to_string())?;
        root.create_table(Atom::from("listener-tail"), table_meta(KVDBTableType::BtreeOrdTab, true), false).await.map_err(|e| e.to_string())?;
        let prepared = root.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
        root.commit_modified(prepared).await.map_err(|e| format!("{e:?}"))?;
        assert!(done.await.map_err(|e| e.to_string())?);
        assert_eq!(reports.load(Ordering::Acquire), 1);
        assert_eq!(confirmations.load(Ordering::Acquire), 1);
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
        assert_eq!((f.logger.append_total_count(), f.logger.confirm_total_count()), (3, 3));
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
        let closed = f.db.close(None);
        let (results, received) = async_channel::bounded(32);
        for (n, tr) in writers {
            let results = results.clone();
            rt.spawn(async move {
                let prepared = tr.prepare_modified_conflicts().await;
                results.send((n, tr, prepared)).await.unwrap();
            }).map_err(|e| e.to_string())?;
        }
        drop(results);
        let mut winners = Vec::new(); let mut conflicts = 0;
        while let Ok((n, tr, result)) = received.recv().await {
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
        for (&shard, value) in &model {
            let query = TABLES.map(|n| TableKV::new(Atom::from(n), encode_usize(shard), None));
            assert_eq!(read.query(query.into()).await, vec![Some(value.clone()); 3]);
        }
        drop(read);
        assert!(closed.await.map_err(|e| e.to_string())?);
        assert_eq!(f.tr_manager.transaction_len(), 0);
        assert_eq!((f.logger.append_total_count(), f.logger.confirm_total_count(), f.logger.waiting_confirm_count().await), (5, 5, 0));
        check_wal(&path.join("root-wal"), log)?;
        let disk = redb::ReadOnlyDatabase::open(f.db.table_path(&Atom::from(BTREE)).await.unwrap()).map_err(|e| e.to_string())?;
        let snapshot = disk.begin_read().unwrap(); let tree = snapshot.open_table(FILE_TABLE).unwrap();
        assert_eq!(tree.len().unwrap(), 4);
        for (shard, value) in model { assert_eq!(tree.get(&encode_usize(shard)).unwrap().unwrap().value(), value); }
        drop((tree, snapshot)); disk.close().map_err(|e| e.to_string())?;
        Ok(())
    }).unwrap();
}
