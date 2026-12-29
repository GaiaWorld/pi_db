use std::{collections::{BTreeSet, HashMap},
          fs,
          future::Future,
          path::{Path, PathBuf},
          sync::{Arc, Mutex},
          time::{Duration, Instant, SystemTime, UNIX_EPOCH}};

use crossbeam_channel::bounded;
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter,
                                SdkMeterProvider,
                                data::{AggregatedMetrics, Metric, MetricData, ResourceMetrics}};
use pi_async_rt::rt::{AsyncRuntime,
                      startup_global_time_loop,
                      multi_thread::{MultiTaskRuntime, MultiTaskRuntimeBuilder}};
use pi_async_transaction::manager_2pc::Transaction2PcManager;
use pi_atom::Atom;
use pi_bon::{Encode, WriteBuffer};
use pi_guid::GuidGen;
use pi_sinfo::EnumType;
use pi_store::commit_logger::{CommitLogger, CommitLoggerBuilder};

use crate::{Binary,
            KVDBTableType,
            KVTableMeta,
            TableKeyVersion,
            key_version::{KeyVersionApiMetricsSnapshot, KeyVersionCacheMetricsSnapshot},
            tables::TableKV,
            utils::CreateTableOptions};

use super::{DatabaseTraceInstruments,
            KEY_VERSION_2PC_CALLS_METRIC,
            KEY_VERSION_ESTIMATED_MEMORY_METRIC,
            KEY_VERSION_QUERY_CALLS_METRIC,
            KEY_VERSION_RECORD_COUNT_METRIC,
            KVDBManager,
            KVDBManagerBuilder,
            KVDBTransaction,
            TABLE_CACHE_SIZE_METRIC,
            TRANSACTION_LIFECYCLE_METRIC,
            TransactionLifecycleMetricsSnapshot,
            DEFAULT_DB_TABLES_META_DIR};

type TestResult<T = ()> = Result<T, String>;
type RealDb = KVDBManager<usize, CommitLogger>;
type RealTransaction = KVDBTransaction<usize, CommitLogger>;

const MEMORY_TABLE: &str = "metrics_memory";
const LOG_ORDERED_TABLE: &str = "metrics_log_ordered";
const BTREE_TABLE: &str = "metrics_btree";
const TEST_TIMEOUT: Duration = Duration::from_secs(45);
static REAL_DB_METRICS_TEST_LOCK: Mutex<()> = Mutex::new(());

/// 在最后一次启动发布前让真实监听器处理一次请求，随后用新的调用完成同一库的关闭。
#[test]
fn test_listener_close_before_running_remains_rejected_after_startup() {
    use futures::FutureExt;
    use crate::db::{CloseError, CloseStatus};
    use crate::utils::KVDBEvent;
    // 日志接收器为进程全局，此案例独占子进程，在真正的同步回调里观察实例状态。
    const CHILD: &str = "PI_DB_TEST_STARTUP_PUBLICATION_LOG";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "db::metrics_tests::test_listener_close_before_running_remains_rejected_after_startup"])
            .env(CHILD, "1").status().unwrap();
        assert!(status.success());
        return;
    }
    struct StartupLog {
        instance: async_channel::Receiver<RealDb>,
        seen: async_channel::Sender<Option<CloseStatus>>,
    }
    impl log::Log for StartupLog {
        fn enabled(&self, meta: &log::Metadata<'_>) -> bool { meta.target() == "pi_db::db" && meta.level() == log::Level::Info }
        fn log(&self, record: &log::Record<'_>) {
            if self.enabled(record.metadata()) && record.args().as_str() == Some("Startup db succeeded") {
                self.seen.try_send(self.instance.try_recv().ok().map(|db| db.close_status())).unwrap();
            }
        }
        fn flush(&self) {}
    }
    static CAPTURE: std::sync::OnceLock<StartupLog> = std::sync::OnceLock::new();
    let (watch, instance) = async_channel::bounded(1);
    let (seen, observations) = async_channel::unbounded();
    log::set_logger(CAPTURE.get_or_init(|| StartupLog { instance, seen })).unwrap();
    log::set_max_level(log::LevelFilter::Info);
    let root = TempRoot::new("close-before-running").unwrap();
    let path = root.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let logger = CommitLoggerBuilder::new(rt.clone(), path.join("wal")).build().await.map_err(|e| e.to_string())?;
        let manager = Transaction2PcManager::new(rt.clone(), GuidGen::new(0, 7), logger);
        let mut builder = KVDBManagerBuilder::new(rt, manager, path.join("db"));
        let (enters, entered) = async_channel::bounded(1);
        let (resume, paused) = async_channel::bounded(1);
        builder.before_running = Some((enters, paused));
        let (tx, rx) = async_channel::bounded(1);
        let start = builder.startup_with_listener(false, Some(move |db: &RealDb, _: &Transaction2PcManager<usize, CommitLogger>, events: &mut Vec<KVDBEvent<pi_guid::Guid>>| {
            assert!(events.drain(..).any(|e| e.is_report_transaction_info()));
            assert!(matches!(db.close_status(), CloseStatus::Initializing));
            let now = db.close(Some(Duration::ZERO)).now_or_never();
            assert!(matches!(now, Some(Err(CloseError::Initializing))));
            assert!(tx.try_send([db.close(None), db.close(Some(Duration::from_secs(1)))]).is_ok());
        }));
        let early = async {
            let db = entered.recv().await.unwrap();
            watch.try_send(db.clone()).unwrap();
            db.report_transaction_info().await.unwrap();
            let calls = rx.recv().await.unwrap();
            assert!(matches!(db.close_status(), CloseStatus::Initializing));
            resume.send(()).await.unwrap();
            calls
        };
        let (started, calls) = futures::join!(start, early);
        let db = started.map_err(|e| e.to_string())?;
        assert!(matches!(db.close_status(), CloseStatus::Running));
        let mut logged = Vec::new();
        while let Ok(state) = observations.try_recv() { logged.push(state); }
        assert!(matches!(logged.as_slice(), [Some(CloseStatus::Running)]), "启动成功日志的数量或发布时状态不对：{logged:?}");
        for call in calls { assert!(matches!(call.await, Err(CloseError::Initializing))); }
        assert!(db.close(None).await.map_err(|e| e.to_string())?);
        Ok(())
    }).unwrap();
}

/// 整库只发布一对起止日志。等待者重复加入、到期或退出均不会增加记录。
#[test]
fn database_lifecycle_logs_mark_each_instance_once_on_success_or_failure() {
    const CHILD: &str = "PI_DB_TEST_DATABASE_CLOSE_LOG";
    if std::env::var_os(CHILD).is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "db::metrics_tests::database_lifecycle_logs_mark_each_instance_once_on_success_or_failure"])
            .env(CHILD, "1").status().unwrap();
        assert!(child.success());
        return;
    }
    struct Capture(async_channel::Sender<(log::Level, String)>);
    impl log::Log for Capture {
        fn enabled(&self, meta: &log::Metadata<'_>) -> bool { meta.target() == "pi_db::close" }
        fn log(&self, row: &log::Record<'_>) {
            if self.enabled(row.metadata()) { self.0.try_send((row.level(), row.args().to_string())).unwrap(); }
        }
        fn flush(&self) {}
    }
    static CAPTURE: std::sync::OnceLock<Capture> = std::sync::OnceLock::new();
    let (send, events) = async_channel::unbounded();
    log::set_logger(CAPTURE.get_or_init(|| Capture(send))).unwrap();
    log::set_max_level(log::LevelFilter::Info);
    let temp = TempRoot::new("whole-database-close-log").unwrap();
    let path = temp.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        use futures::{FutureExt, future::{select, Either}};
        let mut ids = BTreeSet::new();
        for fail in [false, true] {
            let base = path.join(if fail { "failed" } else { "succeeded" });
            fs::create_dir_all(&base).unwrap();
            let directory = base.join("database");
            let db = build_database(&rt, &base).await?;
            let table = Atom::from(BTREE_TABLE);
            let root = writable_transaction(&db, "hold B-tree while observing close")?;
            root.create_table(table.clone(), table_meta(KVDBTableType::BtreeOrdTab), false).await.map_err(|e| e.to_string())?;
            let Some(super::KVDBTable::BtreeOrdTab(tree)) = db.get_table(&table).await else { panic!("B 树须已建好"); };
            let native_writer = fail.then(|| tree.held_native_writer());
            let prepared = root.prepare_modified().await.map_err(|e| format!("{e:?}"))?;
            let done = db.close(None);
            assert!(!db.close(Some(Duration::ZERO)).await.unwrap());
            let next = || async {
                let event = events.recv().boxed();
                match select(event, rt.timeout(1500)).await {
                    Either::Left((Ok(row), _)) => row,
                    _ => panic!("整库关闭缺少对应日志"),
                }
            };
            let (level, start) = next().await;
            assert_eq!(level, log::Level::Info);
            assert!(start.contains("status=closing") && start.contains(&format!("{directory:?}")));
            let id = start.split_whitespace().find(|s| s.starts_with("database_id=")).unwrap();
            assert!(ids.insert(id.to_owned()));
            let stamp = start.split_whitespace().find(|s| s.starts_with("started_unix_ms=")).unwrap();
            assert!(!db.close(Some(Duration::from_millis(2))).await.unwrap());
            assert!(events.try_recv().is_err());
            root.commit_modified(prepared).await.map_err(|e| format!("{e:?}"))?;
            let answer = done.await;
            assert_eq!(answer.is_err(), fail);
            let (level, end) = next().await;
            assert_eq!(level, if fail { log::Level::Warn } else { log::Level::Info });
            assert!(end.contains(if fail { "status=failed" } else { "status=closed" }));
            assert!(end.contains(id) && end.contains(stamp) && end.contains(&format!("{directory:?}")));
            let elapsed: u128 = end.split_whitespace().find_map(|s| s.strip_prefix("elapsed_us=")).unwrap().parse().unwrap();
            assert!(elapsed >= 2_000);
            if let Err(error) = answer {
                let [cause] = error.causes() else { panic!("应保留唯一原生错误：{error}"); };
                assert!(matches!(cause.source.downcast_ref::<redb::DatabaseError>(), Some(redb::DatabaseError::TransactionInProgress)));
                assert_eq!(cause.table, Some(table.clone()));
                assert!(end.contains(table.as_str()) && end.contains(&cause.source.to_string()));
                assert!(db.report_transaction_info().await.unwrap_err().to_string().contains("关闭失败"));
                let repeated = db.close(None).await.unwrap_err();
                assert!(std::ptr::eq(error.causes(), repeated.causes()));
            }
            drop(native_writer);
            assert_eq!(db.close(None).await.is_err(), fail);
            assert!(events.try_recv().is_err());
        }
        Ok(())
    }).unwrap();
}

/// 普通、脏读和版本点读在受理后停在注册表读锁之前。关闭须先等三个真实结果返回。
#[test]
fn admitted_point_reads_finish_before_btree_close() {
    use futures::FutureExt;
    let root = TempRoot::new("admitted-btree-point-reads").unwrap();
    let path = root.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let db = build_database(&rt, &path).await?;
        let name = Atom::from(BTREE_TABLE);
        let write = writable_transaction(&db, "seed point reads")?;
        write.create_table(name.clone(), table_meta(KVDBTableType::BtreeOrdTab), false).await.unwrap();
        let key = encode_usize(9);
        let value = encode_usize(37);
        write.upsert(vec![TableKV::new(name.clone(), key.clone(), Some(value.clone()))]).await.unwrap();
        write.commit_modified(write.prepare_modified().await.unwrap()).await.unwrap();
        let expected = db.query_with_version(name.clone(), key.clone()).await.unwrap();
        assert_eq!(expected.0.as_ref(), Some(&value));
        let read = db.transaction(Atom::from("retained reader"), false, 0, 0).unwrap();
        let dirty = db.transaction(Atom::from("retained dirty reader"), false, 0, 0).unwrap();
        let file = db.table_path(&name).await.unwrap();
        let registry = db.0.tables.write().await;
        let row = || vec![TableKV::new(name.clone(), key.clone(), None)];
        let mut point = Box::pin(read.query(row()));
        let mut dirty_point = Box::pin(dirty.dirty_query(row()));
        let mut version = Box::pin(db.query_with_version(name.clone(), key));
        assert!(point.as_mut().now_or_never().is_none());
        assert!(dirty_point.as_mut().now_or_never().is_none());
        assert!(version.as_mut().now_or_never().is_none());
        let ended = db.close(None);
        assert!(!db.close(Some(Duration::from_millis(10))).await.unwrap());
        assert!(matches!(redb::Database::open(&file), Err(redb::DatabaseError::DatabaseAlreadyOpen)));
        drop(registry);
        assert_eq!(point.await, [Some(value.clone())]);
        assert_eq!(dirty_point.await, [Some(value)]);
        assert_eq!(version.await.unwrap(), expected);
        assert!(ended.await.unwrap());
        redb::Database::open(file).unwrap().close().unwrap();
        drop((read, dirty));
        Ok(())
    }).unwrap();
}

/// 已受理的 B 树整理停在注册表之前。关库须保留本次操作，整理返回后才能释放文件。
#[test]
fn admitted_btree_maintenance_waiting_for_registry_finishes() {
    use futures::FutureExt;
    let root = TempRoot::new("admitted-btree-maintenance").unwrap();
    let path = root.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let db = build_database(&rt, &path).await?;
        let name = Atom::from(BTREE_TABLE);
        let ddl = writable_transaction(&db, "maintenance tree")?;
        ddl.create_table(name.clone(), table_meta(KVDBTableType::BtreeOrdTab), false).await.unwrap();
        ddl.commit_modified(ddl.prepare_modified().await.unwrap()).await.unwrap();
        let file = db.table_path(&name).await.unwrap();
        let registry = db.0.tables.write().await;
        let mut collecting = Box::pin(db.collect_table(&name));
        assert!(collecting.as_mut().now_or_never().is_none());
        let ended = db.close(None);
        let premature = db.close(Some(Duration::from_millis(150))).await.unwrap();
        drop(registry);
        let result = collecting.await;
        assert!(!premature && result.is_ok(), "整理仍在途，过早终结={premature}，整理结果={result:?}");
        assert!(ended.await.unwrap());
        redb::Database::open(file).unwrap().close().unwrap();
        Ok(())
    }).unwrap();
}

/// 真正重播一笔建表日志。在重播回调完成、结束重播之前调用关闭，须当场固定初始错误。
#[test]
fn close_during_replay_refuses_all_budgets_without_reserving_close() {
    use futures::FutureExt;
    use pi_async_transaction::{AsyncCommitLog, Transaction2Pc};
    use crate::db::{CloseError, CloseStatus};
    let root = TempRoot::new("close-during-replay").unwrap();
    let path = root.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let source = build_database(&rt, &path.join("source")).await?;
        let ddl = writable_transaction(&source, "prepare replay input")?;
        let name = Atom::from("restored_during_startup");
        ddl.create_table(name.clone(), table_meta(KVDBTableType::MemOrdTab), false).await.unwrap();
        let bytes = ddl.prepare_modified().await.unwrap();
        ddl.commit_modified(bytes.clone()).await.unwrap();
        let cid = ddl.get_commit_uid().unwrap();
        drop(ddl);
        assert!(source.close(None).await.unwrap());

        let wal_path = path.join("target-wal");
        let writer = CommitLoggerBuilder::new(rt.clone(), &wal_path).build().await.unwrap();
        let record = writer.append(cid, bytes).await.unwrap();
        writer.flush(record).await.unwrap();
        assert_eq!(writer.waiting_confirm_count().await, 1);
        drop(writer);
        let log = CommitLoggerBuilder::new(rt.clone(), wal_path).build().await.unwrap();
        let manager = Transaction2PcManager::new(rt.clone(), GuidGen::new(0, 9), log);
        let mut builder = KVDBManagerBuilder::new(rt, manager, path.join("target-db"));
        let (seen, entered) = async_channel::bounded(1);
        let (resume, paused) = async_channel::bounded(1);
        builder.before_replay_finish = Some((seen, paused));
        let observe = async {
            let db = entered.recv().await.unwrap();
            assert!(db.is_exist(&name).await, "表须来自真实重播");
            let waits = [None, Some(Duration::ZERO), Some(Duration::from_nanos(1)), Some(Duration::MAX)];
            let late = waits.map(|limit| db.close(limit));
            for limit in waits {
                assert!(matches!(db.close(limit).now_or_never(), Some(Err(CloseError::Initializing))));
            }
            assert!(matches!(db.close_status(), CloseStatus::Initializing));
            resume.send(()).await.unwrap();
            late
        };
        let (started, late) = futures::join!(builder.startup(false), observe);
        let db = started.unwrap();
        assert!(matches!(db.close_status(), CloseStatus::Running));
        for early in late {
            assert!(matches!(early.now_or_never(), Some(Err(CloseError::Initializing))));
        }
        assert!(db.is_exist(&name).await);
        assert!(db.close(None).await.unwrap());
        assert!(matches!(db.close_status(), CloseStatus::Closed));
        Ok(())
    }).unwrap();
}

/// 直接读取 SDK 聚合结果，固定 instrument 名、低基数 label、Counter 值和删表零 Gauge。
#[test]
fn test_trace_instruments_export_exact_contract() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let meter = provider.meter("pi_db_metrics_test");
    let instruments = DatabaseTraceInstruments::new(&meter);
    let table = Atom::from(MEMORY_TABLE);

    instruments.record_table(&table, 41, KeyVersionCacheMetricsSnapshot {
        record_count: 3,
        estimated_memory_bytes: 521,
    });
    instruments.record_api_delta(KeyVersionApiMetricsSnapshot {
        query_success: 2,
        query_failure: 3,
        prepare_success: 5,
        prepare_failure: 7,
        commit_success: 11,
        commit_failure: 13,
    });
    instruments.record_transaction_delta(TransactionLifecycleMetricsSnapshot {
        created: 17,
        closed: 19,
    });
    provider.force_flush().expect("forcing first metric export must succeed");

    let first = exporter
        .get_finished_metrics()
        .expect("reading first metric export must succeed");
    let names = metric_names(&first);
    assert_eq!(names, BTreeSet::from([
        TABLE_CACHE_SIZE_METRIC,
        KEY_VERSION_RECORD_COUNT_METRIC,
        KEY_VERSION_ESTIMATED_MEMORY_METRIC,
        KEY_VERSION_QUERY_CALLS_METRIC,
        KEY_VERSION_2PC_CALLS_METRIC,
        TRANSACTION_LIFECYCLE_METRIC,
    ]));
    assert_eq!(gauge_value(&first, TABLE_CACHE_SIZE_METRIC,
                           &[("table", MEMORY_TABLE)]), 41);
    assert_eq!(gauge_value(&first, KEY_VERSION_RECORD_COUNT_METRIC,
                           &[("table", MEMORY_TABLE)]), 3);
    assert_eq!(gauge_value(&first, KEY_VERSION_ESTIMATED_MEMORY_METRIC,
                           &[("table", MEMORY_TABLE)]), 521);
    assert_eq!(counter_value(&first, KEY_VERSION_QUERY_CALLS_METRIC,
                             &[("result", "success")]), 2);
    assert_eq!(counter_value(&first, KEY_VERSION_QUERY_CALLS_METRIC,
                             &[("result", "failure")]), 3);
    assert_eq!(counter_value(&first, KEY_VERSION_2PC_CALLS_METRIC,
                             &[("phase", "prepare"), ("result", "success")]), 5);
    assert_eq!(counter_value(&first, KEY_VERSION_2PC_CALLS_METRIC,
                             &[("phase", "prepare"), ("result", "failure")]), 7);
    assert_eq!(counter_value(&first, KEY_VERSION_2PC_CALLS_METRIC,
                             &[("phase", "commit"), ("result", "success")]), 11);
    assert_eq!(counter_value(&first, KEY_VERSION_2PC_CALLS_METRIC,
                             &[("phase", "commit"), ("result", "failure")]), 13);
    assert_eq!(counter_value(&first, TRANSACTION_LIFECYCLE_METRIC,
                             &[("event", "created")]), 17);
    assert_eq!(counter_value(&first, TRANSACTION_LIFECYCLE_METRIC,
                             &[("event", "closed")]), 19);

    exporter.reset();
    instruments.record_removed_table(&table);
    provider.force_flush().expect("forcing removed-table metric export must succeed");
    let removed = exporter
        .get_finished_metrics()
        .expect("reading removed-table metric export must succeed");
    assert_eq!(gauge_value(&removed, KEY_VERSION_RECORD_COUNT_METRIC,
                           &[("table", MEMORY_TABLE)]), 0);
    assert_eq!(gauge_value(&removed, KEY_VERSION_ESTIMATED_MEMORY_METRIC,
                           &[("table", MEMORY_TABLE)]), 0);
}

/// 真实四表装配下，公开 API 结果、版本记录容量和调用/事务累计值必须严格一致。
#[test]
fn test_trace_metrics_follow_real_database_operations() {
    let _serial = REAL_DB_METRICS_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let root = TempRoot::new("real").expect("creating metrics test root must succeed");
    let root_path = root.path().to_path_buf();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let db = build_database(&rt, &root_path).await?;
        create_tables(&db).await?;
        verify_real_metrics(&db).await
    }).unwrap_or_else(|error| panic!("real key-version metrics contract failed: {error}"));
}

/// 真实 TTL loop 淘汰全部首次观察后，表内 Map、记录 Gauge 和内存 Gauge 必须共同归零。
#[test]
fn test_trace_cache_metrics_converge_after_real_ttl_expiry() {
    let _serial = REAL_DB_METRICS_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let root = TempRoot::new("ttl").expect("creating TTL metrics test root must succeed");
    let root_path = root.path().to_path_buf();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let db = build_database_with_ttl(&rt,
                                         &root_path,
                                         Duration::from_secs(1),
                                         Duration::from_millis(5)).await?;
        verify_real_ttl_metrics(&rt, &db).await
    }).unwrap_or_else(|error| panic!("real TTL metrics contract failed: {error}"));
}

async fn verify_real_metrics(db: &RealDb) -> TestResult<()> {
    let tables = [DEFAULT_DB_TABLES_META_DIR,
                  MEMORY_TABLE,
                  LOG_ORDERED_TABLE,
                  BTREE_TABLE];
    let mut baselines = HashMap::new();
    for table in tables {
        let metrics = db
            .table_tracing_metrics(&Atom::from(table))
            .await
            .ok_or_else(|| format!("registered table {table} has no tracing metrics"))?
            .1;
        baselines.insert(table, metrics);
    }
    let api_before = db.0.key_versions.api_metrics_snapshot();
    let lifecycle_before = db.transaction_metrics_snapshot();

    for (index, table) in tables.into_iter().enumerate() {
        let (value, _version) = db
            .query_with_version(Atom::from(table), encode_usize(10_000 + index))
            .await
            .map_err(|error| format!("initial query_with_version for {table} failed: {error:?}"))?;
        require(value.is_none(), &format!("initial query for {table} unexpectedly found a value"))?;
    }
    require(db
        .query_with_version(Atom::from(""), encode_usize(1))
        .await
        .is_err(),
        "invalid query_with_version must fail")?;

    let mut read_set = Vec::new();
    let mut write_set = Vec::new();
    for (index, table) in [MEMORY_TABLE, LOG_ORDERED_TABLE, BTREE_TABLE]
        .into_iter()
        .enumerate() {
        let key = encode_usize(20_000 + index);
        let (value, version) = db
            .query_with_version(Atom::from(table), key.clone())
            .await
            .map_err(|error| format!("write baseline query for {table} failed: {error:?}"))?;
        require(value.is_none(), &format!("write baseline for {table} unexpectedly exists"))?;
        read_set.push(TableKeyVersion {
            table: Atom::from(table),
            key: key.clone(),
            version,
        });
        write_set.push(TableKV::new(Atom::from(table),
                                    key,
                                    Some(encode_usize(30_000 + index))));
    }
    let transaction = writable_transaction(db, "metrics version success")?;
    let prepare = transaction
        .prepare_with_version(read_set, write_set.clone())
        .await
        .map_err(|error| format!("metrics version prepare failed: {error:?}"))?;
    let receipt = transaction
        .commit_with_version(prepare)
        .await
        .map_err(|error| format!("metrics version commit failed: {error:?}"))?;
    require(receipt.len() == write_set.len(),
            "version commit receipt length does not match write set")?;
    drop(transaction);

    for write in &write_set {
        let (value, version) = db
            .query_with_version(write.table.clone(), write.key.clone())
            .await
            .map_err(|error| format!("authoritative query for {:?} failed: {error:?}",
                                    write.table.as_str()))?;
        require(binary_equal(value.as_ref(), write.value.as_ref()),
                &format!("authoritative value for {:?} does not match committed value",
                         write.table.as_str()))?;
        let committed = receipt
            .iter()
            .find(|item| item.table == write.table && item.key == write.key)
            .ok_or_else(|| format!("receipt is missing {:?}", write.table.as_str()))?;
        require(version == committed.version,
                &format!("authoritative version for {:?} does not match receipt",
                         write.table.as_str()))?;
    }

    let invalid_prepare = writable_transaction(db, "metrics prepare failure")?;
    require(invalid_prepare
        .prepare_with_version(Vec::new(), vec![TableKV::new(
            Atom::from(MEMORY_TABLE),
            Binary::new(Vec::new()),
            Some(encode_usize(1)))])
        .await
        .is_err(),
        "empty Key version prepare must fail")?;
    drop(invalid_prepare);

    let invalid_commit = writable_transaction(db, "metrics commit failure")?;
    require(invalid_commit.commit_with_version(Vec::new()).await.is_err(),
            "commit without version prepare must fail")?;
    drop(invalid_commit);

    let lifecycle_owner = db
        .transaction(Atom::from("metrics final owner"), false, 10_000, 10_000)
        .ok_or_else(|| "database rejected lifecycle transaction".to_owned())?;
    let lifecycle_clone = lifecycle_owner.clone();
    let root_owners_before_iterator = match &lifecycle_owner {
        KVDBTransaction::RootTr(root) => Arc::strong_count(&root.0),
        _ => return Err("manager returned a non-root transaction".to_owned()),
    };
    let lifecycle_iterator = lifecycle_owner
        .keys(Atom::from(DEFAULT_DB_TABLES_META_DIR), None, false)
        .await
        .ok_or_else(|| "Meta keys iterator was not created".to_owned())?;
    let root_owners_after_iterator = match &lifecycle_owner {
        KVDBTransaction::RootTr(root) => Arc::strong_count(&root.0),
        _ => return Err("manager transaction changed variant".to_owned()),
    };
    require(root_owners_after_iterator == root_owners_before_iterator,
            "creating a detached iterator unexpectedly retained the root transaction")?;
    // 外部协议要求流先于根事务结束；该顺序同时证明流不是 closed 指标的 owner。
    drop(lifecycle_iterator);
    let after_create = db.transaction_metrics_snapshot();
    require(after_create.created == lifecycle_before.created + 4,
            "real operations did not create exactly four observed root transactions")?;
    require(after_create.closed == lifecycle_before.closed + 3,
            "root transaction closed before its final clone was dropped")?;
    drop(lifecycle_owner);
    require(db.transaction_metrics_snapshot().closed == lifecycle_before.closed + 3,
            "dropping a non-final root owner incorrectly incremented closed")?;
    drop(lifecycle_clone);
    let lifecycle_after = db.transaction_metrics_snapshot();
    require(lifecycle_after.created == lifecycle_before.created + 4,
            "root created count changed without transaction creation")?;
    require(lifecycle_after.closed == lifecycle_before.closed + 4,
            "final root owner did not increment closed exactly once")?;

    let api_delta = db
        .0
        .key_versions
        .api_metrics_snapshot()
        .delta_since(api_before);
    require(api_delta == KeyVersionApiMetricsSnapshot {
        query_success: 10,
        query_failure: 1,
        prepare_success: 1,
        prepare_failure: 1,
        commit_success: 1,
        commit_failure: 1,
    }, &format!("unexpected real API metric delta: {api_delta:?}"))?;

    for table in tables {
        let current = db
            .table_tracing_metrics(&Atom::from(table))
            .await
            .ok_or_else(|| format!("table {table} disappeared during metric verification"))?
            .1;
        let baseline = baselines.get(table).unwrap();
        let expected_added = if table == DEFAULT_DB_TABLES_META_DIR { 1 } else { 2 };
        require(current.record_count == baseline.record_count + expected_added,
                &format!("table {table} record metric delta is not {expected_added}"))?;
        require(current.estimated_memory_bytes > baseline.estimated_memory_bytes,
                &format!("table {table} memory estimate did not increase"))?;
    }

    let before_rejection = db.transaction_metrics_snapshot();
    assert!(db.close(None).await.map_err(|e| e.to_string())?);
    require(db.transaction(Atom::from("metrics rejected"), true, 10_000, 10_000).is_none(),
            "closed database accepted a new transaction")?;
    require(db.transaction_metrics_snapshot() == before_rejection,
            "rejected transaction changed lifecycle metrics")
}

async fn verify_real_ttl_metrics(rt: &MultiTaskRuntime<()>, db: &RealDb) -> TestResult<()> {
    const RECORDS: usize = 64;

    let table = Atom::from(DEFAULT_DB_TABLES_META_DIR);
    let baseline = db
        .table_tracing_metrics(&table)
        .await
        .ok_or_else(|| "Meta table has no tracing metrics before TTL test".to_owned())?
        .1;
    require(baseline == KeyVersionCacheMetricsSnapshot::default(),
            &format!("startup Meta version metrics are not empty: {baseline:?}"))?;
    let api_before = db.0.key_versions.api_metrics_snapshot();

    for index in 0..RECORDS {
        let (value, _version) = db
            .query_with_version(table.clone(), encode_usize(50_000 + index))
            .await
            .map_err(|error| format!("TTL baseline query {index} failed: {error:?}"))?;
        require(value.is_none(), &format!("TTL baseline query {index} unexpectedly found data"))?;
    }
    let populated = db
        .table_tracing_metrics(&table)
        .await
        .ok_or_else(|| "Meta table disappeared after TTL observations".to_owned())?
        .1;
    require(populated.record_count == RECORDS as u64,
            &format!("TTL observations produced {} records instead of {RECORDS}",
                     populated.record_count))?;
    require(populated.estimated_memory_bytes > 0,
            "TTL observations did not increase estimated memory")?;

    let deadline = Instant::now() + Duration::from_secs(8);
    let expired = loop {
        let current = db
            .table_tracing_metrics(&table)
            .await
            .ok_or_else(|| "Meta table disappeared during TTL collection".to_owned())?
            .1;
        if current == KeyVersionCacheMetricsSnapshot::default() {
            break current;
        }
        if Instant::now() >= deadline {
            return Err(format!("TTL metrics did not converge before deadline: {current:?}"));
        }
        rt.timeout(5).await;
    };
    require(expired == KeyVersionCacheMetricsSnapshot::default(),
            "expired TTL metrics are not exactly zero")?;
    let map_len = {
        let tables = db.0.tables.read().await;
        tables
            .get(&table)
            .ok_or_else(|| "Meta table disappeared before Map verification".to_owned())?
            .versions
            .len()
    };
    require(map_len == 0, "TTL metrics reached zero while the version Map was non-empty")?;
    let api_delta = db
        .0
        .key_versions
        .api_metrics_snapshot()
        .delta_since(api_before);
    require(api_delta == KeyVersionApiMetricsSnapshot {
        query_success: RECORDS as u64,
        query_failure: 0,
        prepare_success: 0,
        prepare_failure: 0,
        commit_success: 0,
        commit_failure: 0,
    }, &format!("TTL queries produced unexpected API metrics: {api_delta:?}"))
}

async fn build_database(rt: &MultiTaskRuntime<()>, root: &Path) -> TestResult<RealDb> {
    build_database_with_ttl(rt, root, Duration::ZERO, Duration::ZERO).await
}

async fn build_database_with_ttl(rt: &MultiTaskRuntime<()>,
                                 root: &Path,
                                 ttl: Duration,
                                 poll_interval: Duration) -> TestResult<RealDb> {
    fs::create_dir_all(root)
        .map_err(|error| format!("creating metrics fixture root failed: {error}"))?;
    let wal_path = root.join("root-wal");
    let logger = CommitLoggerBuilder::new(rt.clone(), &wal_path)
        .log_file_limit(64 * 1024 * 1024)
        .collect_interval(5 * 60 * 1000)
        .build()
        .await
        .map_err(|error| format!("building metrics CommitLogger failed: {error}"))?;
    let manager = Transaction2PcManager::new(
        rt.clone(),
        GuidGen::new(0, std::process::id() as u16),
        logger,
    );
    KVDBManagerBuilder::new(rt.clone(), manager, root.join("database"))
        .key_version_ttl(ttl)
        .key_version_ttl_poll_interval(poll_interval)
        .startup(false)
        .await
        .map_err(|error| format!("starting metrics database failed: {error}"))
}

async fn create_tables(db: &RealDb) -> TestResult<()> {
    let transaction = writable_transaction(db, "metrics DDL")?;
    transaction
        .create_table(Atom::from(MEMORY_TABLE),
                      table_meta(KVDBTableType::MemOrdTab),
                      false)
        .await
        .map_err(|error| format!("creating metrics Memory table failed: {error}"))?;
    transaction
        .create_table_with_options(Atom::from(LOG_ORDERED_TABLE),
                                   table_meta(KVDBTableType::LogOrdTab),
                                   CreateTableOptions::LogOrdTab(
                                       64 * 1024 * 1024,
                                       1024 * 1024,
                                       1024 * 1024),
                                   false)
        .await
        .map_err(|error| format!("creating metrics LogOrdered table failed: {error}"))?;
    transaction
        .create_table_with_options(Atom::from(BTREE_TABLE),
                                   table_meta(KVDBTableType::BtreeOrdTab),
                                   CreateTableOptions::BtreeOrdTab(4 * 1024 * 1024, false),
                                   false)
        .await
        .map_err(|error| format!("creating metrics Btree table failed: {error}"))?;
    let prepare = transaction
        .prepare_modified_conflicts()
        .await
        .map_err(|error| format!("preparing metrics DDL failed: {error:?}"))?;
    transaction
        .commit_modified(prepare)
        .await
        .map_err(|error| format!("committing metrics DDL failed: {error:?}"))?;
    drop(transaction);
    require(db.table_size().await == 4, "metrics DDL did not register exactly four tables")
}

fn writable_transaction(db: &RealDb, source: &str) -> TestResult<RealTransaction> {
    db.transaction(Atom::from(source), true, 10_000, 10_000)
        .ok_or_else(|| format!("database rejected writable transaction {source}"))
}

fn table_meta(table_type: KVDBTableType) -> KVTableMeta {
    KVTableMeta::new(table_type, true, EnumType::Usize, EnumType::Usize)
}

fn encode_usize(value: usize) -> Binary {
    let mut buffer = WriteBuffer::new();
    value.encode(&mut buffer);
    Binary::new(buffer.bytes)
}

fn binary_equal(left: Option<&Binary>, right: Option<&Binary>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => left.as_ref() == right.as_ref(),
        _ => false,
    }
}

fn metric_names(metrics: &[ResourceMetrics]) -> BTreeSet<&str> {
    metrics
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(|scope| scope.metrics())
        .map(Metric::name)
        .collect()
}

fn find_metric<'a>(metrics: &'a [ResourceMetrics], name: &str) -> &'a Metric {
    metrics
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == name)
        .unwrap_or_else(|| panic!("metric {name} was not exported"))
}

fn gauge_value(metrics: &[ResourceMetrics],
               name: &str,
               expected_attributes: &[(&str, &str)]) -> u64 {
    match find_metric(metrics, name).data() {
        AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
            .data_points()
            .find(|point| attributes_match(point.attributes(), expected_attributes))
            .unwrap_or_else(|| panic!("gauge {name} has no matching data point"))
            .value(),
        data => panic!("metric {name} is not a u64 Gauge: {data:?}"),
    }
}

fn counter_value(metrics: &[ResourceMetrics],
                 name: &str,
                 expected_attributes: &[(&str, &str)]) -> u64 {
    match find_metric(metrics, name).data() {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
            .data_points()
            .find(|point| attributes_match(point.attributes(), expected_attributes))
            .unwrap_or_else(|| panic!("counter {name} has no matching data point"))
            .value(),
        data => panic!("metric {name} is not a u64 Sum: {data:?}"),
    }
}

fn attributes_match<'a>(attributes: impl Iterator<Item = &'a KeyValue>,
                        expected: &[(&str, &str)]) -> bool {
    let attributes = attributes.collect::<Vec<_>>();
    attributes.len() == expected.len()
        && expected.iter().all(|(key, value)| {
            attributes.iter().any(|attribute| {
                attribute.key.as_str() == *key && attribute.value.as_str() == *value
            })
        })
}

fn run_on_runtime<T, F, Fut>(timeout: Duration, build: F) -> TestResult<T>
    where T: Send + 'static,
          F: FnOnce(MultiTaskRuntime<()>) -> Fut,
          Fut: Future<Output = TestResult<T>> + Send + 'static,
{
    let _time_loop = startup_global_time_loop(1);
    let rt = MultiTaskRuntimeBuilder::default()
        .init_worker_size(4)
        .build();
    let future = build(rt.clone());
    let (result_tx, result_rx) = bounded(1);
    rt.spawn(async move {
        let _ = result_tx.send(future.await);
    }).map_err(|error| format!("spawning metrics target failed: {error:?}"))?;
    result_rx
        .recv_timeout(timeout)
        .map_err(|error| format!("metrics target exceeded {timeout:?}: {error}"))?
}

fn require(condition: bool, message: &str) -> TestResult<()> {
    if condition {
        Ok(())
    } else {
        Err(message.to_owned())
    }
}

struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    fn new(label: &str) -> TestResult<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| format!("system time is before UNIX_EPOCH: {error}"))?
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "pi_db_key_version_metrics_{label}_{}_{}",
            std::process::id(),
            nanos));
        fs::create_dir_all(&path)
            .map_err(|error| format!("creating metrics temp root failed: {error}"))?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// 关闭拒绝也占一次真实版本接口调用；两个终结状态下均不应计为成功或漏计。
#[test]
fn shutdown_rejections_count_each_version_api_failure() {
    let root = TempRoot::new("shutdown-rejection-counts").unwrap();
    let path = root.path().to_owned();
    run_on_runtime(TEST_TIMEOUT, move |rt| async move {
        let db = build_database(&rt, &path).await?;
        let ended = writable_transaction(&db, "ended before close")?;
        let token = ended.prepare_with_version(vec![], vec![]).await.unwrap();
        ended.commit_with_version(token).await.unwrap();
        let hold = db.0.close.admit().unwrap();
        let before = db.0.key_versions.api_metrics_snapshot();
        let waiting = db.close(None);
        let reject = || async {
            assert!(db.query_with_version(Atom::from(DEFAULT_DB_TABLES_META_DIR), encode_usize(1)).await.is_err());
            assert!(ended.prepare_with_version(vec![], vec![]).await.is_err());
            assert!(ended.commit_with_version(vec![]).await.is_err());
        };
        reject().await;
        drop(hold);
        assert!(waiting.await.unwrap());
        reject().await;
        assert_eq!(db.0.key_versions.api_metrics_snapshot().delta_since(before), KeyVersionApiMetricsSnapshot {
            query_success: 0, query_failure: 2, prepare_success: 0, prepare_failure: 2, commit_success: 0, commit_failure: 2,
        });
        Ok(())
    }).unwrap();
}
