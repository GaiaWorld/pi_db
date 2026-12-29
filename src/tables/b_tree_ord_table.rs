//! Btree 有序持久表的混合存储实现。
//!
//! 逻辑状态由三层组成：事务私有 `cache_mut/key_states`、已经提交但可能尚未写入数据文件的
//! 共享只写 overlay，以及 redb 中的稳定数据。读取必须先解释 overlay 三态：Map 无 Key 才能
//! 回落 redb，`Some(value)` 是最新逻辑值，`None` 是遮蔽 redb 旧值的删除 tombstone。任何代码
//! 都不能把“overlay 无 Key”和“逻辑不存在”合并成同一状态。
//!
//! 根 WAL 成功以后，节点 `commit` 在既有 overlay 锁内依次发布共享 overlay、每 Key
//! transaction UID 标记、版本和 revision，释放同步锁后汇聚可选回执，再把冻结动作交给后台
//! collector。collector 使用一个 redb 写事务批量落盘，成功后才调用提交确认并按 transaction
//! UID 清理仍属于该批事务的 overlay。根 WAL 提交成功与 redb 数据文件确认成功是两个有序但
//! 不等价的阶段。
//!
//! `keys/values` 同时拥有创建流时的 COW overlay 根和 redb `ReadTransaction`，因此在创建事务
//! 仍存活的合法域内保持创建流瞬间的双层快照；流不保证与创建事务后续 upsert/delete 的事务
//! 安全性。`query` 与 `dirty_query` 当前同义，事务安全方法和 `dirty_*` 方法混用不提供保证。
//!
//! 显式表整理先用 `collecting` 与后台 collector 互斥，再持有 redb 外层写锁执行 empty immediate
//! commit 和均衡整理（balanced compaction）。整理最多尝试三次，任意成功立即返回。前两次失败各
//! 同步等待一秒，第三次失败返回可恢复的 Normal 错误。该维护路径不追加根 WAL，也不属于事务 2PC。
//!
//! 当前 `len` 对活跃 overlay/tombstone 的统计语义尚未冻结，见
//! `docs/REVIEW_FINDINGS.md#find-table-002`；调用方不得把它当作严格逻辑快照计数。
//! 完整内部结构、锁序、2PC、collector、repair、性能和证据矩阵见
//! `docs/BTREE_TABLE_INTERNAL_CONTRACT.md#btree-table-internal-contract-index`。

use crate::db::shutdown::{self, CloseControl, Group, ManagedTable};
use std::{mem, thread};
use std::path::{Path, PathBuf};
use std::collections::{VecDeque, HashMap, BTreeMap, hash_map::Entry as HashMapEntry};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use std::sync::{Arc,
                atomic::{AtomicBool, AtomicUsize}};
use std::io::{Error, Result as IOResult, ErrorKind};
use std::ops::{Bound, Deref};
use pi_async_rt::{rt::{AsyncRuntime,
                       multi_thread::MultiTaskRuntime},
                  lock::spin_lock::SpinLock};
use async_lock::{Mutex as AsyncMutex, RwLock as AsyncRwLock};
use async_channel::{Sender, Receiver, bounded, unbounded};
use pi_async_transaction::{AsyncCommitLog,
                           TransactionError,
                           Transaction2Pc,
                           Transaction2PcAllConflicts,
                           ErrorLevel,
                           AsyncTransaction,
                           UnitTransaction,
                           SequenceTransaction,
                           TransactionTree,
                           manager_2pc::Transaction2PcStatus};
use pi_atom::Atom;
use futures::{future::{FutureExt, BoxFuture},
              stream::{StreamExt, BoxStream}};
use parking_lot::{Mutex, RwLock};
use pi_async_file::file::create_dir;
use redb::{Key, Value, ReadableDatabase, ReadableTableMetadata, ReadableTable, Builder as TableBuilder,
           Database, TypeName, TableDefinition, ReadTransaction, WriteTransaction, ReadOnlyTable,
           Table, Range, Cursor, CompactionMode, DatabaseError, TableError};
use async_stream::stream;
use dashmap::DashMap;
use pi_guid::Guid;
use pi_hash::XHashMap;
use pi_bon::ReadBuffer;
use log::{trace, debug, error, warn, info};
use pi_ordmap::asbtree::Tree;
use pi_ordmap::ordmap::{ImOrdMap, OrdMap};
use pi_store::log_store::log_file::LogMethod;

// FIND-DEBUG-001：以下 TransactionDebugEvent/transaction_debug_logger 是历史残留 import；
// 本模块当前没有自动事件发送点，不能据此认为 Btree 已接入 `log_table_debug`。该能力已暂挂，
// 只记录现状而不在本轮清理 import，详见 docs/TRANSACTION_DEBUG_LOGGER_BOUNDARY.md。
use crate::{Binary, KVAction, KVActionLog, KVDBCommitConfirm, KVTableTrError, TableKeyConflict, TableTrQos, TransactionDebugEvent, transaction_debug_logger, db::{KVDBChildTrList, KVDBTransaction}, key_version::{KeyVersions,
                                                                                                                                                                                                                                                      PrepareMode,
                                                                                                                                                                                                                                                      PreparedActions,
                                                                                                                                                                                                                                                      PreparedCleanupError,
                                                                                                                                                                                                                                                      PreparedCommitError,
                                                                                                                                                                                                                                                      SharedPreparedActions,
                                                                                                                                                                                                                                                      TableVersionContext,
                                                                                                                                                                                                                                                      Version,
                                                                                                                                                                                                                                                      VersionConflictKind,
                                                                                                                                                                                                                                                      VersionReceipt,
                                                                                                                                                                                                                                                      has_prepared_conflict,
                                                                                                                                                                                                                                                      has_prepared_transaction,
                                                                                                                                                                                                                                                      remove_retained_prepared,
                                                                                                                                                                                                                                                      retain_prepared_for_commit}, tables::{KVTable, ordmap_snapshot::OrdMapSnapshot,
                                                                                                                                                                                            log_ord_table::{LogOrderedTable, LogOrdTabTr}}, utils::KVDBEvent, KVDBTableType};

/// 每个逻辑 Btree 表目录中唯一的 redb 数据文件名。
const DEFAULT_TABLE_FILE_NAME: &str = "table.dat";

/// redb 文件内部承载全部业务 Key/Value 的固定表定义。
const DEFAULT_TABLE_NAME: TableDefinition<Binary, Binary> = TableDefinition::new("$default");

/// 小于该值的外部 redb cache 配置会回退到 [`DEFAULT_CACHE_SIZE`]。
const MIN_CACHE_SIZE: usize = 32 * 1024;

/// Btree redb 页缓存的默认容量，单位字节。
pub(crate) const DEFAULT_CACHE_SIZE: usize = 2 * 1024 * 1024;

// 单次表整理最多执行三次 compact；该上限包含首次调用，而不是“首次调用后再重试三次”。
const BTREE_COMPACT_MAX_ATTEMPTS: usize = 3;

// redb compact 失败后的固定同步退避时间。整理期间继续持有 inner 写锁，保持既有排他边界。
const BTREE_COMPACT_RETRY_INTERVAL: Duration = Duration::from_millis(1000);

/// 在固定上限内执行 compact，并在第一次成功时立即返回。
///
/// `wait` 只会在尚有下一次机会的失败之后调用，所以三次均失败时恰好调用 compact 三次、
/// 等待两次。该 helper 不分配、不持有额外状态，也不改变调用方已有锁的生命周期。
/// 冻结边界、真实失败证据和性能结论见
/// `docs/BTREE_COLLECT_RETRY_BUG.md#bug-btree-collect-retry-001-index`。
#[inline]
fn compact_with_bounded_retry<T, E, Compact, Wait>(mut compact: Compact,
                                                    mut wait: Wait) -> Result<T, E>
    where Compact: FnMut() -> Result<T, E>,
          Wait: FnMut()
{
    for attempt in 1..=BTREE_COMPACT_MAX_ATTEMPTS {
        match compact() {
            Ok(value) => return Ok(value),
            Err(error) => {
                if attempt == BTREE_COMPACT_MAX_ATTEMPTS {
                    return Err(error);
                }
                wait();
            },
        }
    }

    unreachable!("Btree compact retry limit must be greater than zero")
}

impl Value for Binary {
    type SelfType<'a>
    where
        Self: 'a
    = Binary;
    type AsBytes<'a>
    where
        Self: 'a
    = Binary;

    /// Btree 的 Key/Value 是变长 BON 字节，不提供 redb 固定宽度优化。
    fn fixed_width() -> Option<usize> {
        None
    }

    /// 从 redb 页复制出独立 owned `Binary`；返回值不借用页或读事务。
    fn from_bytes<'a>(data: &'a [u8]) -> Self::SelfType<'a>
    where
        Self: 'a
    {
        Binary::new(data.to_vec())
    }

    /// 以共享 owner 暴露编码字节；redb 在本次调用期间读取该 owner。
    fn as_bytes<'a, 'b: 'a>(value: &'a Self::SelfType<'b>) -> Self::AsBytes<'a>
    where
        Self: 'a,
        Self: 'b
    {
        value.clone()
    }

    /// redb 持久类型身份固定为 `Binary`，修改名称会影响文件兼容性检查。
    fn type_name() -> TypeName {
        TypeName::new("Binary")
    }
}

impl Key for Binary {
    /// 使用 `pi_bon::ReadBuffer` 的类型化值顺序比较 Key，而不是任意 bytes 字典序。
    ///
    /// 比较失败时当前实现记录错误并强制判等；非法 BON Key 的最终入口策略尚未冻结，见
    /// `FIND-DATA-002`，调用方不能把该降级解释为任意 bytes 都有全序保证。
    fn compare(data1: &[u8], data2: &[u8]) -> std::cmp::Ordering {
        if let Some(ord) = ReadBuffer::new(data1, 0)
            .partial_cmp(&ReadBuffer::new(data2, 0))
        {
            ord
        } else {
            //pi_bon比较失败，则强制判等
            error!("Compare binary key failed with pi_bon, data1: {:?}, data2: {:?}",
                data1,
                data2);
            std::cmp::Ordering::Equal
        }
    }
}

/// redb 稳定数据与内存只写 overlay 组成的有序持久表共享句柄。
///
/// clone 只增加 `Arc` 引用；后台 collector 也持有 clone，因此表句柄释放不等于后台状态立即
/// 析构。公开点读、事务、迭代和整理入口共享同一 redb 数据库及 overlay 同步边界。
#[derive(Clone)]
pub struct BtreeOrderedTable<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
>(Arc<InnerBtreeOrderedTable<C, Log>>);

// SAFETY: Database、overlay、prepare、waits 及 collector owner 分别由 RwLock、Mutex、
// AsyncMutex 或原子状态保护；外层句柄只跨线程移动 Arc。
unsafe impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> Send for BtreeOrderedTable<C, Log> {}
// SAFETY: 共享引用无法无同步取得内部可变状态；redb 自身的事务并发规则由 inner RwLock
// 和 redb transaction guard 共同维持。
unsafe impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> Sync for BtreeOrderedTable<C, Log> {}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> KVTable for BtreeOrderedTable<C, Log> {
    type Name = Atom;
    type Tr = BtreeOrdTabTr<C, Log>;
    type Error = KVTableTrError;

    /// 返回逻辑表名的共享 owner；它也是版本缓存、事件和诊断中的表身份。
    fn name(&self) -> <Self as KVTable>::Name {
        self.0.name.clone()
    }

    /// 返回包含 `table.dat` 的完整 redb 文件路径，而不是表目录或数据库根目录。
    fn path(&self) -> Option<&Path> {
        Some(self.0.path.as_path())
    }

    /// Btree 始终拥有 redb 数据文件；事务的 persistence 位仅决定是否生成根 WAL 片段。
    #[inline]
    fn is_persistent(&self) -> bool {
        true
    }

    /// redb 和 overlay 都按 BON Key 顺序组织，因此表支持有序范围流。
    fn is_ordered(&self) -> bool {
        true
    }

    fn len(&self) -> usize {
        // 当前实现以 redb table.len() 为基线，再只补计 redb miss 的 overlay Key；它没有完整
        // 抵消 tombstone 或区分 cache-only tombstone。因此结果不是严格逻辑长度，已归档为
        // FIND-TABLE-002，待语义冻结和真实参考模型专项后再决定是否修改。
        let inner = self.0.inner.read();
        if let Ok(tr) = Self::read_transaction(inner.as_ref()) {
            if let Ok(table) = tr.open_table(DEFAULT_TABLE_NAME) {
                let mut table_len = table.len().unwrap_or(0) as usize;
                let cache_copy = self.0.cache.lock().clone();
                let keys = cache_copy.keys(None, false);
                for key in keys {
                    if let Ok(None) = table.get(key) {
                        //记录只在缓存中的关键字
                        table_len += 1;
                    }
                }

                table_len
            } else {
                0
            }
        } else {
            0
        }
    }

    fn size(&self) -> u64 {
        // 这里只统计共享 overlay 的逻辑字节估算，不包含 redb 文件、页缓存、事务私有根或
        // 等待队列；调用方不能把它解释为表总磁盘大小或进程 RSS。
        let cache_copy = self.0.cache.lock().clone();
        cache_copy.full_bytes_size()
    }

    /// 创建未携带版本上下文的普通 Btree 叶事务。
    ///
    /// 构造只 O(1) clone 当前共享 overlay 根，不打开 redb 读事务；Key 的 redb 基线在首次
    /// query/delete 时按需建立。该入口自身不登记根 child，也不分配 TID/CID。
    fn transaction(&self,
                   source: Atom,
                   is_writable: bool,
                   is_persistent: bool,
                   prepare_timeout: u64,
                   commit_timeout: u64) -> Self::Tr {
        BtreeOrdTabTr::new(source,
                           is_writable,
                           is_persistent,
                           prepare_timeout,
                           commit_timeout,
                           self.clone())
    }

    fn ready_collect(&self) -> BoxFuture<Result<(), Self::Error>> {
        // Btree 没有 LogFile 切分准备阶段；真正维护全部发生在 collect。
        async move {
            //忽略整理准备
            Ok(())
        }.boxed()
    }

    fn collect(&self) -> BoxFuture<Result<(), Self::Error>> {
        let table = self.clone();

        async move {
            //检查是否正在异步整理，如果并未开始异步整理，则设置为正在异步整理，并继续有序B树表的压缩
            loop {
                if let Err(_) = table.0.collecting.compare_exchange(false,
                                                                    true,
                                                                    Ordering::Acquire,
                                                                    Ordering::Relaxed) {
                    //正在异步整理，则稍候重试
                    table.0.rt.timeout(1000).await;
                    continue;
                }

                break;
            }

            //将所有未持久的事务，强制持久化提交
            let mut locked = self.0.inner.write(); //避免外部产生其它事务
            let Some(database) = locked.as_mut() else {
                table.0.collecting.store(false, Ordering::Release);
                return Err(KVTableTrError::new_transaction_error(ErrorLevel::Normal, "表引擎已关闭"));
            };
            let mut transaction = match database.begin_write() {
                Err(e) => {
                    //创建写事务失败，则立即返回错误原因
                    table.0.collecting.store(false, Ordering::Release); //设置为已整理结束
                    return Err(KVTableTrError::new_transaction_error(ErrorLevel::Fatal,
                                                                     format!("Compact b-tree ordered table failed, table: {:?}, , reason: {:?}",
                                                                             table.name().as_str(),
                                                                             e)));
                },
                Ok(transaction) => transaction,
            };
            // redb 写事务默认使用立即持久化（immediate durability），保留表的快速修复配置。
            transaction.set_quick_repair(table.0.enable_accelerated_repair); //设置redb写事务是否打开快速修复
            if let Err(e) = transaction.commit() {
                //写事务持久化提交失败，则立即返回错误原因
                table.0.collecting.store(false, Ordering::Release); //设置为已整理结束
                return Err(KVTableTrError::new_transaction_error(ErrorLevel::Fatal,
                                                                 format!("Compact b-tree ordered table failed, table: {:?}, , reason: {:?}",
                                                                         table.name().as_str(),
                                                                         e)));
            }

            // compact 最多总计尝试三次；任意一次成功都立即结束，只有前两次失败会同步退避。
            // inner 写锁和 collecting owner 在全部尝试期间保持不变，避免并发事务或另一个整理者
            // 穿入重试窗口。该同步阻塞是既有维护边界，不得把等待改成跨 await 持锁。
            let now = Instant::now();
            match compact_with_bounded_retry(
                || database.compact(CompactionMode::Balanced),
                || thread::sleep(BTREE_COMPACT_RETRY_INTERVAL),
            ) {
                Ok(_) => {
                    info!("Compact b-tree ordered table succeeded, table: {:?}, time: {:?}",
                        table.name().as_str(),
                        now.elapsed());
                    table.0.collecting.store(false, Ordering::Release); //设置为已整理结束
                    Ok(())
                },
                Err(e) => {
                    //三次 compact 均失败；释放整理 owner，并保留既有可 rollback 的 Normal 分类。
                    table.0.collecting.store(false, Ordering::Release); //设置为已整理结束
                    Err(KVTableTrError::new_transaction_error(ErrorLevel::Normal,
                                                               format!("Compact b-tree ordered table failed, table: {:?}, time: {:?}, reason: {:?}",
                                                                       table.name().as_str(),
                                                                       now.elapsed(),
                                                                       e)))
                },
            }
        }.boxed()
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> BtreeOrderedTable<C, Log> {
    #[cfg(test)]
    pub(crate) fn held_native_writer(&self) -> redb::WriteTransaction {
        self.0.inner.read().as_ref().unwrap().begin_write().unwrap()
    }

    fn begin_read(&self) -> Result<ReadTransaction, redb::TransactionError> {
        Self::read_transaction(self.0.inner.read().as_ref())
    }

    fn read_transaction(database: Option<&Database>) -> Result<ReadTransaction, redb::TransactionError> {
        database.ok_or(redb::StorageError::DatabaseClosed)?.begin_read()
    }

    fn engine_close(&self) -> shutdown::Engine {
        let file = self.0.inner.clone();
        let table = self.name();
        let path = self.0.path.clone();
        let database_id = self.0.managed.as_ref().and_then(ManagedTable::database_id).unwrap_or(0);
        let engine_id = self.0.managed.as_ref().map(|m| m.id);
        Box::new(move || {
            let stage = "显式关闭 B 树引擎";
            let started = shutdown::CloseStart::now();
            let started_unix_ms = started.unix_ms;
            // 先发布文件身份，等待原有引擎锁或原生关闭时，最近一条记录仍可定位到本表。
            let context = format_args!("redb::Database::close stage={stage} table={table:?} path={path:?} database_id={database_id} engine_id={engine_id:?} started_unix_ms={started_unix_ms}");
            shutdown::close_log("pi_db::redb_close", log::Level::Info, format_args!("{context} status=closing"));
            // 与读写使用同一把锁；取出所有权后再释放锁并关闭文件。
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let database = file.write().take();
                match database {
                    Some(db) => db.close(),
                    None => Err(DatabaseError::Storage(redb::StorageError::DatabaseClosed)),
                }
            }));
            let elapsed_us = started.elapsed_us();
            let mut failure = match result {
                Ok(Ok(())) => {
                    shutdown::close_log("pi_db::redb_close", log::Level::Info, format_args!("{context} status=closed elapsed_us={elapsed_us}"));
                    return Ok(());
                },
                Ok(Err(error)) => shutdown::failure(stage, error),
                Err(payload) => shutdown::failure(stage, shutdown::panic_error(payload)),
            };
            shutdown::close_log("pi_db::redb_close", log::Level::Warn, format_args!("{context} status=failed elapsed_us={elapsed_us} error={} detail={:?}",
                failure.source, failure.source));
            failure.table = Some(table);
            failure.path = Some(path);
            failure.engine_id = engine_id;
            Err(failure)
        })
    }

    /// 读取当前已提交的逻辑值，并严格传播 redb 点读错误。
    ///
    /// overlay 的 value/tombstone 是最终逻辑状态；只有 overlay 完全缺席才回落 redb。
    /// `query_with_version` 在管理器层先读版本、后调用本方法，禁止旧值与新版本错配。本方法
    /// 不创建表事务、不登记 Read，也不修改事务缓存。
    pub(crate) fn query_committed(&self, key: &Binary) -> IOResult<Option<Binary>> {
        let cache = self.0.cache.lock();
        if let Some(value) = cache.get(key) {
            return Ok(value.clone());
        }
        drop(cache);

        let inner = self.0.inner.read();
        let transaction = Self::read_transaction(inner.as_ref()).map_err(|e| {
            Error::new(ErrorKind::Other,
                       format!("Query b-tree ordered table with version failed, table: {:?}, key_bytes: {}, stage: begin_read, reason: {:?}",
                               self.0.name.as_str(),
                               key.len(),
                               e))
        })?;
        let table = match transaction.open_table(DEFAULT_TABLE_NAME) {
            Ok(table) => table,
            // 新建且从未物理写入的 redb 数据库尚无 `$default` 表，这是 Btree 逻辑空表的合法
            // 表示，不是点读故障。只允许该精确分支返回 miss；类型不匹配、存储损坏等其它
            // open_table 错误仍必须传播为 Common(Normal)。该例外不创建 redb 写事务，也不
            // 修改 overlay、版本或 WAL。证据见 BUG-KV-BTREE-QWV-001：
            // docs/KEY_VERSION_BTREE_EMPTY_QUERY_BUG.md#bug-kv-btree-qwv-001-index。
            Err(TableError::TableDoesNotExist(name)) if name == "$default" => return Ok(None),
            Err(e) => {
                return Err(Error::new(ErrorKind::Other,
                                      format!("Query b-tree ordered table with version failed, table: {:?}, key_bytes: {}, stage: open_table, reason: {:?}",
                                              self.0.name.as_str(),
                                              key.len(),
                                              e)));
            },
        };
        let value = table.get(key).map_err(|e| {
            Error::new(ErrorKind::Other,
                       format!("Query b-tree ordered table with version failed, table: {:?}, key_bytes: {}, stage: get, reason: {:?}",
                               self.0.name.as_str(),
                               key.len(),
                               e))
        })?;

        Ok(value.map(|value| value.value()))
    }

    /// 打开一个有序 B 树表（B-tree table）。已有 `table.dat` 须使用 redb v3 文件格式。
    ///
    /// 跨版本交接前须退出持有该文件的进程，并确认文件句柄（file handle）已释放。
    /// 管理器拥有的引擎仅在安全关闭（graceful shutdown）成功后保证已经显式关闭。
    /// 整库回退到 redb 2.6 时，恢复升级前同一时点的数据库目录及根前导日志（WAL）。
    ///
    /// `cache_size < 32 KiB` 会回退到 2 MiB 默认值；`waits_limit/wait_timeout` 控制 redb
    /// collector 的容量和定时触发。`enable_accelerated_repair` 传给每个 redb 写事务的
    /// `set_quick_repair`，用于降低未来修复成本，但可能降低正常提交吞吐。构造成功会启动一个
    /// 永久 collector task，调用方不能把最后一个外部句柄的 drop 当作显式 shutdown。
    ///
    /// # Panics
    ///
    /// 创建目录、创建或打开表文件失败时会 panic。同版持有者的独占文件锁（file lock）
    /// 会拒绝再次打开。跨版本交接须遵守上述文件释放条件。
    pub async fn new<P: AsRef<Path>>(rt: MultiTaskRuntime<()>,
                                     path: P,
                                     name: Atom,
                                     cache_size: usize,
                                     enable_compact: bool,
                                     waits_limit: usize,
                                     wait_timeout: usize,
                                     enable_accelerated_repair: bool,
                                     notifier: Option<Sender<KVDBEvent<Guid>>>) -> Self
    {
        Self::try_new(rt,
                      path,
                      name.clone(),
                      cache_size,
                      enable_compact,
                      waits_limit,
                      wait_timeout,
                      enable_accelerated_repair,
                      notifier)
            .await
            .expect(format!("Open b-tree ordered table failed, table: {:?}, reason: Attempted to open a table that is already open", name.as_str()).as_str())
    }

    /// 尝试打开 Btree 表；仅 `DatabaseAlreadyOpen` 返回 `None`，其它创建/打开错误仍 panic。
    ///
    /// 路径目录不存在时会通过给定 runtime 异步创建。redb 自身负责启动修复，回调只记录进度；
    /// 本方法不执行根 WAL replay。成功返回前只完成 redb 打开与 collector 启动，overlay 初始为空。
    pub(crate) async fn try_new<P: AsRef<Path>>(rt: MultiTaskRuntime<()>,
                                                path: P,
                                                name: Atom,
                                                cache_size: usize,
                                                enable_compact: bool,
                                                waits_limit: usize,
                                                wait_timeout: usize,
                                                enable_accelerated_repair: bool,
                                                notifier: Option<Sender<KVDBEvent<Guid>>>) -> Option<Self>
    {
        let directory = path.as_ref();
        Self::try_new_with_owner(rt, directory, name.clone(), cache_size, enable_compact, waits_limit,
                                 wait_timeout, enable_accelerated_repair, notifier, None).await
            .unwrap_or_else(|error| {
                if let Some(native) = error.get_ref().and_then(|source| source.downcast_ref::<DatabaseError>()) {
                    let cache_size = if cache_size < MIN_CACHE_SIZE { DEFAULT_CACHE_SIZE } else { cache_size };
                    panic!("Create b-tree ordered table failed, table: {:?}, cache_size: {:?}, enable_compact: {:?}, reason: {:?}",
                           name, cache_size, enable_compact, native);
                }
                panic!("Create b-tree ordered table dir failed, path: {:?}, {:?}", directory, error);
            })
    }

    pub(crate) async fn try_new_with_owner<P: AsRef<Path>>(rt: MultiTaskRuntime<()>,
                                                path: P,
                                                name: Atom,
                                                cache_size: usize,
                                                enable_compact: bool,
                                                waits_limit: usize,
                                                wait_timeout: usize,
                                                enable_accelerated_repair: bool,
                                                notifier: Option<Sender<KVDBEvent<Guid>>>,
                                     owner: Option<&Arc<CloseControl>>) -> IOResult<Option<Self>>
    {
        let now = Instant::now();
        let cache_size = if cache_size < MIN_CACHE_SIZE {
            DEFAULT_CACHE_SIZE
        } else {
            cache_size
        };

        if !path.as_ref().exists() {
            //指定的路径不存在，则线程安全的创建指定路径
            let directory = create_dir(rt.clone(), path.as_ref().to_path_buf());
            shutdown::table_io(owner, &rt, directory).await?;
        }

        let path = path
            .as_ref()
            .to_path_buf()
            .join(Path::new(DEFAULT_TABLE_FILE_NAME));
        let mut count = 0;
        let name_copy = name.clone();
        match TableBuilder::new()
            .set_cache_size(cache_size)
            .set_repair_callback(move |session| {
                if count == 0 {
                    //开始修复
                    info!("Repairing inner b-tree ordered table, table: {:?}, cache_size: {:?}, enable_compact: {:?}",
                        name_copy,
                        cache_size,
                        enable_compact);
                }

                let progress = session.progress();
                if progress < 1.0 {
                    //正在修复
                    trace!("Repairing inner b-tree ordered table, table: {:?}, progress: {:?}",
                        name_copy,
                        progress);
                } else {
                    //修复完成
                    info!("Repair inner b-tree ordered table succeeded, table: {:?}, cache_size: {:?}, enable_compact: {:?}",
                        name_copy,
                        cache_size,
                        enable_compact);
                }
            })
            .create(path.clone())
        {
            Err(DatabaseError::DatabaseAlreadyOpen) => Ok(None),
            Err(e) => Err(Error::other(e)),
            Ok(db) => {
                let inner = Arc::new(RwLock::new(Some(db)));
                let cache = Mutex::new(OrdMap::new(None));
                let cache_flags = Mutex::new(XHashMap::default());
                let prepare = Mutex::new(XHashMap::default());
                let waits = AsyncMutex::new(VecDeque::new());
                let waits_size = AtomicUsize::new(0);
                let collecting = AtomicBool::new(false);

                let inner = InnerBtreeOrderedTable {
                    managed: owner.map(ManagedTable::new),
                    name: name.clone(),
                    path: path.clone(),
                    inner,
                    cache,
                    cache_flags,
                    prepare,
                    rt,
                    enable_compact: AtomicBool::new(enable_compact),
                    waits,
                    waits_size,
                    waits_limit,
                    wait_timeout,
                    collecting,
                    notifier,
                    enable_accelerated_repair,
                };
                let table = BtreeOrderedTable(Arc::new(inner));
                //启动有序B树表的提交待确认事务的定时整理
                if let Some(owner) = owner {
                    // 待回写的事务本身保活表；单为将来关闭文件不应保活整个表及缓存。
                    let pending = Arc::downgrade(&table.0);
                    owner.register_table(table.engine_close(), table.name(), Some(table.0.path.clone()),
                        table.0.managed.as_ref().map(|m| m.id), move || async move {
                        if let Some(inner) = pending.upgrade() {
                            let closing = BtreeOrderedTable(inner);
                            if !closing.0.waits.lock().await.is_empty() {
                                let _ = collect_waits(&closing, true).await;
                            }
                        }
                    }.boxed());
                }
                info!("Load b-tree ordered table succeeded, table: {:?}, keys: {:?}, cache_size: {:?}, enable_compact: {:?}, time: {:?}",
                    name,
                    table.len(),
                    cache_size,
                    enable_compact,
                    now.elapsed());

                let actor = owner.map(|db| db.track(Group::Workers));
                let stop = owner.map(|db| db.stopping());
                let weak = Arc::downgrade(&table.0);
                // 单独构造的表仍由原后台任务持有；管理器创建的表只在实际回写时升级弱引用。
                let keep = owner.is_none().then(|| table.clone());
                let timer = table.0.rt.clone();
                let interval = table.0.wait_timeout;
                let started = table.0.rt.spawn(async move {
                    let _actor = actor;
                    let _keep = keep;
                    while shutdown::next_tick(&timer, interval, stop.as_ref()).await {
                        let Some(inner) = weak.upgrade() else { break; };
                        let table_copy = BtreeOrderedTable(inner);
                        let table_ref = &table_copy;
                        let _active = if let Some(db) = _actor.as_ref().map(|w| w.control()) {
                            let Some(work) = db.admit() else { break; };
                            Some(work)
                        } else { None };
                        match collect_waits(table_ref,
                                            false)
                            .await
                        {
                            Err((collect_time, statistics)) => {
                                error!("Collect b-tree ordered table failed, table: {:?}, time: {:?}, statistics: {:?}, reason: out of time",
                                    table_copy.name().as_str(),
                                    collect_time,
                                    statistics);
                            },
                            Ok((collect_time, statistics)) => {
                                debug!("Collect b-tree ordered table succeeded, table: {:?}, time: {:?}, statistics: {:?}, reason: out of time",
                                    table_copy.name().as_str(),
                                    collect_time,
                                    statistics);
                            },
                        }
                    }
                });
                if let (Err(e), Some(m)) = (started, table.0.managed.as_ref()) {
                    m.report("启动表回写", table.name(), table.path().map(Path::to_path_buf), None, None, Arc::new(e));
                }

                Ok(Some(table))
            },
        }
    }
}

/// Btree 表的共享状态和各同步域所有权。
///
/// 提交热路径固定锁序为 `cache_flags` -> `cache`；collector 只在 redb 成功提交后按 TID 清理
/// overlay。`inner` 不得与 `cache`/`cache_flags` 长时间交叉
/// 持有，尤其不能在同步 guard 内等待异步任务。
struct InnerBtreeOrderedTable<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> {
    managed: Option<ManagedTable>,
    /// 数据库逻辑表名，也是版本缓存和事件中的表身份。
    name:                       Atom,
    /// redb `table.dat` 的完整路径。
    path:                       PathBuf,
    /// redb 数据库；读锁允许创建 redb 读/写事务，写锁用于 compact 等排他维护。
    inner:                      Arc<RwLock<Option<Database>>>,
    /// 已提交只写 overlay。Map 无 Key表示可回落 redb，`Some(value)` 表示覆盖值，`None`
    /// 表示逻辑删除 tombstone；redb 成功提交且 TID 仍匹配后才允许清理。
    /// 详见 CONTRACT-BTREE-DELETE-001 和 `tests/btree_delete_old_value.rs`。
    cache:                      Mutex<OrdMap<Tree<Binary, Option<Binary>>>>,
    /// 每个 overlay Key 最近一次发布它的事务 ID，用于防止旧 collector 清除并发新值。
    cache_flags:                Mutex<XHashMap<Binary, Guid>>,
    /// TID 到冻结动作集的 prepare 预留；同一锁内完成跨事务 Key 冲突检查与整批登记。
    prepare:                    Mutex<XHashMap<Guid, SharedPreparedActions>>,
    /// collector、容量触发和事件异步发送使用的 runtime。
    rt:                         MultiTaskRuntime<()>,
    /// 是否允许维护入口执行 redb compact；不影响常规 collector 写入。
    enable_compact:             AtomicBool,
    /// 已发布到 overlay、等待 redb 数据文件提交和根 WAL 确认的 FIFO。
    waits:                      AsyncMutex<VecDeque<(BtreeOrdTabTr<C, Log>, SharedPreparedActions, <BtreeOrdTabTr<C, Log> as Transaction2Pc>::CommitConfirm)>>,
    /// FIFO 动作的近似累计字节数，用于容量触发，不是精确驻留内存指标。
    waits_size:                 AtomicUsize,
    /// 容量 collector 阈值。
    waits_limit:                usize,
    /// 定时 collector 间隔，单位毫秒。
    wait_timeout:               usize,
    /// 容量、定时和显式整理入口共用的单 collector owner 标记。
    collecting:                 AtomicBool,
    /// 可选提交确认事件通知器；不参与确认成功判定。
    notifier:                   Option<Sender<KVDBEvent<Guid>>>,
    /// 传给 redb 写事务的 quick-repair 开关；以提交性能换取更快恢复准备。
    enable_accelerated_repair:  bool,
}

/// Btree 单元子事务共享句柄。
///
/// 事务创建时固定共享 overlay 的 COW 根；redb-only Key 只有在 query/delete 时才建立完整点读
/// 基线，blind write 保留 `OverlayMissing`。clone 共享同一状态，不创建独立事务或新快照。
#[derive(Clone)]
pub struct BtreeOrdTabTr<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
>(Arc<InnerBtreeOrdTabTr<C, Log>>);

#[derive(Clone, Copy)]
enum PrepareConflictKind {
    /// 返回普通可 rollback 错误，只暴露首个 Key 的诊断文本。
    Common,
    /// 返回结构化首冲突。
    First,
    /// 返回去重后的完整结构化冲突集合。
    All,
}

/// Btree 事务创建时能够证明的单 Key 逻辑基线。
#[derive(Clone)]
enum BtreeKeyBaseline {
    /// query/delete 或创建时 overlay 已取得完整逻辑状态；None 是 tombstone/逻辑不存在。
    Known(Option<Binary>),
    /// 创建时只知道 overlay 无 Key，不能把它解释为 redb 中也不存在。
    OverlayMissing,
}

/// 比较 Btree 基线与当前逻辑状态，同时兼容 overlay 和 redb 的所有权表示。
///
/// overlay 未变化或无关 COW 修改会共享同一 Binary allocation，先走 O(1) 身份快路。redb
/// 每次点读都会重新分配 Binary，collector 也可能把同一逻辑值从 overlay 搬到 redb；这两种
/// 情况必须回退到原始字节比较，不能因 Arc 地址不同误报冲突。真正的同值并发写和 ABA 已在
/// 调用本函数前由 `has_committed_after` 的 revision 检查捕获，活跃 snapshot 会阻止对应版本
/// 被 TTL 提前淘汰。本函数不分配、不持锁且不修改全局 COW 表的身份判等语义。
/// 证据见 BUG-KV-BTREE-REDB-BASELINE-001：
/// docs/KEY_VERSION_BTREE_REDB_BASELINE_BUG.md#bug-kv-btree-redb-baseline-001-index。
fn btree_baseline_state_equal(left: Option<&Binary>, right: Option<&Binary>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            Binary::binary_equal(left, right) || left.as_ref() == right.as_ref()
        },
        _ => false,
    }
}

/// 动作和冲突基线必须由同一个事务私有锁原子更新，禁止拆成两个可能撕裂的 Map。
#[derive(Clone)]
struct BtreeKeyState {
    action: KVActionLog,
    baseline: BtreeKeyBaseline,
}

// SAFETY: 外层只移动 Arc；事务状态、COW 根和 KeyState 由 SpinLock 保护，共享表另有同步域。
unsafe impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> Send for BtreeOrdTabTr<C, Log> {}
// SAFETY: 所有共享可变字段均通过内部锁/原子访问，redb guard 不存入可跨线程裸指针。
unsafe impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> Sync for BtreeOrdTabTr<C, Log> {}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> AsyncTransaction for BtreeOrdTabTr<C, Log> {
    type Output = ();
    type Error = KVTableTrError;

    /// 返回根事务创建时固定的可写能力；动作方法本身不重复检查该标志。
    fn is_writable(&self) -> bool {
        self.0.writable
    }

    /// Btree 叶发布共享 overlay 时必须服从根 child 顺序，当前不允许并发 commit。
    fn is_concurrent_commit(&self) -> bool {
        false
    }

    /// rollback 只移除短 prepared 预留和版本 lease，当前不需要并发调度。
    fn is_concurrent_rollback(&self) -> bool {
        false
    }

    /// 返回用于管理、事件和日志的来源，不参与事务身份或冲突判定。
    fn get_source(&self) -> Atom {
        self.0.source.clone()
    }

    /// Btree 事务在构造时已固定 overlay 根，没有额外异步初始化阶段。
    fn init(&self)
            -> BoxFuture<Result<<Self as AsyncTransaction>::Output, <Self as AsyncTransaction>::Error>> {
        async move {
            Ok(())
        }.boxed()
    }

    fn rollback(&self)
                -> BoxFuture<Result<<Self as AsyncTransaction>::Output, <Self as AsyncTransaction>::Error>> {
        let tr = self.clone();

        async move {
            // TID 必须已由事务管理器递归发布。rollback 只移除 prepare 预留并释放版本快照；
            // 事务私有 overlay 随最后一个事务 Arc 析构，不会写入共享 cache 或 redb。
            let transaction_uid = tr.get_transaction_uid().unwrap();
            let _ = tr.0.table.0.prepare.lock().remove(&transaction_uid);
            if let Some(context) = tr.0.version_context.as_ref() {
                context.release_snapshot();
            }

            Ok(())
        }.boxed()
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> Transaction2Pc for BtreeOrdTabTr<C, Log> {
    type Tid = Guid;
    type Pid = Guid;
    type Cid = Guid;
    type PrepareOutput = Vec<u8>;
    type PrepareError = KVTableTrError;
    type ConfirmOutput = ();
    type ConfirmError = KVTableTrError;
    type CommitConfirm = KVDBCommitConfirm<C, Log>;

    /// 返回本叶动作是否需要进入根 WAL；它不表示 redb 文件是否存在。
    fn is_require_persistence(&self) -> bool {
        self.0.persistence.load(Ordering::Relaxed)
    }

    /// 单向提升根 WAL 需求；重复调用幂等且不会立即执行 I/O。
    fn require_persistence(&self) {
        self.0.persistence.store(true, Ordering::Relaxed);
    }

    /// prepared map 需要确定的根 child 顺序，当前由 manager 串行执行。
    fn is_concurrent_prepare(&self) -> bool {
        false
    }

    /// Btree 叶必须继承整棵根事务树唯一的 TID/CID。
    fn is_enable_inherit_uid(&self) -> bool {
        true
    }

    fn get_transaction_uid(&self) -> Option<<Self as Transaction2Pc>::Tid> {
        self.0.tid.lock().clone()
    }

    fn set_transaction_uid(&self, uid: <Self as Transaction2Pc>::Tid) {
        *self.0.tid.lock() = Some(uid);
    }

    fn get_prepare_uid(&self) -> Option<<Self as Transaction2Pc>::Pid> {
        None
    }

    fn set_prepare_uid(&self, _uid: <Self as Transaction2Pc>::Pid) {

    }

    fn get_commit_uid(&self) -> Option<<Self as Transaction2Pc>::Cid> {
        self.0.cid.lock().clone()
    }

    fn set_commit_uid(&self, uid: <Self as Transaction2Pc>::Cid) {
        *self.0.cid.lock() = Some(uid);
    }

    fn get_prepare_timeout(&self) -> u64 {
        self.0.prepare_timeout
    }

    fn get_commit_timeout(&self) -> u64 {
        self.0.commit_timeout
    }

    fn prepare(&self)
               -> BoxFuture<Result<Option<<Self as Transaction2Pc>::PrepareOutput>, <Self as Transaction2Pc>::PrepareError>>
    {
        let tr = self.clone();

        async move {
            tr.prepare_registered(PrepareConflictKind::Common).await
        }.boxed()
    }

    fn prepare_conflicts(&self) -> BoxFuture<Result<Option<<Self as Transaction2Pc>::PrepareOutput>, <Self as Transaction2Pc>::PrepareError>> {
        let tr = self.clone();

        async move {
            tr.prepare_registered(PrepareConflictKind::First).await
        }.boxed()
    }

    fn commit(&self, confirm: <Self as Transaction2Pc>::CommitConfirm)
              -> BoxFuture<Result<<Self as AsyncTransaction>::Output, <Self as AsyncTransaction>::Error>>
    {
        // 进入节点 commit 表示根 WAL 门禁已经成功。此后任何节点提交失败均由事务框架按 Fatal
        // 处理，不能通过 rollback 撤销已经发布的根 WAL。
        let tr = self.clone();

        async move {
            let transaction_uid = tr.get_transaction_uid().unwrap();
            // 在线 prepare 和 WAL repair 的 prepare_repair 都必须先登记根 TID；repair 固定使用
            // Ordinary mode，所以 replay 跳过框架标准 prepare 仍不会合法地产生缺项。
            // 此处只 clone 一个不可变 Arc，表级占用继续保留到 overlay、版本和 revision 全部
            // 发布，防止新 prepare 穿过“占用已删、revision 尚未推进”的检查到使用间隙。
            let expected_mode = tr
                .0
                .version_context
                .as_ref()
                .map(TableVersionContext::mode)
                .unwrap_or(PrepareMode::Ordinary);
            let prepared = {
                let mut prepare = tr.0.table.0.prepare.lock();
                retain_prepared_for_commit(&mut prepare,
                                           &transaction_uid,
                                           expected_mode,
                                           tr.is_writable())
            };
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(PreparedCommitError::ModeMismatch(prepared_mode)) => {
                    if let Some(context) = tr.0.version_context.as_ref() {
                        context.release_snapshot();
                    }
                    return Err(KVTableTrError::new_transaction_error(
                        ErrorLevel::Fatal,
                        format!("Commit b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, expected_mode: {:?}, prepared_mode: {:?}, reason: prepared action protocol mismatch after entering non-rollbackable commit",
                                tr.0.table.name().as_str(),
                                tr.0.source,
                                transaction_uid,
                                expected_mode,
                                prepared_mode)));
                },
                Err(PreparedCommitError::Missing) => {
                    if let Some(context) = tr.0.version_context.as_ref() {
                        context.release_snapshot();
                    }
                    return Err(KVTableTrError::new_transaction_error(
                        ErrorLevel::Fatal,
                        format!("Commit b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, expected_mode: {:?}, reason: prepared actions missing after entering non-rollbackable commit",
                                tr.0.table.name().as_str(),
                                tr.0.source,
                                transaction_uid,
                                expected_mode)));
                },
            };
            let mut committed_versions = Vec::new();

            if let Some(prepared) = prepared.as_ref() {
                let has_writes = prepared.actions.values().any(|action| {
                    matches!(action, KVActionLog::Write(_) | KVActionLog::DirtyWrite(_))
                });
                if has_writes {
                    // 锁序和旧实现一致，仍为 cache_flags -> cache。两把锁共同发布 overlay 值和
                    // collector 的 TID 所有权；期间没有 await、redb I/O 或用户回调。
                    let mut cache_flags = tr.0.table.0.cache_flags.lock();
                    let mut cache = tr.0.table.0.cache.lock();
                    // cache 是 Btree 数据与表级 revision 的唯一写串行点。下一 revision 必须在
                    // guard 内计算；若在锁外计算，并发提交可能复用同一个 revision。
                    let revision = match tr.0.version_context.as_ref() {
                        Some(context) => {
                            match context.versions().checked_next_revision() {
                                Some(revision) => Some(revision),
                                None => {
                                    drop(cache);
                                    drop(cache_flags);
                                    let cleanup = {
                                        let mut prepare = tr.0.table.0.prepare.lock();
                                        remove_retained_prepared(&mut prepare,
                                                                 &transaction_uid,
                                                                 prepared)
                                    };
                                    context.release_snapshot();
                                    if let Err(cleanup_error) = cleanup {
                                        return Err(KVTableTrError::new_transaction_error(
                                            ErrorLevel::Fatal,
                                            format!("Commit b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, reason: prepared owner cleanup failed while handling exhausted key version revision, detail: {:?}",
                                                    tr.0.table.name().as_str(),
                                                    tr.0.source,
                                                    transaction_uid,
                                                    cleanup_error)));
                                    }
                                    return Err(KVTableTrError::new_transaction_error(
                                        ErrorLevel::Fatal,
                                        format!("Commit b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, reason: key version revision exhausted",
                                                tr.0.table.name().as_str(),
                                                tr.0.source,
                                                transaction_uid)));
                                },
                            }
                        },
                        None => None,
                    };

                    if cache.ptr_eq(&tr.0.cache_ref.lock()) {
                        for (key, action) in &prepared.actions {
                            if matches!(action,
                                        KVActionLog::Write(_) | KVActionLog::DirtyWrite(_)) {
                                cache_flags.insert(key.clone(), transaction_uid.clone());
                            }
                        }
                        // prepare 已逐 Key 校验，commit 可保留等价的 COW 整根替换快路径。这里的
                        // ptr_eq 只优化发布成本，绝不是 prepare 冲突判定的替代品。
                        *cache = tr.0.cache_mut.lock().clone();
                    } else {
                        for (key, action) in &prepared.actions {
                            match action {
                                KVActionLog::Write(value) | KVActionLog::DirtyWrite(value) => {
                                    let _ = cache.upsert(key.clone(), value.clone(), false);
                                    cache_flags.insert(key.clone(), transaction_uid.clone());
                                },
                                KVActionLog::Read => (),
                            }
                        }
                    }

                    if let (Some(context), Some(revision)) =
                        (tr.0.version_context.as_ref(), revision) {
                        // 同一事务所有写 Key 使用同一 TID/revision；None 发布 Delete，Some 发布
                        // Upsert。回执直接保存本次发布结果，不读取随后可能被覆盖的缓存最新版本。
                        for (key, action) in &prepared.actions {
                            let value = match action {
                                KVActionLog::Write(value) | KVActionLog::DirtyWrite(value) => value,
                                KVActionLog::Read => continue,
                            };
                            committed_versions.push(context.versions().publish(
                                tr.0.table.name(),
                                key.clone(),
                                value.as_ref(),
                                transaction_uid.clone(),
                                revision));
                        }
                        // Release store 只在本表全部 overlay 和 Key 版本都已发布后推进 revision。
                        context.versions().complete_revision(revision);
                    }
                }
            }

            // 数据、全部 Key 版本和 Release revision 已经可见后，才精确移除本 TID 的同一 Arc
            // owner。此处没有 cache、cache_flags 或 DashMap guard，锁内只有一次 get/remove。
            if let Some(prepared) = prepared.as_ref() {
                let cleanup = {
                    let mut prepare = tr.0.table.0.prepare.lock();
                    remove_retained_prepared(&mut prepare,
                                             &transaction_uid,
                                             prepared)
                };
                if let Err(cleanup_error) = cleanup {
                    if let Some(context) = tr.0.version_context.as_ref() {
                        context.release_snapshot();
                    }
                    let reason = match cleanup_error {
                        PreparedCleanupError::Missing => "prepared owner missing",
                        PreparedCleanupError::IdentityMismatch => "prepared owner identity mismatch",
                    };
                    return Err(KVTableTrError::new_transaction_error(
                        ErrorLevel::Fatal,
                        format!("Commit b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, reason: {} after data/version publication",
                                tr.0.table.name().as_str(),
                                tr.0.source,
                                transaction_uid,
                                reason)));
                }
            }
            if let Some(context) = tr.0.version_context.as_ref() {
                // 回执锁已移出 cache 热路径；append 只汇聚本事务预先构造的版本项。
                if let Some(receipt) = context.receipt() {
                    receipt.append(committed_versions);
                }
                context.release_snapshot();
            }

            if tr.is_require_persistence() {
                // commit future 只登记异步 redb 写入并返回；redb write transaction 成功后才
                // 发送 Ok 成功信号。持久化失败不调用确认器，使根 WAL 保持未确认。详见
                // CONTRACT-CFM-001：docs/SEMANTIC_CONTRACTS.md#contract-confirm-success-only。
                let table_copy = tr.0.table.clone();
                // 受管 B 树在投递前登记文件工作；独立构造的表沿用原投递失败返回值。
                let prepared = prepared.unwrap_or_else(|| Arc::new(PreparedActions {
                    mode: expected_mode,
                    actions: XHashMap::default(),
                }));
                let work = table_copy.0.managed.as_ref().and_then(ManagedTable::track_work);
                if let Err(e) = self.0.table.0.rt.spawn(async move {
                    let _work = work;
                    let mut size = 0;
                    for (key, action) in &prepared.actions {
                        match action {
                            KVActionLog::Write(Some(value)) | KVActionLog::DirtyWrite(Some(value)) => {
                                size += key.len() + value.len();
                            },
                            KVActionLog::Write(None) | KVActionLog::DirtyWrite(None) => {
                                size += key.len();
                            },
                            KVActionLog::Read => (),
                        }
                    }

                    //注册待确认的已提交事务
                    table_copy
                        .0
                        .waits
                        .lock()
                        .await
                        .push_back((tr, prepared, confirm));

                    let last_waits_size = table_copy.0.waits_size.fetch_add(size, Ordering::SeqCst); //更新待确认的已提交事务的大小计数
                    if last_waits_size + size >= table_copy.0.waits_limit {
                        //如果当前已注册的待确认的已提交事务大小已达限制，则立即整理
                        table_copy
                            .0
                            .waits_size
                            .store(0, Ordering::Relaxed); //重置待确认的已提交事务的大小计数

                        match collect_waits(&table_copy,
                                            false).await {
                            Err((collect_time, statistics)) => {
                                error!("Collect b-tree ordered table failed, table: {:?}, time: {:?}, statistics: {:?}, reason: out of size",
                                    table_copy.name().as_str(),
                                    collect_time,
                                    statistics);
                            },
                            Ok((collect_time, statistics)) => {
                                info!("Collect b-tree ordered table succeeded, table: {:?}, time: {:?}, statistics: {:?}, reason: out of size",
                                    table_copy.name().as_str(),
                                    collect_time,
                                    statistics);
                            },
                        }
                    }
                }) {
                    return ManagedTable::dispatch_failed(self.0.table.0.managed.as_ref(),
                        self.0.table.name(), self.0.table.path(), self.get_transaction_uid(), self.get_commit_uid(), e);
                }
            }

            Ok(())
        }.boxed()
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> Transaction2PcAllConflicts for BtreeOrdTabTr<C, Log> {
    /// 版本协议第一阶段只比较完整 expected version 集合，不登记 prepared 或读取 redb。
    fn precheck_all_conflicts(&self)
        -> BoxFuture<'_, Result<(), <Self as Transaction2Pc>::PrepareError>> {
        let tr = self.clone();
        async move {
            tr.precheck_versions().await
        }.boxed()
    }

    /// 在标准值/版本检查和 prepared 预留中收集去重后的全部冲突 Key。
    fn prepare_all_conflicts(&self)
        -> BoxFuture<'_, Result<Option<<Self as Transaction2Pc>::PrepareOutput>, <Self as Transaction2Pc>::PrepareError>> {
        let tr = self.clone();
        async move {
            tr.prepare_registered(PrepareConflictKind::All).await
        }.boxed()
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> UnitTransaction for BtreeOrdTabTr<C, Log> {
    type Status = Transaction2PcStatus;
    type Qos = TableTrQos;

    /// Btree 表事务始终是事务树叶节点。
    fn is_unit(&self) -> bool {
        true
    }

    fn get_status(&self) -> <Self as UnitTransaction>::Status {
        self.0.status.lock().clone()
    }

    fn set_status(&self, status: <Self as UnitTransaction>::Status) {
        *self.0.status.lock() = status;
    }

    fn qos(&self) -> <Self as UnitTransaction>::Qos {
        // Safe/ThreadSafe 是事务框架调度标签；它不替代本模块的锁和 redb 所有权规则。
        if self.is_require_persistence() {
            TableTrQos::Safe
        } else {
            TableTrQos::ThreadSafe
        }
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> SequenceTransaction for BtreeOrdTabTr<C, Log> {
    type Item = Self;

    /// Btree 叶自身不拥有前后兄弟指针，顺序由根 child list 管理。
    fn is_sequence(&self) -> bool {
        false
    }

    fn prev_item(&self) -> Option<<Self as SequenceTransaction>::Item> {
        None
    }

    fn next_item(&self) -> Option<<Self as SequenceTransaction>::Item> {
        None
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> TransactionTree for BtreeOrdTabTr<C, Log> {
    type Node = KVDBTransaction<C, Log>;
    type NodeInterator = KVDBChildTrList<C, Log>;

    /// Btree 叶不再包含子事务。
    fn is_tree(&self) -> bool {
        false
    }

    fn children_len(&self) -> usize {
        0
    }

    fn to_children(&self) -> Self::NodeInterator {
        KVDBChildTrList::new()
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> KVAction for BtreeOrdTabTr<C, Log> {
    type Key = Binary;
    type Value = Binary;
    type Error = KVTableTrError;

    fn dirty_query(&self, key: <Self as KVAction>::Key) -> BoxFuture<Option<<Self as KVAction>::Value>>
    {
        // Btree 的 dirty_query 当前直接复用 query，并非不登记状态的脏读。外部协议要求一个
        // 事务要么只使用 dirty_*，要么只使用事务安全方法；混用不提供事务安全保证。
        self.query(key)
    }

    fn query(&self, key: <Self as KVAction>::Key) -> BoxFuture<Option<<Self as KVAction>::Value>>
    {
        let tr = self.clone();

        async move {
            // 读取优先级固定为事务私有 overlay -> redb。私有 overlay 中的 tombstone 是最终
            // 逻辑不存在，禁止回落；只有 Map 缺席才执行 redb 点读。
            let locked = tr.0.cache_mut.lock();
            let (value, baseline) = match locked.get(&key) {
                Some(Some(value)) => {
                    let value = value.clone();
                    (Some(value.clone()), BtreeKeyBaseline::Known(Some(value)))
                },
                Some(None) => (None, BtreeKeyBaseline::Known(None)),
                None => {
                    drop(locked);
                    // redb 读取结果只进入独立 KeyState 基线，禁止写入 cache_ref；后者必须保持
                    // 事务创建时 overlay 快照，供 commit COW 快路径和 collector 清理使用。
                    // 每次 overlay-missing query 都建立新的 redb read transaction；collector
                    // 在两次调用之间更新 redb 时，后一次可以返回新值。但下方
                    // record_read_if_absent 只保留第一次确定的冲突基线，prepare 仍必须识别
                    // 首读后的提交，不能把“后一次返回新值”解释为事务基线已经刷新。
                    // KVAction::query 没有错误通道，因此 begin_read/open_table/get 错误按当前实现
                    // 降级为 None，并把基线保留为 OverlayMissing。严格传播错误的版本协议读取
                    // 走表级 query_committed，由 query_with_version 映射为可恢复 Common 错误。
                    let redb_value = if let Ok(trans) = BtreeOrderedTable::<C, Log>::read_transaction(
                        tr.0.table.0.inner.read().as_ref(),
                    ) {
                        if let Ok(inner_table) = trans.open_table(DEFAULT_TABLE_NAME) {
                            let result = inner_table.get(&key);
                            match result {
                                Ok(Some(value)) => Some(Some(value.value())),
                                Ok(None) => Some(None),
                                Err(_) => None,
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    match redb_value {
                        Some(value) => {
                            (value.clone(), BtreeKeyBaseline::Known(value))
                        },
                        _ => (None, BtreeKeyBaseline::OverlayMissing),
                    }
                },
            };
            // 同一 Key 只记录第一次确定的基线；后续读或写不能把事务起点改写为更新状态。
            tr.record_read_if_absent(key, baseline);
            value
        }.boxed()
    }

    fn dirty_upsert(&self,
                    key: <Self as KVAction>::Key,
                    value: <Self as KVAction>::Value) -> BoxFuture<Result<(), <Self as KVAction>::Error>>
    {
        // Btree 的公开 dirty 入口有意复用普通入口，因此登记的是 Write，并执行普通版本/值
        // 冲突判断；本表 prepare 中兼容 DirtyWrite 的分支不是该公开入口的生产可达路径。
        self.upsert(key, value)
    }

    fn upsert(&self,
              key: <Self as KVAction>::Key,
              value: <Self as KVAction>::Value) -> BoxFuture<Result<(), <Self as KVAction>::Error>>
    {
        let tr = self.clone();

        async move {
            // blind upsert 不为 overlay-missing Key 额外读取 redb，避免每次写产生同步 I/O；它只
            // 记录 OverlayMissing，prepare 再用版本 revision、当前 overlay 和预留检查并发变化。
            let baseline = tr.snapshot_overlay_baseline(&key);
            tr.record_action(key.clone(),
                             KVActionLog::Write(Some(value.clone())),
                             baseline);

            //插入或更新指定的键值对
            let _ = tr.0.cache_mut.lock().upsert(key, Some(value), false);

            Ok(())
        }.boxed()
    }

    fn dirty_delete(&self, key: <Self as KVAction>::Key)
                    -> BoxFuture<Result<Option<<Self as KVAction>::Value>, <Self as KVAction>::Error>>
    {
        // 当前 Btree dirty_delete 与 delete 共用动作类型、旧缓存值和 tombstone 语义；
        // 因此公开 dirty 仍执行普通冲突检查，不进入 prepare 的 DirtyWrite 放宽分支。
        // 见 CONTRACT-BTREE-DELETE-001 与 ROOT-DELETE-001。
        self.delete(key)
    }

    fn delete(&self, key: <Self as KVAction>::Key)
              -> BoxFuture<Result<Option<<Self as KVAction>::Value>, <Self as KVAction>::Error>>
    {
        let tr = self.clone();

        async move {
            enum CachedDelete {
                Value(Binary),
                Tombstone,
                Missing,
            }

            let cached = {
                let mut locked = tr.0.cache_mut.lock();
                // OrdMap<Binary, Option<Binary>> 的返回值必须保留三态：最内层 Some 是缓存
                // 旧值，最内层 None 是已有 tombstone，最外层 None 才表示 Map 无 Key。
                // copy=true 时 Some(None) 当前不可达；仍按已有覆盖保守处理，禁止回读 redb。
                let cached = match locked.delete(&key, true) {
                    Some(Some(Some(value))) => CachedDelete::Value(value),
                    Some(Some(None)) | Some(None) => CachedDelete::Tombstone,
                    None => CachedDelete::Missing,
                };

                // 无论是否取得旧值都必须写 tombstone，防止查询回落到尚未物理删除的
                // redb 值。根 WAL 成功后 collector 才删除 redb，成功后按 cache_flags 清理。
                let _ = locked.upsert(key.clone(), None, false);
                cached
            };

            let (old_value, baseline) = match cached {
                CachedDelete::Value(value) => {
                    (Some(value.clone()), BtreeKeyBaseline::Known(Some(value)))
                },
                CachedDelete::Tombstone => (None, BtreeKeyBaseline::Known(None)),
                CachedDelete::Missing => {
                    // 缓存完全缺席时，中立读取 delete 执行时的 redb 快照。读取结果不得进入
                    // cache_ref。错误仍按冻结契约记录详细日志并返回 Ok(None)，但冲突基线保持
                    // OverlayMissing，不能把读取失败伪装成已确认不存在。
                    let redb_result: Result<Option<Binary>, (&'static str, String)> = (|| {
                        let trans = {
                            tr.0.table.begin_read()
                        }
                            .map_err(|e| ("begin_read", format!("{:?}", e)))?;
                        let inner_table = trans
                            .open_table(DEFAULT_TABLE_NAME)
                            .map_err(|e| ("open_table", format!("{:?}", e)))?;
                        let result = inner_table.get(&key);
                        match result {
                            Ok(Some(value)) => Ok(Some(value.value())),
                            Ok(None) => Ok(None),
                            Err(e) => Err(("get", format!("{:?}", e))),
                        }
                    })();

                    match redb_result {
                        Ok(value) => {
                            (value.clone(), BtreeKeyBaseline::Known(value))
                        },
                        Err((stage, reason)) => {
                            error!("Btree delete redb old-value read failed: stage={}, table={:?}, table_path={:?}, key={:?}, key_len={}, source={:?}, transaction_uid={:?}, reason={}, old_value=None, tombstone=retained",
                                   stage,
                                   tr.0.table.name().as_str(),
                                   tr.0.table.0.path,
                                   key,
                                   key.len(),
                                   tr.0.source,
                                   tr.get_transaction_uid(),
                                   reason);
                            (None, BtreeKeyBaseline::OverlayMissing)
                        },
                    }
                },
            };

            tr.record_action(key.clone(), KVActionLog::Write(None), baseline);
            Ok(old_value)
        }.boxed()
    }

    fn keys<'a>(&self,
                key: Option<<Self as KVAction>::Key>,
                descending: bool)
        -> BoxStream<'a, <Self as KVAction>::Key>
    {
        let transaction = self.clone();
        // 先固定事务 overlay 的 O(1) COW 根，再在 API 返回前建立 redb 读事务。两者均随
        // 流存活，因此首次 poll 前以及迭代期间的写入不会进入旧流。捕获过程不同时持有
        // cache_mut 与 redb 内部锁；它不提供跨两种存储的事务级全局线性化。
        // CONTRACT-ITER-001 / tests/iterator_snapshot_safety.rs。
        let cache_root = self.0.cache_mut.lock().clone();
        let mut cache_iterator = OrdMapSnapshot::new(cache_root, key.as_ref(), descending);
        let read_transaction = transaction.0.table.begin_read();
        let stream = stream! {
            let trans = match read_transaction {
                Err(_e) => {
                    // BoxStream 没有错误通道；保持当前 begin_read 失败即空流的语义。
                    return;
                },
                Ok(trans) => {
                    trans
                },
            };

            let table = if let Ok(table) = trans.open_table(DEFAULT_TABLE_NAME)
            {
                table
            } else {
                //当前表还未创建完成，则只迭代缓存中的关键字
                while let Some((key, opt)) = cache_iterator.next_entry() {
                    //从迭代器获取到下一个关键字
                    if let Some(_value) = opt {
                        //只返回缓存中有值的关键字
                        yield key;
                    }
                }
                return;
            };
            let inner_transaction = InnerTransaction::OnlyRead(trans, transaction.0.table.name());
            // 在首次轮询（first poll）定位两个端点。游标（cursor）先于表和读事务释放。
            let cursor = inner_transaction.values_by_read(&table, key, descending);
            if let Some(mut cursor) = cursor {
                let (min_size, _) = cache_iterator.size_hint();
                let mut ignores = HashMap::with_capacity(min_size);
                let mut cache_b = 2;
                let mut b = 2;
                let mut cache_key_value = None;
                let mut key_value = None;
                loop {
                    //从迭代器获取到关键字
                    cache_key_value = match cache_b {
                        0 => None, //不再获取关键字
                        1 => cache_key_value, //忽略获取关键字
                        _ => cache_iterator.next_entry(), //获取关键字
                    };
                    key_value = match b {
                        0 => None, //不再获取关键字
                        1 => key_value,   //忽略获取关键字
                        _ => {
                            //获取关键字
                            if descending {
                                //倒序
                                cursor.prev().transpose()
                            } else {
                                //顺序
                                cursor.next().transpose()
                            }
                        },
                    };

                    match (&cache_key_value, &key_value) {
                        (Some((cache_k, opt)), Some(Ok((key_, _value)))) => {
                            //缓存和文件迭代器都有关键字
                            let k = key_.value();
                            if descending {
                                //倒序
                                if cache_k > &k {
                                    cache_b = 2;
                                    b = 1;

                                    if opt.is_some() {
                                        //只返回缓存中有值的关键字
                                        let (cache_k, _cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的关键字
                                        yield cache_k
                                    }
                                } else if cache_k < &k {
                                    cache_b = 1;
                                    b = 2;

                                    if !ignores.contains_key(&k) {
                                        //在缓存中未迭代过的关键字，则返回
                                        yield k;
                                    }
                                } else {
                                    cache_b = 2;
                                    b = 2;

                                    if opt.is_some() {
                                        //只返回缓存中有值的关键字
                                        let (cache_k, _cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的关键字
                                        yield cache_k
                                    }
                                }
                            } else {
                                //顺序
                                if cache_k < &k {
                                    cache_b = 2;
                                    b = 1;

                                    if opt.is_some() {
                                        //只返回缓存中有值的关键字
                                        let (cache_k, _cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的关键字
                                        yield cache_k
                                    }
                                } else if cache_k > &k {
                                    cache_b = 1;
                                    b = 2;

                                    if !ignores.contains_key(&k) {
                                        //在缓存中未迭代过的关键字，则返回
                                        yield k;
                                    }
                                } else {
                                    cache_b = 2;
                                    b = 2;

                                    if opt.is_some() {
                                        //只返回缓存中有值的关键字
                                        let (cache_k, _cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的关键字
                                        yield cache_k
                                    }
                                }
                            }

                        },
                        (None, Some(Ok((key_, _value)))) => {
                            //只有文件迭代器有关键字
                            cache_b = 0; //关闭缓存迭代器
                            b = 2;
                            let k = key_.value();

                            if !ignores.contains_key(&k) {
                                //在缓存中未迭代过的关键字，则返回
                                yield k;
                            }
                        },
                        (Some((_cache_k, opt)), None) => {
                            //只有缓存迭代器有关键字
                            cache_b = 2;
                            b = 0; //关闭文件迭代器

                            if opt.is_some() {
                                //只返回缓存中有值的关键字
                                let (cache_k, _cache_v) = cache_key_value
                                    .take()
                                    .expect("cache entry must exist while it is consumed");
                                ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的关键字
                                yield cache_k
                            }
                        },
                        _ => {
                            // 游标（cursor）推进错误沿用此处的静默结束行为。缺失起点位于叶页
                            // （leaf page）间时，首项前也可能触发推进错误。见 FIND-TABLE-003。
                            //迭代已结束
                            break;
                        },
                    }
                }
            }
        };

        stream.boxed()
    }

    fn values<'a>(&self,
                  key: Option<<Self as KVAction>::Key>,
                  descending: bool)
        -> BoxStream<'a, (<Self as KVAction>::Key, <Self as KVAction>::Value)>
    {
        let transaction = self.clone();
        // 与 keys 使用相同的双快照所有权；redb begin_read 仍可能同步短暂阻塞，且失败
        // 仍按既有无错误 item 的 API 表现为空流。
        let cache_root = self.0.cache_mut.lock().clone();
        let mut cache_iterator = OrdMapSnapshot::new(cache_root, key.as_ref(), descending);
        let read_transaction = transaction.0.table.begin_read();
        let stream = stream! {
            let trans = match read_transaction {
                Err(_e) => {
                    // BoxStream 没有错误通道；保持当前 begin_read 失败即空流的语义。
                    return;
                },
                Ok(trans) => {
                    trans
                },
            };

            let table = if let Ok(table) = trans.open_table(DEFAULT_TABLE_NAME)
            {
                table
            } else {
                //当前表还未创建完成，则只迭代缓存中的键值对
                while let Some((key, opt)) = cache_iterator.next_entry() {
                    if let Some(value) = opt {
                        //只返回缓存中有值的键值对
                        yield (key, value);
                    }
                }
                return;
            };
            // 首次轮询（first poll）定位两端，游标（cursor）先于表和读事务释放。
            let inner_transaction = InnerTransaction::OnlyRead(trans, transaction.0.table.name());
            let cursor = inner_transaction.values_by_read(&table, key, descending);
            if let Some(mut cursor) = cursor {
                let (min_size, _) = cache_iterator.size_hint();
                let mut ignores = HashMap::with_capacity(min_size);
                let mut cache_b = 2;
                let mut b = 2;
                let mut cache_key_value = None;
                let mut key_value = None;
                loop {
                    //从迭代器获取到键值对
                    cache_key_value = match cache_b {
                        0 => None, //不再获取键值对
                        1 => cache_key_value, //忽略获取键值对
                        _ => cache_iterator.next_entry(), //获取键值对
                    };
                    key_value = match b {
                        0 => None, //不再获取键值对
                        1 => key_value,   //忽略获取键值对
                        _ => {
                            //获取键值对
                            if descending {
                                //倒序
                                cursor.prev().transpose()
                            } else {
                                //顺序
                                cursor.next().transpose()
                            }
                        },
                    };

                    match (&cache_key_value, &key_value) {
                        (Some((cache_k, opt)), Some(Ok((key_, value_)))) => {
                            //缓存和文件迭代器都有键值对
                            let k = key_.value();
                            if descending {
                                //倒序
                                if cache_k > &k {
                                    cache_b = 2;
                                    b = 1;

                                    if opt.is_some() {
                                        //只返回缓存中有值的键值对
                                        let (cache_k, cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        let cache_v = cache_v
                                            .expect("a consumed cache value must not be a tombstone");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的键值对
                                        yield (cache_k, cache_v)
                                    }
                                } else if cache_k < &k {
                                    cache_b = 1;
                                    b = 2;

                                    if !ignores.contains_key(&k) {
                                        //在缓存中未迭代过的键值对，则返回
                                        yield (k, value_.value());
                                    }
                                } else {
                                    cache_b = 2;
                                    b = 2;

                                    if opt.is_some() {
                                        //只返回缓存中有值的键值对
                                        let (cache_k, cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        let cache_v = cache_v
                                            .expect("a consumed cache value must not be a tombstone");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的键值对
                                        yield (cache_k, cache_v)
                                    }
                                }
                            } else {
                                //顺序
                                if cache_k < &k {
                                    cache_b = 2;
                                    b = 1;

                                    if opt.is_some() {
                                        //只返回缓存中有值的键值对
                                        let (cache_k, cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        let cache_v = cache_v
                                            .expect("a consumed cache value must not be a tombstone");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的键值对
                                        yield (cache_k, cache_v)
                                    }
                                } else if cache_k > &k {
                                    cache_b = 1;
                                    b = 2;

                                    if !ignores.contains_key(&k) {
                                        //在缓存中未迭代过的键值对，则返回
                                        yield (k, value_.value());
                                    }
                                } else {
                                    cache_b = 2;
                                    b = 2;

                                    if opt.is_some() {
                                        //只返回缓存中有值的键值对
                                        let (cache_k, cache_v) = cache_key_value
                                            .take()
                                            .expect("cache entry must exist while it is consumed");
                                        let cache_v = cache_v
                                            .expect("a consumed cache value must not be a tombstone");
                                        ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的键值对
                                        yield (cache_k, cache_v)
                                    }
                                }
                            }
                        },
                        (None, Some(Ok((key_, value_)))) => {
                            //只有文件迭代器有键值对
                            cache_b = 0; //关闭缓存迭代器
                            b = 2;
                            let k = key_.value();

                            if !ignores.contains_key(&k) {
                                //在缓存中未迭代过的键值对，则返回
                                yield (k, value_.value());
                            }
                        },
                        (Some((_cache_k, opt)), None) => {
                            //只有缓存迭代器有键值对
                            cache_b = 2;
                            b = 0; //关闭文件迭代器

                            if opt.is_some() {
                                //只返回缓存中有值的键值对
                                let (cache_k, cache_v) = cache_key_value
                                    .take()
                                    .expect("cache entry must exist while it is consumed");
                                let cache_v = cache_v
                                    .expect("a consumed cache value must not be a tombstone");
                                ignores.insert(cache_k.clone(), ()); //记录在缓存中已迭代过的键值对
                                yield (cache_k, cache_v)
                            }
                        },
                        _ => {
                            // 与 keys 相同，redb item Err 当前会被当作流结束；这不是“完整读取
                            // 成功”的证明，见 FIND-TABLE-003。
                            //迭代已结束
                            break;
                        },
                    }
                }
            }
        };

        stream.boxed()
    }

    fn lock_key(&self, _key: <Self as KVAction>::Key)
                -> BoxFuture<Result<(), <Self as KVAction>::Error>>
    {
        // Key 不被读取；boxed future 首次 poll 立即成功，不打开 redb 事务，也不触碰
        // cache/cache_flags/actions/prepare/waits。根 managed overlay/revision 快照见
        // ROOT-KEY-HOOK-001。
        async move {
            Ok(())
        }.boxed()
    }

    fn unlock_key(&self, _key: <Self as KVAction>::Key)
                  -> BoxFuture<Result<(), <Self as KVAction>::Error>>
    {
        // 未持锁、重复调用和任意 Key 均成功；只分配立即 ready 的 boxed future，不执行 redb I/O。
        async move {
            Ok(())
        }.boxed()
    }
}

impl<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> BtreeOrdTabTr<C, Log> {
    /// 构建普通 Btree 子事务。
    ///
    /// 创建成本是一次共享 overlay COW 根 clone，不读取 redb，也不租用版本 revision 快照。
    /// `cache_ref` 与初始 `cache_mut` 共享节点，首次写由 pi_ordmap 写时复制。
    #[inline]
    fn new(source: Atom,
           is_writable: bool,
           is_persistent: bool,
           prepare_timeout: u64,
           commit_timeout: u64,
           table: BtreeOrderedTable<C, Log>) -> Self {
        // 只在 clone 根指针期间持 cache 锁，后续事务动作不占用表级 overlay 锁。
        let cache_ref = table.0.cache.lock().clone();
        let cache_mut = cache_ref.clone();
        let enable_accelerated_repair = table.0.enable_accelerated_repair;
        let inner = InnerBtreeOrdTabTr {
            source,
            tid: SpinLock::new(None),
            cid: SpinLock::new(None),
            status: SpinLock::new(Transaction2PcStatus::default()),
            writable: is_writable,
            persistence: AtomicBool::new(is_persistent),
            prepare_timeout,
            commit_timeout,
            cache_mut: SpinLock::new(cache_mut),
            cache_ref: SpinLock::new(cache_ref),
            table,
            key_states: SpinLock::new(XHashMap::default()),
            version_context: None,
            enable_accelerated_repair,
        };

        BtreeOrdTabTr(Arc::new(inner))
    }

    /// 构建数据库管理器装配的 Btree 事务。
    ///
    /// overlay guard 同时固定 COW 根和版本 revision。最终动作直接作用于事务私有
    /// `cache_mut`，不会为 blind write 额外读取 redb；逐 Key 基线与动作一起进入 KeyState。
    /// 先在 cache 锁内 clone 根并租用 revision，保证两者代表同一个提交边界；随后
    /// 立即释放表锁，再构造批量动作，避免大批次初始化长期阻塞其它 commit/query。
    pub(crate) fn new_managed(source: Atom,
                              is_writable: bool,
                              is_persistent: bool,
                              prepare_timeout: u64,
                              commit_timeout: u64,
                              table: BtreeOrderedTable<C, Log>,
                              versions: KeyVersions,
                              mode: PrepareMode,
                              expected: XHashMap<Binary, Version>,
                              receipt: Option<VersionReceipt>,
                              actions: XHashMap<Binary, KVActionLog>) -> Self {
        let cache_locked = table.0.cache.lock();
        let cache_ref = cache_locked.clone();
        let snapshot = versions.lease_current();
        drop(cache_locked);

        let mut cache_mut = cache_ref.clone();
        let mut key_states = XHashMap::default();
        for (key, action) in actions {
            let baseline = match cache_ref.get(&key) {
                Some(value) => BtreeKeyBaseline::Known(value.clone()),
                None => BtreeKeyBaseline::OverlayMissing,
            };
            match &action {
                KVActionLog::Write(value) | KVActionLog::DirtyWrite(value) => {
                    let _ = cache_mut.upsert(key.clone(), value.clone(), false);
                },
                KVActionLog::Read => (),
            }
            key_states.insert(key, BtreeKeyState {
                action,
                baseline,
            });
        }

        let version_context = TableVersionContext::new(versions,
                                                       snapshot,
                                                       mode,
                                                       expected,
                                                       receipt);
        let enable_accelerated_repair = table.0.enable_accelerated_repair;
        let inner = InnerBtreeOrdTabTr {
            source,
            tid: SpinLock::new(None),
            cid: SpinLock::new(None),
            status: SpinLock::new(Transaction2PcStatus::default()),
            writable: is_writable,
            persistence: AtomicBool::new(is_persistent),
            prepare_timeout,
            commit_timeout,
            cache_mut: SpinLock::new(cache_mut),
            cache_ref: SpinLock::new(cache_ref),
            table,
            key_states: SpinLock::new(key_states),
            version_context: Some(version_context),
            enable_accelerated_repair,
        };

        BtreeOrdTabTr(Arc::new(inner))
    }

    /// 只读取事务创建时的 overlay 根；缺席不代表 redb 不存在。
    fn snapshot_overlay_baseline(&self, key: &Binary) -> BtreeKeyBaseline {
        match self.0.cache_ref.lock().get(key) {
            Some(value) => BtreeKeyBaseline::Known(value.clone()),
            None => BtreeKeyBaseline::OverlayMissing,
        }
    }

    /// 首次读登记基线；同一 Key 已有动作时不能覆盖更早的事务基线。
    fn record_read_if_absent(&self, key: Binary, baseline: BtreeKeyBaseline) {
        let mut key_states = self.0.key_states.lock();
        if let HashMapEntry::Vacant(entry) = key_states.entry(key) {
            entry.insert(BtreeKeyState {
                action: KVActionLog::Read,
                baseline,
            });
        }
    }

    /// 更新最终动作但保留该 Key 在本事务中首次确定的冲突基线。
    fn record_action(&self,
                     key: Binary,
                     action: KVActionLog,
                     baseline: BtreeKeyBaseline) {
        let mut key_states = self.0.key_states.lock();
        match key_states.entry(key) {
            HashMapEntry::Occupied(mut entry) => {
                entry.get_mut().action = action;
            },
            HashMapEntry::Vacant(entry) => {
                entry.insert(BtreeKeyState {
                    action,
                    baseline,
                });
            },
        }
    }

    /// 取走全部最终动作并释放逐 Key 基线 owner；只供受信 repair 装配使用。
    fn take_actions(&self) -> XHashMap<Binary, KVActionLog> {
        mem::replace(&mut *self.0.key_states.lock(), XHashMap::default())
            .into_iter()
            .map(|(key, state)| (key, state.action))
            .collect()
    }

    /// 逐 Key 校验版本协议的完整外部 read-set，不产生副作用。
    async fn precheck_versions(&self) -> Result<(), KVTableTrError> {
        let Some(context) = self.0.version_context.as_ref() else {
            return Ok(());
        };
        if context.mode() != PrepareMode::Versioned {
            return Ok(());
        }

        // 完整冲突模式 Phase 1 只比较外部期望版本，不点读 redb、不登记预留、不移动 KeyState。
        // 并发提交可能让多个 Key 来自相邻时刻，但只会造成保守冲突；真正登记前还会由
        // prepare 的 revision 屏障封闭检查到使用窗口。
        let mut conflicts = Vec::new();
        for (key, expected) in context.expected() {
            if context.versions().current_version(key).as_ref() != Some(expected) {
                conflicts.push(TableKeyConflict {
                    table: self.0.table.name(),
                    key: key.clone(),
                    kind: VersionConflictKind::ReadSetVersionMismatch,
                });
            }
        }
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(KVTableTrError::new_all_conflicts_error(conflicts))
        }
    }

    /// 执行 Btree 的统一普通/版本 prepare，并按调用模式返回 Common、首冲突或完整冲突。
    ///
    /// 成功时整批 KeyState 原子转移到表级 prepared map；失败时不移动动作、不写 WAL、不发布
    /// overlay，调用方仍可对整棵根事务 rollback。所有同步 redb 点读都发生在 prepared guard 前。
    /// 新录制预提交只冻结实际动作并生成 WAL，不检查业务版本、快照或其它事务冲突。
    /// 只拒绝同 TID 重复登记，不能覆盖其它 owner；真正发布仍由原 commit 完成。
    fn prepare_recorded_actions(&self,
                                actions: XHashMap<Binary, KVActionLog>)
        -> Result<Option<Vec<u8>>, KVTableTrError> {
        let write_buf = self.prepare_output(&actions);
        let tid = self.get_transaction_uid().ok_or_else(|| {
            KVTableTrError::new_transaction_error(ErrorLevel::Normal,
                "Prepare recorded failed, reason: transaction TID missing")
        })?;
        let mut prepare = self.0.table.0.prepare.lock();
        if prepare.contains_key(&tid) {
            return Err(KVTableTrError::new_transaction_error(ErrorLevel::Normal,
                "Prepare recorded failed, reason: duplicate prepared TID"));
        }
        let _ = mem::replace(&mut *self.0.key_states.lock(), XHashMap::default());
        prepare.insert(tid, Arc::new(PreparedActions {
            mode: PrepareMode::RecordedOverride,
            actions,
        }));
        Ok(write_buf)
    }

    async fn prepare_registered(&self,
                                conflict_kind: PrepareConflictKind)
        -> Result<Option<Vec<u8>>, KVTableTrError> {
        if !self.is_writable() {
            return Ok(None);
        }

        // 事务 KeyState clone 和必要的 cache/redb 点读都发生在 prepare 锁之前，避免持有
        // 表级预留锁跨存储 I/O。revision 屏障在锁内仅按需做内存版本复核。
        let key_states = self.0.key_states.lock().clone();
        let actions: XHashMap<Binary, KVActionLog> = key_states
            .iter()
            .map(|(key, state)| (key.clone(), state.action.clone()))
            .collect();
        let mode = self
            .0
            .version_context
            .as_ref()
            .map(TableVersionContext::mode)
            .unwrap_or(PrepareMode::Ordinary);
        if mode == PrepareMode::RecordedOverride {
            return self.prepare_recorded_actions(actions);
        }
        // 常见无并发提交路径只增加前后两次 Acquire 原子读；若锁外检查期间完成过提交，
        // prepare guard 内才逐 Key 复核，且绝不点读 redb。
        let validated_revision = self
            .0
            .version_context
            .as_ref()
            .map(|context| context.versions().completed_revision());
        let mut conflict_keys = Vec::new();

        if let Some(context) = self.0.version_context.as_ref() {
            if context.mode() == PrepareMode::Versioned {
                for (key, expected) in context.expected() {
                    if context.versions().current_version(key).as_ref() != Some(expected) {
                        conflict_keys.push((key.clone(),
                                            VersionConflictKind::ReadSetVersionMismatch));
                    }
                }
            }
        }

        // 每个可能冲突的 Key 都必须完成版本或值状态判断；COW 根 ptr_eq 不参与此循环，避免
        // “多个事务同时插入原先不存在 Key”被整根快路漏判。
        for (key, state) in &key_states {
            let require_state_check = !self.is_require_persistence()
                || !state.action.is_dirty_writed();
            if !require_state_check {
                continue;
            }

            if let Some(context) = self.0.version_context.as_ref() {
                // expected 匹配本身就是该 Key 的完整外部读基线；不再把 Btree 的
                // OverlayMissing 误解释为 redb 不存在，也不把当前值与另一版本拼接。
                if context.mode() == PrepareMode::Versioned
                    && context.expected().contains_key(key) {
                    continue;
                }
                if context
                    .versions()
                    .has_committed_after(key, context.snapshot_revision()) {
                    conflict_keys.push((key.clone(),
                                        VersionConflictKind::TransactionConflict));
                    continue;
                }
            }

            match &state.baseline {
                BtreeKeyBaseline::Known(expected) => {
                    let current = self.0.table.query_committed(key).map_err(|error| {
                        KVTableTrError::new_transaction_error(
                            ErrorLevel::Normal,
                            format!("Prepare b-tree ordered table failed, table: {:?}, key: {:?}, source: {:?}, transaction_uid: {:?}, reason: read current logical value failed, detail: {:?}",
                                    self.0.table.name().as_str(),
                                    key,
                                    self.0.source,
                                    self.get_transaction_uid(),
                                    error))
                    })?;
                    if !btree_baseline_state_equal(expected.as_ref(), current.as_ref()) {
                        conflict_keys.push((key.clone(),
                                            VersionConflictKind::TransactionConflict));
                    }
                },
                BtreeKeyBaseline::OverlayMissing => {
                    // blind write 只证明创建时 overlay 无项。当前出现 value 或 tombstone 都是
                    // 可证明的并发变化；已被 collector 清走的提交由 revision 证据覆盖。
                    if self.0.table.0.cache.lock().get(key).is_some() {
                        conflict_keys.push((key.clone(),
                                            VersionConflictKind::TransactionConflict));
                    }
                },
            }
        }

        // 由不可变动作在锁外生成 WAL payload，缩短 prepare 全表锁临界区。
        let write_buf = self.prepare_output(&actions);
        let mut prepare = self.0.table.0.prepare.lock();
        let transaction_uid = self.get_transaction_uid().unwrap();
        // prepare map 的 TID 是表内冻结动作 owner。重复 TID 表示同表兄弟子节点或重复
        // prepare；在这里覆盖会让错误节点消费动作并静默丢写，因此必须在 WAL 前拒绝。
        if has_prepared_transaction(&prepare, &transaction_uid) {
            return Err(KVTableTrError::new_transaction_error(
                ErrorLevel::Normal,
                format!("Prepare b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, reason: duplicate prepared transaction uid",
                        self.0.table.name().as_str(),
                        self.0.source,
                        transaction_uid)));
        }
        if let (Some(context), Some(validated_revision)) =
            (self.0.version_context.as_ref(), validated_revision) {
            if context.versions().completed_revision() != validated_revision {
                // 已完成提交先推进 revision 再清理其 prepared owner；尚在发布的提交仍留在
                // 下方 prepared 扫描中。二者共同封闭锁外 Btree/redb 检查窗口。
                if context.mode() == PrepareMode::Versioned {
                    for (key, expected) in context.expected() {
                        if context.versions().current_version(key).as_ref() != Some(expected) {
                            conflict_keys.push((key.clone(),
                                                VersionConflictKind::ReadSetVersionMismatch));
                        }
                    }
                }
                for (key, state) in &key_states {
                    let require_state_check = !self.is_require_persistence()
                        || !state.action.is_dirty_writed();
                    if !require_state_check
                        || (context.mode() == PrepareMode::Versioned
                            && context.expected().contains_key(key)) {
                        continue;
                    }
                    if context
                        .versions()
                        .has_committed_after(key, context.snapshot_revision()) {
                        conflict_keys.push((key.clone(),
                                            VersionConflictKind::TransactionConflict));
                    }
                }
            }
        }
        for (key, action) in &actions {
            if has_prepared_conflict(&prepare, key, mode, action) {
                conflict_keys.push((key.clone(),
                                    VersionConflictKind::TransactionConflict));
            }
        }
        if !conflict_keys.is_empty() {
            return Err(self.prepare_conflict_error(conflict_kind, conflict_keys));
        }

        // 在同一个 prepare guard 下完成“检查所有其它预留 -> 登记本事务整批动作”。只有零冲突
        // 才清空事务 KeyState，故失败事务仍可由外部 rollback，并且不能出现部分登记。
        let _ = mem::replace(&mut *self.0.key_states.lock(), XHashMap::default());
        prepare.insert(transaction_uid, Arc::new(PreparedActions {
            mode,
            actions,
        }));
        Ok(write_buf)
    }

    /// 将最终写动作编码为根 WAL 中的单表片段；Read 和非持久叶不产生输出。
    fn prepare_output(&self,
                      actions: &XHashMap<Binary, KVActionLog>) -> Option<Vec<u8>> {
        if !self.is_require_persistence() {
            // persistence 只表示是否写根 WAL。可写非持久事务仍需走 prepare/commit 释放预留并
            // 发布内存 overlay，但不会产生本节点的 WAL payload。
            return None;
        }
        let writed_count = actions
            .values()
            .filter(|action| matches!(action,
                                     KVActionLog::Write(_) | KVActionLog::DirtyWrite(_)))
            .count() as u64;
        if writed_count == 0 {
            return None;
        }

        let mut buf = Vec::new();
        self.0.table.init_table_prepare_output(&mut buf, writed_count);
        for (key, action) in actions {
            match action {
                KVActionLog::Write(None) | KVActionLog::DirtyWrite(None) => {
                    self.0.table.append_key_value_to_table_prepare_output(&mut buf, key, None);
                },
                KVActionLog::Write(Some(value)) | KVActionLog::DirtyWrite(Some(value)) => {
                    self.0.table.append_key_value_to_table_prepare_output(&mut buf,
                                                                          key,
                                                                          Some(value));
                },
                KVActionLog::Read => (),
            }
        }
        Some(buf)
    }

    /// 按公开 prepare 入口的错误形状构造冲突，并保持完整冲突集合去重工作由调用方完成。
    fn prepare_conflict_error(&self,
                              conflict_kind: PrepareConflictKind,
                              keys: Vec<(Binary, VersionConflictKind)>) -> KVTableTrError {
        // All 模式按原检查点保留分类；根 manager 只做 Table/Key 归并。完整规则见
        // docs/VERSION_CONFLICT_KIND_DESIGN.md。
        let key = keys[0].0.clone();
        match conflict_kind {
            PrepareConflictKind::Common => {
                KVTableTrError::new_transaction_error(
                    ErrorLevel::Normal,
                    format!("Prepare b-tree ordered table conflicted, table: {:?}, key: {:?}, source: {:?}, transaction_uid: {:?}, reason: committed state or prepared reservation changed",
                            self.0.table.name().as_str(),
                            key,
                            self.0.source,
                            self.get_transaction_uid()))
            },
            PrepareConflictKind::First => {
                KVTableTrError::new_conflicts_error(self.0.table.name(), key)
            },
            PrepareConflictKind::All => {
                KVTableTrError::new_all_conflicts_error(keys
                    .into_iter()
                    .map(|(key, kind)| TableKeyConflict {
                        table: self.0.table.name(),
                        key,
                        kind,
                    })
                    .collect())
            },
        }
    }

    /// 在启动 WAL replay 中重建 Btree overlay 和 prepare 动作。
    ///
    /// 该入口信任已经校验的恢复日志，绕过普通版本、值状态和活跃预留冲突检查，并直接把
    /// value/tombstone 写入共享 overlay。它只能在数据库恢复调度保证的独占阶段调用，不能作为
    /// 业务 prepare 快路，也不能与正常事务并发。
    pub(crate) fn prepare_repair(&self, transaction_uid: Guid) {
        //获取事务的当前操作记录，并重置事务的当前操作记录
        let actions = self.take_actions();

        //在事务对应的有序B树表的临时缓存的根节点，执行操作记录中的所有写操作
        for (key, action) in &actions {
            match action {
                KVActionLog::Write(Some(value)) | KVActionLog::DirtyWrite(Some(value)) => {
                    //执行插入或更新指定关键字的值的操作
                    self
                        .0
                        .table
                        .0
                        .cache
                        .lock()
                        .upsert(key.clone(), Some(value.clone()), false);
                },
                KVActionLog::Write(None) | KVActionLog::DirtyWrite(None) => {
                    //执行删除指定关键字的值的操作，则标记删除
                    self
                        .0
                        .table
                        .0
                        .cache
                        .lock()
                        .upsert(key.clone(), None, false);
                },
                KVActionLog::Read => (), //忽略读操作
            }
        }

        //将事务的当前操作记录，写入表的预提交表
        self.0.table.0.prepare.lock().insert(transaction_uid, Arc::new(PreparedActions {
            mode: PrepareMode::Ordinary,
            actions,
        }));
    }

    /// 清理已由 redb 成功持久化且仍属于对应 TID 的 overlay 项。
    ///
    /// `keys` 中的 TID 来自 collector 批次。只有 `cache_flags[key]` 仍等于该 TID 才删除，若
    /// 后续事务已经覆盖同 Key，则保留新 overlay。锁序是 `cache_flags -> cache`，且无 await。
    pub(crate) fn delete_cache(&self, keys: Vec<(<Self as KVAction>::Key, Option<Guid>)>) {
        //记录需要删除的缓存中的关键字，只用于有序B树表的临时缓存的根节点在当前事务执行过程中已改变
        let mut require_delete_keys = Vec::with_capacity(keys.len());

        //为了减少在锁内阻塞的时间，对需要删除的缓存中的关键字进行预处理
        let mut cache_flags = self
            .0
            .table
            .0
            .cache_flags
            .lock(); //锁住缓存标记
        for (key, transaction_uid) in &keys {
            if let HashMapEntry::Occupied(mut o) = cache_flags.entry(key.clone()) {
                if let Some(tid) = transaction_uid {
                    if o.get() == tid {
                        //如果当前需要删除的缓存中的关键字是由对应事务写入的，则删除
                        let _ = self.0.cache_mut.lock().delete(key, false);
                        require_delete_keys.push(key);
                        let _ = o.remove(); //从缓存标记中移除
                    }
                }
            }
        }

        //更新有序B树表的临时缓存的根节点
        {
            let mut locked = self.0.table.0.cache.lock();
            if !locked.ptr_eq(&self.0.cache_ref.lock()) {
                //有序B树表的临时缓存的根节点在当前事务执行过程中已改变，
                //一般是因为其它事务更新了与当前事务无关的关键字，
                //则将当前事务的修改直接作用在当前有序B树表的临时缓存中
                for key in require_delete_keys {
                    let _ = locked.delete(key, false);
                }
            } else {
                //有序B树表的临时缓存的根节点在当前事务执行过程中未改变，则用本次事务修改并提交成功的根节点替换有序B树表的临时缓存的根节点
                *locked = self.0.cache_mut.lock().clone();
            }
        }
    }
}

/// Btree 子事务的共享可变状态。
///
/// `cache_ref/cache_mut/key_states` 共同描述事务创建基线、候选结果和逐 Key 冲突事实，三者不能
/// 被简化成一个根指针。版本 snapshot 在 commit 或 rollback 恰好释放一次；事务外部 clone
/// 只延长这组状态的生命周期。
struct InnerBtreeOrdTabTr<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
> {
    /// 事务来源，用于管理器限流、事件和诊断。
    source:                     Atom,
    /// manager 在 start 时为整棵事务树统一发布的 TID。
    tid:                        SpinLock<Option<Guid>>,
    /// 根 WAL 记录及提交确认使用的共享 CID；非持久树可以没有 CID。
    cid:                        SpinLock<Option<Guid>>,
    /// 由事务管理器推进的节点 2PC 状态。
    status:                     SpinLock<Transaction2PcStatus>,
    /// 是否允许写动作；显式只读事务由 manager 在 prepare/commit 入口短路。
    writable:                   bool,
    /// 是否要求写根 WAL，不等价于 redb 数据文件是否存在。
    persistence:                AtomicBool,
    /// manager 观察预提交的超时，单位毫秒。
    prepare_timeout:            u64,
    /// manager 观察提交的超时，单位毫秒；不改变后台 redb 确认时机。
    commit_timeout:             u64,
    /// 在创建时共享 overlay 根上应用事务最终动作后的私有 COW 候选根。
    cache_mut:                  SpinLock<OrdMap<Tree<Binary, Option<Binary>>>>,
    /// 事务创建时的共享 overlay 快照；redb 点读基线绝不能回写此根。
    cache_ref:                  SpinLock<OrdMap<Tree<Binary, Option<Binary>>>>,
    /// 对应共享表句柄，保证事务/流存活时表状态不提前析构。
    table:                      BtreeOrderedTable<C, Log>,
    /// 每 Key 最终动作和首次确定的逻辑基线；同一锁避免动作/基线撕裂。
    key_states:                 SpinLock<XHashMap<Binary, BtreeKeyState>>,
    /// 可选版本 snapshot、外部期望版本、prepare 模式和 commit 回执汇聚器。
    version_context:            Option<TableVersionContext>,
    /// 创建事务时固定的 redb quick-repair 配置，供内部 redb 事务使用。
    enable_accelerated_repair:  bool,
}

/// 对 redb 原生事务的内部状态封装。
///
/// 该枚举服务低层直接 redb 操作，不是 pi_async_transaction 的 2PC 状态。variant 决定允许的
/// 读写/提交动作；其中 `WriteConflict` 和 `Repair` 持有读事务作为特殊流程标记，不能按普通
/// writable transaction 使用。
pub(crate) enum InnerTransaction {
    /// redb 只读快照和来源。
    OnlyRead(ReadTransaction, Atom),
    /// 可提交或回滚的 redb 写事务和来源。
    Writable(WriteTransaction, Atom),
    /// 已判定写冲突后保留的读事务上下文。
    WriteConflict(ReadTransaction, Atom),
    /// 数据修复流程持有的读事务上下文。
    Repair(ReadTransaction, Atom),
}

impl InnerTransaction {
    /// 判断当前封装是否持有普通 redb 只读事务。
    pub fn is_only_read(&self) -> bool {
        if let InnerTransaction::OnlyRead(_, _) = self {
            true
        } else {
            false
        }
    }

    /// 判断当前封装是否持有可提交/回滚的 redb 写事务。
    pub fn is_writable(&self) -> bool {
        if let InnerTransaction::Writable(_, _) = self {
            true
        } else {
            false
        }
    }

    /// 判断当前封装是否只是携带写冲突后的读上下文。
    pub fn is_write_conflict(&self) -> bool {
        if let InnerTransaction::WriteConflict(_, _) = self {
            true
        } else {
            false
        }
    }

    /// 判断当前封装是否处于低层 repair 标记状态。
    pub fn is_repair(&self) -> bool {
        if let InnerTransaction::Repair(_, _) = self {
            true
        } else {
            false
        }
    }

    /// 从允许读取的 variant 点查 redb。
    ///
    /// `OnlyRead`、`WriteConflict` 和 `Writable` 把 open/get 错误记录后降级为 `None`；`Repair`
    /// 无条件返回 `None`。该低层接口没有结构化错误通道，不能替代版本路径的严格
    /// `query_committed`，也不能据 `None` 区分缺失与存储错误。
    pub fn query(&self, key: &Binary) -> Option<Binary> {
        match self {
            InnerTransaction::OnlyRead(transaction, name) => {
                if let Ok(table) = transaction.open_table(DEFAULT_TABLE_NAME) {
                    let result = table.get(key);
                    match result {
                        Err(e) => {
                            error!("Get inner transaction table value failed, table: {:?}, key: {:?}, reason: {:?}",
                                name.as_str(),
                                key,
                                e);
                                None
                        },
                        Ok(value) => {
                            if let Some(val) = value {
                                Some(val.value())
                            } else {
                                None
                            }
                        },
                    }
                } else {
                    None
                }
            },
            InnerTransaction::WriteConflict(transaction, name) => {
                if let Ok(table) = transaction.open_table(DEFAULT_TABLE_NAME) {
                    let result = table.get(key);
                    match result {
                        Err(e) => {
                            error!("Get inner transaction table value failed, table: {:?}, key: {:?}, reason: {:?}",
                            name.as_str(),
                            key,
                            e);
                            None
                        },
                        Ok(value) => {
                            if let Some(val) = value {
                                Some(val.value())
                            } else {
                                None
                            }
                        },
                    }
                } else {
                    None
                }
            },
            InnerTransaction::Writable(transaction, name) => {
                if let Ok(table) = transaction.open_table(DEFAULT_TABLE_NAME) {
                    match table.get(key) {
                        Err(e) => {
                            error!("Get inner transaction table value failed, table: {:?}, key: {:?}, reason: {:?}",
                                name.as_str(),
                                key,
                                e);
                            None
                        },
                        Ok(value) => {
                            if let Some(val) = value {
                                Some(val.value())
                            } else {
                                None
                            }
                        },
                    }
                } else {
                    None
                }
            },
            InnerTransaction::Repair(_trans, _name) => {
                //修复时不允许查询
                None
            },
        }
    }

    /// 只在 `Writable` variant 的 redb 写事务中暂存 upsert。
    ///
    /// 非写 variant 返回错误，但历史 `Repair` 分支是无副作用 `Ok(())`；该枚举当前只有
    /// `OnlyRead` 由 Btree 合并流生产构造，其余 variant 不属于外部稳定 API。
    pub fn upsert(&mut self, key: Binary, value: Binary) -> IOResult<()> {
        match self {
            InnerTransaction::OnlyRead(_transaction, name) => {
                Err(Error::new(ErrorKind::Other,
                               format!("Upsert inner transaction table failed, table: {:?}, key: {:?}, reason: require write inner transaction",
                                       name.as_str(),
                                       key)))
            },
            InnerTransaction::WriteConflict(_transaction, name) => {
                Err(Error::new(ErrorKind::Other,
                               format!("Upsert inner transaction table failed, table: {:?}, key: {:?}, reason: require write inner transaction",
                                       name.as_str(),
                                       key)))
            },
            InnerTransaction::Writable(transaction, name) => {
                match transaction.open_table(DEFAULT_TABLE_NAME) {
                    Err(e) => {
                        Err(Error::new(ErrorKind::Other, format!("Upsert inner transaction table value failed, table: {:?}, key: {:?}, reason: {:?}",
                                                                 name.as_str(),
                                                                 key,
                                                                 e)))
                    },
                    Ok(mut table) => {
                        match table.insert(key.clone(), value) {
                            Err(e) => {
                                Err(Error::new(ErrorKind::Other, format!("Upsert inner transaction table value failed, table: {:?}, key: {:?}, reason: {:?}",
                                                                         name.as_str(),
                                                                         key,
                                                                         e)))
                            },
                            Ok(_) => {
                                Ok(())
                            },
                        }
                    },
                }
            },
            InnerTransaction::Repair(_trans, _name) => {
                //修复事务不允许直接修改，会被转化为一个可写事务
                Ok(())
            },
        }
    }

    /// 只在 `Writable` variant 的 redb 写事务中暂存删除，并尽可能返回 redb 旧值。
    ///
    /// `Repair` 当前无副作用返回 `Ok(None)`；不得把该内部兼容分支解释为修复流程已经执行删除。
    pub fn delete(&mut self, key: &Binary) -> IOResult<Option<Binary>> {
        match self {
            InnerTransaction::OnlyRead(_transaction, name) => {
                Err(Error::new(ErrorKind::Other,
                               format!("Delete inner transaction failed, table: {:?}, key: {:?}, reason: require write inner transaction",
                                       name.as_str(),
                                       key)))
            },
            InnerTransaction::WriteConflict(_transaction, name) => {
                Err(Error::new(ErrorKind::Other,
                               format!("Delete inner transaction failed, table: {:?}, key: {:?}, reason: require write inner transaction",
                                       name.as_str(), key)))
            },
            InnerTransaction::Writable(transaction, name) => {
                match transaction.open_table(DEFAULT_TABLE_NAME) {
                    Err(e) => {
                        Err(Error::new(ErrorKind::Other, format!("Delete inner transaction failed, table: {:?}, key: {:?}, reason: {:?}",
                                                                 name.as_str(),
                                                                 key,
                                                                 e)))
                    },
                    Ok(mut table) => {
                        match table.remove(key) {
                            Err(e) => {
                                Err(Error::new(ErrorKind::Other, format!("Delete inner transaction failed, table: {:?}, key: {:?}, reason: {:?}",
                                                                         name.as_str(),
                                                                         key,
                                                                         e)))
                            },
                            Ok(value) => {
                                if let Some(val) = value {
                                    Ok(Some(val.value()))
                                } else {
                                    Ok(None)
                                }
                            },
                        }
                    },
                }
            },
            InnerTransaction::Repair(_trans, _name) => {
                //修复事务不允许直接删除，会被转化为一个可写事务
                Ok(None)
            },
        }
    }

    /// 为只读或冲突读事务定位单向范围读取（range scan）。
    ///
    /// REDB-5-RANGE-FAULT。先定位下界（lower bound），再定位上界（upper bound）。
    /// redb 2.6 在返回范围前完成两端定位，任一端失败都会记录错误且不交付条目。
    /// 起始键（key）在两个方向均包含，另一端无界。两端成功后只保留推进方向的
    /// 游标（cursor），相邻页读取错误仍由取项阶段处理。游标借用表与读事务。
    pub(crate) fn values_by_read<'a>(&'a self,
                                     table: &'a ReadOnlyTable<Binary, Binary>,
                                     key: Option<Binary>,
                                     descending: bool)
        -> Option<Cursor<'a, Binary, Binary>>
    {
        let name = match self {
            InnerTransaction::OnlyRead(_, name) | InnerTransaction::WriteConflict(_, name) => name,
            InnerTransaction::Writable(_, _) | InnerTransaction::Repair(_, _) => return None,
        };
        let start = key.as_ref().map_or(Bound::Unbounded, Bound::Included);
        let (lower, upper) = if descending {
            (Bound::Unbounded, start)
        } else {
            (start, Bound::Unbounded)
        };
        let cursor = table.lower_bound(lower).and_then(|front| {
            table.upper_bound(upper).map(|back| if descending { back } else { front })
        });
        match cursor {
            Ok(cursor) => Some(cursor),
            Err(e) => {
                if let Some(key) = key {
                    error!("Take inner transaction table iterator failed, table: {:?}, key: {:?}, descending: {:?}, reason: {:?}",
                           name.as_str(), key, descending, e);
                } else {
                    error!("Take inner transaction table iterator failed, table: {:?}, key: None, reason: {:?}",
                           name.as_str(), e);
                }
                None
            },
        }
    }

    /// 从 `Writable` redb table 取得有界/无界范围；其它 variant 返回 `None`。
    ///
    /// 本入口当前没有 Btree 2PC 生产调用点，只作为低层封装事实保留；不得与公开
    /// `KVAction::keys/values` 的 overlay 合并快照语义混同。
    pub fn values_by_write<'a>(&'a self,
                               table: &'a Table<'a, Binary, Binary>,
                               key: Option<Binary>,
                               descending: bool)
        -> Option<Range<'a, Binary, Binary>>
    {
        if let Some(key) = key {
            //指定了关键字
            match self {
                InnerTransaction::OnlyRead(_, _) => {
                    None
                },
                InnerTransaction::WriteConflict(_, _) => {
                    None
                },
                InnerTransaction::Writable(_transaction, name) => {
                    match if descending {
                        //倒序
                        table.range(..=key.clone())
                    } else {
                        //顺序
                        table.range(key.clone()..)
                    } {
                        Err(e) => {
                            error!("Get inner transaction table value failed, table: {:?}, kkey: {:?}, descending: {:?}, reason: {:?}",
                                name.as_str(),
                                key,
                                descending,
                                e);
                            None
                        },
                        Ok(iterator) => {
                            Some(iterator)
                        },
                    }
                },
                InnerTransaction::Repair(_trans, _name) => {
                    //修复事务不允许迭代
                    None
                },
            }
        } else {
            //未指定关键字
            match self {
                InnerTransaction::OnlyRead(_, _) => {
                    None
                },
                InnerTransaction::WriteConflict(_, _) => {
                    None
                },
                InnerTransaction::Writable(_transaction, name) => {
                    match table.iter() {
                        Err(e) => {
                            error!("Get inner transaction table value failed, table: {:?}, key: None, reason: {:?}",
                                    name.as_str(),
                                    e);
                            None
                        },
                        Ok(iterator) => {
                            Some(iterator)
                        },
                    }
                },
                InnerTransaction::Repair(_trans, _name) => {
                    //修复事务不允许迭代
                    None
                },
            }
        }
    }

    /// 消费并提交 `Writable` redb 事务；其它 variant 当前按 no-op 成功关闭 owner。
    pub fn commit(self) -> IOResult<()> {
        if let InnerTransaction::Writable(mut transaction, name) = self {
            //当前是写事务
            if let Err(e) = transaction.commit() {
                Err(Error::new(ErrorKind::Other,
                               format!("Commit inner transaction table failed, table: {:?}, reason: {:?}",
                                       name.as_str(),
                                       e)))
            } else {
                Ok(())
            }
        } else {
            //忽略其它事务的提交
            Ok(())
        }
    }

    /// 消费并 abort `Writable` redb 事务；其它 variant 当前按 no-op 成功关闭 owner。
    pub fn rollback(self) -> IOResult<()> {
        if let InnerTransaction::Writable(mut transaction, name) = self {
            //当前是写事务
            if let Err(e) = transaction.abort() {
                Err(Error::new(ErrorKind::Other,
                               format!("Rollback inner transaction failed, table: {:?}, reason: {:?}",
                                       name.as_str(),
                                       e)))
            } else {
                Ok(())
            }
        } else {
            //忽略其它事务的提交
            Ok(())
        }
    }

    /// 显式关闭 `OnlyRead/WriteConflict` 事务；写和 repair variant 当前按 no-op 成功。
    ///
    /// 正常 RAII drop 也会释放 redb 读事务；显式 close 只用于需要观察关闭错误的低层路径。
    pub fn close(self) -> IOResult<()> {
        let (transaction, name, mode) = match self {
            Self::OnlyRead(transaction, name) => (transaction, name, "OnlyRead"),
            Self::WriteConflict(transaction, name) => (transaction, name, "WriteConflict"),
            _ => return Ok(()),
        };
        transaction.close().map_err(|error| {
            shutdown::close_log("pi_db::redb_close", log::Level::Warn, format_args!(
                "redb::ReadTransaction::close status=failed mode={mode} table={:?} error={error} detail={error:?}", name.as_str()));
            Error::new(ErrorKind::Other, format!("Rollback inner transaction failed, table: {:?}, reason: {:?}",
                                                 name.as_str(), error))
        })
    }
}

/// 将已发布到共享 overlay 的事务批量写入 redb，成功后确认根 WAL 并清理旧 overlay。
///
/// 定时或容量入口允许重试尚未取出的队列；最后一次回写还须报告不能再次尝试的错误。`collecting` 的 Acquire/Release CAS 保证
/// 同一表同时最多一个 collector owner；竞争失败返回零统计，不代表 FIFO 为空。一个批次只用
/// 一个 redb 写事务，事务数、成功动作数和字节数作为观察统计返回。
///
/// 当前实现持有 `waits` 异步锁完成排队批次的同步 redb 写入和 commit，producer 会异步等待
/// 该锁而不会同步占住 worker；慢磁盘仍会增加入队延迟。redb commit 失败不发送 confirm，已
/// 取出的事务依赖保留的根 WAL 在恢复流程重放。单 Key redb 操作失败后继续并最终可能确认的
/// 偏离已单独归档为 FIND-DUR-002，本轮不在注释任务中修复。
async fn collect_waits<
    C: Clone + Send + 'static,
    Log: AsyncCommitLog<C = C, Cid = Guid>,
>(table: &BtreeOrderedTable<C, Log>, final_flush: bool)
    -> Result<(Duration, (usize, usize, usize)), (Duration, (usize, usize, usize))>
{
    // 与所有成功/错误出口的 Release store 配对，禁止定时和容量入口交叉处理同一 FIFO。
    if let Err(_) = table.0.collecting.compare_exchange(false,
                                                        true,
                                                        Ordering::Acquire,
                                                        Ordering::Relaxed) {
        //正在异步整理，则忽略本次异步整理
        return Ok((Instant::now().elapsed(), (0, 0, 0)));
    }

    //将有序B树表中等待写入redb的事务，写入redb
    let mut waits = VecDeque::new();
    let mut cache_keys = BTreeMap::new();
    let mut trs_len = 0;
    let mut keys_len = 0;
    let mut bytes_len = 0;

    let now = Instant::now();
    {
        // waits 的守卫（guard）固定本批顺序。begin_write 或 open_table 失败时，普通回写保留队列供重试。
        // 受管 B 树的最后一次回写遇到同一错误时取出整批，逐个记录事务和原因。
        // 已取出批次的后续写入失败由未确认的根前导日志（WAL）提供恢复输入。
        let mut locked = table
            .0
            .waits
            .lock()
            .await;

        let begin = table.0.inner.read().as_ref()
            .ok_or(redb::TransactionError::from(redb::StorageError::DatabaseClosed))
            .and_then(Database::begin_write);
        match begin {
            Err(e) => {
                //创建redb的写事务失败
                table
                    .0
                    .collecting
                    .store(false, Ordering::Release); //设置为已整理结束
                error!("Collect b-tree ordered table failed, table: {:?}, transactions: {}, keys: {}, bytes: {}, reason: {:?}",
                            table.name().as_str(),
                            trs_len,
                            keys_len,
                            bytes_len,
                            e);

                if let Some(owner) = table.0.managed.as_ref().filter(|_| final_flush) {
                    // 收尾已停止所有生产者。留下原日志与错误，队列中的事务不应再保活表。
                    let failed = mem::take(&mut *locked);
                    table.0.waits_size.store(0, Ordering::Relaxed);
                    drop(locked);
                    let source: Arc<dyn std::error::Error + Send + Sync> = Arc::new(e);
                    for (tr, _, _) in failed {
                        owner.report("开始 B 树表回写", table.name(), Some(table.0.path.clone()),
                                     tr.get_transaction_uid(), tr.get_commit_uid(), source.clone());
                    }
                }
                return Err((now.elapsed(), (trs_len, keys_len, bytes_len)));
            },
            Ok(mut transaction) => {
                //创建redb的写事务成功
                transaction.set_quick_repair(table.0.enable_accelerated_repair); //设置redb写事务是否打开快速修复
                let mut inner_table = match transaction.open_table(DEFAULT_TABLE_NAME) {
                    Err(e) => {
                        table
                            .0
                            .collecting
                            .store(false, Ordering::Release); //设置为已整理结束
                        error!("Collect b-tree ordered table failed, table: {:?}, transactions: {}, keys: {}, bytes: {}, reason: {:?}",
                            table.name().as_str(),
                            trs_len,
                            keys_len,
                            bytes_len,
                            e);

                        if let Some(owner) = table.0.managed.as_ref().filter(|_| final_flush) {
                            let failed = mem::take(&mut *locked);
                            table.0.waits_size.store(0, Ordering::Relaxed);
                            drop(locked);
                            let source: Arc<dyn std::error::Error + Send + Sync> = Arc::new(e);
                            for (tr, _, _) in failed {
                                owner.report("打开 B 树表数据", table.name(), Some(table.0.path.clone()),
                                             tr.get_transaction_uid(), tr.get_commit_uid(), source.clone());
                            }
                        }
                        return Err((now.elapsed(), (trs_len, keys_len, bytes_len)));
                    },
                    Ok(inner_table) => {
                       inner_table
                    },
                };

                // FIFO 顺序就是同一 redb 写事务内的动作顺序；若同 Key 在本批出现多次，
                // cache_keys 只保留最后一个事务 TID，与 redb 最终逻辑状态一致。
                while let Some((wait_tr, actions, confirm)) = locked.pop_front()
                {
                    let transaction_uid = wait_tr.get_transaction_uid();
                    for (key, actions) in actions.actions.iter() {
                        match actions {
                            KVActionLog::Write(None) | KVActionLog::DirtyWrite(None) => {
                                //统计删除了有序B树表中指定关键字的值
                                if let Err(e) = inner_table.remove(key) {
                                    // 当前实现偏离：单条删除失败后仍继续，批次随后可能提交并发送
                                    // Ok 成功信号。这不是最终/最佳语义，且不得被理解为确认器允许
                                    // Err；见 docs/REVIEW_FINDINGS.md#find-dur-002。
                                    error!("Delete key-value pair of redb table failed, table: {:?}, key: {:?}, reason: {:?}",
                                                table.name().as_str(),
                                                key,
                                                e);
                                    continue;
                                }

                                keys_len += 1;
                                bytes_len += key.len();
                            },
                            KVActionLog::Write(Some(value)) | KVActionLog::DirtyWrite(Some(value)) => {
                                //统计插入或更新了有序B树表中指定关键字的值
                                if let Err(e) = inner_table.insert(key, value) {
                                    // 当前实现偏离：单条写入失败后仍继续，批次随后可能提交并发送
                                    // Ok 成功信号。这不是最终/最佳语义，且不得被理解为确认器允许
                                    // Err；见 docs/REVIEW_FINDINGS.md#find-dur-002。
                                    error!("Upsert key-value pair of redb table failed, table: {:?}, key: {:?}, reason: {:?}",
                                                table.name().as_str(),
                                                key,
                                                e);
                                    continue;
                                }

                                keys_len += 1;
                                bytes_len += key.len() + value.len();
                            },
                            KVActionLog::Read => (), //忽略读操作
                        }

                        //记录需要在持久化提交成功后，可能从缓存中清理的关键字
                        cache_keys
                            .insert(key.clone(),
                                    transaction_uid.clone());
                    }

                    trs_len += 1;
                    waits.push_back((wait_tr, confirm));
                }
                drop(inner_table); //在持久化提交前必须关闭redb表

                if let Err(e) = transaction.commit() {
                    // redb 提交失败后有意不调用 confirm；根 WAL 保留，供重试或启动恢复。
                    // 详见 CONTRACT-CFM-001：docs/SEMANTIC_CONTRACTS.md#contract-confirm-success-only。
                    table
                        .0
                        .collecting
                        .store(false, Ordering::Release); //设置为已整理结束
                    error!("Collect b-tree ordered table failed, table: {:?}, transactions: {}, keys: {}, bytes: {}, reason: {:?}",
                                table.name().as_str(),
                                trs_len,
                                keys_len,
                                bytes_len,
                                e);

                    if let Some(owner) = table.0.managed.as_ref() {
                        let source: Arc<dyn std::error::Error + Send + Sync> = Arc::new(e);
                        for (tr, _) in waits.iter() {
                            owner.report("提交 B 树表文件", table.name(), Some(table.0.path.clone()),
                                         tr.get_transaction_uid(), tr.get_commit_uid(), source.clone());
                        }
                    }
                    return Err((now.elapsed(), (trs_len, keys_len, bytes_len)));
                }
            },
        }
    }

    // 已离开 waits 和 redb transaction 临界区。redb 事务提交成功后才发送 Ok 成功信号；
    // 有/无 notifier 只改变事件报告，不改变协议。事件发送可能异步等待，但此时数据已稳定，
    // 不会回滚 redb；confirm 自身返回错误只记录/上报，不能伪造另一种持久化结果。
    if let Some(notifier) = table.0.notifier.as_ref() {
        //指定了监听器
        for (wait_tr, confirm) in waits {
            if let Err(e) = confirm(wait_tr.get_transaction_uid().unwrap(),
                                    wait_tr.get_commit_uid().unwrap(),
                                    Ok(())) {
                notifier.send(KVDBEvent::CommitFailed(wait_tr.get_source(),
                                                      wait_tr.0.table.name(),
                                                      KVDBTableType::BtreeOrdTab,
                                                      wait_tr.get_transaction_uid().unwrap(),
                                                      wait_tr.get_commit_uid().unwrap()))
                    .await;
                error!("Commit b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, prepare_uid: {:?}, reason: {:?}",
                    wait_tr.0.table.name().as_str(),
                    wait_tr.0.source,
                    wait_tr.get_transaction_uid(),
                    wait_tr.get_prepare_uid(),
                    e);
            } else {
                notifier.send(KVDBEvent::ConfirmCommited(wait_tr.get_source(),
                                                         wait_tr.0.table.name(),
                                                         KVDBTableType::BtreeOrdTab,
                                                         wait_tr.get_transaction_uid().unwrap(),
                                                         wait_tr.get_commit_uid().unwrap()))
                    .await;
            }
        }
    } else {
        //未指定监听器
        for (wait_tr, confirm) in waits {
            if let Err(e) = confirm(wait_tr.get_transaction_uid().unwrap(),
                                    wait_tr.get_commit_uid().unwrap(),
                                    Ok(())) {
                error!("Commit b-tree ordered table failed, table: {:?}, source: {:?}, transaction_uid: {:?}, prepare_uid: {:?}, reason: {:?}",
                    wait_tr.0.table.name().as_str(),
                    wait_tr.0.source,
                    wait_tr.get_transaction_uid(),
                    wait_tr.get_prepare_uid(),
                    e);
            }
        }
    }
    table.0.collecting.store(false, Ordering::Release); //设置为已整理结束

    // 先释放 collector owner，再清理已经持久化的 overlay。并发新 commit 会改写 cache_flags；
    // delete_cache 只删除 TID 仍匹配的项，因此旧批次不会清掉新 value/tombstone。确认先于清理
    // 不影响逻辑读：两层此时表示相同最终值，overlay 只是暂时多占内存。
    let clean_cache_transaction = table.transaction(Atom::from("Collect_waits_cache"),
                      false,
                      false,
                      5000,
                      5000);
    clean_cache_transaction
        .delete_cache(cache_keys.into_iter().collect());

    Ok((now.elapsed(), (trs_len, keys_len, bytes_len)))
}

#[cfg(test)]
mod iterator_read_transaction_tests {
    //! Btree 内部局部不变量、compact 重试和 redb `ReadTransaction` 生命周期测试。
    //!
    //! 测试直接构造表内部对象并使用真实 redb、runtime、文件系统和生产事务类型，但不启动永久
    //! collector。局部测试只证明 adapter、overlay、逐 Key 基线、prepared、合并流、repair 和
    //! cache flag 等模块内事实；根 manager、根 WAL、异步确认、崩溃恢复和生产并发仍由独立真实
    //! target 证明。redb 在活动读事务存在时明确拒绝 compact，该错误用于资源存活硬门禁。

    use std::{
        fs,
        path::{Path, PathBuf},
        process,
        sync::atomic::{AtomicBool, AtomicUsize},
        time::{SystemTime, UNIX_EPOCH},
    };

    use futures::{executor::block_on, StreamExt};
    use pi_async_rt::rt::multi_thread::MultiTaskRuntimeBuilder;
    use pi_bon::{Encode, WriteBuffer};
    use pi_store::commit_logger::CommitLogger;
    use redb::CompactionError;

    use super::*;

    type TestTable = BtreeOrderedTable<usize, CommitLogger>;

    struct TempRoot(PathBuf);

    impl TempRoot {
        fn new() -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time must be after UNIX_EPOCH")
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "pi_db_btree_read_guard_{}_{}",
                process::id(),
                nanos
            ));
            fs::create_dir_all(&path).expect("temporary Btree directory must be created");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn bon_usize(value: usize) -> Binary {
        let mut buffer = WriteBuffer::new();
        value.encode(&mut buffer);
        Binary::new(buffer.bytes)
    }

    fn assert_binary(actual: Option<Binary>, expected: Option<&Binary>, label: &str) {
        match (actual, expected) {
            (Some(actual), Some(expected)) => {
                assert_eq!(actual.as_ref(), expected.as_ref(), "{label}: value mismatch");
            },
            (None, None) => (),
            (actual, expected) => {
                panic!("{label}: presence mismatch, actual: {}, expected: {}",
                       actual.is_some(),
                       expected.is_some());
            },
        }
    }

    fn seed_redb(table: &TestTable, entries: &[(Binary, Binary)]) {
        let inner = table.0.inner.read();
        let transaction = inner.as_ref().unwrap()
            .begin_write()
            .expect("Btree local redb write transaction must open");
        {
            let mut inner_table = transaction
                .open_table(DEFAULT_TABLE_NAME)
                .expect("Btree local redb table must open");
            for (key, value) in entries {
                inner_table
                    .insert(key.clone(), value.clone())
                    .expect("Btree local redb seed insert must succeed");
            }
        }
        transaction
            .commit()
            .expect("Btree local redb seed transaction must commit");
    }

    fn build_table(root: &TempRoot) -> TestTable {
        let path = root.path().join(DEFAULT_TABLE_FILE_NAME);
        let database = TableBuilder::new()
            .create(path.clone())
            .expect("test redb database must open");
        let rt = MultiTaskRuntimeBuilder::default()
            .init_worker_size(2)
            .build();
        BtreeOrderedTable(Arc::new(InnerBtreeOrderedTable {
            managed: None,
            name: Atom::from("iterator_read_guard"),
            path,
            inner: Arc::new(RwLock::new(Some(database))),
            cache: Mutex::new(OrdMap::new(None)),
            cache_flags: Mutex::new(XHashMap::default()),
            prepare: Mutex::new(XHashMap::default()),
            rt,
            enable_compact: AtomicBool::new(false),
            waits: AsyncMutex::new(VecDeque::new()),
            waits_size: AtomicUsize::new(0),
            waits_limit: 1024 * 1024,
            wait_timeout: 60_000,
            collecting: AtomicBool::new(false),
            notifier: None,
            enable_accelerated_repair: false,
        }))
    }

    #[test]
    fn test_engine_close_keeps_only_the_open_file_until_explicit_close() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let key = bon_usize(7);
        let value = bon_usize(19);
        seed_redb(&table, &[(key.clone(), value.clone())]);
        let path = table.0.path.clone();
        let table_ref = Arc::downgrade(&table.0);
        let close = table.engine_close();
        drop(table);
        assert!(table_ref.upgrade().is_none(), "仅为关闭文件，不应保活整张表和缓存");
        assert!(matches!(Database::open(&path), Err(DatabaseError::DatabaseAlreadyOpen)));
        close().expect("应能显式关闭已打开的文件");
        let db = Database::open(&path).expect("关闭成功后应能直接独立打开原文件");
        let read = db.begin_read().unwrap();
        let rows = read.open_table(DEFAULT_TABLE_NAME).unwrap();
        assert_eq!(rows.get(&key).unwrap().unwrap().value().as_ref(), value.as_ref());
    }

    /// 文件尚未开始写入即失败时，普通回写保留队列供重试；最后回写保留日志和身份并释放队列。
    #[test]
    fn test_btree_final_flush_releases_failed_batch() {
        use pi_store::commit_logger::CommitLoggerBuilder;
        use crate::recorded_log::{RecordedLogArchive, RecordedLogLimits, load_recorded_transaction, visit_recorded_log_locations};
        let _clock = pi_async_rt::rt::startup_global_time_loop(1);
        for wrong_type in [false, true] {
            let directory = TempRoot::new();
            let mut table = build_table(&directory);
            let owner = CloseControl::new();
            Arc::get_mut(&mut table.0).unwrap().managed = Some(ManagedTable::new(&owner));
            let weak = Arc::downgrade(&table.0);
            let name = table.name();
            let rt = table.0.rt.clone();
            let worker = rt.clone();
            let log_path = directory.path().join("wal");
            let (tx, rx) = std::sync::mpsc::channel();
            rt.spawn(async move {
                let logger = CommitLoggerBuilder::new(worker.clone(), log_path).build().await.unwrap();
                owner.test_running();
                for n in [1usize, 2] {
                    let tr = table.transaction(Atom::from("final batch"), true, true, 5000, 5000);
                    let tid = Guid(n as u128);
                    let cid = Guid(100 + n as u128);
                    tr.set_transaction_uid(tid.clone());
                    tr.set_commit_uid(cid.clone());
                    tr.upsert(bon_usize(n), bon_usize(n + 10)).await.unwrap();
                    let mut bytes = tid.0.to_le_bytes().to_vec();
                    bytes.extend(tr.prepare().await.unwrap().unwrap());
                    let record = logger.append(cid.clone(), bytes).await.unwrap();
                    logger.flush(record).await.unwrap();
                    tr.commit(KVDBCommitConfirm::new(worker.clone(), logger.clone(), tid, Some(cid), 1)).await.unwrap();
                }
                owner.test_request();
                owner.test_work_drained().await;
                assert_eq!(table.0.waits.lock().await.len(), 2);
                if wrong_type {
                    let write = table.0.inner.read().as_ref().unwrap().begin_write().unwrap();
                    write.delete_table(DEFAULT_TABLE_NAME).unwrap();
                    write.open_table(TableDefinition::<u64, u64>::new("$default")).unwrap().insert(1, 17).unwrap();
                    write.commit().unwrap();
                } else {
                    let file = table.0.inner.write().take().unwrap();
                    file.close().unwrap();
                }
                assert!(collect_waits(&table, false).await.is_err());
                assert_eq!(table.0.waits.lock().await.len(), 2);
                assert!(collect_waits(&table, true).await.is_err());
                let remaining = table.0.waits.lock().await.len();
                let bytes = table.0.waits_size.load(Ordering::Relaxed);
                owner.test_publish();
                let crate::db::CloseStatus::Failed(error) = owner.status() else { panic!("应保留真实文件错误"); };
                let causes = error.causes();
                assert_eq!(causes.len(), 2);
                for (cause, n) in causes.iter().zip([1u128, 2]) {
                    assert_eq!(cause.transaction_id, Some(Guid(n)));
                    assert_eq!(cause.commit_id, Some(Guid(100 + n)));
                    assert_eq!(cause.path.as_deref(), table.path());
                    if wrong_type {
                        assert!(cause.source.downcast_ref::<redb::TableError>().is_some());
                    } else {
                        assert!(cause.source.downcast_ref::<redb::TransactionError>().is_some());
                    }
                    assert!(logger.check_point_of(Guid(100 + n)).await.is_some());
                }
                assert_eq!(logger.confirm_total_count(), 0);
                assert_eq!(logger.waiting_confirm_count().await, 2);
                drop(table);
                tx.send((remaining, bytes, weak.upgrade().is_some())).unwrap();
            }).unwrap();
            assert_eq!(rx.recv_timeout(Duration::from_secs(15)).unwrap(), (0, 0, false),
                       "最后一批必须释放文件与表的所有权，并保留两笔未确认日志");
            let archive = RecordedLogArchive { instance_id: [2; 16], root: directory.path().join("wal") };
            let limits = RecordedLogLimits::default();
            let mut records = BTreeMap::new();
            for entry in fs::read_dir(&archive.root).unwrap() {
                let file = PathBuf::from(entry.unwrap().file_name());
                visit_recorded_log_locations(&archive, &file, limits, |location| {
                    let record = load_recorded_transaction(&archive, &location, limits)?;
                    assert_eq!(record.writes.len(), 1);
                    let write = record.writes.into_iter().next().unwrap();
                    assert_eq!(write.table, name);
                    assert!(records.insert((record.tid, record.cid), (write.key, write.value)).is_none());
                    Ok(())
                }).unwrap();
            }
            let expected = [1usize, 2].map(|n| ((n as u128, 100 + n as u128),
                (bon_usize(n).as_ref().to_vec(), Some(bon_usize(n + 10).as_ref().to_vec()))));
            assert_eq!(records, expected.into_iter().collect());
        }
    }

    fn assert_read_transaction_active(table: &TestTable, label: &str) {
        let error = match table.0.inner.write().as_mut().unwrap().compact(CompactionMode::Balanced) {
            Ok(_) => panic!("{label}: compact unexpectedly ignored active read"),
            Err(error) => error,
        };
        assert!(
            matches!(error, CompactionError::TransactionInProgress),
            "{label}: expected TransactionInProgress, observed {error:?}"
        );
    }

    /// 独立构造器保留目录和原始系统错误，受管构造器仍能通过结果传播同一错误。
    #[test]
    fn standalone_open_directory_error_retains_path_and_os_error() {
        use futures::FutureExt;
        let root = TempRoot::new();
        let parent = root.0.join("ordinary-file");
        fs::write(&parent, b"occupied").unwrap();
        let bad_directory = parent.join("subdirectory");
        let native = fs::create_dir_all(&bad_directory).unwrap_err();
        let rt = MultiTaskRuntimeBuilder::default().init_worker_size(1).build();
        let worker = rt.clone();
        let (send, received) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let open = TestTable::new(worker, bad_directory.clone(), Atom::from("diagnostic-table"), 0,
                false, 1024, 60000, false, None);
            let payload = std::panic::AssertUnwindSafe(open).catch_unwind().await.err().expect("目录错误");
            let message = shutdown::panic_error(payload).to_string();
            send.send((message, bad_directory)).unwrap();
        }).unwrap();
        let (message, path) = received.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(message.contains(&format!("{path:?}")) && message.contains(&format!("{native:?}")), "{message}");
    }

    /// 在引擎返回边界保留两个原生写事务，取得真实关闭错误，并验证夹在中间的文件也已关闭。
    #[test]
    fn test_engine_close_checks_every_instance_and_preserves_native_errors() {
        // 日志门面（log facade）是进程全局的，本案例独占子进程，不改变其它测试的过滤级别。
        const CHILD: &str = "PI_DB_TEST_REDB_CLOSE_WARN";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tables::b_tree_ord_table::iterator_read_transaction_tests::test_engine_close_checks_every_instance_and_preserves_native_errors"])
                .env(CHILD, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        struct Capture(std::sync::mpsc::Sender<(log::Level, String)>);
        impl log::Log for Capture {
            fn enabled(&self, meta: &log::Metadata<'_>) -> bool { meta.target() == "pi_db::redb_close" }
            fn log(&self, record: &log::Record<'_>) {
                if self.enabled(record.metadata()) {
                    self.0.send((record.level(), record.args().to_string())).unwrap();
                }
            }
            fn flush(&self) {}
        }
        static CAPTURE: std::sync::OnceLock<Capture> = std::sync::OnceLock::new();
        let (send, records) = std::sync::mpsc::channel();
        log::set_logger(CAPTURE.get_or_init(|| Capture(send))).unwrap();
        log::set_max_level(log::LevelFilter::Trace);
        let control = CloseControl::new();
        let roots = [TempRoot::new(), TempRoot::new(), TempRoot::new()];
        let mut tables = roots.each_ref().map(build_table);
        for table in &mut tables { Arc::get_mut(&mut table.0).unwrap().managed = Some(ManagedTable::new(&control)); }
        seed_redb(&tables[1], &[(bon_usize(7), bon_usize(19))]);
        for mode in ["OnlyRead", "WriteConflict"] {
            let transaction = tables[1].begin_read().unwrap();
            let opened = transaction.open_table(DEFAULT_TABLE_NAME).unwrap();
            let table = tables[1].name();
            let snapshot = if mode == "OnlyRead" { InnerTransaction::OnlyRead(transaction, table.clone()) }
                else { InnerTransaction::WriteConflict(transaction, table.clone()) };
            let error = snapshot.close().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Other);
            assert_eq!(error.to_string(), format!("Rollback inner transaction failed, table: {:?}, reason: ReadTransactionStillInUse(ReadTransaction)", table.as_str()));
            drop(opened);
            let (level, warning) = records.try_recv().expect("每个读快照关闭错误须立即给出警告");
            assert_eq!(level, log::Level::Warn);
            assert!(["redb::ReadTransaction::close", mode, table.as_str(), "ReadTransactionStillInUse"].iter()
                .all(|field| warning.contains(field)), "{warning}");
        }
        let a = tables[0].held_native_writer();
        let b = tables[2].held_native_writer();
        control.test_running(); control.test_request();
        let hold = tables[0].0.inner.read();
        let files = tables.iter().map(|table| table.engine_close()).collect();
        let first = thread::scope(|scope| {
            let control = control.clone();
            let finish = scope.spawn(move || control.test_close_engines(files));
            let first = records.recv_timeout(Duration::from_secs(3)).expect("等待引擎写锁时就须看见开始记录");
            assert!(records.try_recv().is_err());
            drop(hold);
            finish.join().unwrap();
            first
        });
        control.test_publish();
        let crate::db::CloseStatus::Failed(error) = control.status() else { panic!("两项原生关闭失败必须汇总"); };
        assert_eq!(error.causes().len(), 2);
        for (cause, index) in error.causes().iter().zip([0, 2]) {
            assert_eq!(cause.table, Some(tables[index].name()));
            assert_eq!(cause.path.as_deref(), tables[index].path());
            assert_eq!(cause.engine_id, tables[index].0.managed.as_ref().map(|m| m.id));
            assert!(matches!(cause.source.downcast_ref::<DatabaseError>(), Some(DatabaseError::TransactionInProgress)));
        }
        let rows: Vec<_> = std::iter::once(first).chain(records.try_iter()).collect();
        assert_eq!(rows.len(), 6, "每个文件一条开始和一条结果");
        for (index, pair) in rows.chunks_exact(2).enumerate() {
            let table = &tables[index];
            let error = error.causes().iter().find(|cause| cause.path.as_deref() == table.path());
            let started = pair[0].1.split_whitespace().find(|part| part.starts_with("started_unix_ms=")).unwrap();
            started["started_unix_ms=".len()..].parse::<i128>().unwrap();
            assert_eq!(pair[0].0, log::Level::Info);
            assert!(pair[0].1.contains("status=closing"));
            for (_, message) in pair {
                for field in ["redb::Database::close".to_owned(), "显式关闭 B 树引擎".to_owned(),
                    table.name().as_str().to_owned(), format!("{:?}", table.0.path), started.to_owned(),
                    format!("engine_id={:?}", table.0.managed.as_ref().map(|m| m.id))] {
                    assert!(message.contains(&field), "缺少 {field:?}，实际日志为 {message:?}");
                }
            }
            let elapsed = pair[1].1.split_whitespace().find_map(|part| part.strip_prefix("elapsed_us=")).unwrap();
            elapsed.parse::<u128>().unwrap();
            if let Some(cause) = error {
                assert_eq!(pair[1].0, log::Level::Warn);
                for field in ["status=failed", "TransactionInProgress", cause.source.to_string().as_str()] {
                    assert!(pair[1].1.contains(field), "{}", pair[1].1);
                }
            } else {
                assert_eq!(pair[1].0, log::Level::Info);
                assert!(pair[1].1.contains("status=closed"));
            }
        }
        assert_ne!(error.causes()[0].engine_id, error.causes()[1].engine_id);
        Database::open(&tables[1].0.path).unwrap().close().unwrap();
        for table in &tables { assert!(table.0.inner.read().is_none()); }
        drop((a, b));
    }

    fn assert_read_transaction_released(table: &TestTable, label: &str) {
        table
            .0
            .inner
            .write()
            .as_mut().unwrap()
            .compact(CompactionMode::Balanced)
            .unwrap_or_else(|error| panic!("{label}: read transaction remained active: {error:?}"));
    }

    /// redb adapter、表能力、叶节点身份、状态和 persistence 提升必须保持单义。
    #[test]
    fn test_btree_adapter_metadata_leaf_identity_and_qos_contract() {
        let encoded = bon_usize(17);
        let decoded = <Binary as Value>::from_bytes(encoded.as_ref());
        assert_eq!(decoded.as_ref(), encoded.as_ref());
        assert_eq!(<Binary as Value>::as_bytes(&decoded).as_ref(), encoded.as_ref());
        assert_eq!(<Binary as Value>::fixed_width(), None);
        assert_eq!(<Binary as Key>::compare(bon_usize(1).as_ref(), bon_usize(2).as_ref()),
                   std::cmp::Ordering::Less);
        assert_eq!(<Binary as Key>::compare(encoded.as_ref(), encoded.as_ref()),
                   std::cmp::Ordering::Equal);

        let root = TempRoot::new();
        let table = build_table(&root);
        let expected_path = root.path().join(DEFAULT_TABLE_FILE_NAME);
        assert_eq!(table.name().as_str(), "iterator_read_guard");
        assert_eq!(table.path(), Some(expected_path.as_path()));
        assert!(table.is_persistent());
        assert!(table.is_ordered());
        assert_eq!(table.len(), 0);
        assert_eq!(table.size(), 0);

        let transaction = table.transaction(Atom::from("Btree local identity source"),
                                            true,
                                            false,
                                            1_234,
                                            5_678);
        assert!(transaction.is_writable());
        assert!(!transaction.is_concurrent_prepare());
        assert!(!transaction.is_concurrent_commit());
        assert!(!transaction.is_concurrent_rollback());
        assert!(transaction.is_enable_inherit_uid());
        assert_eq!(transaction.get_source().as_str(), "Btree local identity source");
        assert_eq!(transaction.get_prepare_timeout(), 1_234);
        assert_eq!(transaction.get_commit_timeout(), 5_678);
        assert_eq!(transaction.get_status(), Transaction2PcStatus::Start);
        assert!(transaction.is_unit());
        assert!(!transaction.is_sequence());
        assert!(!transaction.is_tree());
        assert!(transaction.prev_item().is_none());
        assert!(transaction.next_item().is_none());
        assert_eq!(transaction.children_len(), 0);
        assert_eq!(transaction.to_children().count(), 0);
        assert_eq!(transaction.qos(), TableTrQos::ThreadSafe);
        assert!(block_on(transaction.init()).is_ok());

        let tid = Guid(101);
        let cid = Guid(102);
        transaction.set_transaction_uid(tid.clone());
        transaction.set_commit_uid(cid.clone());
        transaction.set_prepare_uid(Guid(103));
        assert_eq!(transaction.get_transaction_uid(), Some(tid));
        assert_eq!(transaction.get_commit_uid(), Some(cid));
        assert!(transaction.get_prepare_uid().is_none());
        transaction.set_status(Transaction2PcStatus::Actioning);
        assert_eq!(transaction.get_status(), Transaction2PcStatus::Actioning);
        transaction.require_persistence();
        transaction.require_persistence();
        assert!(transaction.is_require_persistence());
        assert_eq!(transaction.qos(), TableTrQos::Safe);

        let read_only = table.transaction(Atom::from("Btree local read only"),
                                          false,
                                          true,
                                          7,
                                          9);
        assert!(matches!(block_on(read_only.prepare()), Ok(None)));
        assert!(table.0.prepare.lock().is_empty());
    }

    /// 动作只修改私有 overlay，同 Key 后写保留首次基线，创建后的流固定双层快照。
    #[test]
    fn test_btree_private_overlay_final_action_and_snapshot_contract() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let private_key = bon_usize(10);
        let disk_key = bon_usize(20);
        let first_value = bon_usize(1010);
        let final_value = bon_usize(1011);
        let disk_value = bon_usize(1020);
        seed_redb(&table, &[(disk_key.clone(), disk_value.clone())]);

        let transaction = table.transaction(Atom::from("Btree local actions source"),
                                            true,
                                            true,
                                            100,
                                            200);
        block_on(transaction.upsert(private_key.clone(), first_value.clone()))
            .expect("first private Btree upsert must succeed");
        let snapshot = transaction.values(None, false);
        block_on(transaction.upsert(private_key.clone(), final_value.clone()))
            .expect("final private Btree upsert must succeed");
        let removed = block_on(transaction.delete(disk_key.clone()))
            .expect("private Btree redb delete must succeed");
        assert_binary(removed, Some(&disk_value), "Btree delete must expose redb old value");

        assert_binary(block_on(transaction.query(private_key.clone())),
                      Some(&final_value),
                      "transaction must observe final private Btree upsert");
        assert_binary(block_on(transaction.query(disk_key.clone())),
                      None,
                      "transaction tombstone must hide redb old value");
        assert_binary(table.query_committed(&private_key)
                           .expect("shared private-key probe must succeed"),
                      None,
                      "uncommitted Btree upsert must not reach shared overlay");
        assert_binary(table.query_committed(&disk_key)
                           .expect("shared disk-key probe must succeed"),
                      Some(&disk_value),
                      "uncommitted Btree delete must not reach redb or shared overlay");

        let snapshot_entries = block_on(snapshot.collect::<Vec<_>>());
        assert_eq!(snapshot_entries,
                   vec![(private_key.clone(), first_value.clone()),
                        (disk_key.clone(), disk_value.clone())]);
        assert!(transaction.0.cache_ref.lock().get(&private_key).is_none());
        assert!(matches!(transaction.0.cache_mut.lock().get(&disk_key), Some(None)));

        let key_states = transaction.0.key_states.lock();
        let private_state = key_states
            .get(&private_key)
            .expect("private Btree upsert state must exist");
        assert!(matches!(&private_state.action,
                         KVActionLog::Write(Some(value))
                         if value.as_ref() == final_value.as_ref()));
        assert!(matches!(&private_state.baseline, BtreeKeyBaseline::OverlayMissing));
        let disk_state = key_states
            .get(&disk_key)
            .expect("private Btree delete state must exist");
        assert!(matches!(&disk_state.action, KVActionLog::Write(None)));
        assert!(matches!(&disk_state.baseline,
                         BtreeKeyBaseline::Known(Some(value))
                         if value.as_ref() == disk_value.as_ref()));
    }

    /// redb 点读建立独立 Known 基线，blind write 保持 OverlayMissing，逻辑判等兼容新 allocation。
    #[test]
    fn test_btree_redb_baseline_and_state_equality_contract() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let disk_key = bon_usize(30);
        let missing_key = bon_usize(31);
        let blind_key = bon_usize(32);
        let disk_value = bon_usize(1030);
        seed_redb(&table, &[(disk_key.clone(), disk_value.clone())]);

        let equal_allocation = Binary::new(disk_value.as_ref().to_vec());
        let different_value = bon_usize(1031);
        assert!(btree_baseline_state_equal(Some(&disk_value), Some(&disk_value)));
        assert!(!Binary::binary_equal(&disk_value, &equal_allocation));
        assert!(btree_baseline_state_equal(Some(&disk_value), Some(&equal_allocation)));
        assert!(!btree_baseline_state_equal(Some(&disk_value), Some(&different_value)));
        assert!(btree_baseline_state_equal(None, None));
        assert!(!btree_baseline_state_equal(Some(&disk_value), None));

        // 两个低层只读分支都必须在表析构前复制值，关闭读事务后所得 Binary 继续有效。
        let read = table.begin_read().expect("ordinary read must start");
        let conflict = table.begin_read().expect("conflict snapshot must start");
        for inner in [InnerTransaction::OnlyRead(read, table.name()),
                      InnerTransaction::WriteConflict(conflict, table.name())] {
            let owned = inner.query(&disk_key);
            assert!(inner.query(&missing_key).is_none());
            inner.close().expect("inner point queries must release their table and guard");
            assert_binary(owned, Some(&disk_value), "low-level read must own its result bytes");
        }

        let transaction = table.transaction(Atom::from("Btree local baseline source"),
                                            true,
                                            true,
                                            300,
                                            400);
        assert_binary(block_on(transaction.query(disk_key.clone())),
                      Some(&disk_value),
                      "redb query must return the stable value");
        assert_binary(block_on(transaction.query(missing_key.clone())),
                      None,
                      "redb query must preserve a confirmed missing state");
        block_on(transaction.upsert(blind_key.clone(), bon_usize(1032)))
            .expect("blind Btree upsert must succeed locally");

        assert!(transaction.0.cache_ref.lock().get(&disk_key).is_none());
        assert!(transaction.0.cache_mut.lock().get(&disk_key).is_none());
        let states = transaction.0.key_states.lock();
        assert!(matches!(&states.get(&disk_key)
                              .expect("redb value baseline must exist")
                              .baseline,
                         BtreeKeyBaseline::Known(Some(value))
                         if value.as_ref() == disk_value.as_ref()));
        assert!(matches!(&states.get(&missing_key)
                              .expect("redb missing baseline must exist")
                              .baseline,
                         BtreeKeyBaseline::Known(None)));
        assert!(matches!(&states.get(&blind_key)
                              .expect("blind Btree baseline must exist")
                              .baseline,
                         BtreeKeyBaseline::OverlayMissing));
    }

    /// 同一物理文件正在写者实例下打开时，第二次生产打开须退回 `None`，原实例仍能读取。
    #[test]
    fn test_btree_second_open_respects_exclusive_database_file() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let key = bon_usize(11);
        let value = bon_usize(21);
        seed_redb(&table, &[(key.clone(), value.clone())]);

        let duplicate = block_on(TestTable::try_new(table.0.rt.clone(),
                                                   root.path(),
                                                   table.name(),
                                                   DEFAULT_CACHE_SIZE,
                                                   false,
                                                   1024 * 1024,
                                                   60_000,
                                                   false,
                                                   None));
        assert!(duplicate.is_none(), "a second instance must not share the live Btree file");
        assert_binary(table.query_committed(&key).expect("the first instance must remain readable"),
                      Some(&value), "the first instance must retain its stored value");

        let path = table.path().expect("Btree file must exist").to_path_buf();
        drop(table);
        let reopened = Database::open(path).expect("the original instance must release its file lock");
        let read = reopened.begin_read().expect("the reopened Btree must allow reads");
        let disk = read.open_table(DEFAULT_TABLE_NAME).expect("the reopened Btree table must exist");
        let stored = disk.get(&key).expect("the stored key must be readable");
        assert_binary(stored.map(|guard| guard.value()), Some(&value), "the reopened file must retain its value");
    }

    /// 生产打开入口拒绝已经提交的 v2 文件，文件字节在失败后仍须完整。
    #[test]
    fn test_btree_open_rejects_v2_file_without_modifying_it() {
        let root = TempRoot::new();
        let path = root.path().join(DEFAULT_TABLE_FILE_NAME);
        let legacy = redb_v2::Database::create(&path).expect("create a legacy v2 database");
        let write = legacy.begin_write().expect("begin a v2 write transaction");
        let definition = redb_v2::TableDefinition::<&[u8], &[u8]>::new("$default");
        let (key, value) = (bon_usize(5), bon_usize(11));
        {
            let mut disk = write.open_table(definition).expect("open the v2 table");
            disk.insert(key.as_ref(), value.as_ref()).expect("write real v2 data");
        }
        write.commit().expect("commit real v2 data");
        drop(legacy);
        let original = fs::read(&path).expect("capture the closed legacy file");

        let rt = MultiTaskRuntimeBuilder::default().init_worker_size(2).build();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            block_on(TestTable::try_new(rt,
                                        root.path(),
                                        Atom::from("legacy Btree format"),
                                        DEFAULT_CACHE_SIZE,
                                        false,
                                        1024 * 1024,
                                        60_000,
                                        false,
                                        None))
        }));
        let Err(error) = result else {
            panic!("a populated v2 file must not open as a redb 5 table");
        };
        let reason = error.downcast_ref::<String>().expect("open must report its redb error");
        assert!(reason.contains("UpgradeRequired(2)"), "unexpected error: {reason}");
        assert_eq!(fs::read(&path).expect("legacy file must still exist"), original);
    }

    /// 实际 redb 表类型不匹配时，版本化点读须返回错误，普通点读和删除须保留各自的降级合同。
    ///
    /// 错误表定义仅用于验证适配层的错误分类。调用真实读、删和迭代入口后，检查基线、墓碑
    /// 及底层表内数据，避免把无法判定的磁盘旧值当作已确认缺席。
    #[test]
    fn test_btree_read_error_projection_keeps_overlay_and_baseline_contract() {
        const WRONG_TYPE: TableDefinition<u64, u64> = TableDefinition::new("$default");

        let root = TempRoot::new();
        let table = build_table(&root);
        let write = table.0.inner.read().as_ref().unwrap().begin_write().expect("fixture write must start");
        {
            let mut wrong = write.open_table(WRONG_TYPE).expect("fixture schema must open");
            wrong.insert(1, 17).expect("fixture row must be written");
        }
        write.commit().expect("fixture schema must be committed");

        let read_key = bon_usize(1);
        let delete_key = bon_usize(2);
        let overlay_key = bon_usize(3);
        let overlay_value = bon_usize(19);
        let error = table.query_committed(&read_key)
            .expect_err("type mismatch must not be treated as an empty table");
        assert_eq!(error.kind(), ErrorKind::Other);
        let reason = error.to_string();
        assert!(reason.contains("stage: open_table") && reason.contains("TableTypeMismatch"),
                "read must preserve the redb failure stage and reason: {reason}");

        let transaction = table.transaction(Atom::from("Btree local type mismatch"),
                                            true,
                                            false,
                                            500,
                                            500);
        assert_binary(block_on(transaction.query(read_key.clone())),
                      None, "ordinary query has no redb error channel");
        assert_binary(block_on(transaction.delete(delete_key.clone()))
                          .expect("delete must retain its recoverable degradation"),
                      None, "delete cannot establish a disk old value");
        assert!(matches!(transaction.0.cache_mut.lock().get(&delete_key), Some(None)));
        assert!(transaction.0.cache_ref.lock().get(&delete_key).is_none());
        {
            let states = transaction.0.key_states.lock();
            let read = states.get(&read_key).expect("ordinary read must record its baseline");
            assert!(matches!(read.action, KVActionLog::Read));
            assert!(matches!(read.baseline, BtreeKeyBaseline::OverlayMissing));
            let delete = states.get(&delete_key).expect("delete must record its action");
            assert!(matches!(delete.action, KVActionLog::Write(None)));
            assert!(matches!(delete.baseline, BtreeKeyBaseline::OverlayMissing));
        }

        block_on(transaction.upsert(overlay_key.clone(), overlay_value.clone()))
            .expect("local overlay must accept a write");
        let values = block_on(transaction.values(Some(overlay_key.clone()), true).collect::<Vec<_>>());
        assert_eq!(values.len(), 1);
        assert_eq!(values[0].0.as_ref(), overlay_key.as_ref());
        assert_eq!(values[0].1.as_ref(), overlay_value.as_ref());

        let read = table.begin_read().expect("fixture read must still start");
        let wrong = read.open_table(WRONG_TYPE).expect("fixture schema must be intact");
        assert_eq!(wrong.len().expect("fixture row count"), 1);
        assert_eq!(wrong.get(1).expect("fixture row must be readable").unwrap().value(), 17);
    }

    /// prepare 只编码最终写并转移 KeyState；同 Key prepared 冲突必须原子拒绝并可 rollback。
    #[test]
    fn test_btree_prepare_wal_conflict_ownership_and_rollback_contract() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let upsert_key = bon_usize(40);
        let delete_key = bon_usize(41);
        let read_key = bon_usize(42);
        let old_value = bon_usize(1041);
        let new_value = bon_usize(1040);
        seed_redb(&table, &[(delete_key.clone(), old_value.clone())]);

        let transaction = table.transaction(Atom::from("Btree local prepare source"),
                                            true,
                                            true,
                                            500,
                                            600);
        let tid = Guid(201);
        transaction.set_transaction_uid(tid.clone());
        block_on(transaction.upsert(upsert_key.clone(), new_value.clone()))
            .expect("private Btree upsert before prepare must succeed");
        assert_binary(block_on(transaction.delete(delete_key.clone()))
                          .expect("private Btree delete before prepare must succeed"),
                      Some(&old_value),
                      "Btree prepare fixture must capture the redb old value");
        assert!(block_on(transaction.query(read_key.clone())).is_none());

        let output = block_on(transaction.prepare_conflicts())
            .expect("Btree prepare must succeed")
            .expect("persistent Btree writes must produce a WAL fragment");
        let (table_name, write_count, offset) =
            <TestTable as KVTable>::get_init_table_prepare_output(&output, 0);
        let (writes, end) =
            <TestTable as KVTable>::get_all_key_value_from_table_prepare_output(
                &output,
                &table_name,
                write_count,
                offset);
        assert_eq!(table_name.as_str(), "iterator_read_guard");
        assert_eq!(write_count, 2, "Read must not enter the Btree WAL fragment");
        assert_eq!(writes.len(), 2);
        assert_eq!(end, output.len());
        assert!(writes.iter().any(|entry| {
            entry.key.as_ref() == upsert_key.as_ref()
                && entry.value.as_ref().map(Binary::as_ref) == Some(new_value.as_ref())
        }));
        assert!(writes.iter().any(|entry| {
            entry.key.as_ref() == delete_key.as_ref() && entry.value.is_none()
        }));

        assert!(transaction.0.key_states.lock().is_empty());
        {
            let prepared = table.0.prepare.lock();
            let item = prepared.get(&tid).expect("Btree prepare map must reserve the root TID");
            assert_eq!(item.mode, PrepareMode::Ordinary);
            assert_eq!(item.actions.len(), 3);
            assert!(matches!(item.actions.get(&read_key), Some(KVActionLog::Read)));
        }

        let contender = table.transaction(Atom::from("Btree local prepared contender"),
                                          true,
                                          true,
                                          700,
                                          800);
        contender.set_transaction_uid(Guid(202));
        block_on(contender.upsert(upsert_key.clone(), bon_usize(2040)))
            .expect("Btree contender action must succeed locally");
        let conflict = block_on(contender.prepare_conflicts())
            .expect_err("same-Key prepared Btree contender must conflict");
        assert!(conflict.is_conflicts());
        block_on(contender.rollback()).expect("Btree contender rollback must succeed");

        assert_binary(table.query_committed(&upsert_key)
                           .expect("shared Btree upsert probe must succeed"),
                      None,
                      "prepare must not publish Btree upsert");
        assert_binary(table.query_committed(&delete_key)
                           .expect("shared Btree delete probe must succeed"),
                      Some(&old_value),
                      "prepare must not publish Btree delete");
        block_on(transaction.rollback()).expect("Btree rollback must release prepared state");
        assert!(table.0.prepare.lock().is_empty());
    }

    /// 合并流必须让 overlay 覆盖 redb、tombstone 屏蔽 redb，并保持包含边界与顺逆序。
    #[test]
    fn test_btree_merged_stream_order_range_and_tombstone_contract() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let key0 = bon_usize(0);
        let key1 = bon_usize(1);
        let key2 = bon_usize(2);
        let key3 = bon_usize(3);
        let key4 = bon_usize(4);
        let key6 = bon_usize(6);
        let value0 = bon_usize(2000);
        let value1 = bon_usize(1001);
        let value2 = bon_usize(2002);
        let value3 = bon_usize(2003);
        let value4 = bon_usize(1004);
        let value6 = bon_usize(1006);
        seed_redb(&table,
                  &[(key1.clone(), value1.clone()),
                    (key2.clone(), bon_usize(1002)),
                    (key4.clone(), value4.clone()),
                    (key6.clone(), value6.clone())]);

        let transaction = table.transaction(Atom::from("Btree local merged stream"),
                                            true,
                                            true,
                                            900,
                                            1_000);
        block_on(transaction.upsert(key0.clone(), value0.clone()))
            .expect("cache-only Btree upsert must succeed");
        block_on(transaction.upsert(key2.clone(), value2.clone()))
            .expect("Btree overlay replacement must succeed");
        block_on(transaction.upsert(key3.clone(), value3.clone()))
            .expect("middle Btree overlay upsert must succeed");
        assert_binary(block_on(transaction.delete(key4.clone()))
                          .expect("Btree persisted tombstone must succeed"),
                      Some(&value4),
                      "Btree persisted tombstone must expose old value");

        let ascending = block_on(transaction.keys(None, false).collect::<Vec<_>>());
        assert_eq!(ascending,
                   vec![key0.clone(), key1.clone(), key2.clone(), key3.clone(), key6.clone()]);
        let descending = block_on(transaction.keys(None, true).collect::<Vec<_>>());
        assert_eq!(descending,
                   vec![key6.clone(), key3.clone(), key2.clone(), key1.clone(), key0.clone()]);
        let from_two = block_on(transaction.keys(Some(key2.clone()), false).collect::<Vec<_>>());
        assert_eq!(from_two, vec![key2.clone(), key3.clone(), key6.clone()]);
        let down_to_two = block_on(transaction.keys(Some(key2.clone()), true).collect::<Vec<_>>());
        assert_eq!(down_to_two, vec![key2.clone(), key1.clone(), key0.clone()]);

        let model = [(0, key0, value0), (1, key1, value1), (2, key2, value2),
                     (3, key3, value3), (6, key6, value6)];
        // 2/3 是覆盖和只在缓存中的键，4 是墓碑，5 缺席，6 只在 redb。
        // 用独立的整数顺序算出边界两侧的全集，再逐项比较实际返回的 BON 字节。
        for bound in [None, Some(0), Some(1), Some(2), Some(3), Some(4), Some(5), Some(6), Some(7)] {
            for descending in [false, true] {
                let mut expected: Vec<_> = model.iter().filter(|(index, _, _)| {
                    match bound {
                        Some(start) if descending => *index <= start,
                        Some(start) => *index >= start,
                        None => true,
                    }
                }).collect();
                if descending {
                    expected.reverse();
                }
                let start = bound.map(bon_usize);
                let values = block_on(transaction.values(start.clone(), descending).collect::<Vec<_>>());
                let keys = block_on(transaction.keys(start, descending).collect::<Vec<_>>());
                assert_eq!(values.len(), expected.len(), "values at {bound:?}, descending={descending}");
                assert_eq!(keys.len(), expected.len(), "keys at {bound:?}, descending={descending}");
                for ((key, (value_key, value)), (_, expected_key, expected_value)) in
                    keys.iter().zip(&values).zip(expected)
                {
                    assert_eq!(key.as_ref(), expected_key.as_ref());
                    assert_eq!(value_key.as_ref(), expected_key.as_ref());
                    assert_eq!(value.as_ref(), expected_value.as_ref());
                }
            }
        }
    }

    /// repair 必须发布最终 overlay 并登记 Ordinary prepared；cache cleanup 只删除匹配 TID。
    #[test]
    fn test_btree_repair_prepared_and_cache_flag_ownership_contract() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let upsert_key = bon_usize(80);
        let delete_key = bon_usize(81);
        let cleanup_key = bon_usize(90);
        let repaired_value = bon_usize(1080);
        let deleted_value = bon_usize(1081);
        let current_value = bon_usize(1090);
        seed_redb(&table, &[(delete_key.clone(), deleted_value)]);

        let repair = table.transaction(Atom::from("Btree local repair"),
                                       true,
                                       true,
                                       1_100,
                                       1_200);
        block_on(repair.upsert(upsert_key.clone(), repaired_value.clone()))
            .expect("Btree repair upsert action must be staged");
        block_on(repair.delete(delete_key.clone()))
            .expect("Btree repair delete action must be staged");
        let repair_tid = Guid(301);
        repair.prepare_repair(repair_tid.clone());

        assert_binary(table.query_committed(&upsert_key)
                           .expect("Btree repair upsert probe must succeed"),
                      Some(&repaired_value),
                      "Btree repair must publish upsert to shared overlay");
        assert_binary(table.query_committed(&delete_key)
                           .expect("Btree repair delete probe must succeed"),
                      None,
                      "Btree repair tombstone must hide redb old value");
        assert!(repair.0.key_states.lock().is_empty());
        {
            let prepared = table.0.prepare.lock();
            let item = prepared
                .get(&repair_tid)
                .expect("Btree repair must register prepared actions by TID");
            assert_eq!(item.mode, PrepareMode::Ordinary);
            assert_eq!(item.actions.len(), 2);
        }

        let stale_tid = Guid(401);
        let current_tid = Guid(402);
        table.0.cache.lock().upsert(cleanup_key.clone(), Some(current_value.clone()), false);
        table.0.cache_flags.lock().insert(cleanup_key.clone(), current_tid.clone());
        let stale_cleaner = table.transaction(Atom::from("Btree stale cache cleaner"),
                                              false,
                                              false,
                                              1_300,
                                              1_400);
        stale_cleaner.delete_cache(vec![(cleanup_key.clone(), Some(stale_tid))]);
        assert_binary(table.query_committed(&cleanup_key)
                           .expect("stale Btree cleanup probe must succeed"),
                      Some(&current_value),
                      "stale collector TID must not remove a newer overlay value");
        assert_eq!(table.0.cache_flags.lock().get(&cleanup_key), Some(&current_tid));

        let matching_cleaner = table.transaction(Atom::from("Btree matching cache cleaner"),
                                                 false,
                                                 false,
                                                 1_500,
                                                 1_600);
        matching_cleaner.delete_cache(vec![(cleanup_key.clone(), Some(current_tid))]);
        assert!(table.0.cache_flags.lock().get(&cleanup_key).is_none());
        assert_binary(table.query_committed(&cleanup_key)
                           .expect("matching Btree cleanup probe must succeed"),
                      None,
                      "matching collector TID must remove the persisted overlay owner");

        assert_eq!(table.0.prepare.lock().remove(&repair_tid).map(|item| item.mode),
                   Some(PrepareMode::Ordinary));
        assert!(table.0.prepare.lock().is_empty());
    }

    /// 第一次成功必须立即返回，不能执行等待或多余 compact。
    #[test]
    fn test_btree_compact_retry_returns_on_first_success() {
        let mut compact_calls = 0;
        let mut wait_calls = 0;
        let result = compact_with_bounded_retry(
            || {
                compact_calls += 1;
                Ok::<usize, &'static str>(17)
            },
            || wait_calls += 1,
        );

        assert_eq!(result, Ok(17));
        assert_eq!(compact_calls, 1, "success must stop compact immediately");
        assert_eq!(wait_calls, 0, "success must not enter retry wait");
    }

    /// 一次失败后成功时只能等待一次，并返回成功调用的原始结果。
    #[test]
    fn test_btree_compact_retry_succeeds_within_limit() {
        let mut compact_calls = 0;
        let mut wait_calls = 0;
        let mut outcomes = vec![Err("first failure"), Ok(23)].into_iter();
        let result = compact_with_bounded_retry(
            || {
                compact_calls += 1;
                outcomes.next().expect("compact must stop after the first success")
            },
            || wait_calls += 1,
        );

        assert_eq!(result, Ok(23));
        assert_eq!(compact_calls, 2, "one failure and one success require two calls");
        assert_eq!(wait_calls, 1, "only the retryable failure may wait");
    }

    /// 第三次仍属于允许范围；成功后必须返回，不能按“已达到计数”误报失败。
    #[test]
    fn test_btree_compact_retry_allows_success_on_final_attempt() {
        let mut compact_calls = 0;
        let mut wait_calls = 0;
        let mut outcomes = vec![Err("failure 1"), Err("failure 2"), Ok(29)].into_iter();
        let result = compact_with_bounded_retry(
            || {
                compact_calls += 1;
                outcomes.next().expect("compact must stop at the final allowed success")
            },
            || wait_calls += 1,
        );

        assert_eq!(result, Ok(29));
        assert_eq!(compact_calls, BTREE_COMPACT_MAX_ATTEMPTS);
        assert_eq!(wait_calls, BTREE_COMPACT_MAX_ATTEMPTS - 1);
    }

    /// 三次全部失败必须返回最后一次错误；第三次之后禁止继续等待或调用。
    #[test]
    fn test_btree_compact_retry_returns_final_failure_at_limit() {
        let mut compact_calls = 0;
        let mut wait_calls = 0;
        let outcomes: Vec<Result<usize, &'static str>> =
            vec![Err("failure 1"), Err("failure 2"), Err("failure 3")];
        let mut outcomes = outcomes.into_iter();
        let result = compact_with_bounded_retry(
            || {
                compact_calls += 1;
                outcomes.next().expect("compact must not exceed its fixed attempt limit")
            },
            || wait_calls += 1,
        );

        assert_eq!(result, Err("failure 3"));
        assert_eq!(compact_calls, BTREE_COMPACT_MAX_ATTEMPTS);
        assert_eq!(wait_calls, BTREE_COMPACT_MAX_ATTEMPTS - 1);
    }

    /// 活动 redb 读事务会让生产 collect 连续失败；达到上限后必须返回 Normal 错误并释放 owner，
    /// 丢弃流后同一表必须可以再次整理成功，且事务私有逻辑值保持不变。
    #[test]
    fn test_btree_collect_reports_real_compaction_failure_and_recovers() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let transaction = table.transaction(Atom::from("collect retry owner"), true, false, 5_000, 5_000);
        let key = bon_usize(1);
        let value = bon_usize(11);
        block_on(transaction.upsert(key.clone(), value.clone()))
            .expect("overlay setup must succeed");

        let stream = transaction.keys(None, false);
        assert_read_transaction_active(&table, "collect retry zero-poll stream");
        let error = block_on(table.collect())
            .expect_err("three real compact failures must not be reported as success");
        match error {
            KVTableTrError::Common(ErrorLevel::Normal, reason) => {
                assert!(reason.contains("TransactionInProgress"),
                        "collect must retain the final redb failure, observed: {reason}");
            },
            other => panic!("collect failure must remain recoverable Normal, observed: {other:?}"),
        }
        assert!(!table.0.collecting.load(Ordering::Acquire),
                "failed collect must release the collecting owner");
        assert_eq!(block_on(transaction.query(key.clone())), Some(value.clone()),
                   "failed maintenance must not alter transaction-local logical data");

        drop(stream);
        block_on(table.collect()).expect("collect must recover after the read transaction is released");
        assert!(!table.0.collecting.load(Ordering::Acquire),
                "successful collect must release the collecting owner");
        assert_eq!(block_on(transaction.query(key)), Some(value),
                   "successful maintenance must not alter transaction-local logical data");

        drop(transaction);
        drop(table);
        drop(root);
    }

    /// 整理含小值、跨页值和已删除记录的真实文件后，重开读取应保留逐项字节和 BON 顺序。
    #[test]
    fn test_btree_collect_preserves_mixed_page_values_after_reopen() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let mut expected = Vec::new();
        for index in 0..72 {
            let payload = format!("{index:03}").repeat([13, 1_365, 5_721][index % 3]);
            let mut buffer = WriteBuffer::new();
            payload.encode(&mut buffer);
            expected.push((bon_usize(index), Binary::new(buffer.bytes)));
        }
        seed_redb(&table, &expected);
        let write = table.0.inner.read().as_ref().unwrap().begin_write().expect("mixed values delete must start");
        {
            let mut disk = write.open_table(DEFAULT_TABLE_NAME).expect("mixed values table must open");
            for (index, (key, expected_value)) in expected.iter().enumerate() {
                if index % 4 == 0 {
                    let removed = disk.remove(key).expect("mixed values delete must succeed");
                    assert_binary(removed.map(|guard| guard.value()),
                                  Some(expected_value), "mixed values delete must return the original bytes");
                }
            }
        }
        write.commit().expect("mixed values delete must commit");
        let expected: Vec<_> = expected.into_iter().enumerate()
            .filter_map(|(index, entry)| if index % 4 == 0 { None } else { Some(entry) })
            .collect();

        block_on(table.collect()).expect("maintenance must accept the populated file");
        let path = table.path().expect("Btree file must exist").to_path_buf();
        drop(table);
        let reopened = Database::open(path).expect("compacted Btree file must reopen");
        let read = reopened.begin_read().expect("reading the compacted Btree file must start");
        let disk = read.open_table(DEFAULT_TABLE_NAME).expect("compacted Btree table must open");
        let mut rows = disk.iter().expect("compacted Btree table must be iterable");
        for (expected_key, expected_value) in &expected {
            let (key, value) = rows.next().expect("compacted Btree lost a row")
                .expect("compacted Btree row must be readable");
            assert_eq!(key.value().as_ref(), expected_key.as_ref());
            assert_eq!(value.value().as_ref(), expected_value.as_ref());
        }
        assert!(rows.next().is_none(), "compacted Btree contained an unexpected extra row");
    }

    /// 有界磁盘范围在未 poll、取首项后丢弃和耗尽时均须释放 redb 读事务。
    #[test]
    fn test_btree_stream_releases_redb_read_transaction_at_every_exit() {
        let root = TempRoot::new();
        let table = build_table(&root);
        let transaction = table.transaction(Atom::from("read guard owner"), false, false, 5_000, 5_000);
        let key1 = bon_usize(1);
        let key2 = bon_usize(2);
        let value1 = bon_usize(11);
        let value2 = bon_usize(22);
        seed_redb(&table, &[(key1.clone(), value1.clone()), (key2.clone(), value2.clone())]);

        for descending in [false, true] {
            let (start, expected_key, expected_value) = if descending {
                (&key2, &key2, &value2)
            } else {
                (&key1, &key1, &value1)
            };
            let stream = transaction.values(Some(start.clone()), descending);
            assert_read_transaction_active(&table, "zero-poll disk range");
            drop(stream);
            assert_read_transaction_released(&table, "zero-poll drop");

            let mut stream = transaction.values(Some(start.clone()), descending);
            let (key, value) = block_on(stream.next()).expect("disk range must yield its boundary");
            assert_read_transaction_active(&table, "partially consumed disk range");
            drop(stream);
            assert_read_transaction_released(&table, "partial drop");
            // 流与磁盘页资源已释放，这两个值应继续拥有自己的字节。
            assert_eq!(key.as_ref(), expected_key.as_ref());
            assert_eq!(value.as_ref(), expected_value.as_ref());

            let mut stream = transaction.keys(Some(start.clone()), descending);
            let expected = if descending { [&key2, &key1] } else { [&key1, &key2] };
            for key in expected {
                assert_binary(block_on(stream.next()), Some(key), "exhausting the disk range");
            }
            assert_read_transaction_active(&table, "paused after the last yielded key");
            assert!(block_on(stream.next()).is_none());
            assert_read_transaction_released(&table, "normally exhausted disk range");
        }

        drop(transaction);
        drop(table);
        drop(root);
    }

    #[cfg(unix)]
    mod range_read_failures {
        use std::fs::{File, OpenOptions};
        use std::os::unix::fs::FileExt;

        use super::*;
        use redb::{BackendError, StorageBackend};

        const NO_PAGE: u64 = u64::MAX;

        #[derive(Debug)]
        struct PageReads {
            last: AtomicU64,
            fail_at: AtomicU64,
            failures: AtomicUsize,
            engine: std::sync::Weak<RwLock<Option<Database>>>,
            protected_reads: AtomicUsize,
            unprotected_reads: AtomicUsize,
        }

        #[derive(Debug)]
        struct RangeTestFile {
            file: File,
            reads: Arc<PageReads>,
        }

        impl StorageBackend for RangeTestFile {
            fn len(&self) -> Result<u64, BackendError> {
                Ok(self.file.metadata()?.len())
            }

            fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
                if let Some(engine) = self.reads.engine.upgrade() {
                    if engine.try_write().is_some() {
                        self.reads.unprotected_reads.fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.reads.protected_reads.fetch_add(1, Ordering::Relaxed);
                    }
                }
                self.reads.last.store(offset, Ordering::Relaxed);
                if self.reads.fail_at.load(Ordering::Relaxed) == offset {
                    self.reads.failures.fetch_add(1, Ordering::Relaxed);
                    return Err(Error::other("Btree range test leaf read failure").into());
                }
                Ok(self.file.read_exact_at(out, offset)?)
            }

            fn set_len(&self, len: u64) -> Result<(), BackendError> {
                Ok(self.file.set_len(len)?)
            }

            fn sync_data(&self) -> Result<(), BackendError> {
                Ok(self.file.sync_data()?)
            }

            fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
                Ok(self.file.write_all_at(data, offset)?)
            }
        }

        /// 从独立文件副本打开冷缓存（cold cache），以观测既有表路径的物理读取次数。
        /// 测试控制器只在指定偏移报告读取错误，由生产代码处理范围读取（range scan）。
        fn open_range_test_file(path: &Path) -> (Database, Arc<PageReads>) {
            open_observed_file(path, std::sync::Weak::new())
        }

        fn open_observed_file(path: &Path, engine: std::sync::Weak<RwLock<Option<Database>>>)
            -> (Database, Arc<PageReads>) {
            let reads = Arc::new(PageReads {
                last: AtomicU64::new(NO_PAGE),
                fail_at: AtomicU64::new(NO_PAGE),
                failures: AtomicUsize::new(0),
                engine,
                protected_reads: AtomicUsize::new(0),
                unprotected_reads: AtomicUsize::new(0),
            });
            let file = OpenOptions::new().read(true).write(true).open(path).unwrap();
            let database = TableBuilder::new()
                .set_cache_size(0)
                .create_with_backend(RangeTestFile { file, reads: reads.clone() })
                .expect("open the isolated Btree file with a cold cache");
            (database, reads)
        }

        /// 在真实冷文件的读取回调中尝试独占引擎；点读和条数统计应持续持有共享读保护。
        #[test]
        fn point_query_and_len_hold_engine_guard_through_file_reads() {
            let root = TempRoot::new();
            let table = build_table(&root);
            let entries: Vec<_> = (1..=32).map(|n| (bon_usize(n), bon_usize(n + 20))).collect();
            seed_redb(&table, &entries);
            for operation in ["versioned", "query", "dirty_query", "len"] {
                let file = table.0.inner.write().take().unwrap();
                file.close().unwrap();
                let (file, probe) = open_observed_file(&table.0.path, Arc::downgrade(&table.0.inner));
                *table.0.inner.write() = Some(file);
                assert!(table.0.inner.try_write().is_some());
                probe.protected_reads.store(0, Ordering::Relaxed);
                probe.unprotected_reads.store(0, Ordering::Relaxed);
                match operation {
                    "len" => {
                        let _ = table.0.cache.lock().upsert(bon_usize(200), Some(bon_usize(202)), false);
                        assert_eq!(table.len(), entries.len() + 1);
                    }
                    "versioned" => assert_binary(table.query_committed(&entries[12].0).unwrap(),
                                                 Some(&entries[12].1), operation),
                    _ => {
                        let tr = table.transaction(Atom::from("point read guard"), false, false, 500, 600);
                        let read = if operation == "query" { tr.query(entries[12].0.clone()) }
                                   else { tr.dirty_query(entries[12].0.clone()) };
                        assert_binary(read.now_or_never().unwrap(), Some(&entries[12].1), operation);
                    }
                }
                let held = probe.protected_reads.load(Ordering::Relaxed);
                let free = probe.unprotected_reads.load(Ordering::Relaxed);
                assert!(held + free > 0, "本次调用须确有物理文件读取");
                assert_eq!(free, 0, "文件读取结束前不应允许整理取得写锁，操作={operation}");
                assert!(table.0.inner.try_write().is_some());
            }
        }

        /// REDB-5-RANGE-FAULT。两端任一页读取失败时，两个方向的流（stream）均不产出。
        /// 中段页失败时只保留已交付前缀（prefix），包含实际先交付的只写缓存（overlay）项。
        /// 从真实点读（point read）定位各叶页（leaf page），输入副本由真实 redb 文件生成。
        /// 逐项比较原始字节，保留已结束的流并观察独立文件后端（storage backend）是否释放。
        #[test]
        fn test_btree_range_rejects_failed_endpoints_and_preserves_iteration_prefix() {
            let root = TempRoot::new();
            let mut table = build_table(&root);
            let entries: Vec<_> = (1..=128)
                .map(|key| {
                    let mut buffer = WriteBuffer::new();
                    format!("{key:03}").repeat(252).encode(&mut buffer);
                    (bon_usize(key), Binary::new(buffer.bytes))
                })
                .collect();
            seed_redb(&table, &entries);

            let calibration = root.path().join("range-calibration.redb");
            fs::copy(&table.0.path, &calibration).expect("copy the persisted Btree file");
            let (database, reads) = open_range_test_file(&calibration);
            let read = database.begin_read().unwrap();
            let file_table = read.open_table(DEFAULT_TABLE_NAME).unwrap();
            let pages: Vec<_> = entries.iter().map(|(key, expected)| {
                reads.last.store(NO_PAGE, Ordering::Relaxed);
                let stored = file_table.get(key).unwrap().expect("persisted key exists");
                assert_eq!(stored.value().as_ref(), expected.as_ref());
                let offset = reads.last.load(Ordering::Relaxed);
                assert_ne!(offset, NO_PAGE, "calibration must issue an actual leaf read");
                offset
            }).collect();
            drop(file_table);
            let backend = Arc::downgrade(&reads);
            drop(reads);
            drop(database);
            assert!(backend.upgrade().is_some(), "a live read must retain its backend");
            drop(read);
            assert!(backend.upgrade().is_none(), "releasing the live read must free its backend");
            assert_ne!(pages[0], pages[127]);
            assert_ne!(pages[64], pages[0]);
            assert_ne!(pages[64], pages[127]);

            for descending in [false, true] {
                let mut disk: Vec<_> = pages.iter().copied().zip(entries.iter()).collect();
                if descending {
                    disk.reverse();
                }
                let overlay = (bon_usize(if descending { usize::MAX } else { 0 }), bon_usize(300));
                for (case, (page, count)) in [
                    (NO_PAGE, disk.len()),
                    (pages[0], 0),
                    (pages[127], 0),
                    (pages[64], disk.iter().position(|(offset, _)| *offset == pages[64]).unwrap()),
                ].into_iter().enumerate() {
                    for (values, bounded) in [(false, false), (false, true), (true, false), (true, true)] {
                        let fixture = root.path().join(format!("range-{descending}-{case}-{values}-{bounded}.redb"));
                        fs::copy(&calibration, &fixture).expect("isolate each leaf-read case");
                        let (database, reads) = open_range_test_file(&fixture);
                        let original = std::mem::replace(
                            &mut *table.0.inner.write(),
                            Some(database),
                        );
                        let tx = table.transaction(Atom::from("Btree range leaf errors"), true, false, 5_000, 5_000);
                        block_on(tx.upsert(overlay.0.clone(), overlay.1.clone())).unwrap();
                        reads.fail_at.store(page, Ordering::Relaxed);
                        let start = bounded.then(|| overlay.0.clone());
                        let mut stream = if values {
                            tx.values(start, descending).map(|(key, value)| (key, Some(value))).boxed()
                        } else {
                            tx.keys(start, descending).map(|key| (key, None)).boxed()
                        };
                        assert_eq!(reads.failures.load(Ordering::Relaxed), 0, "ranges are positioned on first poll");
                        let rows = block_on((&mut stream).collect::<Vec<_>>());
                        let mut expected = Vec::new();
                        if count != 0 {
                            expected.push((overlay.0.clone(), values.then(|| overlay.1.clone())));
                            expected.extend(disk[..count].iter().map(|(_, (key, value))| {
                                (key.clone(), values.then(|| value.clone()))
                            }));
                        }
                        let label = format!("descending={descending}, values={values}, bounded={bounded}, failed page={page}");
                        assert_eq!(rows.len(), expected.len(), "{label}");
                        for ((key, value), (expected_key, expected_value)) in rows.into_iter().zip(&expected) {
                            assert_eq!(key.as_ref(), expected_key.as_ref(), "{label}");
                            assert_binary(value, expected_value.as_ref(), &label);
                        }
                        assert_eq!(reads.failures.load(Ordering::Relaxed), usize::from(page != NO_PAGE), "{label}");
                        // I/O 错误会使文件拒绝整理（compaction）。移走表自身的文件所有权后，
                        // 若已结束的流仍持有读事务，则独立文件后端（storage backend）也会存活。
                        drop(tx);
                        let database = std::mem::replace(
                            Arc::get_mut(&mut Arc::get_mut(&mut table.0).expect("ended stream retained the table").inner).unwrap().get_mut(),
                            original,
                        );
                        let backend = Arc::downgrade(&reads);
                        drop(reads);
                        assert!(backend.upgrade().is_some(), "{label}: the file must still be open");
                        drop(database);
                        assert!(backend.upgrade().is_none(), "{label}: ended stream retained its file");
                        drop(stream);
                    }
                }
            }
        }
    }
}
