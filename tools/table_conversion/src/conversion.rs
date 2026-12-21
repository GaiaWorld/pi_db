use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures::StreamExt;
use pi_async_rt::rt::{AsyncRuntime, multi_thread::MultiTaskRuntime};
use pi_async_transaction::{
    AsyncCommitLog, ErrorLevel, UnitTransaction,
    manager_2pc::{Transaction2PcManager, Transaction2PcStatus},
};
use pi_atom::Atom;
use pi_db::{
    Binary, KVDBTableType, KVTableMeta,
    db::{KVDBManager, KVDBManagerBuilder, KVDBTransaction},
    tables::TableKV,
};
use pi_guid::GuidGen;
use pi_store::commit_logger::{CommitLogger, CommitLoggerBuilder};
use redb::{DatabaseError, ReadableDatabase, TableDefinition, TableError};
use walkdir::WalkDir;

use crate::Convert;

type Database = KVDBManager<usize, CommitLogger>;
type Transaction = KVDBTransaction<usize, CommitLogger>;

struct Table {
    name: Atom,
    meta: KVTableMeta,
    size: usize,
}

// pi_db 批量加载表时，旧格式文件可能在后台任务里触发 panic。
// 先只读识别格式和持久化类型，避免把不兼容的表当成空表。
fn check_btrees(root: &Path) -> Result<()> {
    let tables = root.join(".tables");
    if !tables.try_exists()? {
        return Ok(());
    }
    for entry in WalkDir::new(tables) {
        let entry = entry?;
        if entry.file_name() != "table.dat" || entry.file_type().is_dir() {
            continue;
        }
        let path = entry.path();
        let db = match redb::ReadOnlyDatabase::open(path) {
            Ok(db) => db,
            Err(DatabaseError::UpgradeRequired(version)) => bail!(
                "{} 使用 redb v{version} 文件格式，需要 v3。v2 请先用 tools/redb_upgrade 升级",
                path.display()
            ),
            // 极速升级后的文件可能需要由 pi_db 首次读写打开时恢复。
            Err(DatabaseError::RepairAborted) => continue,
            Err(err) => return Err(err).with_context(|| format!("打开 {} 失败", path.display())),
        };
        let read = db.begin_read()?;
        match read.open_table(TableDefinition::<Binary, Binary>::new("$default")) {
            Ok(_) | Err(TableError::TableDoesNotExist(_)) => {}
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("检查 {} 的 $default 失败", path.display()));
            }
        }
    }
    Ok(())
}

async fn open(rt: &MultiTaskRuntime<()>, path: &Path) -> Result<(Database, CommitLogger)> {
    let logger = CommitLoggerBuilder::new(rt.clone(), path.join(".commit_log"))
        .build()
        .await
        .with_context(|| format!("打开 {} 的根 WAL 失败", path.display()))?;
    let manager = Transaction2PcManager::new(rt.clone(), GuidGen::new(0, 0), logger.clone());
    let db = KVDBManagerBuilder::new(rt.clone(), manager, path)
        .startup(true)
        .await
        .with_context(|| format!("启动数据库 {} 失败", path.display()))?;
    wait_for_confirmation(rt, &logger).await?;
    Ok((db, logger))
}

// commit_modified 返回时，表文件可能还没有落盘。等待根 WAL 确认，避免用监听事件数推断事务数。
async fn wait_for_confirmation(rt: &MultiTaskRuntime<()>, logger: &CommitLogger) -> Result<()> {
    let mut last_progress = Instant::now();
    let mut previous = usize::MAX;
    loop {
        let pending = logger.waiting_confirm_count().await;
        if pending == 0 {
            return Ok(());
        }
        if pending < previous {
            println!("等待表数据落盘，还有 {pending} 个根事务待确认");
            last_progress = Instant::now();
            previous = pending;
        }
        ensure!(
            last_progress.elapsed() < Duration::from_secs(300),
            "根 WAL 确认连续 5 分钟无进展，还有 {pending} 个事务待确认"
        );
        rt.timeout(100).await;
    }
}

async fn source(rt: &MultiTaskRuntime<()>, path: &Path) -> Result<(Database, Vec<Table>)> {
    ensure!(
        path.join(".tables_meta").is_dir(),
        "找不到 pi_db 元数据目录 {}",
        path.join(".tables_meta").display()
    );
    check_btrees(path)?;
    let (db, _) = open(rt, path).await?;
    let tx = db
        .transaction(Atom::from("get_tables"), false, 1000, 1000)
        .context("创建元数据读事务失败")?;
    let mut tables = Vec::new();
    for name in db.tables().await {
        if let Some(meta) = tx.table_meta(name.clone()).await {
            let size = db
                .table_record_size(&name)
                .await
                .with_context(|| format!("表 {name} 不存在"))?;
            // 保留原工具的筛选规则。
            if meta.is_persistence() && size > 0 {
                tables.push(Table { name, meta, size });
            }
        }
    }
    Ok((db, tables))
}

pub(super) async fn inspect(rt: &MultiTaskRuntime<()>, path: &Path) -> Result<()> {
    let (_db, tables) = source(rt, path).await?;
    for table in tables {
        println!("tab_name:{}, size:{}", table.name, table.size);
    }
    Ok(())
}

async fn commit(tx: Transaction) -> Result<()> {
    let result = match tx.prepare_modified().await {
        Ok(token) => tx.commit_modified(token).await,
        Err(err) => Err(err),
    };
    if let Err(err) = result {
        if matches!(err.level(), ErrorLevel::Normal)
            && matches!(
                tx.get_status(),
                Transaction2PcStatus::PrepareFailed | Transaction2PcStatus::LogCommitFailed
            )
        {
            tx.rollback_modified()
                .await
                .map_err(|rollback| anyhow!("提交失败 {err:?}，回滚失败 {rollback:?}"))?;
        }
        bail!("事务提交失败 {err:?}");
    }
    Ok(())
}

async fn write_batch(db: &Database, data: Vec<TableKV>) -> Result<()> {
    let tx = db
        .transaction(Atom::from("write_data"), true, 1_000_000, 1_000_000)
        .context("创建写事务失败")?;
    tx.upsert(data)
        .await
        .map_err(|err| anyhow!("写入失败 {err:?}"))?;
    commit(tx).await
}

async fn copy_table(src: &Database, out: &Database, table: &Table, batch: usize) -> Result<()> {
    let tx = src
        .transaction(Atom::from("src_batch"), false, 1000, 1000)
        .context("创建读事务失败")?;
    let mut rows = tx
        .values(table.name.clone(), None, false)
        .await
        .context("无法创建数据流")?;
    let mut count = 0;
    let mut data = Vec::new();
    while let Some((key, value)) = rows.next().await {
        data.push(TableKV {
            table: table.name.clone(),
            key,
            value: Some(value),
        });
        count += 1;
        if data.len() == batch {
            write_batch(out, std::mem::take(&mut data)).await?;
        }
    }
    if !data.is_empty() {
        write_batch(out, data).await?;
    }
    ensure!(
        count == table.size,
        "源表记录数 {}，实际读取 {count}",
        table.size
    );
    println!("tab_name:{} ok count:{count}", table.name);
    Ok(())
}

pub(super) async fn convert(
    rt: &MultiTaskRuntime<()>,
    args: Convert,
    target: KVDBTableType,
) -> Result<()> {
    let Convert { src, out, batch } = args;
    if out.try_exists()? {
        ensure!(
            src.canonicalize()? != out.canonicalize()?,
            "源目录和目标目录不能相同"
        );
        check_btrees(&out)?;
    }
    let (source, tables) = source(rt, &src).await?;
    let (dest, logger) = open(rt, &out).await?;
    if tables.is_empty() {
        println!("没有非空持久化表");
        return Ok(());
    }
    let tx = dest
        .transaction(Atom::from("create_table"), true, 1000, 1000)
        .context("创建建表事务失败")?;
    for table in &tables {
        let meta = KVTableMeta::new(
            target.clone(),
            true,
            table.meta.key_type().clone(),
            table.meta.value_type().clone(),
        );
        tx.create_table(table.name.clone(), meta, true)
            .await
            .with_context(|| format!("创建目标表 {} 失败", table.name))?;
    }
    commit(tx).await?;
    for table in &tables {
        copy_table(&source, &dest, table, batch.get())
            .await
            .with_context(|| format!("转换表 {} 失败", table.name))?;
    }
    wait_for_confirmation(rt, &logger).await?;
    for table in &tables {
        let size = dest
            .table_record_size(&table.name)
            .await
            .with_context(|| format!("目标表 {} 不存在", table.name))?;
        ensure!(
            size == table.size,
            "表 {} 记录数不一致，源 {}，目标 {size}",
            table.name,
            table.size
        );
    }
    Ok(())
}
