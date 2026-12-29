mod batch;
mod strict;

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use batch::{Task, Timings};
use clap::{Parser, ValueEnum};
use redb::DatabaseError;
use strict::Digest;
use walkdir::WalkDir;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    /// 极速。只转换格式，首次启动可能仍需恢复
    Fast,
    /// 基础检查。redb 5 完整性检查和只读复查
    Basic,
    /// 严格检查。基础检查并比对 pi_db 记录数和原始键值的 BLAKE3 摘要
    Strict,
}

/// 离线检查 redb 文件格式，或将 v2 原地升级到 v3。
#[derive(Parser)]
struct Args {
    /// pi_db 根目录、.tables 目录、单表目录或单个 redb 文件
    path: PathBuf,

    /// 执行升级。请先停服并备份完整数据库和根 WAL，工具不会自动备份
    #[arg(long)]
    apply: bool,

    /// 升级模式
    #[arg(long, value_enum, default_value_t = Mode::Basic)]
    mode: Mode,

    /// 同时处理的最大文件数
    #[arg(long, default_value = "1")]
    jobs: NonZeroUsize,

    /// 每个数据库实例的缓存容量（MiB），省略时沿用 redb 默认值
    #[arg(long)]
    cache_mb: Option<NonZeroUsize>,

    /// 允许 redb 5 恢复无升级标记且只读打开返回 RepairAborted 的文件
    #[arg(long)]
    resume: bool,
}

fn table_files(path: &Path) -> Result<Vec<PathBuf>> {
    let kind = path.symlink_metadata()?.file_type();
    if kind.is_file() {
        return Ok(vec![path.to_owned()]);
    }
    ensure!(kind.is_dir(), "请指定普通文件或目录");

    // 只遍历 .tables，避免改到数据库目录中的备份或其它同名文件。
    let tables = if path.canonicalize()?.ends_with(".tables") {
        path.to_owned()
    } else if path.join(".tables").try_exists()? {
        path.join(".tables")
    } else {
        let file = path.join("table.dat");
        let metadata = file
            .symlink_metadata()
            .context("目录下未找到 .tables 或 table.dat")?;
        ensure!(metadata.is_file(), "table.dat 必须是普通文件");
        return Ok(vec![file]);
    };
    let mut files = Vec::new();
    for entry in WalkDir::new(tables).follow_root_links(false) {
        let entry = entry?;
        ensure!(
            !entry.path_is_symlink(),
            "不支持符号链接 {}",
            entry.path().display()
        );
        if entry.file_name() == "table.dat" && !entry.file_type().is_dir() {
            ensure!(
                entry.file_type().is_file(),
                "不是普通文件 {}",
                entry.path().display()
            );
            files.push(entry.into_path());
        }
    }
    ensure!(!files.is_empty(), "未找到 table.dat");
    files.sort();
    Ok(files)
}

// 保留旧工具的标记格式。严格模式必须保留升级前的基线，禁止用已升级的数据重建基线。
const BASIC: &str = "redb_upgrade v2 -> v3 pending\n";
const FAST: &str = "redb_upgrade v2 -> v3 unchecked\n";
const STRICT: &str = "redb_upgrade v2 -> v3 blake3-v1 ";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pending {
    Basic,
    Fast,
    Strict(Digest),
}

fn marker_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".redb-upgrade-pending");
    name.into()
}

fn read_marker(path: &Path) -> Result<Option<Pending>> {
    let marker = marker_path(path);
    match marker.symlink_metadata() {
        Ok(meta) => ensure!(meta.is_file() && meta.len() <= 160, "无效的升级标记"),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let contents = fs::read_to_string(marker)?;
    let pending = match contents.as_str() {
        BASIC => Pending::Basic,
        FAST => Pending::Fast,
        other => {
            let (count, hash) = other
                .strip_prefix(STRICT)
                .and_then(|s| s.strip_suffix('\n'))
                .and_then(|s| s.split_once(' '))
                .context("无法识别升级标记")?;
            Pending::Strict(Digest {
                count: count.parse()?,
                hash: blake3::Hash::from_hex(hash)?,
            })
        }
    };
    Ok(Some(pending))
}

fn write_marker(path: &Path, pending: Pending) -> Result<()> {
    let mut file = File::create_new(marker_path(path)).context("创建升级标记失败")?;
    match pending {
        Pending::Basic => file.write_all(BASIC.as_bytes())?,
        Pending::Fast => file.write_all(FAST.as_bytes())?,
        Pending::Strict(d) => writeln!(file, "{STRICT}{} {}", d.count, d.hash)?,
    }
    file.sync_all()?;
    Ok(())
}

fn builder(cache: Option<usize>) -> redb::Builder {
    let mut builder = redb::Database::builder();
    if let Some(bytes) = cache {
        builder.set_cache_size(bytes);
    }
    builder
}

fn preflight(
    files: Vec<PathBuf>,
    cache: Option<usize>,
    resume: bool,
    mode: Mode,
) -> Result<Vec<Task>> {
    let mut tasks = Vec::new();
    let mut seen = HashSet::new();
    for path in files {
        let meta = path.metadata()?;
        #[cfg(unix)]
        let id = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino())
        };
        #[cfg(not(unix))]
        let id = same_file::Handle::from_path(&path)?;
        ensure!(seen.insert(id), "多个路径指向同一文件 {}", path.display());

        let pending =
            read_marker(&path).with_context(|| format!("读取升级标记失败 {}", path.display()))?;
        // 旧引擎即使只打开再关闭也可能写文件，预检只用新引擎的只读接口。
        let legacy = match builder(cache).open_read_only(&path) {
            Ok(_) if pending.is_none() => {
                println!("v3 跳过（未校验）  {}", path.display());
                continue;
            }
            Ok(_) => false,
            Err(DatabaseError::UpgradeRequired(2)) => true,
            Err(DatabaseError::RepairAborted) => {
                ensure!(
                    pending.is_some() || resume,
                    "预检失败 {} (RepairAborted)，请确认备份和文件状态后使用 --mode basic --resume 允许 redb 5 恢复",
                    path.display()
                );
                false
            }
            Err(err) => return Err(err).with_context(|| format!("预检失败 {}", path.display())),
        };
        match (pending, mode) {
            (Some(Pending::Strict(_)), Mode::Strict) => {}
            (Some(Pending::Strict(_)), _) => {
                anyhow::bail!("{} 有严格检查待完成，请使用 --mode strict", path.display())
            }
            (Some(Pending::Fast), Mode::Fast) if !legacy => {
                println!("v3 极速已转换（未校验）  {}", path.display());
                continue;
            }
            (Some(Pending::Basic), Mode::Fast) => {
                anyhow::bail!("{} 有基础检查待完成，不能跳过", path.display())
            }
            (_, Mode::Fast) => ensure!(legacy, "极速模式不能恢复 {}", path.display()),
            (_, Mode::Strict) => ensure!(
                legacy && pending.is_none(),
                "{} 缺少可用的升级前基线，请从干净的 v2 备份执行严格检查",
                path.display()
            ),
            (_, Mode::Basic) => {}
        }
        let action = if legacy {
            "v2 待升级"
        } else {
            "v3 待恢复校验"
        };
        println!("{action}  {}  {} B", path.display(), meta.len());
        tasks.push(Task {
            path,
            bytes: meta.len(),
            legacy,
            pending,
        });
    }
    Ok(tasks)
}

fn upgrade(task: &Task, cache: Option<usize>, mode: Mode) -> Result<Timings> {
    let path = &task.path;
    let mut timings = Timings::default();
    let mut baseline = match task.pending {
        Some(Pending::Strict(d)) => Some(d),
        _ => None,
    };
    if task.pending.is_none() && mode != Mode::Strict {
        write_marker(
            path,
            if mode == Mode::Fast {
                Pending::Fast
            } else {
                Pending::Basic
            },
        )?;
    }
    if task.legacy {
        let mut old = redb_v2::Database::builder();
        if let Some(bytes) = cache {
            old.set_cache_size(bytes);
        }
        let start = Instant::now();
        let mut db = old
            .set_repair_callback(|session| session.abort())
            .open(path)
            .context("redb 2.6 打开失败，请确认已停服且旧库无需修复")?;
        if mode == Mode::Strict {
            let scan = Instant::now();
            let digest = strict::before(&db).context("升级前严格扫描失败")?;
            if let Some(expected) = baseline {
                expected.verify(digest)?;
            } else {
                write_marker(path, Pending::Strict(digest))?;
                baseline = Some(digest);
            }
            timings.before = scan.elapsed();
        }
        ensure!(
            db.upgrade().context("redb 2.6 升级失败")?,
            "预检后文件格式发生变化"
        );
        drop(db);
        timings.upgrade = start.elapsed() - timings.before;
    }
    // 2.6 导出的分配器状态与 redb 5 不通用。即使不强制检查，读写打开也可能触发整库恢复。
    if mode == Mode::Fast {
        return Ok(timings);
    }
    let start = Instant::now();
    builder(cache)
        .set_check_integrity_on_open(true)
        .open(path)
        .context("redb 5 完整性校验失败")?
        .close()
        .context("redb 5 关闭失败")?;
    timings.check = Some(start.elapsed());
    let start = Instant::now();
    let db = builder(cache)
        .open_read_only(path)
        .context("redb 5 只读复查失败")?;
    timings.reopen = start.elapsed();
    if mode == Mode::Strict {
        let expected = baseline.context("缺少升级前严格检查基线")?;
        let scan = Instant::now();
        let actual = strict::after(&db).context("升级后严格扫描失败")?;
        expected.verify(actual)?;
        timings.after = scan.elapsed();
        timings.digest = Some(actual);
    }
    db.close()?;
    fs::remove_file(marker_path(path)).context("清除升级标记失败")?;
    Ok(timings)
}

fn main() -> Result<()> {
    let args = Args::parse();
    let start = Instant::now();
    let cache = args
        .cache_mb
        .map(|mb| {
            mb.get()
                .checked_mul(1024 * 1024)
                .context("--cache-mb 缓存容量过大")
        })
        .transpose()?;
    let files = table_files(&args.path)
        .with_context(|| format!("无法枚举表文件 {}", args.path.display()))?;
    let total = files.len();
    match args.mode {
        Mode::Fast => println!("极速模式，仅转换格式，不校验。redb 5 首次启动可能仍需全表恢复。"),
        Mode::Basic => println!("基础检查模式"),
        Mode::Strict => println!("严格检查模式，比较记录数与键值二进制 BLAKE3 摘要"),
    }
    let pending = preflight(files, cache, args.resume, args.mode)?;
    let legacy = pending.iter().filter(|t| t.legacy).count();
    println!(
        "共 {total} 个文件，{legacy} 个待升级，{} 个待恢复校验，{} 个跳过，预检耗时 {:.2?}",
        pending.len() - legacy,
        total - pending.len(),
        start.elapsed()
    );
    if !args.apply {
        println!("仅检查，未修改文件。停服并备份后，添加 --apply 执行升级。");
        return Ok(());
    }
    batch::run(pending, total, args.jobs.get(), |task| {
        upgrade(task, cache, args.mode)
    })?;
    println!("全部完成，总耗时 {:.2?}", start.elapsed());
    Ok(())
}
