use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use pi_async_rt::rt::{multi_thread::MultiTaskRuntimeBuilder, startup_global_time_loop};
use pi_db::KVDBTableType;

mod conversion;

#[derive(Parser)]
#[command(name = "tools", about = "pi_db 有序表转换工具（redb 5，文件格式 v3）")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// 将持久化表转换为 B 树表
    Logfile2btreefile(Convert),
    /// 将持久化表转换为有序日志表
    Btreefile2logfile(Convert),
    /// 加载数据库并打印非空持久化表和记录数
    Test { path: PathBuf },
}

#[derive(Args)]
#[command(arg_required_else_help = true)]
struct Convert {
    /// 源 pi_db 根目录
    src: PathBuf,
    /// 目标 pi_db 根目录
    out: PathBuf,
    /// 每次写事务的最大记录数
    #[arg(short, long, default_value = "10000")]
    batch: NonZeroUsize,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    env_logger::init();
    let _clock = startup_global_time_loop(100);
    let rt = MultiTaskRuntimeBuilder::default().build();
    let start = Instant::now();
    // 从主线程驱动 startup，避免 WAL 重放时阻塞执行恢复任务的 worker。
    futures::executor::block_on(async {
        match cli.command {
            Command::Logfile2btreefile(args) => {
                conversion::convert(&rt, args, KVDBTableType::BtreeOrdTab).await
            }
            Command::Btreefile2logfile(args) => {
                conversion::convert(&rt, args, KVDBTableType::LogOrdTab).await
            }
            Command::Test { path } => conversion::inspect(&rt, &path).await,
        }
    })?;
    println!("完成，耗时 {:.2?}", start.elapsed());
    Ok(())
}
