use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use futures::executor::block_on;
use pi_async_rt::rt::{multi_thread::MultiTaskRuntimeBuilder, startup_global_time_loop};
use pi_db::KVDBTableType;

mod conversion;
mod inspect;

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
    /// 加载数据库并打印表和记录数
    #[command(arg_required_else_help = true)]
    Test { path: String },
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
    env_logger::init();
    let _clock = startup_global_time_loop(100);
    let cli = Cli::parse();
    let (args, target) = match cli.command {
        Command::Logfile2btreefile(args) => (args, KVDBTableType::BtreeOrdTab),
        Command::Btreefile2logfile(args) => (args, KVDBTableType::LogOrdTab),
        Command::Test { path } => {
            if Path::new(&path).exists() {
                println!("r:{:?}", inspect::db_test(path));
            } else {
                println!("path:{:?} not exist", path);
            }
            return Ok(());
        }
    };
    // 两个转换命令由主线程驱动 startup。
    let rt = MultiTaskRuntimeBuilder::default().build();
    let start = Instant::now();
    block_on(conversion::convert(&rt, args, target))?;
    println!("完成，耗时 {:.2?}", start.elapsed());
    Ok(())
}
