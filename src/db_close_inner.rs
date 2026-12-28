use std::{error::Error, fmt};

use super::{CloseError, CloseFailure};

// 三个入口只读取已保存的错误。共享身份、逐项说明及输出中断见 tests/close_error_contract.rs。
pub(super) fn causes(error: &CloseError) -> &[CloseFailure] {
    match error {
        CloseError::Initializing => &[],
        CloseError::Failed(failures) => failures,
    }
}

pub(super) fn format_error(error: &CloseError, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    match error {
        CloseError::Initializing => out.write_str("数据库正在初始化，未发起关闭"),
        CloseError::Failed(failures) => {
            write!(out, "数据库关闭失败（共 {} 项）", failures.len())?;
            for failure in failures.iter() {
                write!(out, "；阶段={}", failure.stage)?;
                if let Some(table) = &failure.table {
                    write!(out, " 表={table}")?;
                }
                if let Some(path) = &failure.path {
                    write!(out, " 路径={}", path.display())?;
                }
                if let Some(id) = failure.engine_id {
                    write!(out, " 引擎={id}")?;
                }
                if let Some(tid) = &failure.transaction_id {
                    write!(out, " TID={}", tid.0)?;
                }
                if let Some(cid) = &failure.commit_id {
                    write!(out, " CID={}", cid.0)?;
                }
                if let Some(checkpoint) = failure.checkpoint {
                    write!(out, " 检查点={checkpoint}")?;
                }
                write!(out, "：{}", failure.source)?;
            }
            Ok(())
        }
    }
}

pub(super) fn first_source(error: &CloseError) -> Option<&(dyn Error + 'static)> {
    let first = error.causes().first()?;
    Some(first.source.as_ref())
}
