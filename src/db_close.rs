//! 数据库实例（database instance）的关闭状态、调用错误及逐项失败原因。

use std::{error::Error, fmt, path::PathBuf, sync::Arc};

use pi_atom::Atom;
use pi_guid::Guid;

#[path = "db_close_inner.rs"]
mod inner;

/// 某一次同步查询看到的实例状态（instance state）。持有快照不会阻止实例向前推进。
#[derive(Clone, Debug)]
pub enum CloseStatus {
    /// 正在初始化（initializing）：启动本实例已开始，但尚未成功完成。
    Initializing,
    /// 正在运行（running）：启动本实例已成功完成，首次有效关闭尚未发起。
    Running,
    /// 正在关闭（closing）：新业务不再受理；已受理工作或文件收尾仍在进行。
    Closing,
    /// 关闭成功（closed）：必要的收尾全部成功，之后的查询仍然成功。
    Closed,
    /// 关闭失败（failed）：保存本轮终态的全部原因；实例不会在此处返回初始化调用错误。
    Failed(CloseError),
}

/// 关闭错误（close error）。一次调用被拒绝，与整个实例最终关闭失败是两件事。
/// 到期尚未完成使用等待结果中的 `Ok(false)`，不属于此类型。
#[derive(Clone, Debug)]
pub enum CloseError {
    /// 调用时仍正在初始化（initializing）。关闭没有开始，也不会在启动成功后自动发起。
    Initializing,
    /// 本轮已经结束，但有失败或结果不确定的工作。实例返回的集合非空，所有调用者共享它。
    Failed(Arc<[CloseFailure]>),
}

/// 单项关闭失败（close failure）。不同打开实例即使同名、同路径也可以分别报告。
/// 未取得的身份或检查点（checkpoint）用 `None` 表示，不据此推断日志已确认。
#[derive(Debug)]
pub struct CloseFailure {
    /// 出错的操作阶段；用于定位，不是持久化格式（file format）或恢复指令。
    pub stage: &'static str,
    /// 涉及的逻辑表名；不属于某张表的原因可为空。
    pub table: Option<Atom>,
    /// 已知时保存操作涉及的文件路径；未取得真实路径时为空。
    pub path: Option<PathBuf>,
    /// 本实例内一次打开的表引擎身份（engine identity），与可复用的表名分开。
    pub engine_id: Option<u64>,
    /// 已知的根事务标识（TID），可以早于提交标识的分配。
    pub transaction_id: Option<Guid>,
    /// 已知的提交标识（CID），用于和根前导日志（WAL）对应。
    pub commit_id: Option<Guid>,
    /// 已取得的检查点（checkpoint）；仅为恢复线索，不保证日志仍可自动重放。
    pub checkpoint: Option<usize>,
    /// 实际错误或可定位的不确定原因，保留可得的原始错误链（error chain）。
    pub source: Arc<dyn Error + Send + Sync + 'static>,
}

impl CloseError {
    /// 借用整轮的错误集合，O(1)，不分配或访问文件；初始化调用错误返回空切片。
    pub fn causes(&self) -> &[CloseFailure] {
        todo!("借用错误原因：初始化错误为空；关闭失败保留所有原始条目及顺序，不分配")
    }
}

impl fmt::Display for CloseError {
    /// 写出初始化被拒的具体原因，或逐项写出本轮已保存的失败和可得身份。
    fn fmt(&self, _out: &mut fmt::Formatter<'_>) -> fmt::Result {
        todo!("区分初始化时拒绝关闭和整轮失败；输出全部可定位原因，传播格式化写入错误")
    }
}

impl Error for CloseError {
    /// 标准错误链（error chain）仅容纳一个直接来源；全部来源通过 `causes()` 获取。
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        todo!("借用第一个实际错误来源；没有来源时返回 None，不丢失完整原因集合")
    }
}
