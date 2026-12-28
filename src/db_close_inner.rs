use std::{error::Error, fmt};

use super::{CloseError, CloseFailure};

pub(super) fn causes(_error: &CloseError) -> &[CloseFailure] {
    todo!("按关闭错误借用原有切片：初始化错误为空，终态失败不复制、不排序、不丢弃任何原因")
}

pub(super) fn format_error(_error: &CloseError, _out: &mut fmt::Formatter<'_>) -> fmt::Result {
    todo!("初始化被拒时说明数据库仍在启动且未发起关闭；终态失败逐项输出阶段、已知对象和原始错误，不打开文件，传回格式化错误")
}

pub(super) fn first_source(_error: &CloseError) -> Option<&(dyn Error + 'static)> {
    todo!("初始化错误没有外部错误来源；终态失败借用第一项的原始来源，完整集合仍由 causes 提供")
}
