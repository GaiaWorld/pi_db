//! 仅验证调用者读到的关闭错误（close error）。这些测试不需要运行数据库或制造存储故障。

use std::{
    error::Error,
    io::{self, Write},
    path::PathBuf,
    ptr,
    sync::Arc,
};

use pi_atom::Atom;
use pi_db::db::{CloseError, CloseFailure};
use pi_guid::Guid;

/// 启动中的调用被拒绝，不等于整轮失败；调用者能读到原因且不需要访问存储。
#[test]
fn test_initializing_refusal_is_not_a_terminal_failure() {
    let error = CloseError::Initializing;

    let message = error.to_string();
    assert!(message.contains("正在初始化"), "未说明拒绝原因：{message}");
    assert!(
        message.contains("未发起关闭"),
        "可能被误认为已经开始关闭：{message}"
    );
    assert!(error.causes().is_empty());
    assert!(error.source().is_none());
}

/// 两个引擎（engine）使用相同表名和路径；第二条没有根事务标识（TID）或检查点（checkpoint）。
fn two_failures(first: Arc<io::Error>) -> Arc<[CloseFailure]> {
    let table = Atom::from("orders");
    let path = PathBuf::from("unopened-file.redb");
    Arc::from([
        CloseFailure {
            stage: "write-back",
            table: Some(table.clone()),
            path: Some(path.clone()),
            engine_id: Some(71249),
            transaction_id: Some(Guid(81093)),
            commit_id: Some(Guid(92357)),
            checkpoint: Some(10639),
            source: first,
        },
        CloseFailure {
            stage: "engine-close",
            table: Some(table),
            path: Some(path),
            engine_id: Some(45713),
            transaction_id: None,
            commit_id: None,
            checkpoint: None,
            source: Arc::new(io::Error::other("second-source")),
        },
    ])
}

/// 原始切片及每个来源均可借用；标准错误链（error chain）的首项可按原类型取回。
/// 即使第一个调用者离开，另一个持有者仍看到同一集合，同名引擎不会被合并。
#[test]
fn test_terminal_causes_and_first_source_preserve_identity() {
    let first = Arc::new(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "first-source",
    ));
    let records = two_failures(first.clone());
    let error = CloseError::Failed(records.clone());
    let other = error.clone();
    assert!(ptr::eq(error.causes(), records.as_ref()));
    drop(error);
    assert!(ptr::eq(other.causes(), records.as_ref()));
    let original = other.source().unwrap().downcast_ref::<io::Error>().unwrap();
    assert!(ptr::eq(original, first.as_ref()));
    assert_eq!(other.causes()[1].source.to_string(), "second-source");
}

/// 每条明细保留自己的定位信息，即使表名和路径相同，也不能挪用另一项的身份。
/// 接收端只能容纳第一项时，写入错误必须回到调用者。
#[test]
fn test_terminal_display_reports_each_context_and_propagates_write_errors() {
    let error = CloseError::Failed(two_failures(Arc::new(io::Error::other("first-source"))));
    let message = error.to_string();
    let (before_second, second) = message.split_once("engine-close").expect("缺少第二阶段");
    let (_, first) = before_second
        .split_once("write-back")
        .expect("缺少第一阶段或顺序颠倒");
    for row in [first, second] {
        assert_field(row, "表", "orders");
        assert_field(row, "路径", "unopened-file.redb");
    }
    for (label, value) in [
        ("引擎", "71249"),
        ("TID", "81093"),
        ("CID", "92357"),
        ("检查点", "10639"),
    ] {
        assert_field(first, label, value);
    }
    assert_field(second, "引擎", "45713");
    for only_first in ["71249", "81093", "92357", "10639", "first-source"] {
        assert!(
            first.contains(only_first) && !second.contains(only_first),
            "第一项信息错位：{message}"
        );
    }
    for only_second in ["45713", "second-source"] {
        assert!(
            second.contains(only_second) && !first.contains(only_second),
            "第二项信息错位：{message}"
        );
    }
    for unavailable in ["TID", "CID", "检查点"] {
        assert!(
            !second.contains(unavailable),
            "缺失身份不能补为零：{second}"
        );
    }

    let mut buffer = vec![0; before_second.len()];
    let err = write!(buffer.as_mut_slice(), "{error}").unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::WriteZero);
}

/// 只识别独立的定位标注；说明里的“失败列表”没有表名，不能当成表字段。
fn field_value<'a>(row: &'a str, label: &str) -> Option<&'a str> {
    let mut parts = row
        .split(|c: char| !(c.is_alphanumeric() || c == '-' || c == '.'))
        .filter(|part| !part.is_empty());
    parts.find(|part| *part == label || (label == "表" && *part == "表名"))?;
    parts.next()
}

/// 验证标注和紧随其后的值是否相符，不依赖分隔标点。
fn assert_field(row: &str, label: &str, value: &str) {
    assert_eq!(
        field_value(row, label),
        Some(value),
        "缺少或错配的标注 {label}：{row}"
    );
}

/// 根事务标识（TID）可以早于提交标识（CID）；只有前者时仍能定位，不能编造后者。
#[test]
fn test_terminal_display_before_commit_id_assignment() {
    let error = CloseError::Failed(Arc::from([CloseFailure {
        stage: "before-commit",
        table: None,
        path: None,
        engine_id: None,
        transaction_id: Some(Guid(81093)),
        commit_id: None,
        checkpoint: None,
        source: Arc::new(io::Error::other("no-commit-id")),
    }]));
    let message = error.to_string();
    assert_field(&message, "TID", "81093");
    assert!(!message.contains("CID"), "虚构了提交标识（CID）：{message}");
}

/// 没有任何表或文件定位信息时，仍保留阶段和原始来源，不虚构所属表或路径。
#[test]
fn test_database_wide_failure_without_table_context() {
    let error = CloseError::Failed(Arc::from([CloseFailure {
        stage: "final-confirmation",
        table: None,
        path: None,
        engine_id: None,
        transaction_id: None,
        commit_id: None,
        checkpoint: None,
        source: Arc::new(io::Error::other("outcome-unknown")),
    }]));
    assert_eq!(error.causes().len(), 1);
    let message = error.to_string();
    assert!(message.contains("final-confirmation") && message.contains("outcome-unknown"));
    for unavailable in ["表", "路径", "引擎", "TID", "CID", "检查点"] {
        assert!(
            field_value(&message, unavailable).is_none(),
            "引入了未知的定位信息：{message}"
        );
    }
}
