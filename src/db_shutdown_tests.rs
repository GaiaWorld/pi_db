use std::{sync::{Arc, Barrier}, thread, time::{Duration, Instant}};

use futures::FutureExt;

use super::{CloseControl, Group, published_in_time};
use crate::db::{CloseError, CloseStatus};

/// 终结时仍在执行的操作先退出；仅保留旧根副本不应继续阻塞，也不能重新取得使用权。
#[test]
fn test_close_root_waits_for_operation_but_not_terminal_handles() {
    let db = CloseControl::new();
    let root = super::RootLease::new(db.admit().unwrap());
    let active = root.enter().unwrap();
    db.running();
    db.begin(None);
    root.end();
    assert!(root.enter().is_none());
    assert!(db.drained(Group::Work).now_or_never().is_none());
    drop(active);
    assert!(db.drained(Group::Work).now_or_never().is_some());
    root.end();
}

/// 最后一条 Some 不是耗尽；得到 None 或提前丢弃后，本实例才不再等这个流（stream）。
#[test]
fn test_close_stream_tracks_exhaustion_and_drop() {
    use futures::StreamExt;
    for exhaust in [false, true] {
        let db = CloseControl::new();
        db.running();
        let mut rows = super::track_stream(futures::stream::iter([17]).boxed(), db.admit().unwrap());
        db.begin(None);
        assert_eq!(rows.next().now_or_never(), Some(Some(17)));
        assert!(db.drained(Group::Work).now_or_never().is_none());
        if exhaust {
            assert_eq!(rows.next().now_or_never(), Some(None));
            assert!(db.drained(Group::Work).now_or_never().is_some());
        }
        drop(rows);
        assert!(db.drained(Group::Work).now_or_never().is_some());
    }
}

/// 初始化时固定拒绝；调用零时长关闭本身即停止受理，所有副本只能发起同一轮。
#[test]
fn test_close_starts_once_at_call_and_preserves_early_refusal() {
    let db = CloseControl::new();
    let (launch, _, early) = db.begin(None);
    assert!(!launch && matches!(db.status(), CloseStatus::Initializing));
    db.running();
    let barrier = Arc::new(Barrier::new(5));
    let winners = thread::scope(|s| {
        let threads: Vec<_> = (0..4).map(|_| s.spawn(|| {
            barrier.wait();
            let (launch, _, fixed) = db.begin(Some(Duration::ZERO));
            assert!(matches!(fixed, Some(Ok(false))));
            usize::from(launch)
        })).collect();
        barrier.wait();
        threads.into_iter().map(|thread| thread.join().unwrap()).sum::<usize>()
    });
    assert_eq!(winners, 1);
    assert!(matches!(early, Some(Err(CloseError::Initializing))));
    assert!(matches!(db.status(), CloseStatus::Closing));
    assert!(db.admit().is_none());
}

/// 父责任移交给后继后，最后一个实际持有者离开才允许排空。
#[test]
fn test_close_drain_keeps_admitted_successor() {
    let db = CloseControl::new();
    db.running();
    let parent = db.admit().unwrap();
    db.begin(None);
    let successor = db.track(Group::Work);
    drop(parent);
    assert!(db.drained(Group::Work).now_or_never().is_none());
    drop(successor);
    assert!(db.drained(Group::Work).now_or_never().is_some());
}

/// 终态（terminal state）在截止时刻已可见则优先；晚发布及超长预算均不借助真实休眠。
#[test]
fn test_close_deadline_uses_publication_time_without_overflow() {
    let start = Instant::now();
    let budget = Duration::from_millis(2);
    assert!(published_in_time(start, start, Duration::ZERO));
    assert!(published_in_time(start, start + budget, budget));
    assert!(!published_in_time(start, start + budget + Duration::from_nanos(1), budget));
    assert!(published_in_time(start, start + budget, Duration::MAX));
}

/// 初始化失败要释放内部后台工作，但不能把早到的关闭请求变成一次有效关闭。
#[test]
fn test_failed_start_stops_its_workers_without_publishing_close() {
    let db = CloseControl::new();
    let guard = super::Startup(db.clone());
    let stop = db.stopping();
    let (_, _, early) = db.begin(Some(Duration::MAX));
    drop(guard);
    assert!(matches!(early, Some(Err(CloseError::Initializing))));
    assert!(stop.is_closed());
    assert_eq!(db.wait_replay().now_or_never(), Some(false));
    assert!(db.admit().is_none());
    assert!(matches!(db.status(), CloseStatus::Initializing));
}

/// 定时器未被轮询也不影响裁决：同一终态按各自起点和时限返回。
#[test]
fn test_late_poll_observes_each_call_deadline_and_the_same_error() {
    use pi_async_rt::rt::multi_thread::MultiTaskRuntimeBuilder;
    let db = CloseControl::new();
    let rt = MultiTaskRuntimeBuilder::default().init_worker_size(2).build();
    let early = db.request(rt.clone(), None);
    let early_timed = db.request(rt.clone(), Some(Duration::from_millis(2)));
    let early_zero = db.request(rt.clone(), Some(Duration::ZERO));
    db.running();
    let at = Instant::now();
    let past = at.checked_sub(Duration::from_secs(2)).unwrap();
    let expired = db.clone().wait(rt.clone(), past, Some(Duration::from_millis(1)), None);
    let within = db.request(rt.clone(), Some(Duration::MAX));
    db.record(super::failure("回写", std::io::Error::other("原始错误")));
    db.publish();
    for early in [early, early_timed, early_zero] {
        assert!(matches!(early.now_or_never(), Some(Err(CloseError::Initializing))));
    }
    assert!(matches!(expired.now_or_never(), Some(Ok(false))));
    let first = within.now_or_never().unwrap().unwrap_err();
    let second = db.request(rt, Some(Duration::ZERO)).now_or_never().unwrap().unwrap_err();
    assert_eq!(first.causes().len(), 1);
    assert!(std::ptr::eq(first.causes(), second.causes()));
}
