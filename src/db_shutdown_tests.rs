use std::{sync::{Arc, Barrier}, thread, time::{Duration, Instant}};

use futures::FutureExt;

use super::{CloseControl, Group, published_in_time};
use crate::db::{CloseError, CloseStatus};

/// 单工作线程保证首次轮询返回时文件任务尚未执行。取消建表等待后，排空必须等目录操作
/// 真正结束，且不应替已离开的调用者继续打开表文件。
#[test]
fn cancelled_btree_open_keeps_only_submitted_directory_work() {
    use pi_async_rt::rt::{multi_thread::MultiTaskRuntimeBuilder, AsyncRuntime};
    use pi_atom::Atom;
    use pi_store::commit_logger::CommitLogger;
    use crate::tables::b_tree_ord_table::BtreeOrderedTable;

    let rt = MultiTaskRuntimeBuilder::default().init_worker_size(1).set_worker_limit(1, 1).build();
    let directory = std::env::temp_dir().join(format!("pi_db_cancelled_open_{}_{}", std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
    let path = directory.clone();
    let worker = rt.clone();
    let (send, recv) = std::sync::mpsc::channel();
    rt.spawn(async move {
        let db = CloseControl::new();
        db.running();
        let open = BtreeOrderedTable::<usize, CommitLogger>::try_new_with_owner(
            worker, path.clone(), Atom::from("cancelled_open"), 0, false, 1024, 60_000, false, None, Some(&db));
        let waiting_for_directory = open.now_or_never().is_none();
        db.begin(None);
        let pending = db.drained(Group::Work).now_or_never().is_none();
        db.drained(Group::Work).await;
        send.send((waiting_for_directory, pending, path.is_dir(), path.join("table.dat").exists())).unwrap();
    }).unwrap();
    let observed = recv.recv_timeout(Duration::from_secs(10)).unwrap();
    if directory.is_dir() { std::fs::remove_dir_all(directory).unwrap(); }
    assert_eq!(observed, (true, true, true, false), "关闭须等已投递目录操作，取消后不再打开引擎");
}

/// 终结时仍在执行的操作先退出；仅保留旧根副本不应继续阻塞，也不能重新取得使用权。
#[test]
fn test_close_root_waits_for_operation_but_not_terminal_handles() {
    let db = CloseControl::new();
    let reader = super::RootLease::new(db.clone(), false);
    let reading = reader.enter().unwrap();
    assert!(!db.is_drained(Group::Work), "已受理的点读须保留至返回");
    drop(reading);
    assert!(db.is_drained(Group::Work));
    let root = super::RootLease::new(db.clone(), true);
    root.persist();
    root.touch_btree();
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

/// 已经交付的前缀可保留。关闭后旧流立即终止，保留未耗尽的流不会阻止关文件。
#[test]
fn old_stream_refuses_next_item_without_holding_close() {
    use futures::StreamExt;
    let db = CloseControl::new();
    db.running();
    let mut rows = super::gate_stream(futures::stream::iter([17, 23]).boxed(), db.clone());
    assert_eq!(rows.next().now_or_never(), Some(Some(17)));
    db.begin(None);
    assert!(db.is_drained(Group::Work));
    assert_eq!(rows.next().now_or_never(), Some(None));
    assert_eq!(rows.next().now_or_never(), Some(None));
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

/// 读钟前暂停，期间已在截止前发布，恢复后的单次裁决必须给出终态。
#[test]
fn deadline_observer_resumes_after_an_in_time_publication() {
    let db = CloseControl::new();
    db.running();
    db.begin(None);
    let start = Instant::now();
    let budget = Duration::from_secs(2);
    let answer = db.wait_result(start, Some(budget), || {
        db.publish();
        start + budget + Duration::from_nanos(1)
    });
    assert!(matches!(answer, Some(Ok(true))));
}

/// 同一时钟刻度可被重复读取。截止时刻仍可发布成功，只有越过它才能固定未完成。
#[test]
fn terminal_at_exact_deadline_matches_previous_poll() {
    let db = CloseControl::new();
    db.running();
    db.begin(None);
    let start = Instant::now();
    let limit = Duration::from_millis(1);
    let deadline = start + limit;
    assert!(db.wait_result(start, Some(limit), || deadline).is_none());
    db.publish_with_clock(Vec::new(), || deadline);
    assert!(matches!(db.wait_result(start, Some(limit), || deadline), Some(Ok(true))));
}

/// 发布者取时后暂停。已返回到期的观察不能被同一截止时刻的另一次观察反转。
#[test]
fn deadline_publication_interrupted_after_clock_sample() {
    let db = CloseControl::new();
    db.running();
    db.begin(None);
    let (sampled, reached) = std::sync::mpsc::channel();
    let (release, paused) = std::sync::mpsc::channel();
    let start = thread::scope(|scope| {
        let owner = db.clone();
        scope.spawn(move || owner.publish_with_clock(Vec::new(), || {
            let at = Instant::now();
            sampled.send(at).unwrap();
            paused.recv_timeout(Duration::from_secs(5)).unwrap();
            at
        }));
        let deadline = reached.recv_timeout(Duration::from_secs(5)).unwrap();
        while Instant::now() <= deadline { thread::yield_now(); }
        let start = deadline - Duration::from_millis(1);
        let limit = Some(Duration::from_millis(1));
        let first = db.wait_result(start, limit, Instant::now);
        release.send(()).unwrap();
        assert!(matches!(first, Some(Ok(false))));
        start
    });
    assert!(matches!(db.wait_result(start, Some(Duration::from_millis(1)), Instant::now), Some(Ok(false))));
    // 同一瞬间的预算必须得到同一裁决，和轮询先后无关。
    // 还要在发布线程确实退出后再次读取。
}

/// 从普通线程首次轮询时，计时登记必须先移交给所属运行时（runtime）。
/// 在唯一工作线程恢复前取消，不得留下持有整个实例的计时工作。
#[test]
fn positive_wait_hands_timer_registration_to_its_own_runtime() {
    use std::sync::mpsc;
    use pi_async_rt::rt::{multi_thread::MultiTaskRuntimeBuilder, AsyncRuntime};

    let rt = MultiTaskRuntimeBuilder::default().init_worker_size(1).set_worker_limit(1, 1).build();
    let (entered, active) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    rt.spawn(async move {
        entered.send(()).unwrap();
        gate.recv_timeout(Duration::from_secs(10)).unwrap();
    }).unwrap();
    active.recv_timeout(Duration::from_secs(10)).unwrap();
    // 队列长度是两个饱和计数之差。在已暂停的工作线程前放入已知任务，
    // 先验证再投递一项确实能观测到 +1，再用同一观察点检查计时登记。
    rt.spawn(async {}).unwrap();
    rt.spawn(async {}).unwrap();
    let calibration = rt.len();
    rt.spawn(async {}).unwrap();
    let initial = rt.len();
    assert_eq!(initial, calibration + 1);
    let db = CloseControl::new();
    db.running();
    let weak = Arc::downgrade(&db);
    let mut waiting = Box::pin(db.request(rt.clone(), Some(Duration::MAX)));
    let pending = waiting.as_mut().now_or_never().is_none();
    let handed_off = rt.len() > initial;
    drop(waiting);
    drop(db);
    let released = weak.upgrade().is_none();
    release.send(()).unwrap();
    assert!(pending && released);
    assert!(handed_off, "调用方只能交付定时工作，由数据库运行时登记并驱动时限");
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

/// 系统连续拒绝创建线程时仍须保有全部文件，成功移交后只在同一原生线程关闭一次。
#[test]
fn file_thread_refusal_keeps_all_engines_and_distinct_errors() {
    use std::sync::mpsc;
    use pi_async_rt::rt::{multi_thread::{MultiTaskRuntimeBuilder, StealableTaskPool}, AsyncRuntime};

    for timers in [true, false] {
        let builder = MultiTaskRuntimeBuilder::new(StealableTaskPool::<()>::default());
        let builder = if timers { builder.set_timer_interval(1) } else { builder };
        let rt = builder.init_worker_size(1).set_worker_limit(1, 1).build();
        let drive = rt.clone();
        let unique = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let path = std::env::temp_dir().join(format!("pi_db_file_retry_{}_{unique}_{timers}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        let paths = [path.join("first.redb"), path.join("second.redb")];
        let (attempted, observations) = mpsc::channel();
        let engines: Vec<super::Engine> = paths.iter().enumerate().map(|(n, path)| {
            let file = redb::Database::create(path).unwrap();
            let attempted = attempted.clone();
            Box::new(move || {
                attempted.send((n, thread::current().id())).unwrap();
                file.close().map_err(|e| super::failure("测试文件关闭", e))
            }) as super::Engine
        }).collect();
        drop(attempted);
        let db = CloseControl::new();
        let (launched, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let (finished, result) = mpsc::channel();
        let owner = db.clone();
        db.running();
        db.begin(None);
        rt.spawn(async move {
            let caller = thread::current().id();
            let mut attempts = Vec::new();
            let mut gate = Some(gate);
            owner.finish_files(&drive, Vec::new(), |_| panic!("空文件集合不应开线程")).await;
            owner.finish_files(&drive, engines, |job| {
                attempts.push(Instant::now());
                match attempts.len() {
                    1 | 2 => return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock, "线程配额未释放")),
                    3 => return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "线程创建中断")),
                    4 => return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock, "另一项配额限制")),
                    5 | 6 => return Err(std::io::Error::from_raw_os_error(11)),
                    _ => (),
                }
                let wait = gate.take().unwrap();
                let (ready, observer) = (launched.clone(), caller);
                thread::Builder::new().spawn(move || {
                    ready.send(observer).unwrap();
                    wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    job();
                }).map(drop)
            }).await;
            owner.publish();
            finished.send(attempts).unwrap();
        }).unwrap();
        let coordinator = started.recv_timeout(Duration::from_secs(5));
        if coordinator.is_err() {
            panic!("文件线程启动被拒绝后必须自主重试并显式关闭两个文件");
        }
        assert!(matches!(db.status(), CloseStatus::Closing));
        assert!(result.try_recv().is_err());
        assert!(matches!(db.request(rt.clone(), Some(Duration::ZERO)).now_or_never(), Some(Ok(false))));
        for file in &paths {
            assert!(matches!(redb::Database::open(file), Err(redb::DatabaseError::DatabaseAlreadyOpen)));
        }
        release.send(()).unwrap();
        let attempts = result.recv_timeout(Duration::from_secs(5)).unwrap();
        let files: Vec<_> = observations.try_iter().collect();
        assert_eq!(files.len(), 2);
        assert_eq!((files[0].0, files[1].0), (0, 1));
        assert_eq!(files[0].1, files[1].1);
        assert_ne!(files[0].1, coordinator.unwrap());
        assert_eq!(attempts.len(), 7);
        assert!(attempts.windows(2).all(|pair| pair[1].duration_since(pair[0]) >= Duration::from_millis(100)));
        let CloseStatus::Failed(error) = db.status() else { panic!("应保留每个不同的系统拒绝原因"); };
        let causes: Vec<_> = error.causes().iter().map(|cause| {
            assert_eq!(cause.stage, "启动文件关闭线程");
            let source = cause.source.downcast_ref::<std::io::Error>().unwrap();
            (source.kind(), source.raw_os_error(), source.to_string())
        }).collect();
        let os_error = std::io::Error::from_raw_os_error(11);
        assert_eq!(causes, [
            (std::io::ErrorKind::WouldBlock, None, "线程配额未释放".into()),
            (std::io::ErrorKind::Interrupted, None, "线程创建中断".into()),
            (std::io::ErrorKind::WouldBlock, None, "另一项配额限制".into()),
            (os_error.kind(), Some(11), os_error.to_string()),
        ]);
        for file in paths { redb::Database::open(file).unwrap().close().unwrap(); }
        std::fs::remove_dir_all(path).unwrap();
    }
}

/// B 树投递失败时独立构造器沿用原返回值，受管 B 树保存原始原因。
#[test]
fn dispatch_refusal_preserves_standalone_and_managed_contracts() {
    use super::ManagedTable;
    use pi_atom::Atom;
    use pi_guid::Guid;
    let control = CloseControl::new();
    let managed = ManagedTable::new(&control);
    let path = std::path::Path::new("test-file");
    let fail = |owner| ManagedTable::dispatch_failed(owner, Atom::from("test-table"), Some(path),
        Some(Guid(11)), Some(Guid(12)), std::io::Error::from_raw_os_error(11));
    assert!(fail(None).is_ok(), "独立表应保留原提交返回约定");
    assert!(matches!(fail(Some(&managed)).unwrap_err().level(), pi_async_transaction::ErrorLevel::Fatal));
    control.running();
    control.begin(None);
    control.publish();
    let CloseStatus::Failed(error) = control.status() else { panic!("受管表投递失败须有关闭错误"); };
    assert_eq!(error.causes().len(), 1);
    let cause = &error.causes()[0];
    assert_eq!(cause.table, Some(Atom::from("test-table")));
    assert_eq!(cause.path.as_deref(), Some(path));
    assert_eq!(cause.engine_id, Some(managed.id));
    assert_eq!(cause.transaction_id, Some(Guid(11)));
    assert_eq!(cause.commit_id, Some(Guid(12)));
    assert_eq!(cause.source.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), Some(11));
}
