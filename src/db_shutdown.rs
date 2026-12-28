//! 一个数据库实例（database instance）的受理、排空和终态发布。

use std::{error::Error, future::Future, pin::Pin, task::{Context, Poll}, path::PathBuf, sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::{Duration, Instant}};
use async_channel::{bounded, Receiver, Sender};
use futures::{future::{select, BoxFuture, Either}, stream::{BoxStream, Stream}, FutureExt};
use pi_atom::Atom;
use pi_guid::Guid;
use pi_async_transaction::AsyncCommitLog;
use pi_hash::XHashMap;
use pi_async_rt::{lock::spin_lock::SpinLock, rt::{AsyncRuntime, multi_thread::MultiTaskRuntime}};
use super::{CloseError, CloseFailure, CloseStatus};

// 一个排空者依次等：前台及其派生投递、表后台、日志确认、事件消费者。
#[derive(Clone, Copy)]
pub(crate) enum Group { Work, Workers, Confirm, Listener }

pub(crate) struct Work { owner: Arc<CloseControl>, group: Option<Group> }

impl Work {
    pub(crate) fn control(&self) -> &Arc<CloseControl> { &self.owner }

    // 日志轮换或文件整理已受理后，取消调用方的等待不应丢弃仍在访问文件的操作。
    pub(super) async fn run<T: Send + 'static>(self, rt: &MultiTaskRuntime<()>,
        operation: impl Future<Output = std::io::Result<T>> + Send + 'static) -> std::io::Result<T> {
        let (tx, rx) = bounded(1);
        rt.spawn(async move {
            let result = operation.await;
            let _ = tx.try_send(result);
            drop(self);
        })?;
        rx.recv().await.map_err(std::io::Error::other)?
    }
}

/// 每个根只向实例登记一次；最高位关闭动作入口，低位是已进入的调用数。
/// 与登记副本分离，终结后只等已经获准的动作。不会在逐键循环中加锁。
pub(super) struct RootLease { owner: Arc<CloseControl>, uses: AtomicUsize }
pub(super) struct RootUse<'a>(&'a RootLease);
const ENDED: usize = 1 << (usize::BITS - 1);

impl RootLease {
    pub(super) fn new(mut work: Work) -> Self {
        // 把单份计数的释放责任由 Work 交给最后的动作或 end。
        work.group.take();
        Self { owner: work.owner.clone(), uses: AtomicUsize::new(0) }
    }

    pub(super) fn enter(&self) -> Option<RootUse<'_>> {
        self.uses.fetch_update(Ordering::AcqRel, Ordering::Acquire,
            |n| (n < ENDED - 1).then_some(n.wrapping_add(1))).ok()?;
        Some(RootUse(self))
    }

    pub(super) fn end(&self) {
        if self.uses.fetch_or(ENDED, Ordering::AcqRel) == 0 { self.owner.release(Group::Work); }
    }

    pub(super) fn ended(&self) -> bool { self.uses.load(Ordering::Acquire) & ENDED != 0 }
}

impl Drop for RootUse<'_> {
    fn drop(&mut self) {
        if self.0.uses.fetch_sub(1, Ordering::AcqRel) == ENDED + 1 { self.0.owner.release(Group::Work); }
    }
}

pub(super) fn track_stream<'a, T: Send + 'a>(stream: BoxStream<'a, T>, work: Work) -> BoxStream<'a, T> {
    // 字段按声明顺序析构，连 Pending 后直接 drop 也先释放读事务，再通知关闭者。
    struct Tracked<'a, T>(Option<(BoxStream<'a, T>, Work)>);
    impl<T> Stream for Tracked<'_, T> {
        type Item = T;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
            let Some((stream, _)) = self.0.as_mut() else { return Poll::Ready(None); };
            let result = stream.as_mut().poll_next(cx);
            if matches!(result, Poll::Ready(None)) { self.0.take(); }
            result
        }
    }
    Box::pin(Tracked(Some((stream, work))))
}

pub(crate) struct CloseControl {
    state: SpinLock<State>,
    changed: (Sender<()>, Receiver<()>),
    finished: (Sender<()>, Receiver<()>),
    stop: (Sender<()>, Receiver<()>),
    replay_complete: (Sender<()>, Receiver<()>),
}

struct State {
    status: CloseStatus,
    published: Option<Instant>,
    counts: [usize; 4],
    failures: Vec<CloseFailure>,
    // 仅登记确实要提交根日志的身份，直到实际确认成功或获得对应的详细错误。
    pending: XHashMap<Guid, Guid>,
    unproven_io: bool,
    startup_aborted: bool,
    replay_ok: bool,
    tables: Vec<(Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>, Option<Engine>)>,
}

// 所有索取文件所有权的动作发生在表回写及确认已静止后；慢关闭在锁外串行执行。
pub(crate) type Engine = Box<dyn FnOnce() -> Result<(), CloseFailure> + Send>;

/// 若启动出错或被取消，只清理该次已创建的资源；早到的调用者仍看到初始化错误。
pub(super) struct Startup(pub(super) Arc<CloseControl>);

impl Drop for Startup {
    fn drop(&mut self) {
        {
            let mut state = self.0.state.lock();
            if !matches!(state.status, CloseStatus::Initializing) { return; }
            state.startup_aborted = true;
        }
        self.0.replay_complete.0.close();
        self.0.stop.0.close();
    }
}

pub(crate) fn failure(stage: &'static str, source: impl Error + Send + Sync + 'static) -> CloseFailure {
    CloseFailure { stage, table: None, path: None, engine_id: None, transaction_id: None,
                   commit_id: None, checkpoint: None, source: Arc::new(source) }
}

// 表只保存弱引用，管理器可保留待处理的表而不形成引用环。
pub(crate) struct ManagedTable {
    pub(crate) owner: std::sync::Weak<CloseControl>,
    pub(crate) id: u64,
}

impl ManagedTable {
    pub(crate) fn new(owner: &Arc<CloseControl>) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self { owner: Arc::downgrade(owner), id: NEXT.fetch_add(1, Ordering::Relaxed) }
    }

    pub(crate) fn report(&self, stage: &'static str, table: Atom, path: Option<PathBuf>,
                         tid: Option<Guid>, cid: Option<Guid>, source: Arc<dyn Error + Send + Sync>) {
        if let Some(db) = self.owner.upgrade() {
            db.record(CloseFailure {stage, table:Some(table), path, engine_id:Some(self.id),
                transaction_id:tid, commit_id:cid, checkpoint:None, source});
        }
    }
}

// 等到停止信号或仅到下一次定时回写。定时器在被轮询前先检查停止状态。
pub(crate) async fn next_tick(rt: &MultiTaskRuntime<()>, interval: usize, stop: Option<&Receiver<()>>) -> bool {
    if let Some(stop) = stop {
        if stop.is_closed() { return false; }
        let stopping = stop.recv();
        futures::pin_mut!(stopping);
        matches!(select(stopping, rt.timeout(interval)).await, Either::Right(_)) && !stop.is_closed()
    } else { rt.timeout(interval).await; true }
}

impl CloseControl {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { state: SpinLock::new(State { status: CloseStatus::Initializing,
            published: None, counts: [0; 4], failures: Vec::new(), pending: XHashMap::default(), unproven_io: false,
            startup_aborted: false, replay_ok: false, tables: Vec::new() }),
            changed: bounded(1), finished: bounded(1), stop: bounded(1), replay_complete: bounded(1) })
    }

    pub(crate) fn status(&self) -> CloseStatus { self.state.lock().status.clone() }

    pub(crate) fn running(&self) {
        let mut s = self.state.lock();
        if matches!(s.status, CloseStatus::Initializing) { s.status = CloseStatus::Running; }
    }

    pub(crate) fn admit(self: &Arc<Self>) -> Option<Work> {
        let mut s = self.state.lock();
        if s.startup_aborted || !matches!(s.status, CloseStatus::Initializing | CloseStatus::Running) { return None; }
        s.counts[Group::Work as usize] += 1;
        Some(Work { owner: self.clone(), group: Some(Group::Work) })
    }

    // 仅供已经持有责任的前驱使用，先登记再交出后继。
    pub(crate) fn track(self: &Arc<Self>, group: Group) -> Work {
        self.state.lock().counts[group as usize] += 1;
        Work { owner: self.clone(), group: Some(group) }
    }

    // 只有唯一的关闭工作消费 changed；终态等待者使用单独的广播。
    pub(crate) async fn drained(&self, group: Group) {
        loop {
            {
                let s = self.state.lock();
                if s.counts[group as usize] == 0 && !(matches!(group, Group::Work) && s.unproven_io) { return; }
            }
            let _ = self.changed.1.recv().await;
        }
    }

    pub(crate) fn stopping(&self) -> Receiver<()> { self.stop.1.clone() }

    pub(crate) fn replay_finished(&self) {
        self.state.lock().replay_ok = true;
        self.replay_complete.0.close();
    }

    pub(crate) async fn wait_replay(&self) -> bool {
        let _ = self.replay_complete.1.recv().await;
        self.state.lock().replay_ok
    }

    // 上游的 WAL Future 被取消时没有“已停止文件操作”的凭据，不能用句柄归零替代。
    pub(super) fn unproven_io(&self) { self.state.lock().unproven_io = true; }

    pub(crate) fn record(&self, failure: CloseFailure) { self.state.lock().failures.push(failure); }

    pub(crate) fn expect_confirm(&self, tid: Guid, cid: Guid) {
        self.state.lock().pending.insert(cid, tid);
    }

    pub(crate) fn confirmed(&self, cid: &Guid) { self.state.lock().pending.remove(cid); }

    // 到此处事件、文件和确认均已静止；按单笔身份核对，绝不轮换或清理外部检查点。
    async fn finish_evidence<Log: AsyncCommitLog<Cid = Guid>>(&self, logger: &Log) {
        let (pending, mut failures) = {
            let mut s = self.state.lock();
            (std::mem::take(&mut s.pending), std::mem::take(&mut s.failures))
        };
        if pending.is_empty() && failures.is_empty() { return; }
        let explained: std::collections::HashSet<_> = failures.iter().filter_map(|e| e.commit_id.clone()).collect();
        for (cid, tid) in pending {
            if !explained.contains(&cid) {
                let mut item = failure("根前导日志确认未完成", std::io::Error::other("未取得该笔日志的最终确认结果"));
                item.transaction_id = Some(tid);
                item.commit_id = Some(cid);
                failures.push(item);
            }
        }
        for item in &mut failures {
            if let (None, Some(cid)) = (&item.checkpoint, &item.commit_id) {
                item.checkpoint = logger.check_point_of(cid.clone()).await;
            }
        }
        self.state.lock().failures = failures;
    }

    pub(crate) fn register_table(&self, engine: Option<Engine>, table: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        let entry = (Box::new(table) as _, engine);
        self.state.lock().tables.push(entry);
    }

    pub(crate) async fn flush_tables(&self) -> Vec<Engine> {
        let tables = std::mem::take(&mut self.state.lock().tables);
        let mut engines = Vec::new();
        for (flush, engine) in tables {
            if std::panic::AssertUnwindSafe(async move { flush().await }).catch_unwind().await.is_err() {
                self.record(failure("最后一批表回写", std::io::Error::other("回写异常退出，未确认本批落盘")));
            }
            if let Some(engine) = engine { engines.push(engine); }
        }
        engines
    }

    // 启动成功前先确认关闭执行者已经获运行时受理。运行后，首次调用只广播，
    // 不会因调用者丢弃 future、并发等待或临时拒绝投递而失去关闭的唯一执行者。
    pub(super) fn arm<Log: AsyncCommitLog<Cid = Guid>>(self: &Arc<Self>, rt: &MultiTaskRuntime<()>,
            logger: Log, finish_events: impl FnOnce() + Send + 'static) -> std::io::Result<()> {
        let db = self.clone();
        let stop = self.stopping();
        rt.spawn(async move {
            let _ = stop.recv().await;
            db.drained(Group::Work).await;
            db.drained(Group::Workers).await;
            let engines = db.flush_tables().await;
            db.drained(Group::Confirm).await;
            finish_events();
            db.drained(Group::Listener).await;
            if !engines.is_empty() {
                let (tx, rx) = bounded(1);
                let owner = db.clone();
                match std::thread::Builder::new().name("pi-db-close".into()).spawn(move || {
                    owner.close_engines(engines);
                    let _ = tx.try_send(());
                }) {
                    Ok(_) => if rx.recv().await.is_err() {
                        db.record(failure("文件关闭线程", std::io::Error::other("未收到全部文件的关闭结果")));
                    },
                    Err(e) => db.record(failure("启动文件关闭线程", e)),
                }
            }
            db.finish_evidence(&logger).await;
            db.publish();
        })?;
        Ok(())
    }

    pub(super) fn request(self: &Arc<Self>, rt: MultiTaskRuntime<()>, limit: Option<Duration>)
        -> impl Future<Output=Result<bool, CloseError>> + Send + 'static {
        let (_, start, fixed) = self.begin(limit);
        self.clone().wait(rt, start, limit, fixed)
    }

    pub(crate) fn close_engines(&self, engines: Vec<Engine>) {
        for close in engines {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(close)) {
                Ok(Ok(())) => (),
                Ok(Err(e)) => self.record(e),
                Err(_) => self.record(failure("文件关闭线程", std::io::Error::other("引擎关闭时异常退出"))),
            }
        }
    }

    pub(crate) fn begin(&self, wait: Option<Duration>) -> (bool, Instant, Option<Result<bool, CloseError>>) {
        let start = Instant::now();
        let mut s = self.state.lock();
        if let (Some(d), Some(p)) = (wait, s.published) {
            if d != Duration::ZERO && !published_in_time(start, p, d) { return (false, start, Some(Ok(false))); }
        }
        let launch = match &s.status {
            CloseStatus::Initializing => return (false, start, Some(Err(CloseError::Initializing))),
            CloseStatus::Closed => return (false, start, Some(Ok(true))),
            CloseStatus::Failed(e) => return (false, start, Some(Err(e.clone()))),
            CloseStatus::Closing => false,
            CloseStatus::Running => { s.status = CloseStatus::Closing; true }
        };
        drop(s);
        if launch { self.stop.0.close(); }
        (launch, start, (wait == Some(Duration::ZERO)).then_some(Ok(false)))
    }

    pub(crate) fn publish(&self) {
        let failures = {
            let mut s = self.state.lock();
            if !matches!(s.status, CloseStatus::Closing) { return; }
            std::mem::take(&mut s.failures)
        };
        let result = if failures.is_empty() { CloseStatus::Closed } else {
            CloseStatus::Failed(CloseError::Failed(failures.into()))
        };
        let mut s = self.state.lock();
        s.status = result;
        s.published = Some(Instant::now());
        drop(s);
        self.finished.0.close();
    }

    pub(crate) fn wait(self: Arc<Self>, rt: MultiTaskRuntime<()>, start: Instant, limit: Option<Duration>,
                       fixed: Option<Result<bool, CloseError>>) -> impl Future<Output=Result<bool, CloseError>> + Send + 'static {
        async move {
            if let Some(answer) = fixed { return answer; }
            loop {
                let left = {
                    let s = self.state.lock();
                    if let Some(published) = s.published {
                        if limit.is_some_and(|d| !published_in_time(start, published, d)) { return Ok(false); }
                        return match &s.status { CloseStatus::Failed(e) => Err(e.clone()), _ => Ok(true) };
                    }
                    limit.map(|d| d.saturating_sub(start.elapsed()))
                };
                match left {
                    None => { let _ = self.finished.1.recv().await; }
                    Some(Duration::ZERO) => return Ok(false),
                    Some(d) => {
                        // 向上取整并分段，不用起点加时长，不截断极长等待。
                        let ms = d.as_nanos().div_ceil(1_000_000).min(60_000) as usize;
                        let done = self.finished.1.recv();
                        futures::pin_mut!(done);
                        let _ = select(done, rt.timeout(ms)).await;
                    }
                }
            }
        }
    }
}

fn published_in_time(start: Instant, published: Instant, limit: Duration) -> bool {
    published.saturating_duration_since(start) <= limit
}

impl CloseControl {
    fn release(&self, group: Group) {
        let notify = {
            let mut s = self.state.lock();
            let count = &mut s.counts[group as usize];
            *count -= 1;
            *count == 0 && (matches!(s.status, CloseStatus::Closing) || s.startup_aborted)
        };
        if notify { let _ = self.changed.0.try_send(()); }
    }
}

impl Drop for Work {
    fn drop(&mut self) { if let Some(group) = self.group { self.owner.release(group); } }
}

#[cfg(test)]
#[path = "db_shutdown_tests.rs"]
mod tests;
