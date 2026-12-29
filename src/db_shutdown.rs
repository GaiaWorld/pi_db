//! 一个数据库实例（database instance）的受理、排空和终态发布。

use std::{error::Error, future::Future, pin::Pin, task::{Context, Poll}, path::PathBuf, sync::{Arc, OnceLock, atomic::{AtomicPtr, AtomicU8, AtomicU64, AtomicUsize, Ordering}}, time::{Duration, Instant}};
use async_channel::{bounded, Receiver, Sender};
use futures::{future::{select, BoxFuture, Either}, stream::{BoxStream, Stream}, FutureExt};
use pi_atom::Atom;
use pi_guid::Guid;
use pi_async_rt::rt::{AsyncRuntime, multi_thread::MultiTaskRuntime};
use futures::task::AtomicWaker;
use super::{CloseError, CloseFailure, CloseStatus};

// 关闭执行者先等已受理的操作和事务交接，再等 B 树回写任务退出。
#[derive(Clone, Copy)]
pub(crate) enum Group { Work, Workers }

pub(crate) struct Work { owner: Arc<CloseControl>, group: Group }

impl Work {
    pub(crate) fn control(&self) -> &Arc<CloseControl> { &self.owner }

    // B 树文件操作已受理后，取消调用方的等待不应丢弃仍在访问文件的操作。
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

/// 建表期间已投递的文件操作（file operation）可以早于底层任务返回而被调用方取消。
/// 受管表只移交本次文件工作；后续表登记和事务提交仍由原调用者决定。
pub(crate) async fn table_io<T: Send + 'static>(
    owner: Option<&Arc<CloseControl>>,
    rt: &MultiTaskRuntime<()>,
    operation: impl Future<Output = std::io::Result<T>> + Send + 'static,
) -> std::io::Result<T> {
    match owner {
        Some(db) => db.track(Group::Work).run(rt, operation).await,
        None => operation.await,
    }
}

/// 仅可写根在“已触达 B 树”和“需要持久化”同时成立后，才取得一份实例责任。
/// 这两个事实可以按任何顺序出现。正在执行的业务调用另持 Work，故登记与交接之间没有空窗。
pub(super) struct RootLease { owner: Arc<CloseControl>, flags: AtomicU8 }

const PERSISTENT: u8 = 1;
const BTREE: u8 = 2;
const QUALIFIED: u8 = PERSISTENT | BTREE;
const ENROLLED: u8 = 4;
const ENDED: u8 = 8;
const READ_ONLY: u8 = 16;
const WAL_FLUSHED: u8 = 32;

impl RootLease {
    pub(super) fn new(owner: Arc<CloseControl>, writable: bool) -> Self {
        Self { owner, flags: AtomicU8::new(if writable { 0 } else { READ_ONLY }) }
    }

    pub(super) fn enter(&self) -> Option<Work> {
        let work = self.owner.admit()?;
        (self.flags.load(Ordering::SeqCst) & ENDED == 0).then_some(work)
    }

    pub(super) fn allows_read(&self) -> bool {
        self.owner.accepting() && self.flags.load(Ordering::Acquire) & ENDED == 0
    }

    pub(super) fn enrolled(&self) -> bool {
        self.flags.load(Ordering::Acquire) & (ENDED | ENROLLED) == ENROLLED
    }

    pub(super) fn mark_wal_flushed(&self) { self.flags.fetch_or(WAL_FLUSHED, Ordering::Release); }
    pub(super) fn wal_flushed(&self) -> bool { self.flags.load(Ordering::Acquire) & WAL_FLUSHED != 0 }

    // 普通预提交只访问已确定的子树。可能读 B 树的调用在入口登记，纯其它表可独立推进。
    pub(super) fn ordinary_prepare(&self) -> Result<Option<Work>, ()> {
        if self.flags.load(Ordering::Acquire) & BTREE != 0 { return self.enter().map(Some).ok_or(()); }
        self.allows_read().then_some(None).ok_or(())
    }

    // 提交或回滚不会增加子表。已登记根在真正结束和完成 B 树工作移交前一直持有原来的责任。
    pub(super) fn allows_completion(&self) -> bool {
        self.allows_read() || (matches!(self.owner.phase(), Phase::Closing(_)) && self.enrolled())
    }

    pub(super) fn refusal(&self) -> &'static str { self.owner.refusal("根事务已终结") }

    // 仅限已受理操作调用。首次补齐两个条件的线程唯一，先增加实例计数，再发布 ENROLLED。
    fn note(&self, fact: u8) {
        if self.flags.load(Ordering::Relaxed) & (READ_ONLY | ENDED | fact) != 0 { return; }
        let old = self.flags.fetch_or(fact, Ordering::SeqCst);
        if old & (READ_ONLY | ENDED | fact) != 0 || (old | fact) & QUALIFIED != QUALIFIED { return; }
        self.owner.retain(Group::Work);
        if self.flags.fetch_or(ENROLLED, Ordering::SeqCst) & ENDED != 0 {
            self.owner.release(Group::Work);
        }
    }

    pub(super) fn touch_btree(&self) { self.note(BTREE); }
    pub(super) fn persist(&self) { self.note(PERSISTENT); }

    pub(super) fn end(&self) {
        let old = self.flags.fetch_or(ENDED, Ordering::SeqCst);
        if old & (ENDED | ENROLLED) == ENROLLED { self.owner.release(Group::Work); }
    }
}

impl Drop for RootLease {
    fn drop(&mut self) { self.end(); }
}

// 已返回的流不持有关闭责任；每次读取先检查门禁，关闭后不再轮询底层。
pub(super) fn gate_stream<'a, T: Send + 'a>(stream: BoxStream<'a, T>, db: Arc<CloseControl>) -> BoxStream<'a, T> {
    struct Guarded<'a, T>(Option<BoxStream<'a, T>>, Arc<CloseControl>);
    impl<T> Stream for Guarded<'_, T> {
        type Item = T;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
            if self.1.accepting() {
                if let Some(stream) = self.0.as_mut() {
                    let result = stream.as_mut().poll_next(cx);
                    if !matches!(result, Poll::Ready(None)) { return result; }
                }
            }
            self.0.take();
            Poll::Ready(None)
        }
    }
    Box::pin(Guarded(Some(stream), db))
}

// 关库请求把状态与两个起始时钟一起发布。即使赢家在发布后暂停，别的调用也能观察并唤醒执行者。
enum Phase { Initializing, Running, Aborted, Closing(CloseStart) }
static INITIALIZING: Phase = Phase::Initializing;
static RUNNING: Phase = Phase::Running;
static ABORTED: Phase = Phase::Aborted;

#[derive(Clone, Copy)]
pub(crate) struct CloseStart { at: Instant, pub(crate) unix_ms: i128 }
impl CloseStart {
    pub(crate) fn now() -> Self {
        let at = Instant::now();
        let unix_ms = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
            Ok(time) => time.as_millis() as i128,
            Err(time) => -(time.duration().as_millis() as i128),
        };
        Self { at, unix_ms }
    }
    pub(crate) fn elapsed_us(&self) -> u128 { self.at.elapsed().as_micros() }
}

// 日志接收器由宿主提供。接收器异常不改变关闭结果。
pub(crate) fn close_log(target: &'static str, level: log::Level, message: std::fmt::Arguments<'_>) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        log::log!(target: target, level, "{message}");
    }));
}

fn phase_ptr(state: &Phase) -> *mut Phase { std::ptr::from_ref(state).cast_mut() }

// 仅供同步报告错误、登记已经打开的文件；生产者不等待持有临界区的其它线程。
// 栈节点发布前已完全初始化。关闭执行者一次取走整链，遍历及析构都在原子操作之外。
struct Entries<T: Send>(AtomicPtr<Entry<T>>);
struct Entry<T> { value: T, next: *mut Entry<T> }

impl<T: Send> Entries<T> {
    fn new() -> Self { Self(AtomicPtr::new(std::ptr::null_mut())) }

    fn push(&self, value: T) {
        let node = Box::into_raw(Box::new(Entry { value, next: std::ptr::null_mut() }));
        let mut head = self.0.load(Ordering::Relaxed);
        loop {
            // SAFETY: 当前线程独占尚未发布的 node。此处只复制头指针，从不解引用旧头。
            unsafe { (*node).next = head; }
            match self.0.compare_exchange(head, node, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(current) => head = current,
            }
        }
    }

    fn take(&self) -> Vec<T> {
        let mut node = self.0.swap(std::ptr::null_mut(), Ordering::AcqRel);
        let mut entries = Vec::new();
        while !node.is_null() {
            // SAFETY: swap 交出互不重叠的整条链；发布后无人再修改或读取这些节点的字段。
            let entry = unsafe { Box::from_raw(node) };
            node = entry.next;
            entries.push(entry.value);
        }
        entries.reverse();
        entries
    }
}

impl<T: Send> Drop for Entries<T> {
    fn drop(&mut self) { drop(self.take()); }
}

type TableFlush = Box<dyn FnOnce() -> BoxFuture<'static, Option<CloseFailure>> + Send>;

pub(crate) struct CloseControl {
    id: u64,
    phase: AtomicPtr<Phase>,
    terminal: OnceLock<CloseStatus>,
    published: AtomicPtr<Instant>,
    counts: [AtomicUsize; 2],
    // 生产中只有一个关闭执行者；先登记唤醒器，再检查原子条件，避免丢失唤醒。
    driver: AtomicWaker,
    failures: Entries<CloseFailure>,
    tables: Entries<(TableFlush, Engine)>,
    finished: (Sender<()>, Receiver<()>),
    stop: (Sender<()>, Receiver<()>),
}

// 所有索取文件所有权的动作发生在 B 树回写已静止后；慢关闭在锁外串行执行。
pub(crate) type Engine = Box<dyn FnOnce() -> Result<(), CloseFailure> + Send>;

/// 若启动出错或被取消，只清理该次已创建的资源；早到的调用者仍看到初始化错误。
pub(super) struct Startup(pub(super) Arc<CloseControl>);

impl Drop for Startup {
    fn drop(&mut self) {
        if self.0.phase.compare_exchange(phase_ptr(&INITIALIZING), phase_ptr(&ABORTED), Ordering::SeqCst, Ordering::SeqCst).is_err() { return; }
        self.0.driver.wake();
        self.0.stop.0.close();
    }
}

pub(crate) fn failure(stage: &'static str, source: impl Error + Send + Sync + 'static) -> CloseFailure {
    CloseFailure { stage, table: None, path: None, engine_id: None, transaction_id: None,
                   commit_id: None, checkpoint: None, source: Arc::new(source) }
}

// panic_any 可携带系统错误；对常见文本保留原文，其余类型无法从 Any 还原可显示的信息。
pub(crate) fn panic_error(payload: Box<dyn std::any::Any + Send>) -> std::io::Error {
    let payload = match payload.downcast::<std::io::Error>() {
        Ok(error) => return *error,
        Err(payload) => payload,
    };
    match payload.downcast::<String>() {
        Ok(text) => std::io::Error::other(*text),
        Err(payload) => std::io::Error::other(payload.downcast_ref::<&'static str>()
            .copied().unwrap_or("异常携带了非文本载荷")),
    }
}

// 表只保存弱引用，管理器可保留待处理的表而不形成引用环。
pub(crate) struct ManagedTable {
    owner: std::sync::Weak<CloseControl>,
    pub(crate) id: u64,
}

impl ManagedTable {
    pub(crate) fn new(owner: &Arc<CloseControl>) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self { owner: Arc::downgrade(owner), id: NEXT.fetch_add(1, Ordering::Relaxed) }
    }

    pub(crate) fn database_id(&self) -> Option<u64> { self.owner.upgrade().map(|db| db.id) }

    pub(crate) fn track_work(&self) -> Option<Work> { self.owner.upgrade().map(|db| db.track(Group::Work)) }

    // 仅受管 B 树的投递失败计入关闭结果，独立构造的表沿用原返回值。
    pub(crate) fn dispatch_failed(owner: Option<&Self>, table: Atom, path: Option<&std::path::Path>,
                                  tid: Option<Guid>, cid: Option<Guid>, error: std::io::Error)
        -> Result<(), crate::KVTableTrError> {
        use pi_async_transaction::TransactionError;
        let Some(owner) = owner else { return Ok(()); };
        let message = format!("投递已提交的表回写失败：{error}");
        owner.report("投递表回写", table, path.map(std::path::Path::to_path_buf), tid, cid, Arc::new(error));
        Err(crate::KVTableTrError::new_transaction_error(pi_async_transaction::ErrorLevel::Fatal, message))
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
        static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
        Arc::new(Self { id: NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed),
            phase: AtomicPtr::new(phase_ptr(&INITIALIZING)), terminal: OnceLock::new(),
            published: AtomicPtr::new(std::ptr::null_mut()),
            counts: Default::default(), driver: AtomicWaker::new(),
            failures: Entries::new(), tables: Entries::new(),
            finished: bounded(1), stop: bounded(1) })
    }

    fn phase(&self) -> &Phase {
        // SAFETY: 指针指向三项只读静态存储之一，或首次关闭时接管的不可变 Box。
        // 关闭后永不替换指针，最后一个实例持有人析构之前不会释放它。
        unsafe { &*self.phase.load(Ordering::SeqCst) }
    }

    pub(crate) fn status(&self) -> CloseStatus {
        match self.phase() {
            Phase::Initializing | Phase::Aborted => CloseStatus::Initializing,
            Phase::Running => CloseStatus::Running,
            _ => self.published_with(Instant::now).map_or(CloseStatus::Closing, |(_, s)| s.clone()),
        }
    }

    pub(super) fn accepting(&self) -> bool { matches!(self.phase(), Phase::Initializing | Phase::Running) }

    pub(super) fn refusal(&self, fallback: &'static str) -> &'static str {
        match self.status() {
            CloseStatus::Closing => "数据库正在关闭",
            CloseStatus::Closed => "数据库关闭成功，已停止受理",
            CloseStatus::Failed(_) => "数据库关闭失败，已停止受理",
            _ => fallback,
        }
    }

    pub(super) fn running(&self) {
        let _ = self.phase.compare_exchange(phase_ptr(&INITIALIZING), phase_ptr(&RUNNING), Ordering::SeqCst, Ordering::SeqCst);
    }

    pub(crate) fn admit(self: &Arc<Self>) -> Option<Work> {
        if !self.accepting() { return None; }
        let work = self.track(Group::Work);
        self.accepting().then_some(work)
    }

    fn retain(&self, group: Group) { self.counts[group as usize].fetch_add(1, Ordering::SeqCst); }

    pub(crate) fn track(self: &Arc<Self>, group: Group) -> Work {
        self.retain(group);
        Work { owner: self.clone(), group }
    }

    async fn until(&self, condition: impl Fn() -> bool) {
        futures::future::poll_fn(|cx| {
            if condition() { return Poll::Ready(()); }
            self.driver.register(cx.waker());
            if condition() { Poll::Ready(()) } else { Poll::Pending }
        }).await
    }

    fn is_drained(&self, group: Group) -> bool { self.counts[group as usize].load(Ordering::SeqCst) == 0 }

    pub(super) async fn drained(&self, group: Group) { self.until(|| self.is_drained(group)).await; }

    pub(crate) fn stopping(&self) -> Receiver<()> { self.stop.1.clone() }

    pub(crate) fn record(&self, failure: CloseFailure) { self.failures.push(failure); }

    pub(crate) fn register_table(&self, engine: Engine, name: Atom, path: Option<PathBuf>,
            id: Option<u64>, flush: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        let flush: TableFlush = Box::new(move || async move {
            let payload = std::panic::AssertUnwindSafe(async move { flush().await }).catch_unwind().await.err()?;
            let mut item = failure("最后一批表回写", panic_error(payload));
            item.table = Some(name);
            item.path = path;
            item.engine_id = id;
            Some(item)
        }.boxed());
        self.tables.push((flush, engine));
    }

    async fn flush_tables(&self) -> Vec<Engine> {
        let mut engines = Vec::new();
        for (flush, engine) in self.tables.take() {
            if let Some(item) = flush().await { self.record(item); }
            engines.push(engine);
        }
        engines
    }

    // 启动成功前先确认关闭执行者已经获运行时受理。运行后，首次调用只广播，
    // 不会因调用者丢弃 future、并发等待或临时拒绝投递而失去关闭的唯一执行者。
    pub(super) fn arm(self: &Arc<Self>, rt: &MultiTaskRuntime<()>,
            directory: PathBuf) -> std::io::Result<()> {
        let db = self.clone();
        let file_rt = rt.clone();
        rt.spawn(async move {
            db.until(|| !db.accepting()).await;
            let start = match db.phase() {
                Phase::Closing(start) => Some(*start),
                _ => None, // 初始化失败的内部清理没有开始一轮公开关闭。
            };
            if let Some(start) = start {
                close_log("pi_db::close", log::Level::Info, format_args!(
                    "数据库开始关闭 status=closing database_id={} path={directory:?} started_unix_ms={}", db.id, start.unix_ms));
            }
            db.stop.0.close();
            db.drained(Group::Work).await;
            db.drained(Group::Workers).await;
            let engines = db.flush_tables().await;
            db.finish_files(&file_rt, engines, |job|
                std::thread::Builder::new().name("pi-db-close".into()).spawn(job).map(drop)).await;
            db.publish_result(db.failures.take());
            if let (Some(start), Some((published, status))) = (start, db.published_with(Instant::now)) {
                let elapsed_us = published.saturating_duration_since(start.at).as_micros();
                let context = format_args!("database_id={} path={directory:?} started_unix_ms={} elapsed_us={elapsed_us}", db.id, start.unix_ms);
                match status {
                    CloseStatus::Closed => close_log("pi_db::close", log::Level::Info,
                        format_args!("数据库关闭成功 status=closed {context}")),
                    CloseStatus::Failed(error) => close_log("pi_db::close", log::Level::Warn,
                        format_args!("数据库关闭失败 status=failed {context} error={error}")),
                    _ => unreachable!("只发布终态"),
                }
            }
        })?;
        Ok(())
    }

    pub(super) fn request(self: &Arc<Self>, rt: MultiTaskRuntime<()>, limit: Option<Duration>)
        -> impl Future<Output=Result<bool, CloseError>> + Send + 'static {
        let (_, start, fixed) = self.begin(limit);
        self.clone().wait(rt, start, limit, fixed)
    }

    // 先装入唯一的一批引擎，再尝试开线程。失败的投递不会取走文件；成功的线程无需阻塞等交接。
    async fn finish_files(self: &Arc<Self>, rt: &MultiTaskRuntime<()>, engines: Vec<Engine>,
                          mut launch: impl FnMut(Box<dyn FnOnce() + Send>) -> std::io::Result<()>) {
        if engines.is_empty() { return; }
        let (send, files) = bounded(1);
        send.try_send(engines).unwrap_or_else(|_| unreachable!("新建的单槽通道为空"));
        drop(send);
        let mut seen = std::collections::HashSet::new();
        loop {
            let owner = self.clone();
            let take = files.clone();
            let (finished, result) = bounded(1);
            let launched = launch(Box::new(move || {
                if let Ok(batch) = take.try_recv() {
                    owner.close_engines(batch);
                    let _ = finished.try_send(());
                }
            }));
            let error = match launched {
                Err(error) => error,
                Ok(()) => match result.recv().await {
                    Ok(()) => return,
                    Err(_) if files.is_empty() => {
                        self.record(failure("文件关闭线程", std::io::Error::other("未收到全部文件的关闭结果")));
                        return;
                    },
                    Err(_) => std::io::Error::other("文件关闭线程未接收引擎"),
                },
            };
            if seen.insert((error.kind(), error.raw_os_error(), error.to_string())) {
                self.record(failure("启动文件关闭线程", error));
            }
            // 仅系统拒绝创建线程时使用。无期限关闭不依赖宿主时间循环；
            // 用单调时钟限制再次创建的频率，每次检查都把工作线程交还给调度器。
            let pause = Duration::from_millis(100);
            let since = Instant::now();
            while since.elapsed() < pause { rt.yield_now().await; }
        }
    }

    fn close_engines(&self, engines: Vec<Engine>) {
        for close in engines {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(close)) {
                Ok(Ok(())) => (),
                Ok(Err(e)) => self.record(e),
                Err(reason) => self.record(failure("文件关闭线程", panic_error(reason))),
            }
        }
    }

    fn begin(&self, wait: Option<Duration>) -> (bool, Instant, Option<Result<bool, CloseError>>) {
        let start = Instant::now();
        match self.phase() {
            Phase::Initializing | Phase::Aborted => return (false, start, Some(Err(CloseError::Initializing))),
            Phase::Running => {
                let raw = Box::into_raw(Box::new(Phase::Closing(CloseStart::now())));
                if self.phase.compare_exchange(phase_ptr(&RUNNING), raw, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                    self.driver.wake();
                    return (true, start, (wait == Some(Duration::ZERO)).then_some(Ok(false)));
                }
                // SAFETY: 未发布的 Box 仍由本调用独占，比较失败后不会再访问它。
                unsafe { drop(Box::from_raw(raw)); }
            },
            Phase::Closing(_) => (),
        }
        if let Some((published, status)) = self.published_with(Instant::now) {
            let late = wait.is_some_and(|d| !d.is_zero() && !published_in_time(start, published, d));
            return (false, start, Some(if late { Ok(false) } else { terminal_result(status) }));
        }
        self.driver.wake();
        (false, start, (wait == Some(Duration::ZERO)).then_some(Ok(false)))
    }

    fn publish_result(&self, failures: Vec<CloseFailure>) {
        self.publish_with_clock(failures, Instant::now);
    }

    fn publish_with_clock(&self, failures: Vec<CloseFailure>, clock: impl FnOnce() -> Instant) {
        if !matches!(self.phase(), Phase::Closing(_)) { return; }
        let result = if failures.is_empty() { CloseStatus::Closed } else {
            CloseStatus::Failed(CloseError::Failed(failures.into()))
        };
        if self.terminal.set(result).is_ok() {
            self.finished.0.close();
            self.published_with(clock);
        }
    }

    // 结果先就绪；发布者或任意观察者均可固定同一时刻。取时后暂停的线程不能覆盖赢家。
    fn published_with(&self, clock: impl FnOnce() -> Instant) -> Option<(Instant, &CloseStatus)> {
        let status = self.terminal.get()?;
        let mut stamp = self.published.load(Ordering::Acquire);
        if stamp.is_null() {
            let candidate = Box::into_raw(Box::new(clock()));
            stamp = match self.published.compare_exchange(stamp, candidate, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => candidate,
                Err(winner) => {
                    // SAFETY: 比较失败，candidate 从未发布，本线程仍独占其所有权。
                    unsafe { drop(Box::from_raw(candidate)); }
                    winner
                }
            };
        }
        // SAFETY: 胜出的时间戳只读且不再替换，控制器独占析构时才释放。
        Some((unsafe { *stamp }, status))
    }

    #[cfg(test)]
    fn publish(&self) { self.publish_result(self.failures.take()); }

    #[cfg(test)]
    pub(crate) fn test_running(&self) { self.running(); }
    #[cfg(test)]
    pub(crate) async fn test_work_drained(&self) { self.drained(Group::Work).await; }
    #[cfg(test)]
    pub(crate) fn test_request(&self) { self.begin(None); }
    #[cfg(test)]
    pub(crate) fn test_publish(&self) { self.publish(); }
    #[cfg(test)]
    pub(crate) fn test_close_engines(&self, engines: Vec<Engine>) { self.close_engines(engines); }

    fn wait_result(&self, start: Instant, limit: Option<Duration>, clock: impl FnOnce() -> Instant)
        -> Option<Result<bool, CloseError>> {
        let expired = limit.is_some_and(|d| clock().saturating_duration_since(start) > d);
        if let Some((published, status)) = self.published_with(Instant::now) {
            return Some(if limit.is_some_and(|d| !published_in_time(start, published, d)) { Ok(false) }
                        else { terminal_result(status) });
        }
        expired.then_some(Ok(false))
    }

    fn wait(self: Arc<Self>, rt: MultiTaskRuntime<()>, start: Instant, limit: Option<Duration>,
                       fixed: Option<Result<bool, CloseError>>) -> impl Future<Output=Result<bool, CloseError>> + Send + 'static {
        async move {
            if let Some(answer) = fixed { return answer; }
            loop {
                if let Some(result) = self.wait_result(start, limit, Instant::now) { return result; }
                match limit {
                    None => { let _ = self.finished.1.recv().await; }
                    Some(budget) => {
                        let alarm = match deadline_signal(&rt, start, budget) {
                            Ok(alarm) => alarm,
                            Err(_) => {
                                // 拒绝投递不等于本次已到期；重新核对实际终态和调用时限。
                                rt.yield_now().await;
                                continue;
                            }
                        };
                        let done = self.finished.1.recv();
                        let elapsed = alarm.recv();
                        futures::pin_mut!(done, elapsed);
                        let _ = select(done, elapsed).await;
                    }
                }
            }
        }
    }
}

// 只在所属运行时登记定时器（timer）。外部线程可以轮询或放弃等待对象，定时工作不保活数据库。
fn deadline_signal(rt: &MultiTaskRuntime<()>, start: Instant, budget: Duration) -> std::io::Result<Receiver<()>> {
    let (signal, elapsed) = bounded(1);
    let clock = rt.clone();
    rt.spawn(async move {
        loop {
            let left = budget.saturating_sub(start.elapsed());
            if left.is_zero() || signal.is_closed() { break; }
            // 向上取整并分段，极长时限也不使用可能溢出的“起点 + 时长”。
            let ms = left.as_nanos().div_ceil(1_000_000).min(60_000) as usize;
            let cancelled = signal.closed();
            futures::pin_mut!(cancelled);
            if matches!(select(cancelled, clock.timeout(ms)).await, Either::Left(_)) { break; }
        }
        // 最后一个发送端在此释放，唤醒等待者，由其按真实发布时间裁决。
    })?;
    Ok(elapsed)
}

fn published_in_time(start: Instant, published: Instant, limit: Duration) -> bool {
    published.saturating_duration_since(start) <= limit
}

impl CloseControl {
    fn release(&self, group: Group) {
        if self.counts[group as usize].fetch_sub(1, Ordering::SeqCst) == 1 && !self.accepting() {
            self.driver.wake();
        }
    }
}

fn terminal_result(status: &CloseStatus) -> Result<bool, CloseError> {
    match status { CloseStatus::Failed(e) => Err(e.clone()), _ => Ok(true) }
}

impl Drop for CloseControl {
    fn drop(&mut self) {
        let stamp = *self.published.get_mut();
        if !stamp.is_null() {
            // SAFETY: 析构独占控制器，只回收成功发布且从未替换的时间戳。
            unsafe { drop(Box::from_raw(stamp)); }
        }
        let raw = *self.phase.get_mut();
        if matches!(self.phase(), Phase::Closing(_)) {
            // SAFETY: 析构独占控制单元。仅 Closing 源于成功移交的 Box，静态状态无需释放。
            unsafe { drop(Box::from_raw(raw)); }
        }
    }
}

impl Drop for Work {
    fn drop(&mut self) { self.owner.release(self.group); }
}

#[cfg(test)]
#[path = "db_shutdown_tests.rs"]
mod tests;
