use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};

pub struct Task {
    pub path: PathBuf,
    pub bytes: u64,
    pub legacy: bool,
    pub pending: Option<super::Pending>,
}

#[derive(Default)]
pub struct Timings {
    pub upgrade: Duration,
    pub check: Option<Duration>,
    pub before: Duration,
    pub after: Duration,
    pub digest: Option<super::Digest>,
    pub reopen: Duration,
}

struct Queue<'a> {
    waiting: VecDeque<&'a Task>,
    stopped: bool,
}

enum Event<'a> {
    Started,
    Finished(&'a Task, Duration, Result<Timings>),
}

struct Progress {
    start: Instant,
    total: usize,
    skipped: usize,
    running: usize,
    upgraded: usize,
    recovered: usize,
    failed: usize,
    bytes: u64,
    total_bytes: u64,
}

impl Progress {
    fn update(&mut self, event: Event<'_>) {
        let Event::Finished(task, elapsed, result) = event else {
            self.running += 1;
            return;
        };
        self.running -= 1;
        match result {
            Ok(t) => {
                let action = if task.legacy {
                    self.upgraded += 1;
                    "v2 -> v3"
                } else {
                    self.recovered += 1;
                    "v3 恢复"
                };
                self.bytes += task.bytes;
                let mut details = match t.check {
                    Some(check) => {
                        format!("校验通过  完整性检查 {check:.2?}  复查 {:.2?}", t.reopen)
                    }
                    None => "仅转换格式，未校验".to_string(),
                };
                if let Some(d) = t.digest {
                    details.push_str(&format!(
                        "  严格比对通过  记录 {}  BLAKE3 {}  前扫描 {:.2?}  后扫描 {:.2?}",
                        d.count, d.hash, t.before, t.after
                    ));
                }
                println!(
                    "[成功] {action} {}  {} B  升级 {:.2?}  {details}  总耗时 {elapsed:.2?}",
                    task.path.display(),
                    task.bytes,
                    t.upgrade
                );
            }
            Err(err) => {
                self.failed += 1;
                eprintln!(
                    "[失败] {}  耗时 {elapsed:.2?}  {err:#}",
                    task.path.display()
                );
            }
        }
    }

    fn report(&self, label: &str) {
        let elapsed = self.start.elapsed().as_secs_f64();
        let speed = self.bytes as f64 / elapsed.max(f64::EPSILON);
        let eta = if self.failed == 0 && speed > 0.0 {
            format!("{:.0}s", (self.total_bytes - self.bytes) as f64 / speed)
        } else {
            "未知".to_string()
        };
        let waiting =
            self.total - self.skipped - self.running - self.upgraded - self.recovered - self.failed;
        println!(
            "[{label}] 共 {}  升级 {}  恢复 {}  跳过 {}  失败 {}  运行 {}  未执行 {waiting}  完成 {:.1}/{:.1} MiB  {:.1} MiB/s  耗时 {elapsed:.1}s  预计剩余 {eta}",
            self.total,
            self.upgraded,
            self.recovered,
            self.skipped,
            self.failed,
            self.running,
            self.bytes as f64 / 1048576.0,
            self.total_bytes as f64 / 1048576.0,
            speed / 1048576.0
        );
    }
}

pub fn run(
    mut tasks: Vec<Task>,
    total: usize,
    jobs: usize,
    process: impl Fn(&Task) -> Result<Timings> + Sync,
) -> Result<()> {
    let workers = jobs.min(tasks.len());
    if workers > 1 {
        tasks.sort_by_key(|task| std::cmp::Reverse(task.bytes));
    }
    let mut progress = Progress {
        start: Instant::now(),
        total,
        skipped: total - tasks.len(),
        running: 0,
        upgraded: 0,
        recovered: 0,
        failed: 0,
        bytes: 0,
        total_bytes: tasks.iter().map(|t| t.bytes).sum(),
    };
    let queue = Mutex::new(Queue {
        waiting: tasks.iter().collect(),
        stopped: false,
    });
    let (tx, rx) = mpsc::channel();
    let process = &process;
    let queue = &queue;
    thread::scope(|scope| -> Result<()> {
        // 所有线程创建成功后才允许取任务，启动失败时不写数据库。
        let mut guard = queue.lock().unwrap();
        for _ in 0..workers {
            let tx = tx.clone();
            let worker = move || loop {
                let task = {
                    let mut queue = queue.lock().unwrap();
                    if queue.stopped {
                        break;
                    }
                    let Some(task) = queue.waiting.pop_front() else {
                        break;
                    };
                    task
                };
                if tx.send(Event::Started).is_err() {
                    break;
                }
                let start = Instant::now();
                let result = catch_unwind(AssertUnwindSafe(|| process(task)))
                    .unwrap_or_else(|_| Err(anyhow!("处理线程发生 panic")));
                // 停止派发和领取任务使用同一把锁，已经领走的任务继续执行。
                if result.is_err() {
                    queue.lock().unwrap().stopped = true;
                }
                if tx
                    .send(Event::Finished(task, start.elapsed(), result))
                    .is_err()
                {
                    break;
                }
            };
            if let Err(err) = thread::Builder::new().spawn_scoped(scope, worker) {
                guard.stopped = true;
                return Err(err.into());
            }
        }
        drop(guard);
        drop(tx);
        const INTERVAL: Duration = Duration::from_secs(5);
        let mut last = Instant::now();
        loop {
            match rx.recv_timeout(INTERVAL.saturating_sub(last.elapsed())) {
                Ok(event) => progress.update(event),
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if last.elapsed() >= INTERVAL {
                progress.report("进度");
                last = Instant::now();
            }
        }
        Ok(())
    })?;
    for task in &queue.lock().unwrap().waiting {
        println!("[未执行] {}", task.path.display());
    }
    progress.report("汇总");
    ensure!(progress.failed == 0, "已停止派发任务，已完成的文件未回滚");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn tasks(count: usize) -> Vec<Task> {
        (1..=count)
            .map(|id| Task {
                path: id.to_string().into(),
                bytes: id as u64,
                legacy: true,
                pending: None,
            })
            .collect()
    }

    fn success() -> Result<Timings> {
        Ok(Timings::default())
    }

    #[test]
    fn concurrency_is_bounded_and_largest_files_start_first() {
        let started = Mutex::new(Vec::new());
        let barrier = Barrier::new(3);
        let active = AtomicUsize::new(0);
        run(tasks(12), 12, 3, |task| {
            assert!(active.fetch_add(1, Ordering::SeqCst) < 3);
            started.lock().unwrap().push(task.bytes);
            if task.bytes >= 10 {
                barrier.wait();
            }
            active.fetch_sub(1, Ordering::SeqCst);
            success()
        })
        .unwrap();
        let mut order = started.into_inner().unwrap();
        order[..3].sort();
        assert_eq!(order[..3], [10, 11, 12]);
        order.sort();
        assert_eq!(order, (1..=12).collect::<Vec<_>>());
    }

    #[test]
    fn failure_stops_dispatch_and_drains_in_flight_work() {
        let barrier = Barrier::new(2);
        let started = AtomicUsize::new(0);
        let finished = AtomicUsize::new(0);
        let result = run(tasks(10), 10, 2, |task| {
            started.fetch_add(1, Ordering::SeqCst);
            if task.bytes >= 9 {
                barrier.wait();
            }
            if task.bytes == 10 {
                return Err(anyhow!("simulated failure"));
            }
            thread::sleep(Duration::from_millis(100));
            finished.fetch_add(1, Ordering::SeqCst);
            success()
        });
        assert!(result.is_err());
        assert_eq!(started.into_inner(), 2);
        assert_eq!(finished.into_inner(), 1);
    }
}
