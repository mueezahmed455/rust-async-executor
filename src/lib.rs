//! Minimal cooperative async executor implemented purely on Rust `std`.

mod executor;
mod futures;
mod task;

pub use executor::Executor;
pub use futures::{Join, RecvError, Receiver, Sender, Sleep, YieldNow, join, oneshot, sleep, yield_now};
pub use task::{JoinHandle, live_tasks};

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;

    static LIVE_TASK_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn lock_live_tasks() -> std::sync::MutexGuard<'static, ()> {
        LIVE_TASK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    struct MultiPoll {
        remaining: usize,
        wake_during_poll: bool,
    }

    impl Future for MultiPoll {
        type Output = usize;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
            if self.remaining == 0 {
                return Poll::Ready(42);
            }
            self.remaining -= 1;
            if self.wake_during_poll {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    }

    #[test]
    fn block_on_immediate_and_multi_poll() {
        let _guard = lock_live_tasks();
        let mut exec = Executor::new();
        assert_eq!(exec.block_on(async { 7 }), 7);
        assert_eq!(
            exec.block_on(MultiPoll {
                remaining: 4,
                wake_during_poll: true,
            }),
            42
        );
        drop(exec);
        assert_eq!(live_tasks(), 0);
    }

    #[test]
    fn wake_during_poll_does_not_lose_wakeup() {
        let _guard = lock_live_tasks();
        let mut exec = Executor::new();
        let handle = exec.spawn(MultiPoll {
            remaining: 5,
            wake_during_poll: true,
        });
        let value = exec.block_on(handle);
        assert_eq!(value, 42);
        exec.run();
        drop(exec);
        assert_eq!(live_tasks(), 0);
    }

    #[test]
    fn yield_now_interleaves_fifo() {
        let _guard = lock_live_tasks();
        let mut exec = Executor::new();
        let log = Arc::new(Mutex::new(Vec::new()));

        for id in ['A', 'B'] {
            let log = Arc::clone(&log);
            exec.spawn(async move {
                for step in 1..=3 {
                    log.lock().unwrap().push(format!("{id}{step}"));
                    yield_now().await;
                }
            });
        }

        exec.run();
        assert_eq!(
            *log.lock().unwrap(),
            vec!["A1", "B1", "A2", "B2", "A3", "B3"]
        );
        drop(exec);
        assert_eq!(live_tasks(), 0);
    }

    #[test]
    fn oneshot_cross_task_and_cross_thread() {
        let _guard = lock_live_tasks();
        let mut exec = Executor::new();

        // Cross-task wakeup.
        let (tx1, rx1) = oneshot::<&'static str>();
        exec.spawn(async move {
            yield_now().await;
            tx1.send("from-task").unwrap();
        });
        let h1 = exec.spawn(async move { rx1.await.unwrap() });

        // Cross-thread wakeup.
        let (tx2, rx2) = oneshot::<u64>();
        let thread_handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(25));
            tx2.send(99).unwrap();
        });
        let h2 = exec.spawn(async move { rx2.await.unwrap() });

        // Sender dropped without sending yields RecvError.
        let (tx3, rx3) = oneshot::<u8>();
        drop(tx3);
        let h3 = exec.spawn(rx3);

        let (r1, r2, r3) = exec.block_on(async move { (h1.await, h2.await, h3.await) });
        thread_handle.join().unwrap();

        assert_eq!(r1, "from-task");
        assert_eq!(r2, 99);
        assert_eq!(r3, Err(RecvError));

        exec.run();
        drop(exec);
        assert_eq!(live_tasks(), 0);
    }

    #[test]
    fn concurrent_sleeps_run_in_max_duration() {
        let _guard = lock_live_tasks();
        let mut exec = Executor::new();
        let d = Duration::from_millis(80);
        let start = Instant::now();

        let h1 = exec.spawn(sleep(d));
        let h2 = exec.spawn(sleep(d));
        let h3 = exec.spawn(sleep(d));

        exec.block_on(async move {
            h1.await;
            h2.await;
            h3.await;
        });
        let elapsed = start.elapsed();

        // Three 80ms sleeps sequentially would take ~240ms; concurrently ~80ms.
        assert!(
            elapsed >= Duration::from_millis(70),
            "slept too briefly: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(180),
            "sleeps appear sequential: {elapsed:?}"
        );

        exec.run();
        drop(exec);
        assert_eq!(live_tasks(), 0);
    }

    #[test]
    fn join_combinator_completes_both() {
        let _guard = lock_live_tasks();
        let mut exec = Executor::new();
        let start = Instant::now();
        let (a, b) = exec.block_on(join(
            async {
                sleep(Duration::from_millis(60)).await;
                10
            },
            async {
                sleep(Duration::from_millis(60)).await;
                32
            },
        ));
        assert_eq!(a + b, 42);
        assert!(start.elapsed() < Duration::from_millis(110));
        drop(exec);
        assert_eq!(live_tasks(), 0);
    }

    #[test]
    fn join_handle_values_and_detached_drop() {
        let _guard = lock_live_tasks();
        let mut exec = Executor::new();
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&completed);

        let kept = exec.spawn(async { 123 + 321 });
        // Drop handle immediately to detach; task must still complete and free itself.
        drop(exec.spawn(async move {
            yield_now().await;
            flag.store(true, std::sync::atomic::Ordering::Release);
            "detached-value"
        }));

        let value = exec.block_on(kept);
        exec.run();
        assert_eq!(value, 444);
        assert!(completed.load(std::sync::atomic::Ordering::Acquire));

        drop(exec);
        assert_eq!(live_tasks(), 0);
    }

    #[test]
    fn pending_tasks_release_on_executor_drop() {
        let _guard = lock_live_tasks();
        let exec = Executor::new();
        exec.spawn(async {
            sleep(Duration::from_secs(60)).await;
        });
        assert_eq!(live_tasks(), 1);
        drop(exec);
        assert_eq!(live_tasks(), 0);
    }
}
