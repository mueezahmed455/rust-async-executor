use std::cell::RefCell;
use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::{BinaryHeap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread::{self, Thread};
use std::time::Instant;

use crate::task::{JoinHandle, RootWaker, TaskRef, poll_task, spawn_task};

thread_local! {
    static CURRENT_SCHEDULER: RefCell<Option<Arc<Scheduler>>> = const { RefCell::new(None) };
}

pub(crate) fn current_scheduler() -> Arc<Scheduler> {
    CURRENT_SCHEDULER.with(|cell| {
        cell.borrow()
            .clone()
            .expect("timer futures must be polled inside an Executor")
    })
}

struct SchedulerGuard {
    prev: Option<Arc<Scheduler>>,
}

impl SchedulerGuard {
    fn enter(scheduler: &Arc<Scheduler>) -> Self {
        let prev = CURRENT_SCHEDULER.with(|cell| cell.borrow_mut().replace(Arc::clone(scheduler)));
        Self { prev }
    }
}

impl Drop for SchedulerGuard {
    fn drop(&mut self) {
        CURRENT_SCHEDULER.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

struct TimerEntry {
    deadline: Instant,
    seq: u64,
    waker: Waker,
}

impl PartialEq for TimerEntry {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.seq == other.seq
    }
}

impl Eq for TimerEntry {}

impl PartialOrd for TimerEntry {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for TimerEntry {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        (self.deadline, self.seq).cmp(&(other.deadline, other.seq))
    }
}

pub(crate) struct Scheduler {
    ready: Mutex<VecDeque<TaskRef>>,
    timers: Mutex<BinaryHeap<Reverse<TimerEntry>>>,
    next_timer_seq: AtomicU64,
    active_tasks: AtomicUsize,
    thread: Mutex<Thread>,
}

impl Scheduler {
    fn new() -> Self {
        Self {
            ready: Mutex::new(VecDeque::new()),
            timers: Mutex::new(BinaryHeap::new()),
            next_timer_seq: AtomicU64::new(0),
            active_tasks: AtomicUsize::new(0),
            thread: Mutex::new(thread::current()),
        }
    }

    fn set_thread(&self, thread: Thread) {
        *self.thread.lock().unwrap_or_else(|e| e.into_inner()) = thread;
    }

    pub(crate) fn unpark(&self) {
        let thread = self.thread.lock().unwrap_or_else(|e| e.into_inner()).clone();
        thread.unpark();
    }

    pub(crate) fn enqueue(&self, task: TaskRef) {
        self.ready
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(task);
        self.unpark();
    }

    fn ready_len(&self) -> usize {
        self.ready.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    fn pop_ready(&self) -> Option<TaskRef> {
        self.ready
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()
    }

    fn has_ready(&self) -> bool {
        !self.ready.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
    }

    fn active_tasks(&self) -> usize {
        self.active_tasks.load(Ordering::Acquire)
    }

    pub(crate) fn dec_active(&self) {
        self.active_tasks.fetch_sub(1, Ordering::Release);
    }

    pub(crate) fn register_timer(&self, deadline: Instant, waker: Waker) {
        let seq = self.next_timer_seq.fetch_add(1, Ordering::Relaxed);
        self.timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Reverse(TimerEntry {
                deadline,
                seq,
                waker,
            }));
    }

    fn fire_expired_timers(&self) -> Option<Instant> {
        let now = Instant::now();
        let mut expired = Vec::new();
        let next_deadline = {
            let mut timers = self.timers.lock().unwrap_or_else(|e| e.into_inner());
            while let Some(Reverse(entry)) = timers.peek() {
                if entry.deadline <= now {
                    expired.push(timers.pop().expect("peeked entry exists").0.waker);
                } else {
                    break;
                }
            }
            timers.peek().map(|Reverse(entry)| entry.deadline)
        };
        for waker in expired {
            waker.wake();
        }
        next_deadline
    }

    fn clear_queues(&self) {
        let ready: Vec<TaskRef> = self
            .ready
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        let timers: Vec<Waker> = self
            .timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|Reverse(entry)| entry.waker)
            .collect();
        // Drop outside locks so waker/task destructors can never re-enter a locked mutex.
        drop(ready);
        drop(timers);
    }
}

/// Single-threaded cooperative async executor with a `BinaryHeap` timer queue.
pub struct Executor {
    scheduler: Arc<Scheduler>,
}

impl Executor {
    pub fn new() -> Self {
        Self {
            scheduler: Arc::new(Scheduler::new()),
        }
    }

    /// Schedules a future onto the executor and returns a `JoinHandle` for its result.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.scheduler.active_tasks.fetch_add(1, Ordering::Relaxed);
        let (task, handle) = spawn_task(future, Arc::clone(&self.scheduler));
        self.scheduler.enqueue(task);
        handle
    }

    /// Polls ready tasks and timers until every spawned task has completed.
    pub fn run(&mut self) {
        self.scheduler.set_thread(thread::current());
        let _guard = SchedulerGuard::enter(&self.scheduler);
        loop {
            self.drain_one_round();
            let next_deadline = self.scheduler.fire_expired_timers();

            if self.scheduler.has_ready() {
                continue;
            }
            if self.scheduler.active_tasks() == 0 {
                break;
            }
            park_until(next_deadline);
        }
    }

    /// Drives `future` to completion on the current thread alongside any spawned tasks.
    pub fn block_on<F: Future>(&mut self, future: F) -> F::Output {
        self.scheduler.set_thread(thread::current());
        let _guard = SchedulerGuard::enter(&self.scheduler);

        let mut future = pin!(future);
        let root_ptr = RootWaker::new(Arc::clone(&self.scheduler));
        let waker = unsafe { RootWaker::to_waker(root_ptr) };
        let mut cx = Context::from_waker(&waker);

        struct RootGuard(*const RootWaker);
        impl Drop for RootGuard {
            fn drop(&mut self) {
                unsafe { RootWaker::drop_ref(self.0) };
            }
        }
        let _root_guard = RootGuard(root_ptr);

        loop {
            if unsafe { RootWaker::take_ready(root_ptr) }
                && let Poll::Ready(output) = future.as_mut().poll(&mut cx)
            {
                return output;
            }

            self.drain_one_round();
            let next_deadline = self.scheduler.fire_expired_timers();

            if unsafe { RootWaker::is_ready(root_ptr) } || self.scheduler.has_ready() {
                continue;
            }
            park_until(next_deadline);
        }
    }

    fn drain_one_round(&self) {
        let count = self.scheduler.ready_len();
        for _ in 0..count {
            let Some(task) = self.scheduler.pop_ready() else {
                break;
            };
            poll_task(task);
        }
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        self.scheduler.clear_queues();
    }
}

fn park_until(next_deadline: Option<Instant>) {
    match next_deadline {
        Some(deadline) => {
            if let Some(remaining) = deadline.checked_duration_since(Instant::now())
                && !remaining.is_zero()
            {
                thread::park_timeout(remaining);
            }
        }
        None => thread::park(),
    }
}
