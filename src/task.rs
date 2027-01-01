use std::cell::UnsafeCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use crate::executor::Scheduler;

const IDLE: u8 = 0;
const POLLING: u8 = 1;
const SCHEDULED: u8 = 2;
const COMPLETED: u8 = 3;

static LIVE_TASKS: AtomicUsize = AtomicUsize::new(0);

/// Number of heap-allocated task records currently alive.
pub fn live_tasks() -> usize {
    LIVE_TASKS.load(Ordering::Acquire)
}

#[repr(C)]
pub(crate) struct TaskHeader {
    state: AtomicU8,
    refs: AtomicUsize,
    scheduler: Arc<Scheduler>,
    poll_fn: unsafe fn(*const TaskHeader, &mut Context<'_>) -> Poll<()>,
    drop_fn: unsafe fn(*const TaskHeader),
}

/// Owned reference-counted handle to a heap-allocated `Task<F>`.
pub(crate) struct TaskRef(*const TaskHeader);

// Safety: `spawn` requires `F: Send + 'static` and `F::Output: Send + 'static`,
// and all `TaskHeader` fields are `Send + Sync`.
unsafe impl Send for TaskRef {}
unsafe impl Sync for TaskRef {}

impl TaskRef {
    fn header(&self) -> &TaskHeader {
        // Safety: `TaskRef` owns one refcount share, so the allocation stays live.
        unsafe { &*self.0 }
    }
}

impl Drop for TaskRef {
    fn drop(&mut self) {
        // Safety: consumes this `TaskRef`'s refcount share.
        unsafe { TaskHeader::dec_ref(self.0) };
    }
}

impl TaskHeader {
    /// # Safety
    /// `ptr` must point to a live `TaskHeader` with `refs >= 1`.
    unsafe fn inc_ref(ptr: *const TaskHeader) {
        let prev = unsafe { (*ptr).refs.fetch_add(1, Ordering::Relaxed) };
        if prev > isize::MAX as usize {
            std::process::abort();
        }
    }

    /// # Safety
    /// `ptr` must point to a live `TaskHeader` whose refcount share is owned by the caller.
    unsafe fn dec_ref(ptr: *const TaskHeader) {
        if unsafe { (*ptr).refs.fetch_sub(1, Ordering::Release) } == 1 {
            // Pair with all prior Release decrements before destroying the allocation.
            fence(Ordering::Acquire);
            let drop_fn = unsafe { (*ptr).drop_fn };
            // Safety: refcount reached 0, so this thread holds exclusive ownership.
            unsafe { drop_fn(ptr) };
        }
    }

    /// # Safety
    /// `ptr` must point to a live `TaskHeader` with `refs >= 1`.
    unsafe fn wake(ptr: *const TaskHeader) {
        let header = unsafe { &*ptr };
        loop {
            match header.state.load(Ordering::Acquire) {
                IDLE => {
                    if header
                        .state
                        .compare_exchange_weak(IDLE, SCHEDULED, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        // Safety: caller owns a ref keeping `ptr` valid during inc_ref.
                        unsafe { Self::inc_ref(ptr) };
                        header.scheduler.enqueue(TaskRef(ptr));
                        return;
                    }
                }
                POLLING => {
                    // Woken mid-poll: mark SCHEDULED instead of enqueueing so `poll_task`
                    // re-schedules immediately after `poll()` returns `Pending`.
                    if header
                        .state
                        .compare_exchange_weak(
                            POLLING,
                            SCHEDULED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        return;
                    }
                }
                SCHEDULED | COMPLETED => return,
                _ => unreachable!("invalid task state"),
            }
        }
    }

    /// # Safety
    /// `self` must be backed by a live heap allocation with `refs >= 1`.
    unsafe fn waker(&self) -> Waker {
        let ptr = self as *const TaskHeader;
        unsafe { Self::inc_ref(ptr) };
        unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), &TASK_WAKER_VTABLE)) }
    }
}

static TASK_WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(vtable_clone, vtable_wake, vtable_wake_by_ref, vtable_drop);

unsafe fn vtable_clone(ptr: *const ()) -> RawWaker {
    let header = ptr.cast::<TaskHeader>();
    // Safety: `Waker::clone` guarantees the source waker is live (`refs >= 1`).
    unsafe { TaskHeader::inc_ref(header) };
    RawWaker::new(ptr, &TASK_WAKER_VTABLE)
}

unsafe fn vtable_wake(ptr: *const ()) {
    let header = ptr.cast::<TaskHeader>();
    // Wake before dropping the ref so `header` remains valid throughout `wake`.
    unsafe {
        TaskHeader::wake(header);
        TaskHeader::dec_ref(header);
    }
}

unsafe fn vtable_wake_by_ref(ptr: *const ()) {
    let header = ptr.cast::<TaskHeader>();
    // Safety: caller retains ownership of this waker's ref for the duration of the call.
    unsafe { TaskHeader::wake(header) };
}

unsafe fn vtable_drop(ptr: *const ()) {
    let header = ptr.cast::<TaskHeader>();
    // Safety: consumes this waker's refcount share.
    unsafe { TaskHeader::dec_ref(header) };
}

#[repr(C)]
struct Task<F: Future> {
    header: TaskHeader,
    future: UnsafeCell<Option<F>>,
    join: Arc<Mutex<JoinState<F::Output>>>,
}

unsafe fn poll_task_impl<F: Future + Send + 'static>(
    header: *const TaskHeader,
    cx: &mut Context<'_>,
) -> Poll<()> {
    // Safety: `Task<F>` is `#[repr(C)]` with `header` at offset 0, and `poll_task`
    // guarantees exclusive access to `future` via the `SCHEDULED -> POLLING` transition.
    let task = unsafe { &*header.cast::<Task<F>>() };
    let slot = unsafe { &mut *task.future.get() };
    let Some(future) = slot.as_mut() else {
        return Poll::Ready(());
    };
    // Safety: `Task<F>` is heap-allocated and never moved after `Box::into_raw`.
    let pinned = unsafe { Pin::new_unchecked(future) };
    match pinned.poll(cx) {
        Poll::Ready(output) => {
            *slot = None;
            let waker = {
                let mut state = task.join.lock().unwrap_or_else(|e| e.into_inner());
                state.result = Some(output);
                state.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
            Poll::Ready(())
        }
        Poll::Pending => Poll::Pending,
    }
}

unsafe fn drop_task_impl<F: Future + Send + 'static>(header: *const TaskHeader) {
    LIVE_TASKS.fetch_sub(1, Ordering::Release);
    // Safety: `header` came from `Box::into_raw(Box::new(Task<F> { .. }))`,
    // `Task<F>` is `#[repr(C)]` with `header` first, and refcount is now 0.
    unsafe { drop(Box::from_raw(header.cast::<Task<F>>().cast_mut())) };
}

pub(crate) fn spawn_task<F>(future: F, scheduler: Arc<Scheduler>) -> (TaskRef, JoinHandle<F::Output>)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let join = Arc::new(Mutex::new(JoinState {
        result: None,
        waker: None,
    }));
    let task = Box::new(Task {
        header: TaskHeader {
            state: AtomicU8::new(SCHEDULED),
            refs: AtomicUsize::new(1),
            scheduler,
            poll_fn: poll_task_impl::<F>,
            drop_fn: drop_task_impl::<F>,
        },
        future: UnsafeCell::new(Some(future)),
        join: Arc::clone(&join),
    });
    LIVE_TASKS.fetch_add(1, Ordering::Relaxed);
    let ptr = Box::into_raw(task).cast::<TaskHeader>();
    (TaskRef(ptr), JoinHandle { state: join })
}

pub(crate) fn poll_task(task: TaskRef) {
    let header = task.header();
    if header
        .state
        .compare_exchange(SCHEDULED, POLLING, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }

    // Safety: `task` owns a live ref keeping `header` allocated during polling.
    let waker = unsafe { header.waker() };
    let mut cx = Context::from_waker(&waker);
    let poll = unsafe { (header.poll_fn)(task.0, &mut cx) };
    drop(waker);

    match poll {
        Poll::Ready(()) => {
            header.state.store(COMPLETED, Ordering::Release);
            header.scheduler.dec_active();
        }
        Poll::Pending => {
            if header
                .state
                .compare_exchange(POLLING, IDLE, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                // Woken during poll: state is SCHEDULED, re-enqueue with this `TaskRef`.
                let scheduler = Arc::clone(&header.scheduler);
                scheduler.enqueue(task);
            }
        }
    }
}

struct JoinState<T> {
    result: Option<T>,
    waker: Option<Waker>,
}

/// Future resolving to the output of a spawned task.
/// Dropping it detaches the task without cancelling it.
pub struct JoinHandle<T> {
    state: Arc<Mutex<JoinState<T>>>,
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(value) = state.result.take() {
            Poll::Ready(value)
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

/// Minimal manual-refcount waker used by `Executor::block_on` for its root future.
pub(crate) struct RootWaker {
    flag: std::sync::atomic::AtomicBool,
    refs: AtomicUsize,
    scheduler: Arc<Scheduler>,
}

impl RootWaker {
    pub(crate) fn new(scheduler: Arc<Scheduler>) -> *const Self {
        Box::into_raw(Box::new(Self {
            flag: std::sync::atomic::AtomicBool::new(true),
            refs: AtomicUsize::new(1),
            scheduler,
        }))
    }

    pub(crate) unsafe fn take_ready(ptr: *const Self) -> bool {
        unsafe { (*ptr).flag.swap(false, Ordering::AcqRel) }
    }

    pub(crate) unsafe fn is_ready(ptr: *const Self) -> bool {
        unsafe { (*ptr).flag.load(Ordering::Acquire) }
    }

    pub(crate) unsafe fn to_waker(ptr: *const Self) -> Waker {
        unsafe { Self::inc_ref(ptr) };
        unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), &ROOT_WAKER_VTABLE)) }
    }

    pub(crate) unsafe fn drop_ref(ptr: *const Self) {
        unsafe { Self::dec_ref(ptr) };
    }

    unsafe fn inc_ref(ptr: *const Self) {
        let prev = unsafe { (*ptr).refs.fetch_add(1, Ordering::Relaxed) };
        if prev > isize::MAX as usize {
            std::process::abort();
        }
    }

    unsafe fn dec_ref(ptr: *const Self) {
        if unsafe { (*ptr).refs.fetch_sub(1, Ordering::Release) } == 1 {
            fence(Ordering::Acquire);
            // Safety: allocated with `Box::into_raw` and refcount is now 0.
            unsafe { drop(Box::from_raw(ptr.cast_mut())) };
        }
    }

    unsafe fn wake(ptr: *const Self) {
        let root = unsafe { &*ptr };
        root.flag.store(true, Ordering::Release);
        root.scheduler.unpark();
    }
}

static ROOT_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    root_clone,
    root_wake,
    root_wake_by_ref,
    root_drop,
);

unsafe fn root_clone(ptr: *const ()) -> RawWaker {
    let root = ptr.cast::<RootWaker>();
    unsafe { RootWaker::inc_ref(root) };
    RawWaker::new(ptr, &ROOT_WAKER_VTABLE)
}

unsafe fn root_wake(ptr: *const ()) {
    let root = ptr.cast::<RootWaker>();
    unsafe {
        RootWaker::wake(root);
        RootWaker::dec_ref(root);
    }
}

unsafe fn root_wake_by_ref(ptr: *const ()) {
    unsafe { RootWaker::wake(ptr.cast::<RootWaker>()) };
}

unsafe fn root_drop(ptr: *const ()) {
    unsafe { RootWaker::dec_ref(ptr.cast::<RootWaker>()) };
}
