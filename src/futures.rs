use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::executor::current_scheduler;

/// Cooperatively yields execution back to the executor for one scheduling round.
pub fn yield_now() -> YieldNow {
    YieldNow { yielded: false }
}

pub struct YieldNow {
    yielded: bool,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Completes after at least `duration` has elapsed by parking on the executor's timer queue.
pub fn sleep(duration: Duration) -> Sleep {
    Sleep {
        deadline: Instant::now() + duration,
        registered_waker: None,
    }
}

pub struct Sleep {
    deadline: Instant,
    registered_waker: Option<Waker>,
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if Instant::now() >= self.deadline {
            return Poll::Ready(());
        }
        let needs_register = self
            .registered_waker
            .as_ref()
            .is_none_or(|prev| !prev.will_wake(cx.waker()));
        if needs_register {
            let waker = cx.waker().clone();
            current_scheduler().register_timer(self.deadline, waker.clone());
            self.registered_waker = Some(waker);
        }
        Poll::Pending
    }
}

/// Error returned when a `oneshot::Sender` is dropped without sending a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecvError;

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("oneshot sender dropped before sending a value")
    }
}

impl std::error::Error for RecvError {}

struct OneshotState<T> {
    value: Option<T>,
    waker: Option<Waker>,
    closed: bool,
}

pub struct Sender<T> {
    state: Arc<Mutex<OneshotState<T>>>,
}

pub struct Receiver<T> {
    state: Arc<Mutex<OneshotState<T>>>,
}

/// Creates a single-use async channel returning `(Sender<T>, Receiver<T>)`.
pub fn oneshot<T>() -> (Sender<T>, Receiver<T>) {
    let state = Arc::new(Mutex::new(OneshotState {
        value: None,
        waker: None,
        closed: false,
    }));
    (
        Sender {
            state: Arc::clone(&state),
        },
        Receiver { state },
    )
}

impl<T> Sender<T> {
    /// Sends `value` to the paired `Receiver`. Returns `Err(value)` if the receiver was dropped.
    pub fn send(self, value: T) -> Result<(), T> {
        let waker = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed {
                return Err(value);
            }
            state.value = Some(value);
            state.closed = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let waker = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<T> Future for Receiver<T> {
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(value) = state.value.take() {
            Poll::Ready(Ok(value))
        } else if state.closed {
            Poll::Ready(Err(RecvError))
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
    }
}

/// Polls two futures concurrently and resolves when both complete.
pub fn join<A: Future, B: Future>(a: A, b: B) -> Join<A, B> {
    Join {
        a: Some(a),
        b: Some(b),
        a_out: None,
        b_out: None,
    }
}

pub struct Join<A: Future, B: Future> {
    a: Option<A>,
    b: Option<B>,
    a_out: Option<A::Output>,
    b_out: Option<B::Output>,
}

impl<A: Future, B: Future> Future for Join<A, B> {
    type Output = (A::Output, B::Output);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Safety: fields are never moved out of `self` while `Some`; they are only
        // overwritten with `None` (dropped in place) once they return `Poll::Ready`.
        let this = unsafe { self.get_unchecked_mut() };

        if let Some(fut) = this.a.as_mut()
            && let Poll::Ready(out) = unsafe { Pin::new_unchecked(fut) }.poll(cx)
        {
            this.a_out = Some(out);
            this.a = None;
        }
        if let Some(fut) = this.b.as_mut()
            && let Poll::Ready(out) = unsafe { Pin::new_unchecked(fut) }.poll(cx)
        {
            this.b_out = Some(out);
            this.b = None;
        }

        if this.a.is_none() && this.b.is_none() {
            Poll::Ready((
                this.a_out.take().expect("a completed"),
                this.b_out.take().expect("b completed"),
            ))
        } else {
            Poll::Pending
        }
    }
}
