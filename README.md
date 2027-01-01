# rust-async-executor

[![CI](https://github.com/mueezahmed455/rust-async-executor/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/rust-async-executor/actions/workflows/ci.yml)

A minimal, from-scratch cooperative async executor built purely on Rust `std` (zero external crates, Rust 2024 edition).

## Features

- **Manual `RawWakerVTable` task allocation (`src/task.rs`)** — `#[repr(C)] Task<F>` heap-allocated via `Box::into_raw` with an explicit `AtomicUsize` reference count and no `Arc::into_raw` shortcuts. When `refs` drops to `0` (`Release` + `Acquire` fence), `drop_task_impl` reconstructs and drops the `Box<Task<F>>`, decrementing the global `LIVE_TASKS` counter.
- **Lost-wakeup-free state machine** — atomic `IDLE` / `POLLING` / `SCHEDULED` / `COMPLETED` transitions ensure waking a task *while* it is being polled marks it `SCHEDULED` rather than dropping the notification. `poll_task` checks `CAS(POLLING -> IDLE)` on `Poll::Pending` and immediately re-enqueues if it observes `SCHEDULED`.
- **Single-threaded cooperative `Executor` (`src/executor.rs`)** — `spawn` returning `JoinHandle<T>` (detachable on drop), `run` draining one cooperative round at a time until all active tasks complete, and `block_on` driving a stack-pinned root future (using its own manual-refcount `RootWaker`) alongside spawned tasks.
- **Timer queue** — `BinaryHeap<Reverse<TimerEntry>>` ordered by `(Instant, seq)` so `sleep(Duration)` parks the executor thread via `thread::park_timeout` instead of busy-spinning.
- **Helper futures (`src/futures.rs`)** — `yield_now()`, `sleep(dur)`, `oneshot()` (`Sender`/`Receiver` with `RecvError` on dropped sender), and `join(a, b)`.

## Usage

```sh
cargo run
cargo test
```

Works identically on macOS and Linux with zero external dependencies.

## Scope & Future Work

This repository intentionally implements only the core cooperative runtime, manual `RawWakerVTable`, timer queue, and basic combinators. It does **not** include:

- An `epoll`/`kqueue` non-blocking I/O socket reactor
- Multi-threaded work-stealing scheduling
- `loom` concurrency model-checking tests
