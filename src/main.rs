use std::time::{Duration, Instant};

use rust_async_executor::{Executor, join, live_tasks, oneshot, sleep, yield_now};

fn main() {
    let mut exec = Executor::new();
    let start = Instant::now();

    // 1. Concurrent timers: 120ms, 80ms, and 40ms should finish in ~120ms total (not 240ms).
    for (name, ms) in [("timer-120", 120), ("timer-80", 80), ("timer-40", 40)] {
        exec.spawn(async move {
            sleep(Duration::from_millis(ms)).await;
            println!("[{:>3}ms] {} finished", start.elapsed().as_millis(), name);
        });
    }

    // 2. Chained oneshot pipeline across three tasks.
    let (tx1, rx1) = oneshot::<u32>();
    let (tx2, rx2) = oneshot::<u32>();
    exec.spawn(async move {
        sleep(Duration::from_millis(30)).await;
        println!("[{:>3}ms] stage-1 sending 21", start.elapsed().as_millis());
        let _ = tx1.send(21);
    });
    exec.spawn(async move {
        let v = rx1.await.expect("stage-1 sent value");
        println!(
            "[{:>3}ms] stage-2 received {v}, sending {}",
            start.elapsed().as_millis(),
            v * 2
        );
        let _ = tx2.send(v * 2);
    });
    let pipeline = exec.spawn(async move {
        let out = rx2.await.expect("stage-2 sent value");
        println!("[{:>3}ms] stage-3 received {out}", start.elapsed().as_millis());
        out
    });

    // 3. Cooperative yield_now tasks interleaving cleanly.
    for id in ['A', 'B'] {
        exec.spawn(async move {
            for step in 1..=3 {
                println!("[{:>3}ms] yield-{id} step {step}", start.elapsed().as_millis());
                yield_now().await;
            }
        });
    }

    // 4. join() combinator running two sleeps concurrently.
    let joined = exec.spawn(async move {
        let (x, y) = join(
            async {
                sleep(Duration::from_millis(50)).await;
                "left"
            },
            async {
                sleep(Duration::from_millis(90)).await;
                "right"
            },
        )
        .await;
        println!(
            "[{:>3}ms] join finished: ({x}, {y})",
            start.elapsed().as_millis()
        );
    });

    let result = exec.block_on(async move {
        let pipeline_val = pipeline.await;
        joined.await;
        pipeline_val
    });
    exec.run();
    drop(exec);

    println!(
        "done in {}ms | pipeline={result} | live_tasks={}",
        start.elapsed().as_millis(),
        live_tasks()
    );
}
