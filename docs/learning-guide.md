# Learning asyncio by porting Go concurrency samples

The path through [focus-topics.md](../focus-topics.md): each step ports a piece of
the Go repo `concurrency-samples` to asyncio and ends in a script you can run.
Python 3.13+ (step 3 uses `Queue.shutdown()`).

## Go → asyncio

| Go | asyncio |
|---|---|
| `go func()` + `wg.Go` / `wg.Wait` | `asyncio.TaskGroup()`: waits for all tasks, cancels the rest if one fails |
| buffered token channel (`<-tok` … `defer tok <- struct{}{}`) | `asyncio.Semaphore(n)` with `async with sem:` |
| `chan Task` / `ResultStream` | `asyncio.Queue`; an async generator for "a function that returns a channel" |
| `select` on a result vs `ctx.Done()` | `asyncio.timeout(s)` + cancellation, or `asyncio.wait(..., timeout=...)` |
| `context.WithTimeout` | `async with asyncio.timeout(s):` |
| `signal.NotifyContext` | `asyncio.run()` cancels the main task on Ctrl+C |
| `close(ch)` + `for range ch` | `queue.shutdown()` + `async for` |
| `runtime.NumGoroutine()` | `len(asyncio.all_tasks())` |

## Steps

| Step | Topic | Go source | File | Who writes it |
|---|---|---|---|---|
| 0 | Coroutines, `asyncio.run`, sequential awaits | – | [main.py](../main.py) | you |
| 1 | Unbounded fan-out: `gather`, `TaskGroup`, timeouts, errors | `websearch` | [step1_fanout.py](../step1_fanout.py) | Claude |
| 2 | Max concurrent: token queue, `Semaphore`, streaming results | `max_concurrent_requests` | [step2_max_concurrent.py](../step2_max_concurrent.py) | Claude |
| 3 | Worker pool: producer, N workers, result queue, CLI flags | `main.go`, `worker`, `utils`, `cli` | [step3_worker_pool.py](../step3_worker_pool.py) | Claude |
| 4 | Cancellation and leaks | `worker/*_test.go` | – | you, Claude reviews |
| 5 | Blocking calls and races | – | – | you, Claude reviews |
| 6 | CPU-bound work and the GIL | – | – | you, Claude reviews |
| 7 | *(optional)* Pool behind an HTTP endpoint | `main.go` TODO 2 | – | – |

### 0. Coroutines
A `uv` project with `asyncio.run(main())` and `async def task(i)` sleeping a random
0–1 s. Await 10 tasks one by one and time it (≈ sum of the delays).

Experiments: call `task(99)` without `await`; call `main()` without `asyncio.run`;
swap `asyncio.sleep` for `time.sleep`.

Takeaways: calling an async function only creates a coroutine object, nothing runs
until something awaits or schedules it. `asyncio.run` is the bridge from sync to
async code. Awaiting coroutines one after another is not concurrent.

### 1. Unbounded fan-out
`gather` vs `TaskGroup`; a timeout that keeps partial results (`asyncio.wait`) vs
one that drops everything (`asyncio.timeout`); what happens when one task fails;
`time.sleep` vs `asyncio.sleep` once tasks run together.

### 2. Max concurrent
Literal port with a pre-filled token queue, then `Semaphore`. Stream results in
finish order with an async generator over `asyncio.as_completed`, and cancel
leftover tasks when the caller stops early (`contextlib.aclosing`).

### 3. Worker pool
Producer sends jobs at random intervals into a bounded queue; N workers pull and
push `Result`s; `main` streams results until the queues are shut down. Flags:
`--workers`, `--jobs`, `--timeout`. Ctrl+C and timeouts cancel everything.

Gotchas: `asyncio.Queue()` without `maxsize` is unbounded; `except Exception` does
not catch `CancelledError`.

### 4. Cancellation and leaks
Starting from the step 3 pool:
- Workers clean up on cancel (`try`/`finally`), and re-raise `CancelledError`,
  never swallow it.
- Port `token_test.go`: a cancelled task gives its slot back.
- Port `leak_test.go`: no tasks left after `main` exits
  (`asyncio.all_tasks()`).
- Use `pytest` + `pytest-asyncio`.

### 5. Blocking calls and races
The "done when" in focus-topics:
- Two concurrent loops (a heartbeat printing every 100 ms and a worker). One
  `time.sleep` or `requests.get` freezes both.
- Run it with `PYTHONASYNCIODEBUG=1` and read the slow-callback warning.
- Fix it with `asyncio.to_thread`; then use `httpx.AsyncClient` instead of `requests`.
- Shared stats updated as read → `await` → write lose updates; fix with
  `asyncio.Lock`.

### 6. CPU-bound work
Swap the job for heavy math. `to_thread` gives no speedup (the GIL);
`loop.run_in_executor(ProcessPoolExecutor(), ...)` does. Arguments and results
must pickle, and the entry point needs `if __name__ == "__main__":`.

### 7. HTTP endpoint (optional)
Put the pool behind an endpoint with a per-request timeout.

## Where Python differs from Go most
- Tasks only switch at `await`, so a race needs an `await` between the read and
  the write (step 5).
- Cancellation is an exception thrown into your code at an `await`, not a
  `ctx` you check (step 4).
- One thread runs every task: a blocking call stops all of them (steps 1, 5).
- `TaskGroup` guarantees no child outlives its block. A goroutine can outlive the
  function that started it.
