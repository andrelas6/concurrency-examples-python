"""Step 3: worker pool with a streaming producer.
Port of concurrency-samples/main.go, worker/worker.go, utils/tasks.go, cli/cli.go.

Run:
    uv run step3_worker_pool.py
    uv run step3_worker_pool.py --workers 5 --jobs 30
    uv run step3_worker_pool.py --timeout 2     # times out before all jobs finish
    (press Ctrl+C while it runs to see the interrupt path)

    producer --jobs queue--> N workers --results queue--> main prints

One difference from the Go code: Go starts one goroutine per task and limits
them with tokens (the step 2 pattern). Here a fixed number of workers pull
jobs from a queue, so 1 million jobs still means only N tasks.
"""

import argparse
import asyncio
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from functools import partial

type Job[T] = Callable[[], Awaitable[T]]  # Go: type Task[T any] func() T


@dataclass
class Result[T]:  # Go: type Result[T any] struct { Val T; Error error }
    worker: int
    value: T | None = None
    error: Exception | None = None


def parse_args() -> argparse.Namespace:  # Go: cli.GetCliArgs with the flag package
    parser = argparse.ArgumentParser(description="asyncio worker pool")
    parser.add_argument("--workers", type=int, default=2, help="workers in the pool")
    parser.add_argument("--jobs", type=int, default=20, help="jobs to produce")
    parser.add_argument(
        "--timeout", type=float, default=10.0, help="program timeout in seconds"
    )
    return parser.parse_args()


async def fake_job(i: int) -> str:
    delay = random.uniform(0, 1)
    await asyncio.sleep(delay)
    if random.random() < 0.1:
        raise ValueError(f"job {i} failed")
    return f"job {i} ({delay:.2f}s)"


async def produce(jobs: asyncio.Queue[Job[str]], count: int) -> None:
    """Go: utils.GetTasksAsync. Sends jobs at random intervals, then closes the queue."""
    for i in range(count):
        await asyncio.sleep(random.uniform(0.001, 0.1))
        # put() waits while the queue is full: backpressure, like sending on
        # a Go channel with no free buffer.
        await jobs.put(partial(fake_job, i))
    # close(ch). Workers can still take the jobs already in the queue; after
    # that, get() raises QueueShutDown (3.13+).
    jobs.shutdown()


async def worker(
    worker_id: int, jobs: asyncio.Queue[Job[str]], results: asyncio.Queue[Result[str]]
) -> None:
    while True:
        try:
            job = await jobs.get()
        except asyncio.QueueShutDown:  # the "!ok" in "t, ok := <-ch"
            return
        # Errors become values, like Go's Result.Error, so one failing job
        # does not take down the worker or the pool.
        try:
            result = Result(worker_id, value=await job())
        # Catching every Exception is safe here: CancelledError subclasses
        # BaseException, not Exception, so cancellation still gets through.
        except Exception as e:  # noqa: BLE001 - any job error becomes a value
            result = Result(worker_id, error=e)
        await results.put(result)


async def run_pool(
    n_workers: int, jobs: asyncio.Queue[Job[str]], results: asyncio.Queue[Result[str]]
) -> None:
    """Runs the workers until the jobs queue is closed and empty, then closes results.

    Go: wg.Wait() followed by close(resultStream).
    """
    async with asyncio.TaskGroup() as tg:
        for w in range(n_workers):
            tg.create_task(worker(w, jobs, results))
    results.shutdown()


async def iterate[T](queue: asyncio.Queue[T]) -> AsyncIterator[T]:
    """Lets you write "async for item in iterate(queue)", like "for item := range ch"."""
    while True:
        try:
            yield await queue.get()
        except asyncio.QueueShutDown:
            return


async def main() -> None:
    args = parse_args()

    # Careful: asyncio.Queue() with no maxsize is unbounded, the opposite of an
    # unbuffered Go channel. Bound the jobs queue so the producer cannot run
    # far ahead of the workers.
    jobs: asyncio.Queue[Job[str]] = asyncio.Queue(maxsize=args.workers)
    results: asyncio.Queue[Result[str]] = asyncio.Queue()

    start = time.perf_counter()
    done = failed = 0
    try:
        # Go: context.WithTimeout. When it fires, it cancels this block, which
        # cancels the TaskGroup, which cancels the producer and every worker.
        async with asyncio.timeout(args.timeout):
            async with asyncio.TaskGroup() as tg:
                tg.create_task(produce(jobs, args.jobs))
                tg.create_task(run_pool(args.workers, jobs, results))

                # Go: the for/select loop over workerPool.ResultStream.
                async for r in iterate(results):
                    elapsed = time.perf_counter() - start
                    if r.error:
                        failed += 1
                        print(f"{elapsed:5.2f}s  worker {r.worker}  ERROR {r.error}")
                    else:
                        done += 1
                        print(f"{elapsed:5.2f}s  worker {r.worker}  {r.value}")
    except TimeoutError:
        print("timed out")
    finally:
        # Runs on success, timeout and Ctrl+C alike.
        elapsed = time.perf_counter() - start
        print(
            f"done={done} failed={failed} workers={args.workers} elapsed={elapsed:.2f}s"
        )


if __name__ == "__main__":
    # Go: signal.NotifyContext. On Ctrl+C, asyncio.run cancels main() (so the
    # TaskGroup cancels everything and the finally above runs), then raises
    # KeyboardInterrupt here.
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("INTERRUPTED")
