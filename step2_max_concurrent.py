"""Step 2: limit how many tasks run at once.
Port of concurrency-samples/max_concurrent_requests/max_concurrent_requests.go.

Run: uv run step2_max_concurrent.py

Each demo runs 10 jobs (random 0-1 s) with at most 3 running at a time, and
reports the peak number of jobs that were running together. It must be 3.
"""

import asyncio
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import aclosing
from dataclasses import dataclass
from functools import partial

MAX_CONCURRENT = 3
JOBS = 10


@dataclass
class Stats:
    """Counts running jobs, to prove the limit holds.

    No lock needed: start() and stop() never await, so no other task can run
    in the middle of them. Step 5 shows what breaks when there is an await
    between the read and the write.
    """

    running: int = 0
    peak: int = 0

    def start(self) -> None:
        self.running += 1
        self.peak = max(self.peak, self.running)

    def stop(self) -> None:
        self.running -= 1


async def job(i: int, stats: Stats) -> str:
    stats.start()
    try:
        delay = random.uniform(0, 1)
        await asyncio.sleep(delay)
        return f"job {i} ({delay:.2f}s)"
    finally:
        stats.stop()


# A. Literal port of the Go code: a queue pre-filled with tokens plays the
#    buffered channel. Take a token to run, give it back when done.
async def with_token_queue(n: int, max_concurrent: int) -> tuple[list[str], int]:
    stats = Stats()
    tokens: asyncio.Queue[None] = asyncio.Queue(maxsize=max_concurrent)
    for _ in range(max_concurrent):
        tokens.put_nowait(None)  # concurrentCounter <- struct{}{}

    async def limited(i: int) -> str:
        await tokens.get()  # <-concurrentCounter: wait for a free slot
        try:
            return await job(i, stats)
        finally:
            tokens.put_nowait(None)  # the defer: give the slot back, even on error

    async with asyncio.TaskGroup() as tg:  # wg.Go for every job, then wg.Wait()
        tasks = [tg.create_task(limited(i)) for i in range(n)]
    return [t.result() for t in tasks], stats.peak


# B. The same thing with a Semaphore. "async with sem" takes a slot in
#    __aenter__ and gives it back in __aexit__, so you cannot forget the defer.
#    This is what you would write in real code.
async def with_semaphore(n: int, max_concurrent: int) -> tuple[list[str], int]:
    stats = Stats()
    sem = asyncio.Semaphore(max_concurrent)

    async def limited(i: int) -> str:
        async with sem:
            return await job(i, stats)

    async with asyncio.TaskGroup() as tg:
        tasks = [tg.create_task(limited(i)) for i in range(n)]
    return [t.result() for t in tasks], stats.peak


# C. Stream results as they finish, like the Go function that returns a
#    channel. An async generator plays the channel: the caller reads it with
#    "async for", like "for r := range ch".
#
#    def run_concurrently[T] is generic syntax (3.12+), like Go's [T any].
#    Note: every job still gets its own task up front, all but 3 of them parked
#    on the semaphore. Fine for 10 jobs, wasteful for a million. Step 3 fixes
#    that with a fixed number of workers.
async def run_concurrently[T](
    jobs: list[Callable[[], Awaitable[T]]], max_concurrent: int
) -> AsyncIterator[T]:
    sem = asyncio.Semaphore(max_concurrent)

    async def limited(make_job: Callable[[], Awaitable[T]]) -> T:
        async with sem:
            return await make_job()

    tasks = [asyncio.create_task(limited(j)) for j in jobs]
    try:
        # as_completed hands tasks back in the order they finish.
        async for task in asyncio.as_completed(tasks):
            yield await task
    finally:
        # Runs when the caller stops reading early. Without it the remaining
        # tasks keep running with nobody to read them: the leak your
        # leak_test.go looked for.
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def make_jobs(stats: Stats) -> list[Callable[[], Awaitable[str]]]:
    # partial(job, i, stats) is a zero-argument function that calls
    # job(i, stats). Avoid "lambda: job(i, stats)" in a loop: Python lambdas
    # read i when they run, not when they are created, so every job would see
    # the last i. (Go fixed the same bug for loop variables in 1.22.)
    return [partial(job, i, stats) for i in range(JOBS)]


async def main() -> None:
    for label, demo in [
        ("A token queue", with_token_queue),
        ("B semaphore", with_semaphore),
    ]:
        start = time.perf_counter()
        results, peak = await demo(JOBS, MAX_CONCURRENT)
        elapsed = time.perf_counter() - start
        print(f"{label:<14} {elapsed:.2f}s  peak running={peak}  {results[:3]}...")

    print("\nC stream all results, in finish order:")
    stats = Stats()
    start = time.perf_counter()
    async for result in run_concurrently(make_jobs(stats), MAX_CONCURRENT):
        print(f"  {time.perf_counter() - start:4.2f}s  {result}")
    print(f"  peak running={stats.peak}")

    print("\nC stop after 3 results:")
    # aclosing() closes the generator as soon as the block exits, so its
    # "finally" runs right away. Without it, the generator is only closed
    # later by the event loop, and the leftover tasks run until then.
    stats = Stats()
    async with aclosing(run_concurrently(make_jobs(stats), MAX_CONCURRENT)) as results:
        count = 0
        async for result in results:
            print(f"  {result}")
            count += 1
            if count == 3:
                break
    # Only main() should be left. Remove aclosing() above to see this go up.
    print(f"  tasks still alive after break: {len(asyncio.all_tasks())}")


if __name__ == "__main__":
    asyncio.run(main())
