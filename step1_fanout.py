"""Step 1: unbounded fan-out. Port of concurrency-samples/websearch/websearch.go.

Run: uv run step1_fanout.py

Every demo searches "text", "image" and "video" for one term. Each search
takes a random 0-1 s, like the Go version.
"""

import asyncio
import random
import time

KINDS = ["text", "image", "video"]


async def search(kind: str, term: str) -> str:
    delay = random.uniform(0, 1)
    await asyncio.sleep(delay)
    return f"{kind}={delay:.2f}s"


# 1. Baseline: the same as step 0. Each await finishes before the next starts.
async def sequential(term: str) -> list[str]:
    return [await search(kind, term) for kind in KINDS]


# 2. gather ~ Promise.all.
#    It wraps every coroutine in a Task, which starts it on the event loop at
#    once (this is what "go func()" does), then waits for all of them.
#    Results come back in argument order, not in finish order.
async def with_gather(term: str) -> list[str]:
    return await asyncio.gather(*(search(kind, term) for kind in KINDS))


# 3. TaskGroup ~ sync.WaitGroup with error handling built in.
#    tg.create_task() starts the task now (like a promise, unlike a coroutine).
#    Leaving the "async with" block waits for every task (wg.Wait()).
#    If one task fails, the group cancels the others (see demo 6).
#    Prefer this over gather in new code.
async def with_task_group(term: str) -> list[str]:
    async with asyncio.TaskGroup() as tg:
        tasks = [tg.create_task(search(kind, term)) for kind in KINDS]
    return [t.result() for t in tasks]


# 4. Timeout, keeping partial results. This is what websearch.go does with
#    "select { case v := <-ch: ... case <-timeout: }".
#    asyncio.wait() returns two sets: tasks that finished and tasks that did not.
async def with_partial_timeout(term: str, timeout: float = 0.6) -> list[str]:
    # Keep references to tasks you create. The event loop holds only a weak
    # reference, so an unreferenced task can be garbage collected mid-run.
    tasks = {kind: asyncio.create_task(search(kind, term)) for kind in KINDS}

    done, pending = await asyncio.wait(tasks.values(), timeout=timeout)

    # Unlike Go, where the slow goroutines keep running and leak, we cancel
    # them. cancel() only requests it; awaiting them waits until they stop.
    for t in pending:
        t.cancel()
    await asyncio.gather(*pending, return_exceptions=True)

    return [
        tasks[kind].result() if tasks[kind] in done else f"{kind}=too slow"
        for kind in KINDS
    ]


# 5. Timeout, all or nothing ~ context.WithTimeout.
#    When the time runs out, asyncio.timeout cancels the code inside the block
#    (here the TaskGroup, which cancels its tasks) and raises TimeoutError.
async def with_all_or_nothing_timeout(term: str, timeout: float = 0.6) -> list[str]:
    try:
        async with asyncio.timeout(timeout):
            return await with_task_group(term)
    except TimeoutError:
        return ["too slow, all results dropped"]


# 6. One task fails.
#    TaskGroup cancels the other tasks and raises an ExceptionGroup (several
#    tasks can fail at once). "except*" picks matching errors out of the group.
#    gather(return_exceptions=True) does not cancel anything: it waits for all
#    tasks and puts the exception in the results list in place of a value.
async def broken_search(kind: str, term: str) -> str:
    await asyncio.sleep(0.1)
    raise ValueError(f"{kind} backend is down")


async def one_fails_task_group(term: str) -> str:
    errors: list[str] = []
    try:
        async with asyncio.TaskGroup() as tg:
            slow = tg.create_task(asyncio.sleep(1, result="text"))
            tg.create_task(broken_search("image", term))
    except* ValueError as group:
        # return/break/continue are not allowed inside except*, so collect here.
        errors = [str(e) for e in group.exceptions]
    return f"errors={errors}, slow task cancelled={slow.cancelled()}"


async def one_fails_gather(term: str) -> list:
    return await asyncio.gather(
        asyncio.sleep(1, result="text"),
        broken_search("image", term),
        return_exceptions=True,
    )


# 7. Why the event loop must never block.
#    Five tasks each wait 0.3 s. With asyncio.sleep they wait together (~0.3 s).
#    With time.sleep each one freezes the whole loop, so they run one after
#    another (~1.5 s). This is the difference step 0's experiment c could not show.
async def nap(blocking: bool) -> None:
    if blocking:
        time.sleep(0.3)  # noqa: ASYNC251 - blocking on purpose; ruff flags this bug
    else:
        await asyncio.sleep(0.3)


async def five_naps(blocking: bool) -> str:
    async with asyncio.TaskGroup() as tg:
        for _ in range(5):
            tg.create_task(nap(blocking))
    return "done"


async def timed(label: str, coro) -> None:
    start = time.perf_counter()
    result = await coro
    elapsed = time.perf_counter() - start
    print(f"{label:<28} {elapsed:4.2f}s  {result}")


async def main() -> None:
    term = "pokemon"
    await timed("1 sequential", sequential(term))
    await timed("2 gather", with_gather(term))
    await timed("3 task group", with_task_group(term))
    await timed("4 timeout, partial", with_partial_timeout(term))
    await timed("5 timeout, all or nothing", with_all_or_nothing_timeout(term))
    await timed("6a one fails, task group", one_fails_task_group(term))
    await timed("6b one fails, gather", one_fails_gather(term))
    await timed("7a 5 x asyncio.sleep(0.3)", five_naps(blocking=False))
    await timed("7b 5 x time.sleep(0.3)", five_naps(blocking=True))


if __name__ == "__main__":
    asyncio.run(main())
