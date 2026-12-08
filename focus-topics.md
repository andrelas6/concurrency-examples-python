### 1. python asyncio (python 3.12)

map to what you know:

| python | you know it as |
|---|---|
| `async def` / `await` | js async/await, kotlin `suspend` |
| event loop (`asyncio.run`) | node event loop, but opt-in library, single thread |
| `asyncio.create_task` | un-awaited promise / `launch {}` |
| `asyncio.gather` | `promise.all` / `awaitall` |
| `asyncio.wait_for`, `asyncio.timeout` | `withtimeout`, `context.withtimeout` |
| task `.cancel()` → `cancellederror` | coroutine cancellation / ctx cancel |
| `asyncio.lock`, `asyncio.queue` | `mutex`, `channel` (single-threaded) |
| `asyncio.to_thread`, `run_in_executor` | worker thread / `dispatchers.io` |
| `processpoolexecutor` | separate process for cpu work (gil) |
| `async for` over a stream | `for await` / `for range ch` |

learn:
- cooperative scheduling: tasks switch only at `await`. blocking code (sync i/o, `time.sleep`, heavy cpu) freezes everything, including heartbeats.
- interleaving: shared state can change across any `await` → re-check after awaits; lock read-decide-act sequences.
- sync vs async libraries (`requests`/`psycopg2` block; `httpx.asyncclient`/`asyncpg` don't).
- the gil: threads help blocking i/o, not cpu; processes help cpu (args must pickle).
- task lifecycle: keep references to created tasks, handle their exceptions, cancel them on shutdown, never swallow `cancellederror`.
- debugging: `pythonasynciodebug=1` / `loop.set_debug(true)` flags callbacks blocking >100 ms.

resources: docs.python.org → `asyncio` ("coroutines and tasks", "developing with asyncio", "synchronization primitives").

done when: you can write a script with two concurrent loops, show one blocking call freezing both, fix it with `to_thread`, and show a race fixed with `asyncio.lock`.
