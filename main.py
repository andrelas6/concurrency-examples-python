import asyncio
import random
import time


async def task(i: int) -> str:
    delay = random.uniform(0, 1)
    # time.sleep(delay)
    await asyncio.sleep(delay)
    return f"task {i} done in {delay:.2f}s"


async def main():

    start = time.perf_counter()
    for i in range(10):
        res = await task(i)
        print(f"result --->>> {res}")
    elapsed = time.perf_counter() - start
    print(f"took {elapsed:.2f}s")


if __name__ == "__main__":
    asyncio.run(main())
