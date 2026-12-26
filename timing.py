import multiprocessing
import os
import time

from client import search_parallel, search_range

NEVER_MATCHES = "0" * 32
TARGET_SECONDS = 5


def main():
    start = 1000000000
    processes = os.cpu_count()

    count = 2_000_000
    print(f"Serial: {count:,} numbers")
    t0 = time.perf_counter()
    search_range(start, start + count - 1, NEVER_MATCHES)
    serial_time = time.perf_counter() - t0
    serial_rate = count / serial_time
    print(f"Serial:          {serial_time:.2f} s  ({serial_rate:,.0f} numbers/s)")

    count = 20_000_000
    with multiprocessing.Pool(processes) as pool:
        search_parallel(pool, start, start + processes * 1000, NEVER_MATCHES, processes)
        t0 = time.perf_counter()
        search_parallel(pool, start, start + count - 1, NEVER_MATCHES, processes)
        parallel_time = time.perf_counter() - t0
    parallel_rate = count / parallel_time
    print(f"{processes} processes:   {parallel_time:.2f} s  ({parallel_rate:,.0f} numbers/s, {count:,} numbers)")
    print(f"Speedup:         {parallel_rate / serial_rate:.2f}x")

    chunk = max(1_000_000, int(round(parallel_rate * TARGET_SECONDS, -6)))
    print(f"Recommended chunk_size for about {TARGET_SECONDS} s per job: {chunk:,}")


if __name__ == "__main__":
    main()
