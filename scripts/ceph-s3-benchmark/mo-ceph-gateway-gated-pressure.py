#!/usr/bin/env python3
"""Generate measured background writes on a dedicated test filesystem."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sys
import threading
import time


def run(root, rate, workers, gate, ready, sync_size_kib=128):
    barrier = threading.Barrier(workers, action=ready.touch, timeout=30)
    output = threading.Lock()
    interval = workers / rate

    def work(index):
        payload = os.urandom(sync_size_kib * 1024)
        with (root / f"load-{index}").open("xb") as stream:
            descriptor = stream.fileno()
            os.posix_fallocate(descriptor, 0, 64 * len(payload))
            barrier.wait()
            time.sleep(index / rate)
            slot = 0
            deadline = time.monotonic()
            while True:
                if not gate.exists():
                    while not gate.exists():
                        time.sleep(0.05)
                    time.sleep(index / rate)
                    deadline = time.monotonic()
                began = time.monotonic_ns()
                if os.pwrite(descriptor, payload, slot * len(payload)) != len(payload):
                    raise OSError("short background write")
                os.fdatasync(descriptor)
                ended = time.monotonic_ns()
                with output:
                    print(ended, index, ended - began, flush=True)
                slot = (slot + 1) % 64
                now = time.monotonic()
                deadline = max(deadline + interval, now)
                time.sleep(deadline - now)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(work, index) for index in range(workers)]
        while True:
            if any(future.done() for future in futures):
                for future in futures:
                    if future.done() and future.exception() is not None:
                        print(f"Background writer stopped: {future.exception()}", file=sys.stderr)
                os._exit(1)
            time.sleep(0.5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--gate", type=Path, required=True)
    parser.add_argument("--ready", type=Path, required=True)
    parser.add_argument("--syncs", type=int, default=200)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument('--sync-size-kib', type=int, default=128)
    args = parser.parse_args()
    if min(args.syncs, args.workers, args.sync_size_kib) <= 0:
        parser.error("target rate, worker count and write size must be positive")
    run(args.directory, args.syncs, args.workers, args.gate, args.ready, args.sync_size_kib)
