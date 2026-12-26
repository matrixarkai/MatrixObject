#!/usr/bin/env python3
"""Compare S3 gateway latency after preloading an exact object count."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import random
import threading
import time
from uuid import uuid4


def close_client(client):
    close = getattr(client, "close", None)
    if close is not None:
        close()


def measure(client, bucket, operation, keys, payload, workers):
    started_ns = 0

    def mark_start():
        nonlocal started_ns
        started_ns = time.monotonic_ns()
        print(json.dumps({"event": "start", "operation": operation, "bucket": bucket,
                          "uptime_ns": started_ns}), flush=True)

    barrier = threading.Barrier(workers + 1, action=mark_start, timeout=30)

    def worker(index):
        s3 = client()
        samples = []
        try:
            s3.head_bucket(Bucket=bucket)
        except Exception:
            barrier.abort()
            close_client(s3)
            raise
        barrier.wait(timeout=30)
        for key in keys[index::workers]:
            prefix = key.encode()[:len(payload)]
            body = prefix + payload[len(prefix):]
            started = time.perf_counter_ns()
            if operation == "GET":
                response = s3.get_object(Bucket=bucket, Key=key)
                stream = response["Body"]
                try:
                    received = stream.read()
                finally:
                    stream.close()
                elapsed = time.perf_counter_ns() - started
                if received != body:
                    raise ValueError("GET returned an unexpected payload")
            else:
                s3.put_object(Bucket=bucket, Key=key, Body=body)
                elapsed = time.perf_counter_ns() - started
            samples.append(elapsed)
            if operation == 'PREFILL' and len(samples) % 1024 == 0:
                print(json.dumps({'event': 'prefill_progress', 'bucket': bucket,
                                  'worker': index, 'completed': len(samples)}), flush=True)
        finished = time.monotonic_ns()
        close_client(s3)
        return samples, finished

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(worker, index) for index in range(workers)]
        barrier.wait()
        runs = [future.result() for future in futures]
        samples = sorted(sample for timings, _ in runs for sample in timings)
        finished_ns = max(finished for _, finished in runs)
        print(json.dumps({"event": "end", "operation": operation, "bucket": bucket,
                          "uptime_ns": finished_ns}), flush=True)

    return {
        "samples": len(samples),
        "elapsed_s": (finished_ns - started_ns) / 1e9,
        "latency_ns": samples if operation != "PREFILL" else [],
        **{f"p{percent}_ms": samples[math.ceil(percent * len(samples) / 100) - 1] / 1e6
           for percent in (50, 95, 99)},
    }


def run(args):
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    profiles = (("matrixobject", args.matrixobject), ("ceph", args.ceph))
    payload = random.Random(0).randbytes(args.size)
    unique = uuid4().hex[:10]
    bucket_root = f"latency-{unique}"
    for repeat in range(args.first_repeat, args.first_repeat + args.repeats):
        corpora = args.corpora if repeat % 2 == 0 else list(reversed(args.corpora))
        for corpus in corpora:
            for label, endpoint in (profiles if repeat % 2 == 0 else reversed(profiles)):
                def client(admin=False):
                    prefix = "CEPH" if label == "ceph" else "MATRIXOBJECT"
                    return boto3.client(
                        "s3", endpoint_url=endpoint, region_name="us-east-1",
                        aws_access_key_id=os.environ[f"{prefix}_ACCESS_KEY"],
                        aws_secret_access_key=os.environ[f"{prefix}_SECRET_KEY"],
                        config=Config(signature_version="s3v4" if admin else UNSIGNED,
                                      s3={"addressing_style": "path"},
                                      retries={"total_max_attempts": 1},
                                      connect_timeout=10, read_timeout=120),
                    )

                bucket = f"{bucket_root}-{label}-{repeat}-{corpus}"
                main = client(admin=True)
                main.create_bucket(Bucket=bucket)
                if label == "ceph":
                    resource = f"arn:aws:s3:::{bucket}"
                    local = {"IpAddress": {"aws:SourceIp": "127.0.0.1/32"}}
                    policy = {"Version": "2012-10-17", "Statement": [
                        {"Effect": "Allow", "Principal": "*", "Action": "s3:ListBucket",
                         "Resource": resource, "Condition": local},
                        {"Effect": "Allow", "Principal": "*",
                         "Action": ["s3:GetObject", "s3:PutObject"],
                         "Resource": f"{resource}/*", "Condition": local},
                    ]}
                    main.put_bucket_policy(Bucket=bucket, Policy=json.dumps(policy))
                close_client(main)
                existing = [f"prefill/{number:08d}" for number in range(corpus)]
                measure(client, bucket, "PREFILL", existing, payload, args.workers)
                random_keys = random.Random(repeat).choices(existing, k=args.get_samples)
                fresh_keys = [f"fresh/{number:08d}" for number in range(args.samples)]
                for operation, keys in (("GET", random_keys), ("PUT", fresh_keys)):
                    try:
                        args.pressure_gate.touch(exist_ok=False)
                        time.sleep(2)
                        result = measure(client, bucket, operation, keys, payload, args.workers)
                        time.sleep(0.2)
                    finally:
                        args.pressure_gate.unlink(missing_ok=True)
                    print(json.dumps({"event": "result", "arm": label, "repeat": repeat,
                                      "prefill": corpus, "operation": operation, "bucket": bucket,
                                      "workers": args.workers, "payload_size": args.size, **result}),
                          flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pressure-gate", type=Path, required=True)
    parser.add_argument("--matrixobject", required=True)
    parser.add_argument("--ceph", required=True)
    parser.add_argument("--corpora", nargs="+", type=int, default=[128, 16384, 65536])
    parser.add_argument("--size", type=int, default=4096)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--samples", type=int, default=512)
    parser.add_argument('--get-samples', type=int, help='Override the measured GET request count')
    parser.add_argument("--repeats", type=int, default=6)
    parser.add_argument('--first-repeat', type=int, default=0)
    args = parser.parse_args()
    if args.first_repeat < 0:
        parser.error('first repeat must be nonnegative')
    if args.get_samples is None:
        args.get_samples = args.samples
    if min(args.size, args.workers, args.samples, args.get_samples, args.repeats, *args.corpora) <= 0:
        parser.error("counts, sizes and concurrency must be positive")
    if min(args.samples, *args.corpora) < args.workers:
        parser.error("each workload must have at least one operation per worker")
    run(args)
