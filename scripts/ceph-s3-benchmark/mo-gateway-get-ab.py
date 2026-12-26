#!/usr/bin/env python3
"""Compare two gateways against the same existing MatrixObject buckets."""
import argparse
import importlib.util
import json
from pathlib import Path
import random
import time

import boto3
from botocore.config import Config

module_path = Path(__file__).with_name("mo-ceph-gateway-latency-under-pressure.py")
spec = importlib.util.spec_from_file_location("gateway_benchmark", module_path)
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)


def host_stalls():
    totals = {}
    for resource in ("cpu", "io"):
        path = Path("/proc/pressure") / resource
        if not path.exists():
            continue
        for line in path.read_text().splitlines():
            kind, *values = line.split()
            if kind == "some" or (resource == "io" and kind == "full"):
                total = next(value for value in values if value.startswith("total="))
                totals[f"{resource}_{kind}_us"] = int(total.removeprefix("total="))
    return totals



def run(args):
    gateways = (("baseline", args.baseline), ("candidate", args.candidate))
    payload = random.Random(0).randbytes(4096)
    for repeat in range(args.repeats):
        arms = gateways if repeat % 2 == 0 else gateways[::-1]
        corpora = sorted(args.corpus, reverse=repeat % 2 == 1)
        for corpus in corpora:
            bucket = f"latency-{args.run_id}-matrixobject-0-{corpus}"
            source = [f"prefill/{i:08d}" for i in range(corpus)]
            keys = random.Random(repeat + 100).choices(source, k=args.samples)
            for arm, endpoint in arms:
                def client():
                    return boto3.client(
                        "s3", endpoint_url=endpoint, region_name="us-east-1",
                        aws_access_key_id="local-benchmark", aws_secret_access_key="local-benchmark",
                        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                                      retries={"total_max_attempts": 1}, connect_timeout=10, read_timeout=120),
                    )

                if args.pressure_gate is not None:
                    args.pressure_gate.touch(exist_ok=False)
                try:
                    if args.pressure_gate is not None:
                        time.sleep(2)
                    stalls_before = host_stalls()
                    result = benchmark.measure(client, bucket, "GET", keys, payload, args.workers)
                    result['host_stalls'] = {name: total - stalls_before[name]
                                             for name, total in host_stalls().items() if name in stalls_before}
                    if args.pressure_gate is not None:
                        time.sleep(0.2)
                finally:
                    if args.pressure_gate is not None:
                        args.pressure_gate.unlink()
                print(json.dumps({"event": "result", "arm": arm, "repeat": repeat, "prefill": corpus,
                                  "operation": "GET", "bucket": bucket, "workers": args.workers,
                                  "payload_size": len(payload), **result}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", default="http://127.0.0.1:18410")
    parser.add_argument("--candidate", default="http://127.0.0.1:18420")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--corpus", type=int, nargs="+", default=[128, 16384, 65536])
    parser.add_argument("--samples", type=int, default=8192)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--repeats", type=int, default=4)
    parser.add_argument("--pressure-gate", type=Path)
    args = parser.parse_args()
    if args.baseline == args.candidate or min(args.samples, args.workers, args.repeats, *args.corpus) <= 0:
        parser.error("use distinct endpoints and positive counts")
    run(args)