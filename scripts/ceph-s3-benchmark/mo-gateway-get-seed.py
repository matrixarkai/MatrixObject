#!/usr/bin/env python3
import argparse
import importlib.util
from pathlib import Path
import random

import boto3
from botocore.config import Config

path = Path(__file__).with_name("mo-ceph-gateway-latency-under-pressure.py")
spec = importlib.util.spec_from_file_location("benchmark", path)
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)

parser = argparse.ArgumentParser()
parser.add_argument("run_id")
parser.add_argument("corpora", type=int, nargs="+")
args = parser.parse_args()


def client():
    return boto3.client(
        "s3", endpoint_url="http://127.0.0.1:18410", region_name="us-east-1",
        aws_access_key_id="local-benchmark", aws_secret_access_key="local-benchmark",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      retries={"total_max_attempts": 1}, connect_timeout=10, read_timeout=120),
    )


payload = random.Random(0).randbytes(4096)
s3 = client()
try:
    for corpus in args.corpora:
        bucket = f"latency-{args.run_id}-matrixobject-0-{corpus}"
        s3.create_bucket(Bucket=bucket)
        keys = [f"prefill/{i:08d}" for i in range(corpus)]
        benchmark.measure(client, bucket, "PREFILL", keys, payload, 8)
finally:
    benchmark.close_client(s3)