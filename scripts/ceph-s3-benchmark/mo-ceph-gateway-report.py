#!/usr/bin/env python3
import argparse
from bisect import bisect_left, bisect_right
from collections import defaultdict
import json
from pathlib import Path
from statistics import median


def summarize(log, pressure=None, target=200, expected_workers=12, completed_pairs_only=False, arm_names=("matrixobject", "ceph")):
    baseline, comparison = arm_names
    windows = defaultdict(dict)
    timestamps, pressure_rows = [], []
    if pressure is not None:
        pressure_rows = sorted(tuple(map(int, line.split())) for line in Path(pressure).read_text().splitlines())
        timestamps = [row[0] for row in pressure_rows]

    def background_rate(event):
        phase = event["phase_bounds"]
        start, end = phase["start"], phase["end"]
        if end <= start or not timestamps or timestamps[0] >= start or timestamps[-1] <= end:
            raise ValueError("pressure samples do not bracket the publication window")
        selected = pressure_rows[bisect_left(timestamps, start):bisect_right(timestamps, end)]
        return round(len(selected) * 1e9 / (end - start), 2), len({row[1] for row in selected})

    samples = defaultdict(dict)
    for line in Path(log).read_text().splitlines():
        event = json.loads(line)
        if event["event"] in ("start", "end"):
            windows[event["bucket"], event["operation"]][event["event"]] = event["uptime_ns"]
        if event["event"] != "result":
            continue
        key = (event["operation"], event["prefill"], event["repeat"])
        if event["arm"] in samples[key]:
            raise ValueError(f"duplicate arm for {key}")
        event['phase_bounds'] = windows[event['bucket'], event['operation']].copy()
        samples[key][event['arm']] = event

    deltas = defaultdict(list)
    ratios = defaultdict(list)
    accepted = {}
    for (operation, corpus, repeat), arms in samples.items():
        if set(arms) != {baseline, comparison}:
            if completed_pairs_only:
                continue
            raise ValueError(f"incomplete comparison for {(operation, corpus, repeat)}")
        matrix, ceph = arms[baseline], arms[comparison]
        for field in ("samples", "workers", "payload_size"):
            if matrix[field] != ceph[field]:
                raise ValueError(f"mismatched {field} for {(operation, corpus, repeat)}")
        if pressure is not None:
            pairs = [background_rate(arm) for arm in (matrix, ceph)]
            rates = [row[0] for row in pairs]
            matched = (all(workers == expected_workers for _, workers in pairs)
                       and min(rates) >= target * 0.99 and round(abs(rates[0]-rates[1]), 2) <= 1)
            print(f"pressure {operation} {corpus} {repeat} {rates[0]:.2f} {rates[1]:.2f} "
                  f"{'matched' if matched else 'unmatched'}")
            if not matched:
                continue
        accepted[operation, corpus, repeat] = arms
        deltas[operation, corpus].append(
            tuple(matrix[p] - ceph[p] for p in ("p50_ms", "p95_ms", "p99_ms"))
        )
        ratios[operation, corpus].append(
            tuple(matrix[p] / ceph[p] for p in ("p50_ms", "p95_ms", "p99_ms"))
        )

    if not ratios:
        raise ValueError("no completed endpoint comparisons")
    print("operation corpus pairs p50_delta_ms p95_delta_ms p99_delta_ms p50_ratio p95_ratio p99_ratio")
    for operation, corpus in sorted(ratios):
        key = (operation, corpus)
        print(operation, corpus, len(ratios[key]),
              *(f"{median(row):+.3f}" for row in zip(*deltas[key])),
              *(f"{median(row):.3f}" for row in zip(*ratios[key])))

    print("operation arm from_corpus to_corpus pairs p50_growth_ms p95_growth_ms")
    for operation in sorted({key[0] for key in accepted}):
        corpora = sorted({corpus for op, corpus, _ in accepted if op == operation})
        first = corpora[0]
        for corpus in corpora[1:]:
            repeats = [
                repeat for op, size, repeat in accepted
                if op == operation and size == corpus and (operation, first, repeat) in accepted
            ]
            for arm in arm_names:
                rows = [
                    [accepted[operation, corpus, repeat][arm][phase] -
                     accepted[operation, first, repeat][arm][phase]
                     for phase in ("p50_ms", "p95_ms")]
                    for repeat in repeats
                ]
                if rows:
                    print(operation, arm, first, corpus, len(rows),
                          *(f"{median(column):+.3f}" for column in zip(*rows)))

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("log")
    parser.add_argument("--pressure-log")
    parser.add_argument("--target-syncs", type=int, default=200)
    parser.add_argument("--pressure-workers", type=int, default=12)
    parser.add_argument('--completed-pairs-only', action='store_true')
    parser.add_argument('--arms', nargs=2, default=('matrixobject', 'ceph'))
    args = parser.parse_args()
    if args.arms[0] == args.arms[1]:
        parser.error('arm names must be distinct')
    summarize(args.log, args.pressure_log, args.target_syncs, args.pressure_workers,
              args.completed_pairs_only, args.arms)
