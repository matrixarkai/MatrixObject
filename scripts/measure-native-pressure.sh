#!/usr/bin/env bash
set -euo pipefail

logs="$RUNNER_TEMP/native-pressure-logs"
scratch=$(mktemp -d "${NATIVE_PRESSURE_SCRATCH_ROOT:-$RUNNER_TEMP}/native-pressure.XXXXXX")
load_root=${NATIVE_PRESSURE_LOAD_ROOT:-$scratch}
metadata_root=${MATRIXOBJECT_NATIVE_METADATA_RESTORE_ROOT:-}
small_block_root=${NATIVE_PRESSURE_SMALL_BLOCK_ROOT:?separate small-block replica filesystem is required}
small_block_restore=$(mktemp -d "$small_block_root/native-pressure.XXXXXX")
seed=$(mktemp -d /dev/shm/native-pressure.XXXXXX)
pressure_pid=
journal_trace=
measurement_awk=(awk)
cleanup() {
    if [[ -n "$pressure_pid" ]]; then
        kill "$pressure_pid" 2>/dev/null || true
        wait "$pressure_pid" 2>/dev/null || true
    fi
    if [[ -n "$journal_trace" ]]; then
        printf '0\n' | sudo tee "$journal_trace/tracing_on" >/dev/null || true
        sudo cat "$journal_trace/trace" > "$logs/workload-journal.trace" || true
        sudo find "$journal_trace/per_cpu" -name stats -exec cat {} + > "$logs/workload-journal-stats.log" || true
        sudo rmdir "$journal_trace" || true
    fi
    rm -rf -- "$scratch" "$seed" "$small_block_restore"
}
trap cleanup EXIT
mkdir "$scratch/restore"

benchmark_binary() {
    python3 - "$1" <<'PY'
import json
import sys

with open(sys.argv[1]) as lines:
    artifacts = [json.loads(line) for line in lines]
executables = [
    artifact["executable"] for artifact in artifacts
    if artifact.get("reason") == "compiler-artifact"
    and artifact["target"]["name"] == "matrixobjectstore_rs"
    and artifact["profile"]["test"] and artifact.get("executable")
]
assert len(executables) == 1, executables
print(executables[0])
PY
}
binary=$(benchmark_binary "$logs/build.jsonl")
baseline_binary=
if [[ -f "$logs/baseline-build.jsonl" ]]; then
    baseline_binary=$(benchmark_binary "$logs/baseline-build.jsonl")
fi
benchmark_args=(measure_concurrent_native_publication --ignored --nocapture --test-threads=1)
pressure_workers=${PRESSURE_WORKERS:-2}
scale_pairs=${PRESSURE_SCALE_PAIRS:-2}
dwell=${MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US:-0}
comparison_dwell=${PRESSURE_COMPARISON_DWELL_US:-0}
metadata_wal_fill_size=${PRESSURE_METADATA_WAL_FILL_SIZE:-65536}
if [[ "$pressure_workers" != 2 && "$pressure_workers" != 4 ]]; then
    echo 'PRESSURE_WORKERS must be 2 or 4.' >&2
    exit 1
fi
if [[ "$scale_pairs" != 2 && "$scale_pairs" != 6 ]]; then
    echo 'PRESSURE_SCALE_PAIRS must be 2 or 6.' >&2
    exit 1
fi
{
    git rev-parse HEAD
    printf 'recycle_ownership_anchor=%s\n' "${MATRIXOBJECT_REPLICA_RECYCLE_OWNERSHIP_ANCHOR:-false}"
    printf 'overlap_last_file=%s\n' "${MATRIXOBJECT_REPLICA_OVERLAP_LAST_FILE:-false}"
    printf 'overlap_ownership_sync=%s\n' "${MATRIXOBJECT_REPLICA_OVERLAP_OWNERSHIP_SYNC:-false}"
    printf 'overlap_reservation_sync=%s\n' "${MATRIXOBJECT_REPLICA_OVERLAP_RESERVATION_SYNC:-false}"
    printf 'early_ready_anchor_writeback=%s\n' "${MATRIXOBJECT_REPLICA_EARLY_READY_ANCHOR_WRITEBACK:-false}"
    printf 'deferred_replica_completion=%s\n' "${MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION:-false}"
    printf 'ready_registry_first=%s\n' "${MATRIXOBJECT_REPLICA_READY_REGISTRY_FIRST:-false}"
    printf 'compare_ownership_sync=%s\n' "${PRESSURE_COMPARE_OWNERSHIP_SYNC:-false}"
    sha256sum "$binary"
    if [[ -n "$baseline_binary" ]]; then
        printf 'baseline_commit=%s\n' "$(cat "$logs/baseline-commit")"
        sha256sum "$baseline_binary"
    fi
    printf 'sync_target=%s ownership_dwell_us=%s drain_restore=%s\n' "$PRESSURE_RATE" \
        "$dwell" "${PRESSURE_DRAIN_RESTORE:-false}"
    printf 'comparison_dwell_us=%s\n' "$comparison_dwell"
    printf 'trace_replica_create_dispatch=%s\n' "${MATRIXOBJECT_NATIVE_TRACE_REPLICA_CREATE_DISPATCH:-false}"
    printf 'pressure_workers=%s\n' "$pressure_workers"
    printf 'scale_pairs=%s\n' "$scale_pairs"
    printf 'compare_metadata_wal_fill=%s\n' "${PRESSURE_COMPARE_METADATA_WAL_FILL:-false}"
    if [[ "${PRESSURE_COMPARE_METADATA_WAL_FILL:-false}" == true ]]; then
        printf 'metadata_wal_fill_size=%s\n' "$metadata_wal_fill_size"
    fi
    printf 'metadata_checkpoint_interval=%s\n' "${MATRIXOBJECT_NATIVE_PROCESS_CHECKPOINT_BYTES:-1024}"
    printf 'overlap_fresh_directory=%s\n' "${MATRIXOBJECT_REPLICA_OVERLAP_FRESH_DIRECTORY:-false}"
    findmnt -T "$scratch" -o SOURCE,FSTYPE,OPTIONS
    if [[ "$load_root" != "$scratch" ]]; then
        findmnt -T "$load_root" -o SOURCE,FSTYPE,OPTIONS
    fi
    df -h "$scratch" "$seed"
    nproc
} | tee "$logs/host.log"

save_prefill() {
    local objects=$1 suffix=$2 wal_fill=$3
    local snapshot="$scratch/snapshot-$objects$suffix" log="$logs/seed-$objects$suffix.log"
    TMPDIR="$seed" MATRIXOBJECT_NATIVE_CONCURRENT_PREFILL_OBJECTS="$objects" \
        MATRIXOBJECT_NATIVE_METADATA_WAL_FILL="$wal_fill" \
        MATRIXOBJECT_NATIVE_SAVE_PREFILL="$snapshot" \
        "$binary" "${benchmark_args[@]}" > "$log" 2>&1
    grep -F "NATIVE_CONCURRENT_PREFILL_SAVED objects=$objects" "$log"
    if [[ "${PRESSURE_COMPARE_METADATA_WAL_FILL:-false}" == true ]]; then
        local expected=MRPW node wal
        if [[ -n "$wal_fill" ]]; then expected=MRPZ; fi
        for node in 1 2 3; do
            wal="$snapshot/cluster/meta-$node/raft/metadata.peer.wal"
            if [[ "$(head -c 4 "$wal")" != "$expected" ]]; then
                printf 'Unexpected metadata WAL format at %s\n' "$wal" >&2
                return 1
            fi
        done
    fi
}

for objects in 128 16384; do
    save_prefill "$objects" '' ''
    if [[ "${PRESSURE_COMPARE_METADATA_WAL_FILL:-false}" == true ]]; then
        save_prefill "$objects" -filled "$metadata_wal_fill_size"
    fi
done

python3 -u - "$load_root" "$PRESSURE_RATE" "$pressure_workers" > "$logs/pressure.log" 2>&1 <<'PY' &
import concurrent.futures
import os
from pathlib import Path
import sys
import threading
import time

scratch = Path(sys.argv[1])
rate = int(sys.argv[2])
worker_count = int(sys.argv[3])
interval = worker_count / rate
start_together = threading.Barrier(worker_count, timeout=20)
log_lock = threading.Lock()

def write_and_sync(worker):
    payload = os.urandom(64 * 1024)
    with (scratch / f"load-{worker}").open("w+b") as stream:
        fd = stream.fileno()
        os.posix_fallocate(fd, 0, 64 * len(payload))
        start_together.wait()
        if worker_count == 4:
            time.sleep(worker / rate)
        count = 0
        while True:
            start = time.monotonic()
            offset = count % 64 * len(payload)
            if os.pwrite(fd, payload, offset) != len(payload):
                raise OSError("short pressure write")
            os.fdatasync(fd)
            count += 1
            if count == 1 or count % 16 == 0:
                with log_lock:
                    print(f"{time.monotonic():.6f} worker={worker} completed={count}")
            time.sleep(max(0, interval - (time.monotonic() - start)))

with concurrent.futures.ThreadPoolExecutor(max_workers=worker_count) as pool:
    workers = [pool.submit(write_and_sync, worker) for worker in range(worker_count)]
    completed, _ = concurrent.futures.wait(workers, return_when=concurrent.futures.FIRST_EXCEPTION)
    for worker in completed:
        try:
            worker.result()
        except Exception as error:
            print(error, file=sys.stderr)
            os._exit(1)
PY
pressure_pid=$!
pressure_ready() {
    [[ "$(grep -Ec '^[0-9]+[.][0-9]+ worker=[0-9]+ completed=16$' "$logs/pressure.log")" == "$pressure_workers" ]]
}
for attempt in {1..30}; do
    kill -0 "$pressure_pid"
    if pressure_ready; then
        break
    fi
    sleep 1
done
if ! pressure_ready; then
    echo "All background sync workers must complete 16 operations before measuring."
    exit 1
fi

device=$(findmnt --target "$scratch" --raw --noheadings --output MAJ:MIN)
device_stats="/sys/dev/block/$device/stat"
if [[ ! -r "$device_stats" ]]; then
    printf 'Cannot read block counters for device %s at %s\n' "$device" "$scratch" >&2
    exit 1
fi
load_device_stats=
if [[ "$load_root" != "$scratch" ]]; then
    load_device=$(findmnt --target "$load_root" --raw --noheadings --output MAJ:MIN)
    load_device_stats="/sys/dev/block/$load_device/stat"
    if [[ "$load_device" == "$device" || ! -r "$load_device_stats" ]]; then
        echo "Expected a separate, readable pressure device."
        exit 1
    fi
fi

metadata_device_stats=
journal_filter="dev == $((${device%:*} * 1048576 + ${device#*:}))"
small_block_device=$(findmnt -T "$small_block_root" -rn -o MAJ:MIN)
small_block_device_stats="/sys/dev/block/$small_block_device/stat"
if [[ "$small_block_device" == "$device" || "$small_block_device" == "${load_device:-}" || ! -r "$small_block_device_stats" ]]; then
    echo 'Expected a separate, readable small-block replica device.' >&2
    exit 1
fi
printf 'replica_4k_device=%s replica_1k_device=%s\n' "$device" "$small_block_device" >> "$logs/host.log"
journal_filter+=" || dev == $((${small_block_device%:*} * 1048576 + ${small_block_device#*:}))"
if [[ -n "$metadata_root" ]]; then
    metadata_device=$(findmnt -T "$metadata_root" -rn -o MAJ:MIN)
    metadata_device_stats="/sys/dev/block/$metadata_device/stat"
    if [[ "$metadata_device" == "$device" || "$metadata_device" == "$small_block_device" || "$metadata_device" == "${load_device:-}" || ! -r "$metadata_device_stats" ]]; then
        echo 'Expected a separate, readable metadata device.' >&2
        exit 1
    fi
    printf 'replica_device=%s metadata_device=%s\n' "$device" "$metadata_device" >> "$logs/host.log"
    journal_filter+=" || dev == $((${metadata_device%:*} * 1048576 + ${metadata_device#*:}))"
fi

if [[ "${PRESSURE_TRACE_WORKLOAD_JOURNAL:-false}" == true ]]; then
    if [[ -z "$load_device_stats" || "$(findmnt -T "$scratch" -rn -o FSTYPE)" != ext4 ]]; then
        echo 'Workload journal tracing requires separate ext4 workload and pressure devices.' >&2
        exit 1
    fi
    trace_instance="/sys/kernel/tracing/instances/${scratch##*/}"
    if ! sudo test -d /sys/kernel/tracing/instances; then
        sudo mount -t tracefs tracefs /sys/kernel/tracing
    fi
    sudo mkdir "$trace_instance"
    journal_trace=$trace_instance
    journal_event="$journal_trace/events/jbd2/jbd2_run_stats"
    printf '%s\n' "$journal_filter" |
        sudo tee "$journal_event/filter" >/dev/null
    printf '16384\n' | sudo tee "$journal_trace/buffer_size_kb" >/dev/null
    printf '1\n' | sudo tee "$journal_event/enable" "$journal_trace/tracing_on" >/dev/null
    touch "$logs/device.log" "$logs/pressure-device.log" "$logs/metadata-device.log"
    measurement_awk=(sudo awk)
fi

leg() {
    local label=$1 objects=$2 overlap=$3
    local dwell=${4:-${MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US:-0}}
    local drain=${5:-${PRESSURE_DRAIN_RESTORE:-false}}
    local executable=${6:-$binary}
    local ownership_overlap=${7:-${MATRIXOBJECT_REPLICA_OVERLAP_OWNERSHIP_SYNC:-false}}
    local wal_layout=${8:-standard}
    local wal_fill= snapshot="$scratch/snapshot-$objects"
    local restore="$scratch/restore" leg_device="$device_stats"
    if [[ "${PRESSURE_REPLICA_BLOCK_SIZE:-4096}" == 1024 ]]; then
        restore="$small_block_restore"
        leg_device="$small_block_device_stats"
    fi
    if [[ "$wal_layout" == filled ]]; then
        wal_fill=$metadata_wal_fill_size
        snapshot+=-filled
    fi
    local -a settings=()
    if [[ "$overlap" == on ]]; then
        settings+=(MATRIXOBJECT_REPLICA_OVERLAP_READY_REGISTRY=true)
    fi
    if [[ "$drain" == true ]]; then
        settings+=(MATRIXOBJECT_NATIVE_DRAIN_PREFILL_RESTORE=1)
    fi
    local attempt
    for attempt in 1 2 3; do
        # Finish teardown before creating a fresh restore from the same snapshot.
        sync -f -- "$restore" ${metadata_root:+"$metadata_root"}
        if env -u MATRIXOBJECT_REPLICA_OVERLAP_READY_REGISTRY -u MATRIXOBJECT_NATIVE_DRAIN_PREFILL_RESTORE "${settings[@]}" \
        TMPDIR="$restore" MATRIXOBJECT_NATIVE_CONCURRENT_PREFILL_OBJECTS="$objects" \
        MATRIXOBJECT_NATIVE_RESTORE_PREFILL="$snapshot" \
        MATRIXOBJECT_NATIVE_METADATA_WAL_FILL="$wal_fill" \
        MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US="$dwell" \
        MATRIXOBJECT_REPLICA_OVERLAP_OWNERSHIP_SYNC="$ownership_overlap" \
        MATRIXOBJECT_TEST_TRACE_REPLICA_DURABILITY=1 \
        "$executable" "${benchmark_args[@]}" 2>&1 | "${measurement_awk[@]}" \
            -v label="$label" -v device="$leg_device" -v output="$logs/device.log" \
            -v journal_marker="${journal_trace:+$journal_trace/trace_marker}" \
            -v metadata_device="$metadata_device_stats" -v metadata_output="$logs/metadata-device.log" \
            -v load_device="$load_device_stats" -v load_output="$logs/pressure-device.log" '
        /NATIVE_CONCURRENT_PUBLICATION_(START|END) / {
            if ((getline uptime < "/proc/uptime") != 1 || (getline stats < device) != 1) {
                exit 1
            }
            close("/proc/uptime")
            close(device)
            marker = /NATIVE_CONCURRENT_PUBLICATION_START / ? "start" : "end"
            if (journal_marker != "") {
                print "native-pressure", label, marker > journal_marker
                close(journal_marker)
            }
            print label, marker, uptime, stats >> output
            fflush(output)
            if (metadata_device != "") {
                if ((getline metadata_stats < metadata_device) != 1) {
                    exit 1
                }
                close(metadata_device)
                print label, marker, uptime, metadata_stats >> metadata_output
                fflush(metadata_output)
            }
            if (load_device != "") {
                if ((getline load_stats < load_device) != 1) {
                    exit 1
                }
                close(load_device)
                print label, marker, uptime, load_stats >> load_output
                fflush(load_output)
            }
        }
        { print; fflush() }
        ' > "$logs/$label.log"; then
            break
        fi
        if [[ "$attempt" == 3 ]] ||
            grep -q 'NATIVE_CONCURRENT_PUBLICATION_START ' "$logs/$label.log" ||
            ! grep -Eq 'meta [0-9]+ did not start:' "$logs/$label.log" ||
            ! grep -Fq 'kind: AddrInUse' "$logs/$label.log"; then
            return 1
        fi
        kill -0 "$pressure_pid"
        mv -- "$logs/$label.log" "$logs/$label.bind-retry-$attempt.log"
        printf 'Retrying %s after a metadata fixture bind collision (attempt %s)\n' "$label" "$attempt" >&2
    done
    kill -0 "$pressure_pid"
    grep -q 'NATIVE_CONCURRENT_PUBLICATION_START ' "$logs/$label.log"
    grep -q 'NATIVE_CONCURRENT_PUBLICATION_END ' "$logs/$label.log"
    test "$(grep -c 'NATIVE_REPLICA_PHASE .*samples=512 ' "$logs/$label.log")" -eq 24
    if [[ "$executable" == "$binary" ]]; then
        test "$(grep -c 'NATIVE_READY_SYNC_PHASE .*samples=512 ' "$logs/$label.log")" -eq 9
    fi
    if [[ "${MATRIXOBJECT_NATIVE_TRACE_REPLICA_CREATE_DISPATCH:-false}" == true && "$executable" == "$binary" ]]; then
        test "$(grep -c 'NATIVE_REPLICA_DISPATCH_PHASE .*samples=512 ' "$logs/$label.log")" -eq 6
    fi
    if [[ "$drain" == true ]]; then
        grep -q "NATIVE_CONCURRENT_PREFILL_DRAIN objects=$objects " "$logs/$label.log"
    fi
    printf '%s ' "$label" | tee -a "$logs/summary.log"
    grep -E "NATIVE_CONCURRENT baseline=false clients=8 objects=512 .*starting_objects=$objects$" \
        "$logs/$label.log" | tee -a "$logs/summary.log"
}

leg fixed-off-1 16384 off
leg fixed-on-1 16384 on
leg fixed-on-2 16384 on
leg fixed-off-2 16384 off
for ((pair = 1; pair <= scale_pairs; pair++)); do
    if ((pair % 2)); then
        corpora=(128 16384)
        block_sizes=(4096 1024)
    else
        corpora=(16384 128)
        block_sizes=(1024 4096)
    fi
    for objects in "${corpora[@]}"; do
        for block_size in "${block_sizes[@]}"; do
            PRESSURE_REPLICA_BLOCK_SIZE="$block_size" leg "block-$objects-$block_size-$pair" "$objects" off
        done
    done
done

if [[ "$dwell" != "$comparison_dwell" ]]; then
    comparison_label=reference
    if [[ "$comparison_dwell" == 0 ]]; then
        comparison_label=off
    fi
    # Complete both corpus sizes for each pair before moving to the next pair.
    for ((pair = 1; pair <= scale_pairs; pair++)); do
        if ((pair % 2)); then
            corpora=(128 16384)
        else
            corpora=(16384 128)
        fi
        for objects in "${corpora[@]}"; do
            if ((pair % 2)); then
                leg "dwell-$objects-$comparison_label-$pair" "$objects" on "$comparison_dwell"
                leg "dwell-$objects-on-$pair" "$objects" on "$dwell"
            else
                leg "dwell-$objects-on-$pair" "$objects" on "$dwell"
                leg "dwell-$objects-$comparison_label-$pair" "$objects" on "$comparison_dwell"
            fi
        done
    done
fi

if [[ "${PRESSURE_DRAIN_RESTORE:-false}" == true ]]; then
    leg drain-off-1 16384 on "$dwell" false
    leg drain-on-1 16384 on "$dwell" true
    leg drain-on-2 16384 on "$dwell" true
    leg drain-off-2 16384 on "$dwell" false
fi

if [[ "${PRESSURE_COMPARE_LAST_FILE_SYNC:-false}" == true ]]; then
    for ((pair = 1; pair <= scale_pairs; pair++)); do
        if ((pair % 2)); then
            corpora=(128 16384)
            modes=(false true)
        else
            corpora=(16384 128)
            modes=(true false)
        fi
        for objects in "${corpora[@]}"; do
            for last_file_overlap in "${modes[@]}"; do
                MATRIXOBJECT_REPLICA_OVERLAP_LAST_FILE="$last_file_overlap" \
                    leg "last-file-$objects-$last_file_overlap-$pair" "$objects" on "$dwell" true
            done
        done
    done
fi

if [[ "${PRESSURE_COMPARE_REGISTRY_FIRST:-false}" == true ]]; then
    for ((pair = 1; pair <= scale_pairs; pair++)); do
        if ((pair % 2)); then
            corpora=(128 16384)
            modes=(false true)
        else
            corpora=(16384 128)
            modes=(true false)
        fi
        for objects in "${corpora[@]}"; do
            for registry_first in "${modes[@]}"; do
                MATRIXOBJECT_REPLICA_READY_REGISTRY_FIRST="$registry_first" \
                    leg "registry-first-$objects-$registry_first-$pair" "$objects" on "$dwell" true
            done
        done
    done
fi

if [[ "${PRESSURE_COMPARE_OWNERSHIP_SYNC:-false}" == true ]]; then
    for objects in 128 16384; do
        leg "ownership-$objects-off-1" "$objects" on "$dwell" true "$binary" false
        leg "ownership-$objects-on-1" "$objects" on "$dwell" true "$binary" true
        leg "ownership-$objects-on-2" "$objects" on "$dwell" true "$binary" true
        leg "ownership-$objects-off-2" "$objects" on "$dwell" true "$binary" false
    done
fi

if [[ "${PRESSURE_COMPARE_METADATA_WAL_FILL:-false}" == true ]]; then
    for objects in 128 16384; do
        leg "wal-$objects-off-1" "$objects" on "$dwell" true "$binary"
        leg "wal-$objects-on-1" "$objects" on "$dwell" true "$binary" '' filled
        leg "wal-$objects-on-2" "$objects" on "$dwell" true "$binary" '' filled
        leg "wal-$objects-off-2" "$objects" on "$dwell" true "$binary"
    done
fi

if [[ -n "$baseline_binary" ]]; then
    for objects in 128 16384; do
        leg "revision-$objects-baseline-1" "$objects" off "$dwell" true "$baseline_binary"
        leg "revision-$objects-candidate-1" "$objects" off "$dwell" true
        leg "revision-$objects-candidate-2" "$objects" off "$dwell" true
        leg "revision-$objects-baseline-2" "$objects" off "$dwell" true "$baseline_binary"
    done
fi

# Allow the pressure counters to produce samples after the final timing marker.
sleep 1

awk -v target_rate="$PRESSURE_RATE" -v expected_workers="$pressure_workers" \
    -f scripts/measure-native-pressure-windows.awk "$logs/device.log" "$logs/pressure.log" |
    tee -a "$logs/summary.log"
