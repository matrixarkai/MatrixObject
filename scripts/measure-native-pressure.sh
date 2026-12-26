#!/usr/bin/env bash
set -euo pipefail

logs="$RUNNER_TEMP/native-pressure-logs"
scratch=$(mktemp -d "${NATIVE_PRESSURE_SCRATCH_ROOT:-$RUNNER_TEMP}/native-pressure.XXXXXX")
load_root=${NATIVE_PRESSURE_LOAD_ROOT:-$scratch}
seed=$(mktemp -d /dev/shm/native-pressure.XXXXXX)
pressure_pid=
fast_scratch=
fast_device_stats=
report_pressure_windows() {
    local pressure_device="$logs/pressure-device.log"
    local inputs=("$logs/device.log" "$logs/pressure.log")
    if [[ -s "$pressure_device" ]]; then
        inputs+=("$pressure_device")
    fi
    awk -v target_rate="$PRESSURE_RATE" -v expected_workers="$pressure_workers" \
        -v pressure_device="$pressure_device" -f scripts/measure-native-pressure-windows.awk "${inputs[@]}" |
        tee -a "$logs/summary.log"
}
cleanup() {
    local status=$?
    if [[ -n "$pressure_pid" ]]; then
        kill "$pressure_pid" 2>/dev/null || true
        wait "$pressure_pid" 2>/dev/null || true
    fi
    if ((status != 0)) && [[ -n "${PRESSURE_RATE:-}" && -n "${pressure_workers:-}" &&
        -s "$logs/device.log" && -s "$logs/pressure.log" ]]; then
        report_pressure_windows || true
    fi
    if [[ -n "$fast_scratch" ]]; then
        local source
        if source=$(findmnt --target "$fast_scratch" --raw --noheadings --output SOURCE); then
            sudo cat "/proc/fs/ext4/${source##*/}/fc_info" > "$logs/fast-commit-stats.log" || true
        fi
        rm -rf -- "$fast_scratch"
    fi
    rm -rf -- "$scratch" "$seed"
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
pressure_sync_size_kib=${PRESSURE_SYNC_SIZE_KIB:-64}
scale_pairs=${PRESSURE_SCALE_PAIRS:-2}
dwell=${MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US:-0}
comparison_dwell=${PRESSURE_COMPARISON_DWELL_US:-0}
metadata_wal_fill_size=${PRESSURE_METADATA_WAL_FILL_SIZE:-65536}
if [[ "$pressure_sync_size_kib" != 64 && "$pressure_sync_size_kib" != 128 ]]; then
    echo 'PRESSURE_SYNC_SIZE_KIB must be 64 or 128.' >&2
    exit 1
fi
if [[ "$pressure_workers" != 2 && "$pressure_workers" != 4 && "$pressure_workers" != 8 ]]; then
    echo 'PRESSURE_WORKERS must be 2, 4, or 8.' >&2
    exit 1
fi
if [[ "$scale_pairs" != 2 && "$scale_pairs" != 6 ]]; then
    echo 'PRESSURE_SCALE_PAIRS must be 2 or 6.' >&2
    exit 1
fi
{
    git rev-parse HEAD
    printf 'recycle_ownership_anchor=%s\n' "${MATRIXOBJECT_REPLICA_RECYCLE_OWNERSHIP_ANCHOR:-server-default}"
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
    printf 'pressure_sync_size_kib=%s\n' "$pressure_sync_size_kib"
    printf 'native_borrow_allocation=%s\n' "${MATRIXOBJECT_NATIVE_BORROW_ALLOCATION:-false}"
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

fixture_bind_collision() {
    grep -Eq '(meta|data) [0-9]+ did not start:' "$1" &&
        grep -Fq 'kind: AddrInUse' "$1"
}

fixture_startup_failure() {
    if grep -q 'NATIVE_CONCURRENT_PUBLICATION_START ' "$1"; then
        return 1
    fi
    fixture_bind_collision "$1" ||
        grep -Eq 'the replica at .* failed while connecting: connection timed out' "$1"
}
save_prefill() {
    local objects=$1 suffix=$2 wal_fill=$3
    local snapshot="$scratch/snapshot-$objects$suffix" log="$logs/seed-$objects$suffix.log"
    local attempt
    for attempt in 1 2 3; do
        if TMPDIR="$seed" MATRIXOBJECT_NATIVE_CONCURRENT_PREFILL_OBJECTS="$objects" \
            MATRIXOBJECT_NATIVE_METADATA_WAL_FILL="$wal_fill" \
            MATRIXOBJECT_NATIVE_SAVE_PREFILL="$snapshot" \
            "$binary" "${benchmark_args[@]}" > "$log" 2>&1; then
            break
        fi
        if [[ "$attempt" == 3 || -e "$snapshot" ]] || ! fixture_bind_collision "$log"; then
            return 1
        fi
        mv -- "$log" "$logs/seed-$objects$suffix.bind-retry-$attempt.log"
        printf 'Retrying seed-%s%s after a fixture bind collision (attempt %s)\n' \
            "$objects" "$suffix" "$attempt" >&2
    done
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

python3 -u - "$load_root" "$PRESSURE_RATE" "$pressure_workers" "$pressure_sync_size_kib" > "$logs/pressure.log" 2>&1 <<'PY' &
import concurrent.futures
import os
from pathlib import Path
import sys
import threading
import time

scratch = Path(sys.argv[1])
rate = int(sys.argv[2])
worker_count = int(sys.argv[3])
sync_size = int(sys.argv[4]) * 1024
interval = worker_count / rate
# Hosted publication windows can be shorter than two sixteen-sync blocks
# with eight workers. Preserve the existing cadence for the other profiles.
logging_stride = 4 if worker_count == 8 else 16
start_together = threading.Barrier(worker_count, timeout=20)
log_lock = threading.Lock()

def write_and_sync(worker):
    payload = os.urandom(sync_size)
    with (scratch / f"load-{worker}").open("w+b") as stream:
        fd = stream.fileno()
        os.posix_fallocate(fd, 0, 64 * len(payload))
        start_together.wait()
        if worker_count > 2:
            time.sleep(worker / rate)
        count = 0
        next_start = time.monotonic()
        samples = 0
        worst_io = 0.0
        total_io = 0.0
        worst_lateness = 0.0
        while True:
            started = time.monotonic()
            if samples == 0:
                block_started = started
            offset = count % 64 * len(payload)
            if os.pwrite(fd, payload, offset) != len(payload):
                raise OSError("short pressure write")
            os.fdatasync(fd)
            finished = time.monotonic()
            io_time = finished - started
            samples += 1
            worst_io = max(worst_io, io_time)
            total_io += io_time
            worst_lateness = max(worst_lateness, started - next_start)
            count += 1
            if count == 1 or count % logging_stride == 0:
                with log_lock:
                    print(f"{time.monotonic():.6f} worker={worker} completed={count}")
                    print(f"PRESSURE_TIMING timestamp={finished:.6f} worker={worker} samples={samples} "
                          f"mean_io_ms={1000 * total_io / samples:.3f} max_io_ms={1000 * worst_io:.3f} "
                          f"max_start_late_ms={1000 * worst_lateness:.3f} block_start={block_started:.6f}")
                samples = 0
                worst_io = total_io = worst_lateness = 0.0
            # Preserve the schedule across ordinary wakeup delay. After an
            # overrun, start a new interval instead of catching up in a burst.
            now = time.monotonic()
            next_start = max(next_start + interval, now)
            time.sleep(next_start - now)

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

if [[ -n "${NATIVE_PRESSURE_FAST_ROOT:-}" ]]; then
    fast_scratch=$(mktemp -d "$NATIVE_PRESSURE_FAST_ROOT/native-pressure.XXXXXX")
    mkdir "$fast_scratch/restore"
    fast_device=$(findmnt --target "$fast_scratch" --raw --noheadings --output MAJ:MIN)
    fast_device_stats="/sys/dev/block/$fast_device/stat"
    if [[ "$fast_device" == "$device" || ! -r "$fast_device_stats" ]]; then
        echo 'Expected a separate workload device for fast commits.' >&2
        exit 1
    fi
fi

leg() {
    local label=$1 objects=$2 overlap=$3
    local dwell=${4:-${MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US:-0}}
    local drain=${5:-${PRESSURE_DRAIN_RESTORE:-false}}
    local executable=${6:-$binary}
    local ownership_overlap=${7:-${MATRIXOBJECT_REPLICA_OVERLAP_OWNERSHIP_SYNC:-false}}
    local wal_layout=${8:-standard}
    local wal_fill= snapshot="$scratch/snapshot-$objects" control_scratch=$scratch
    local workload_filesystem=${9:-standard}
    if [[ "$workload_filesystem" == fast-commit ]]; then
        local scratch=$fast_scratch device_stats=$fast_device_stats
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
    printf '%s NATIVE_PRESSURE_LEG corpus=%s workload_filesystem=%s drain_restore=%s ownership_dwell_us=%s ownership_overlap=%s ready_registry_overlap=%s wal_layout=%s wide_responders=%s pipelined_fresh_handoff=%s\n' \
        "$label" "$objects" "$workload_filesystem" "$drain" "$dwell" "$ownership_overlap" "$overlap" "$wal_layout" \
        "${MATRIXOBJECT_META_WIDE_RESPONDERS:-false}" "${MATRIXOBJECT_REPLICA_PIPELINED_FRESH_HANDOFF:-false}" \
        | tee -a "$logs/summary.log"
    local -a marker_awk=(awk)
    local awk_version
    awk_version=$(awk -W version 2>/dev/null || true)
    if [[ "$awk_version" == mawk* ]]; then
        # Read each marker on arrival so device counters bracket publication.
        marker_awk+=(-W interactive)
    fi
    local attempt
    for attempt in 1 2 3; do
        # Finish teardown before creating a fresh restore from the same snapshot.
        sync -f -- "$control_scratch"
        if [[ -n "$fast_scratch" ]]; then
            sync -f -- "$fast_scratch"
        fi
        if env -u MATRIXOBJECT_REPLICA_OVERLAP_READY_REGISTRY -u MATRIXOBJECT_NATIVE_DRAIN_PREFILL_RESTORE "${settings[@]}" \
        TMPDIR="$scratch/restore" MATRIXOBJECT_NATIVE_CONCURRENT_PREFILL_OBJECTS="$objects" \
        MATRIXOBJECT_NATIVE_RESTORE_PREFILL="$snapshot" \
        MATRIXOBJECT_NATIVE_METADATA_WAL_FILL="$wal_fill" \
        MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US="$dwell" \
        MATRIXOBJECT_REPLICA_OVERLAP_OWNERSHIP_SYNC="$ownership_overlap" \
        MATRIXOBJECT_TEST_TRACE_REPLICA_DURABILITY=1 \
        "$executable" "${benchmark_args[@]}" 2>&1 | "${marker_awk[@]}" \
            -v label="$label" -v device="$device_stats" -v output="$logs/device.log" \
            -v load_device="$load_device_stats" -v load_output="$logs/pressure-device.log" '
        /NATIVE_CONCURRENT_PUBLICATION_(START|END) / {
            if ((getline uptime < "/proc/uptime") != 1 || (getline stats < device) != 1) {
                exit 1
            }
            close("/proc/uptime")
            close(device)
            marker = /NATIVE_CONCURRENT_PUBLICATION_START / ? "start" : "end"
            print label, marker, uptime, stats >> output
            fflush(output)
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
        if [[ "$attempt" == 3 ]] || ! fixture_startup_failure "$logs/$label.log"; then
            return 1
        fi
        kill -0 "$pressure_pid"
        mv -- "$logs/$label.log" "$logs/$label.startup-retry-$attempt.log"
        printf 'Retrying %s after a fixture startup failure (attempt %s)\n' "$label" "$attempt" >&2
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

compare_ownership_sync() {
    local filesystem=$1 objects
    if [[ "${PRESSURE_COMPARE_OWNERSHIP_SYNC:-false}" != true ]]; then
        return
    fi
    for objects in 128 16384; do
        leg "ownership-$objects-off-1" "$objects" on "$dwell" true "$binary" false standard "$filesystem"
        leg "ownership-$objects-on-1" "$objects" on "$dwell" true "$binary" true standard "$filesystem"
        leg "ownership-$objects-on-2" "$objects" on "$dwell" true "$binary" true standard "$filesystem"
        leg "ownership-$objects-off-2" "$objects" on "$dwell" true "$binary" false standard "$filesystem"
    done
}

if [[ -n "$fast_scratch" ]]; then
    export MATRIXOBJECT_RAFT_STREAMS=1
    for ((pair = 1; pair <= scale_pairs; pair++)); do
        if ((pair % 2)); then
            for objects in 128 16384; do
                leg "revision-$objects-baseline-$pair" "$objects" off "$dwell" true
                leg "revision-$objects-candidate-$pair" "$objects" off "$dwell" true "$binary" "" standard fast-commit
            done
        else
            for objects in 16384 128; do
                leg "revision-$objects-candidate-$pair" "$objects" off "$dwell" true "$binary" "" standard fast-commit
                leg "revision-$objects-baseline-$pair" "$objects" off "$dwell" true
            done
        fi
    done
    compare_ownership_sync fast-commit
    report_pressure_windows
    exit 0
fi

leg fixed-off-1 16384 off
leg fixed-on-1 16384 on
leg fixed-on-2 16384 on
leg fixed-off-2 16384 off
for ((pair = 1; pair <= scale_pairs; pair++)); do
    if ((pair % 2)); then
        leg "scale-small-$pair" 128 on
        leg "scale-large-$pair" 16384 on
    else
        leg "scale-large-$pair" 16384 on
        leg "scale-small-$pair" 128 on
    fi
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

compare_ownership_sync standard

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
        leg "revision-$objects-baseline-1" "$objects" on "$dwell" true "$baseline_binary"
        leg "revision-$objects-candidate-1" "$objects" on "$dwell" true
        leg "revision-$objects-candidate-2" "$objects" on "$dwell" true
        leg "revision-$objects-baseline-2" "$objects" on "$dwell" true "$baseline_binary"
    done
fi

# Allow the pressure counters to produce samples after the final timing marker.
sleep 1

report_pressure_windows
