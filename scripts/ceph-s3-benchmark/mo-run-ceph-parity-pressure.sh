#!/usr/bin/env bash
set -euo pipefail
umask 077
lab=$1
script_dir=$2
shift 2
[[ "$lab" == /var/tmp/mo-ceph-latency.* && -s "$lab/s3.env" ]]
source "$lab/s3.env"
export MATRIXOBJECT_ACCESS_KEY=local-benchmark
export MATRIXOBJECT_SECRET_KEY=local-benchmark
disk=$(mktemp -d /var/tmp/mo-ceph-parity-pressure.XXXXXX)
observations=$(mktemp -d /dev/shm/mo-ceph-parity-pressure.XXXXXX)
log=$(mktemp "${MO_RESULTS_DIR:-/var/tmp}/latency.XXXXXX.jsonl")
pressure_pid=
cleanup() {
    if [[ -n "$pressure_pid" ]]; then
        kill "$pressure_pid" 2>/dev/null || true
        wait "$pressure_pid" 2>/dev/null || true
    fi
    if [[ -n "${MO_RESULTS_DIR:-}" ]]; then
        chmod a+r "$log"
        if [[ -f "$observations/pressure.tsv" ]]; then
            install -m 0644 "$observations/pressure.tsv" "$MO_RESULTS_DIR/$(basename "$log" .jsonl).pressure.tsv"
        fi
    fi
    if mountpoint -q "$disk/mount"; then umount "$disk/mount"; fi
}
trap cleanup EXIT
mkdir "$disk/mount"
pressure_kib=${MO_PRESSURE_SYNC_KIB:-128}
[[ "$pressure_kib" =~ ^[1-9][0-9]{0,3}$ ]]
image_mib=$(( (12 * 64 * pressure_kib + 1023) / 1024 + 64 ))
if (( image_mib < 256 )); then image_mib=256; fi
fallocate -l "${image_mib}M" "$disk/pressure.img"
mkfs.ext4 -q -F "$disk/pressure.img"
mount -o loop "$disk/pressure.img" "$disk/mount"
gate="$observations/gate"
ready="$observations/ready"
taskset -c "${MO_PRESSURE_CPUSET:-14,15}" python3 "$script_dir/mo-ceph-gateway-gated-pressure.py" "$disk/mount" \
    --gate "$gate" --ready "$ready" --syncs 200 --workers 12 --sync-size-kib "$pressure_kib" >"$observations/pressure.tsv" &
pressure_pid=$!
for attempt in {1..30}; do
    kill -0 "$pressure_pid"
    if [[ -e "$ready" ]]; then break; fi
    sleep 1
done
[[ -e "$ready" ]]
printf 'Benchmark log %s\nPressure log %s\n' "$log" "$observations/pressure.tsv"
taskset -c "${MO_CLIENT_CPUSET:-12,13}" python3 "$script_dir/mo-ceph-gateway-latency-under-pressure.py" \
    --matrixobject http://127.0.0.1:18410 --ceph http://127.0.0.1:17800 --pressure-gate "$gate" "$@" >"$log"
sleep 1
kill "$pressure_pid"
wait "$pressure_pid" || true
pressure_pid=
python3 "$script_dir/mo-ceph-gateway-report.py" "$log" --pressure-log "$observations/pressure.tsv"
