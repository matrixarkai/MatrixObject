#!/usr/bin/env bash
set -euo pipefail

export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/.cache/mo-goal-target}"
cargo build --release --locked --all-features     --bin metaserver --bin chunkserver --bin object_server --example star_catalog

export BIN="$CARGO_TARGET_DIR/release"
export RUN=$(mktemp -d /var/tmp/mo-matrixobject-ceph-latency.XXXXXX)
export BASE_PORT="${BASE_PORT:-18400}"
export META=raft3
export THREADS=8
export MATRIXOBJECT_REPLICA_THREADS=12
export MATRIXOBJECT_REPLICA_PIPELINED_FRESH_HANDOFF=true
export MATRIXOBJECT_REPLICA_EARLY_READY_ANCHOR_WRITEBACK=true
printf 'MatrixObject state %s\n' "$RUN"
taskset -c "${MO_SERVER_CPUSET:-0-11}" bash <(tr -d '\r' < scripts/cluster_gateway_bringup.sh) up
