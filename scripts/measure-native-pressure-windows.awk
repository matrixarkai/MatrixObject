# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
# Read the benchmark device markers, followed by the pressure worker log.
function report_pair(left, right,    left_rate, right_rate, difference, status) {
    # Compare the same two-decimal rates shown in the individual measurements.
    left_rate = sprintf("%.2f", rates[left]) + 0
    right_rate = sprintf("%.2f", rates[right]) + 0
    difference = left_rate - right_rate
    if (difference < 0) {
        difference = -difference
    }
    if (!(left in ends) || !(right in ends) ||
        observed[left] != expected_workers || observed[right] != expected_workers) {
        status = "incomplete"
    } else if (left_rate < 0.99 * target_rate || right_rate < 0.99 * target_rate ||
               sprintf("%.2f", difference) + 0 > 1) {
        status = "unmatched"
    } else {
        status = "matched"
    }
    printf "NATIVE_PRESSURE_PAIR left=%s right=%s left_syncs_per_second=%.2f right_syncs_per_second=%.2f status=%s\n", \
        left, right, left_rate, right_rate, status
}

NR == FNR {
    if ($2 == "start") {
        labels[++window_count] = $1
        starts[$1] = $3
        if (NF >= 11) write_start[$1] = $11
    } else if ($2 == "end") {
        ends[$1] = $3
        if (NF >= 11) write_end[$1] = $11
    }
    next
}

FILENAME == pressure_device {
    # The marker and uptime occupy four fields. Linux diskstats fields 5
    # and 8 are the completed-write count and time spent writing in ms.
    if (NF >= 12 && $2 == "start") {
        load_writes_start[$1] = $9
        load_write_ms_start[$1] = $12
    } else if (NF >= 12 && $2 == "end") {
        load_writes_end[$1] = $9
        load_write_ms_end[$1] = $12
    }
    next
}

$1 == "PRESSURE_TIMING" && $8 ~ /^block_start=[0-9]+[.][0-9]+$/ {
    block_start = substr($8, 13) + 0
    block_end = substr($2, 11) + 0
    samples = substr($4, 9) + 0
    mean_io = substr($5, 12) + 0
    max_io = substr($6, 11) + 0
    max_late = substr($7, 19) + 0
    for (index_of_window = 1; index_of_window <= window_count; index_of_window++) {
        label = labels[index_of_window]
        if (!(label in ends) || block_start < starts[label] || block_end > ends[label]) {
            continue
        }
        timing_blocks[label]++
        timing_samples[label] += samples
        timing_io[label] += samples * mean_io
        if (max_io > timing_max_io[label]) timing_max_io[label] = max_io
        if (max_late > timing_max_late[label]) timing_max_late[label] = max_late
    }
    next
}

$1 ~ /^[0-9]+[.][0-9]+$/ && $2 ~ /^worker=[0-9]+$/ && $3 ~ /^completed=[0-9]+$/ {
    timestamp = $1 + 0
    completed = substr($3, 11) + 0
    for (index_of_window = 1; index_of_window <= window_count; index_of_window++) {
        label = labels[index_of_window]
        if (!(label in ends) || timestamp < starts[label] || timestamp > ends[label]) {
            continue
        }
        key = label SUBSEP $2
        if (!(key in first_time)) {
            first_time[key] = timestamp
            first_count[key] = completed
            continue
        }
        last_time[key] = timestamp
        last_count[key] = completed
    }
}

END {
    for (key in last_time) {
        if (last_time[key] > first_time[key]) {
            split(key, fields, SUBSEP)
            label = fields[1]
            rates[label] += (last_count[key] - first_count[key]) / (last_time[key] - first_time[key])
            observed[label]++
        }
    }
    for (index_of_window = 1; index_of_window <= window_count; index_of_window++) {
        label = labels[index_of_window]
        if ((label in load_writes_start) && (label in load_writes_end)) {
            load_writes = load_writes_end[label] - load_writes_start[label]
            load_write_ms = load_write_ms_end[label] - load_write_ms_start[label]
            if (load_writes > 0 && load_write_ms >= 0) {
                printf "%s NATIVE_PRESSURE_LOAD_DEVICE writes=%.0f write_ms_per_op=%.3f\n", \
                    label, load_writes, load_write_ms / load_writes
            }
        }
        if (timing_samples[label] > 0) {
            printf "%s NATIVE_PRESSURE_IO blocks=%d samples=%d mean_io_ms=%.3f max_io_ms=%.3f max_start_late_ms=%.3f\n", \
                label, timing_blocks[label], timing_samples[label], timing_io[label] / timing_samples[label], \
                timing_max_io[label], timing_max_late[label]
        }
        if (label in ends) {
            printf "%s NATIVE_PRESSURE_RATE observed_syncs_per_second=%.2f target_syncs_per_second=%d workers_observed=%d workers_expected=%d\n", \
                label, rates[label], target_rate, observed[label], expected_workers
            if (label in write_start && label in write_end && write_end[label] >= write_start[label]) {
                printf "%s NATIVE_PRESSURE_DEVICE_WRITE sectors_written=%.0f\n", label, write_end[label] - write_start[label]
            }
        }
    }
    for (index_of_window = 1; index_of_window <= window_count; index_of_window++) {
        label = labels[index_of_window]
        if (label ~ /^scale-small-[0-9]+$/) {
            partner = label
            sub(/-small-/, "-large-", partner)
            report_pair(label, partner)
        } else if (label ~ /^revision-[0-9]+-baseline-[0-9]+$/) {
            partner = label
            sub(/-baseline-/, "-candidate-", partner)
            report_pair(label, partner)
        } else if (label ~ /^(wal|ownership)-[0-9]+-off-[0-9]+$/) {
            partner = label
            sub(/-off-/, "-on-", partner)
            report_pair(label, partner)
        } else if (label ~ /^last-file-[0-9]+-false-[0-9]+$/) {
            partner = label
            sub(/-false-/, "-true-", partner)
            report_pair(label, partner)
        }
        if (label ~ /^revision-128-(baseline|candidate)-[0-9]+$/) {
            partner = label
            sub(/^revision-128-/, "revision-16384-", partner)
            report_pair(label, partner)
        }
        if (label ~ /^(wal|ownership)-128-(off|on)-[0-9]+$/) {
            partner = label
            sub(/-128-/, "-16384-", partner)
            report_pair(label, partner)
        }
        if (label ~ /^last-file-128-(false|true)-[0-9]+$/) {
            partner = label
            sub(/-128-/, "-16384-", partner)
            report_pair(label, partner)
        }
    }
}
