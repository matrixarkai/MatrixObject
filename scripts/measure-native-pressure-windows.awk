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
        } else if (label ~ /^last-file-[0-9]+-false-[0-9]+$/) {
            partner = label
            sub(/-false-/, "-true-", partner)
            report_pair(label, partner)
        }
        if (label ~ /^last-file-128-(false|true)-[0-9]+$/) {
            partner = label
            sub(/-128-/, "-16384-", partner)
            report_pair(label, partner)
        }
        if (label ~ /^layout-[0-9]+-shared-[0-9]+$/) {
            partner = label
            sub(/-shared-/, "-isolated-", partner)
            report_pair(label, partner)
        }
        if (label ~ /^layout-128-(shared|isolated)-[0-9]+$/) {
            partner = label
            sub(/-128-/, "-16384-", partner)
            report_pair(label, partner)
        }
    }
}
