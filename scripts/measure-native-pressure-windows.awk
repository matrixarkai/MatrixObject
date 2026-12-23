# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
# Read the benchmark device markers, followed by the pressure worker log.
NR == FNR {
    if ($2 == "start") {
        labels[++window_count] = $1
        starts[$1] = $3
    } else if ($2 == "end") {
        ends[$1] = $3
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
        }
    }
}
