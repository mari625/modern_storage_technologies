#!/usr/bin/env bash
set -euo pipefail

CSV=results/measurements.csv
OUT=results/summary.csv

echo "profile,system,n,median_ms,min_ms,max_ms" > "$OUT"

awk -F, 'NR>1 && $4!="" {
    key = $1 "," $2;
    n[key]++;
    idx = key SUBSEP n[key];
    times[idx] = $4 + 0;
    if (!(key in min) || $4 + 0 < min[key]) min[key] = $4 + 0;
    if (!(key in max) || $4 + 0 > max[key]) max[key] = $4 + 0;
}
END {
    for (k in n) {
        # сортировка времен для ключа k
        cnt = n[k];
        for (i = 1; i <= cnt; i++) {
            for (j = i + 1; j <= cnt; j++) {
                a = k SUBSEP i;
                b = k SUBSEP j;
                if (times[a] > times[b]) {
                    t = times[a]; times[a] = times[b]; times[b] = t;
                }
            }
        }
        if (cnt % 2 == 1) {
            med = times[k SUBSEP int((cnt + 1) / 2)];
        } else {
            med = (times[k SUBSEP (cnt / 2)] + times[k SUBSEP (cnt / 2 + 1)]) / 2;
        }
        print k "," cnt "," med "," min[k] "," max[k];
    }
}' "$CSV" | sort >> "$OUT"

cat "$OUT"