#!/usr/bin/env bash
# Delete throughput A/B on the power-cut stack: powercut.sh with CUT_AT=end for each server mode (default: delete log
# off, then on) and request size, RUNS times, alternating the order of the modes on every run. Usage: README.md.
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
RUNS=${RUNS:-3}
MODES=${MODES:-legacy log}
BATCHES=${BATCHES:-1 100}
AB_OUT=${AB_OUT:-${WORKDIR:-/var/tmp/rustfs-powercut}/out/ab-$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$AB_OUT"
read -r -a modes <<< "$MODES"
for run in $(seq 1 "$RUNS"); do
  order=("${modes[@]}")
  if [ $((run % 2)) = 0 ]; then order=(); for ((i = ${#modes[@]} - 1; i >= 0; i--)); do order+=("${modes[i]}"); done; fi
  for batch in $BATCHES; do for mode in "${order[@]}"; do
    out=$AB_OUT/$mode-b$batch-$run
    echo "$(date -u +%FT%TZ) ab: run $run, $mode, batch $batch -> $out"
    rc=0; OUT=$out SERVER_MODE=$mode BATCH=$batch CUT_AT=end ROUNDS=${ROUNDS:-5} OBJECTS=${OBJECTS:-100000} \
      RAD_KEYS=${RAD_KEYS:-0} bash "$HERE/powercut.sh" > "$out.log" 2>&1 || rc=$?
    [ "$rc" -le 1 ] || { echo "ab: powercut.sh failed (exit $rc), see $out.log"; exit "$rc"; }
  done; done
done
# Per run: acked keys over the sum of the rounds' delete time (first request to last response).
{ printf "mode\tbatch\trun\tobj/s\tdurability\n"
  for d in "$AB_OUT"/*/; do d=${d%/}; n=$(basename "$d")
    cat "$d"/deleter*.json | awk -v n="$n" -v pass="$(grep -q '"pass":true' "$d/summary.json" && echo pass || echo FAIL)" '
      match($0, /"acked":[0-9]+/) && match($0, /"elapsedMs":[0-9]+/) {
        ms += substr($0, RSTART + 12, RLENGTH - 12); match($0, /"acked":[0-9]+/); a += substr($0, RSTART + 8, RLENGTH - 8) }
      END { split(n, p, "-"); sub(/^b/, "", p[2]); printf "%s\t%s\t%s\t%d\t%s\n", p[1], p[2], p[3], ms ? a * 1000 / ms : 0, pass }'
  done | sort -k1,1 -k2,2n -k3,3n; } | tee "$AB_OUT/ab.tsv"
