#!/usr/bin/env bash
# Full-disk case for the delete log (PR rustfs/rustfs#10223 review): deletes while the filesystem is out of space, so the
# delete-log INTENT (in a preallocated segment) can succeed while the staging that follows it fails with ENOSPC. Then
# RustFS restarts with the disk still full and again after the space is freed. Usage and pass criteria: README.md.
BATCH=${BATCH:-1}                     # keys per request: 1 = DeleteObject, >1 = DeleteObjects
OBJECTS=${OBJECTS:-5000}              # keys written before the disk is filled
DELETES=${DELETES:-1000}              # keys deleted while the disk is full, and again after it is freed
FULL_READY_TIMEOUT=${FULL_READY_TIMEOUT:-60}
STOP=${STOP:-kill}                    # kill (SIGKILL) | clean (SIGTERM): how RustFS stops after the failed deletes
IMG_SIZE=${IMG_SIZE:-1G}
DM_NAME=${DM_NAME:-rustfs-enospc}
OUT_TAG=enospc-${SERVER_MODE:-log}-b$BATCH
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
[[ $BATCH =~ ^[1-9][0-9]*$ && $OBJECTS =~ ^[1-9][0-9]*$ && $DELETES =~ ^[1-9][0-9]*$ && $DELETES -le $OBJECTS ]] \
  || die "BATCH, OBJECTS and DELETES must be positive integers, DELETES <= OBJECTS"
case $STOP in kill|clean) ;; *) die "STOP must be kill or clean" ;; esac

setup_fs "SERVER_MODE=$SERVER_MODE BATCH=$BATCH OBJECTS=$OBJECTS DELETES=$DELETES STOP=$STOP OBJ_SIZE=$OBJ_SIZE CONCURRENCY=$CONCURRENCY"
init_bucket
put_keys p/ 0 "$OBJECTS" prepare
put_keys q/ 0 "$DELETES" "prepare keys for the deletes after the space is back"
down; up; wait_ready
avail() { df -B1 --output=avail "$MNT" | tail -1 | tr -d ' '; }

# --- Fill the filesystem (RustFS runs as root, so reserved blocks are filled too), then delete
log "free before filling: $(avail) bytes"
# The first ENOSPC releases RustFS's delete reserve; filling again afterwards makes the following deletes fail.
fill() {
  fallocate -l "$(( $(avail) > 1048576 ? $(avail) - 1048576 : 1 ))" "$MNT/filler-$1" 2>/dev/null || true
  dd if=/dev/zero of="$MNT/filler-$1-dd" bs=4096 status=none 2>/dev/null || true
  for i in $(seq 1 10000); do { : > "$MNT/filler-$1-inode-$i"; } 2>/dev/null || break; done  # small allocations too
  sync; log "free after filling: $(avail) bytes"
}
: > "$OUT/acked1.txt"; : > "$OUT/acked1.txt.sent"
WAVE=$(( DELETES / 10 > 0 ? DELETES / 10 : 1 ))
fill 1
log "deletes on the full disk (first $WAVE keys): $(s3load delete "$BUCKET" p/ 0 "$WAVE" "$BATCH" @/acked1.txt @/start1)"
fill 2
D1=$(s3load delete "$BUCKET" p/ "$WAVE" "$DELETES" "$BATCH" @/acked1.txt @/start1); CUT=$(date +%s%3N)
log "deletes on the full disk after filling it again: $D1"
# Did RustFS die on its own during the deletes (e.g. the delete log aborting the process)?
if kill -0 "$RFS_PID" 2>/dev/null; then DIED=false; else DIED=true; log "RustFS exited during the deletes on the full disk"; fi
log "staging leftovers (delete-prep-*): $(find "$DATA" -name 'delete-prep-*' 2>/dev/null | wc -l)"
ls -l "$DATA/.rustfs.sys/delete-log" > "$OUT/delete-log-full.txt" 2>&1 || true

# --- Restart with the disk still full, then with the space back. STOP=kill (default) stops RustFS with SIGKILL, so
# whatever the failed deletes left in the delete log is replayed at the next start; STOP=clean uses SIGTERM.
stop() { if [ "$STOP" = kill ]; then kill9; else down; fi; }
# Failed-delete keys named anywhere in the delete-log segment bytes, with RustFS stopped: live INTENT records, or stale
# ones in a reused segment (diagnostic only).
named_in_log() { { cat "$DATA"/.rustfs.sys/delete-log/* 2>/dev/null || true; } | { grep -aoE 'p/o[0-9]{6}\.bin' || true; } \
  | sort -u | awk -F'[o.]' -v lo="$WAVE" -v hi="$DELETES" '$2 + 0 >= lo && $2 + 0 < hi' | wc -l; }
stop
INTENTS_FULL=$(named_in_log); log "failed-delete keys named in the delete log after the stop: $INTENTS_FULL"
up
if wait_ready try "$FULL_READY_TIMEOUT"; then STARTED_FULL=true; log "start on the full disk: ready in $READY_S s"
else STARTED_FULL=false; log "start on the full disk: not ready after $FULL_READY_TIMEOUT s"; fi
stop
find "$MNT" -maxdepth 1 -name 'filler-*' -delete; sync; log "space freed: $(avail) bytes"
up
STARTED_FREE=true
if wait_ready try; then log "start after freeing space: ready in $READY_S s"
else
  STARTED_FREE=false; log "start after freeing space: NOT READY after $READY_TIMEOUT s"
  grep -ah -m5 -iE "invaliddata|invalid data|delete log|panic" "$OUT"/rustfs-logs/* "$OUT/rustfs.out" 2>/dev/null | cut -c1-400 | tee -a "$OUT/run.log" || true
fi
summary_fail() { printf '{"diedDuringDeletes":%s,"startedOnFullDisk":%s,"startedAfterFree":%s,"deletesOnFullDisk":%s,"failedKeysNamedInLog":%s,"pass":false}\n' "$DIED" "$STARTED_FULL" "$STARTED_FREE" "$D1" "$INTENTS_FULL" > "$OUT/summary.json"
  log "summary: $(cat "$OUT/summary.json")"; exit 1; }
[ "$STARTED_FREE" = true ] || summary_fail

s3load verify "$BUCKET" p/ 0 "$OBJECTS" @/acked1.txt "$CUT" | tee "$OUT/verify1.jsonl" | sed 's/^/  verify 1: /' | tee -a "$OUT/run.log"
T1=$(settled p)
: > "$OUT/acked2.txt"; : > "$OUT/acked2.txt.sent"
D2=$(s3load delete "$BUCKET" q/ 0 "$DELETES" "$BATCH" @/acked2.txt @/start2); log "deletes after the space is back: $D2"
stop; INTENTS_LATER=$(named_in_log); log "failed-delete keys still named in the delete log after $DELETES more deletes: $INTENTS_LATER"
up; wait_ready; log "second start: ready in $READY_S s"
s3load verify "$BUCKET" p/ 0 "$OBJECTS" @/acked1.txt "$CUT" | tee "$OUT/verify2.jsonl" | sed 's/^/  verify 2: /' | tee -a "$OUT/run.log"
T2=$(settled p)
Q=$(s3load verify "$BUCKET" q/ 0 "$DELETES" @/acked2.txt "$(date +%s%3N)"); log "keys deleted after the space came back: $Q"
down
grep -ah "delete log replayed" "$OUT"/rustfs-logs/* "$OUT/rustfs.out" 2>/dev/null > "$OUT/replay.log" || true
REPLAYS=$(wc -l < "$OUT/replay.log")
# Transactions the replays rebuilt (from warn-level lines; INTENT-only ones are "prepared")
rebuilt() { { grep -o "\"$1\":[0-9]*" "$OUT/replay.log" || true; } | awk -F: '{ s += $2 } END { print s + 0 }'; }
HANDOVER_FAILED=$({ cat "$OUT"/rustfs-logs/* "$OUT/rustfs.out" 2>/dev/null || true; } | grep -ac "Delete log handover failed" || true)
V=$(s3load summary @/verify1.jsonl @/verify2.jsonl "$T1" "$T2" '{}' "$REPLAYS" "$SERVER_MODE" "$BATCH" 1)
# The delete path must recover once space is back: every later delete confirmed and gone.
D2_OK=$(printf '%s\n%s\n' "$D2" "$Q" | awk -v n="$DELETES" '
  /"acked"/ { match($0, /"failed":[0-9]+/); f = substr($0, RSTART + 9, RLENGTH - 9) + 0; match($0, /"acked":[0-9]+/); a = substr($0, RSTART + 8, RLENGTH - 8) + 0 }
  /"deletedOk"/ { match($0, /"deletedOk":[0-9]+/); d = substr($0, RSTART + 12, RLENGTH - 12) + 0 }
  END { print (a == n && f == 0 && d == n) ? "true" : "false" }')
printf '{"diedDuringDeletes":%s,"handoverFailures":%s,"startedOnFullDisk":%s,"startedAfterFree":%s,"deletesOnFullDisk":%s,"failedKeysNamedInLog":%s,"failedKeysNamedInLogLater":%s,"replayedPrepared":%s,"replayedCommitted":%s,"deletesAfterFreeOk":%s,"verify":%s,"pass":%s}\n' \
  "$DIED" "${HANDOVER_FAILED:-0}" "$STARTED_FULL" "$STARTED_FREE" "$D1" "$INTENTS_FULL" "$INTENTS_LATER" "$(rebuilt prepared)" \
  "$(rebuilt committed)" "$D2_OK" "$V" \
  "$([ "$DIED" = false ] && [ "$D2_OK" = true ] && [[ $V == *'"pass":true'* ]] && echo true || echo false)" > "$OUT/summary.json"
log "summary: $(cat "$OUT/summary.json")"
grep -q '"pass":true}$' "$OUT/summary.json"
