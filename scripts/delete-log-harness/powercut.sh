#!/usr/bin/env bash
# Power-cut harness for the RustFS delete log (RFC rustfs/rustfs#10197, PR rustfs/rustfs#10223). Usage: README.md.
#
# One single-drive RustFS on its own ext4 (or XFS), on a loop device (or DEVICE) behind dm-flakey. Each round deletes a
# slice of keys with CONCURRENCY parallel clients that record every confirmed delete; then the device starts dropping
# writes (power cut), RustFS is killed with SIGKILL, the filesystem is unmounted (dirty pages are lost), the device is
# made healthy, remounted (filesystem journal replay) and RustFS starts (delete-log replay). After all rounds RustFS
# starts twice and every key is checked: no delete confirmed before the cut may come back, nothing else may vanish,
# nothing may be corrupt, and the second start must leave the bucket tree unchanged.
BATCH=${BATCH:-100}                   # keys per request: 1 = DeleteObject, >1 = DeleteObjects
ROUNDS=${ROUNDS:-5}
OBJECTS=${OBJECTS:-30000}             # keys deleted over all rounds (OBJECTS / ROUNDS per round)
CUT_AT=${CUT_AT:-alternate}           # alternate (odd rounds mid, even rounds end) | mid | end
CUT_DELAY=${CUT_DELAY:-0.2}           # mid cut: CUT_DELAY + uniform [0, CUT_SPAN) s after the first delete is sent
CUT_SPAN=${CUT_SPAN:-1}
RAD_KEYS=${RAD_KEYS:-1000}            # read-after-delete keys after recovery; 0 skips it
OUT_TAG=${SERVER_MODE:-log}-b$BATCH
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
[[ $ROUNDS =~ ^[1-9][0-9]*$ && $BATCH =~ ^[1-9][0-9]*$ && $OBJECTS =~ ^[1-9][0-9]*$ ]] || die "ROUNDS, BATCH and OBJECTS must be positive integers"
case $CUT_AT in alternate|mid|end) ;; *) die "CUT_AT must be alternate, mid or end" ;; esac

setup_fs "SERVER_MODE=$SERVER_MODE BATCH=$BATCH ROUNDS=$ROUNDS OBJECTS=$OBJECTS OBJ_SIZE=$OBJ_SIZE CONCURRENCY=$CONCURRENCY CUT_AT=$CUT_AT CUT_DELAY=$CUT_DELAY CUT_SPAN=$CUT_SPAN"

# --- Prepare: OBJECTS keys under p/ (deleted by the rounds), RAD_KEYS under q/ (read-after-delete), clean stop
init_bucket
put_keys p/ 0 "$OBJECTS" prepare
[ "$RAD_KEYS" -gt 0 ] && put_keys q/ 0 "$RAD_KEYS" "prepare read-after-delete keys"
down; sync

# --- Rounds
range() { FROM=$(( ($1 - 1) * OBJECTS / ROUNDS )); TO=$(( $1 * OBJECTS / ROUNDS )); }
for round in $(seq 1 "$ROUNDS"); do
  range "$round"
  up; wait_ready; log "round $round: ready in $READY_S s, deleting keys $FROM..$((TO - 1)) in requests of $BATCH"
  rm -f "$OUT/start$round"; : > "$OUT/acked$round.txt"; : > "$OUT/acked$round.txt.sent"
  NODE_NAME=$DEL_NAME s3load delete "$BUCKET" p/ "$FROM" "$TO" "$BATCH" "@/acked$round.txt" "@/start$round" > "$OUT/deleter$round.json" 2>&1 &
  DEL_PID=$!
  if [ "$CUT_AT" = end ] || { [ "$CUT_AT" = alternate ] && [ $((round % 2)) = 0 ]; }; then
    # Cut right after the last response: before any cleanup or checkpoint can make it durable by other means.
    wait "$DEL_PID" || true; how="after the last response"
  else
    for _ in $(seq 600); do [ -s "$OUT/start$round" ] && break; kill -0 "$DEL_PID" 2>/dev/null || break; sleep 0.05; done
    [ -s "$OUT/start$round" ] || { log "round $round: deleter never started: $(cat "$OUT/deleter$round.json")"; exit 3; }
    sleep "$(awk -v r=$RANDOM -v d="$CUT_DELAY" -v s="$CUT_SPAN" 'BEGIN{printf "%.3f", d + r / 32768 * s}')"; how="mid-run"
  fi
  # The cut time is taken BEFORE the device is suspended: a response that leaves while it is suspended, or right after
  # it resumes with writes already dropped, is not confirmed before the cut.
  CUT=$(date +%s%3N); load "0 180 1 drop_writes"; kill9
  if [ "$NODE_RUNNER" = docker ]; then docker kill "$DEL_NAME" >/dev/null 2>&1 || true; fi
  kill -KILL "$DEL_PID" 2>/dev/null || true; wait "$DEL_PID" 2>/dev/null || true; DEL_PID=
  remount; echo "$CUT" > "$OUT/cut$round"
  before=$(awk -v c="$CUT" '$1 < c' "$OUT/acked$round.txt" | wc -l); after=$(awk -v c="$CUT" '$1 >= c' "$OUT/acked$round.txt" | wc -l)
  msg="round $round: cut $how at $CUT; confirmed before the cut: $before, after: $after"
  if [ "$how" = mid-run ]; then log "$msg"; else log "$msg; deleter: $(cat "$OUT/deleter$round.json")"; fi
done

# --- Recovery and verification (two starts)
verify() {
  : > "$OUT/verify$1.jsonl"
  for round in $(seq 1 "$ROUNDS"); do range "$round"
    s3load verify "$BUCKET" p/ "$FROM" "$TO" "@/acked$round.txt" "$(cat "$OUT/cut$round")" | tee -a "$OUT/verify$1.jsonl" | sed "s/^/  verify $1 round $round: /" | tee -a "$OUT/run.log"
  done
}
up; wait_ready; log "first start after $ROUNDS cuts: ready in $READY_S s"
verify 1; T1=$(settled); log "bucket tree after recovery: $T1"
down; up; wait_ready; log "second start: ready in $READY_S s"
verify 2; T2=$(settled); log "bucket tree after the second start: $T2"
RAD='{}'
if [ "$RAD_KEYS" -gt 0 ]; then RAD=$(s3load rad "$BUCKET" q/ 0 "$RAD_KEYS"); log "read-after-delete: $RAD"; fi
down
REPLAYS=$(cat "$OUT"/rustfs-logs/* "$OUT/rustfs.out" 2>/dev/null | grep -ac "delete log replayed" || true)
s3load summary @/verify1.jsonl @/verify2.jsonl "$T1" "$T2" "$RAD" "${REPLAYS:-0}" "$SERVER_MODE" "$BATCH" "$ROUNDS" > "$OUT/summary.json" || true
log "summary: $(cat "$OUT/summary.json")"
grep -q '"pass":true' "$OUT/summary.json"
