# shellcheck shell=bash disable=SC2034 # sourced: variables are used by the caller
# Shared part of powercut.sh and enospc.sh (sourced; see README.md). The caller sets OUT_TAG and, optionally, its own
# defaults (IMG_SIZE, DM_NAME, ...) before sourcing.
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
RUSTFS_BIN=${RUSTFS_BIN:-}
SERVER_MODE=${SERVER_MODE:-log}       # log | legacy | relaxed
SEGMENT_MIB=${SEGMENT_MIB:-}          # RUSTFS_DELETE_LOG_SEGMENT_MIB (log mode); empty = binary default
EXTRA_ENV=${EXTRA_ENV:-}              # extra server environment, space-separated KEY=VALUE
OBJ_SIZE=${OBJ_SIZE:-1024}
CONCURRENCY=${CONCURRENCY:-16}
WORKDIR=${WORKDIR:-/var/tmp/rustfs-powercut}
IMG_SIZE=${IMG_SIZE:-4G}
FS=${FS:-ext4}                        # ext4 | xfs
MKFS_OPTS=${MKFS_OPTS:-}              # extra mkfs options
MOUNT_OPTS=${MOUNT_OPTS:-defaults}    # mount options, e.g. commit=5 or data=journal (ext4)
DEVICE=${DEVICE:-}                    # use this block device instead of a loop file (DESTROYS its contents)
WIPE_DEVICE=${WIPE_DEVICE:-}          # must equal DEVICE to allow that
KEEP_IMAGE=${KEEP_IMAGE:-}
PORT=${PORT:-9300}
DM_NAME=${DM_NAME:-rustfs-powercut}
NODE_RUNNER=${NODE_RUNNER:-auto}      # auto | host | docker
NODE_IMAGE=${NODE_IMAGE:-node:24-alpine}
READY_TIMEOUT=${READY_TIMEOUT:-300}
OUT=${OUT:-$WORKDIR/out/$(date -u +%Y%m%dT%H%M%SZ)-$OUT_TAG}

die() { echo "$(basename "$0"): $*" >&2; exit 2; }
[ "$(uname -s)" = Linux ] || die "Linux only (dm-flakey)"
[ "$(id -u)" = 0 ] || die "run as root (dmsetup, losetup, mount)"
[ -n "$RUSTFS_BIN" ] && [ -x "$RUSTFS_BIN" ] || die "set RUSTFS_BIN to an executable rustfs binary"
RUSTFS_BIN=$(readlink -f "$RUSTFS_BIN")
case $FS in ext4) MKFS="mkfs.ext4 -q -F" ;; xfs) MKFS="mkfs.xfs -q -f" ;; *) die "FS must be ext4 or xfs" ;; esac
for t in dmsetup losetup blockdev "mkfs.$FS" mount umount mountpoint awk sha256sum; do command -v "$t" >/dev/null || die "missing $t"; done
case $SERVER_MODE in
  log) MODE_ENV="RUSTFS_DELETE_LOG_ENABLE=true${SEGMENT_MIB:+ RUSTFS_DELETE_LOG_SEGMENT_MIB=$SEGMENT_MIB}" ;;
  legacy) MODE_ENV="RUSTFS_DELETE_LOG_ENABLE=false" ;;
  relaxed) MODE_ENV="RUSTFS_DELETE_LOG_ENABLE=false RUSTFS_DURABILITY_MODE=relaxed" ;;
  *) die "SERVER_MODE must be log, legacy or relaxed" ;;
esac
if [ -n "$DEVICE" ]; then [ -b "$DEVICE" ] && [ "$WIPE_DEVICE" = "$DEVICE" ] || die "DEVICE needs WIPE_DEVICE=$DEVICE (its contents are destroyed)"; fi
if (exec 3<>/dev/tcp/127.0.0.1/"$PORT") 2>/dev/null; then die "port $PORT is in use"; fi
dmsetup info "$DM_NAME" >/dev/null 2>&1 && die "device-mapper target $DM_NAME already exists (another run?)"
mountpoint -q "$WORKDIR/mnt-$DM_NAME" 2>/dev/null && die "$WORKDIR/mnt-$DM_NAME is still mounted (another run?)"

IMG=$WORKDIR/$DM_NAME.img; MNT=$WORKDIR/mnt-$DM_NAME; DATA=$MNT/data; JS=$WORKDIR/js; BUCKET=pcb
mkdir -p "$OUT" "$MNT" "$JS"; chmod 700 "$WORKDIR"
ENDPOINT=http://127.0.0.1:$PORT
# Throwaway credentials and content seed, generated for this run.
AK=pc$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n'); SK=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
SEED=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
export ENDPOINT AK SK SEED OBJ_SIZE CONCURRENCY

log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$OUT/run.log"; }

# --- Node side (s3load.mjs): host Node >= 24 or a node:24 container, dependencies pinned by package-lock.json
if [ "$NODE_RUNNER" = auto ]; then
  if command -v node >/dev/null && [ "$(node -p 'process.versions.node.split(".")[0]')" -ge 24 ]; then NODE_RUNNER=host
  elif command -v docker >/dev/null; then NODE_RUNNER=docker
  else die "need Node >= 24 or Docker"; fi
fi
cp "$HERE/s3load.mjs" "$HERE/package.json" "$HERE/package-lock.json" "$JS/"
if ! cmp -s "$JS/package-lock.json" "$JS/node_modules/.installed-lock" 2>/dev/null; then
  if [ "$NODE_RUNNER" = host ]; then (cd "$JS" && npm ci --omit=dev --no-audit --no-fund --silent)
  else docker run --rm -v "$JS":/w -w /w "$NODE_IMAGE" npm ci --omit=dev --no-audit --no-fund --silent; fi
  cp "$JS/package-lock.json" "$JS/node_modules/.installed-lock"
fi
DEL_NAME=rustfs-powercut-del-$$
# s3load <args>; paths under $OUT are passed as @/relative and mapped for the runner.
s3load() {
  local a args=()
  for a in "$@"; do if [[ $a == @/* ]]; then args+=("$([ "$NODE_RUNNER" = host ] && echo "$OUT" || echo /out)/${a#@/}"); else args+=("$a"); fi; done
  if [ "$NODE_RUNNER" = host ]; then node "$JS/s3load.mjs" "${args[@]}"
  else docker run --rm --name "${NODE_NAME:-rustfs-powercut-$$-$RANDOM}" --network host -e ENDPOINT -e AK -e SK -e SEED \
    -e OBJ_SIZE -e CONCURRENCY -v "$JS":/w:ro -v "$OUT":/out -w /w "$NODE_IMAGE" node s3load.mjs "${args[@]}"; fi
}

# --- RustFS
RFS_PID=
up() {
  local e=() kv
  for kv in $MODE_ENV $EXTRA_ENV; do e+=("$kv"); done
  env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin HOME=/root RUSTFS_VOLUMES="$DATA" RUSTFS_ADDRESS=127.0.0.1:"$PORT" \
    RUSTFS_CONSOLE_ENABLE=false RUSTFS_ACCESS_KEY="$AK" RUSTFS_SECRET_KEY="$SK" RUSTFS_OBS_LOGGER_LEVEL=warn \
    RUSTFS_OBS_ENVIRONMENT=production RUSTFS_OBS_LOG_DIRECTORY="$OUT/rustfs-logs" "${e[@]}" \
    "$RUSTFS_BIN" >>"$OUT/rustfs.out" 2>&1 &
  RFS_PID=$!
}
# Sets READY_S (seconds from the call until the sentinel reads back, runner start-up included). With "try", returns 1
# instead of ending the run when RustFS does not get ready within the timeout.
wait_ready() {
  local t0; t0=$(date +%s%3N)
  if ! s3load ready "$BUCKET" "${2:-$READY_TIMEOUT}"; then
    [ "${1:-}" = try ] && return 1
    log "RustFS did not become ready; see $OUT/rustfs.out"; exit 3
  fi
  READY_S=$(awk -v d=$(( $(date +%s%3N) - t0 )) 'BEGIN{printf "%.2f", d / 1000}')
}
down() { [ -n "$RFS_PID" ] || return 0; kill -TERM "$RFS_PID" 2>/dev/null || true
  for _ in $(seq 300); do kill -0 "$RFS_PID" 2>/dev/null || break; sleep 0.1; done
  kill -KILL "$RFS_PID" 2>/dev/null || true; wait "$RFS_PID" 2>/dev/null || true; RFS_PID=; }
kill9() { [ -n "$RFS_PID" ] || return 0; kill -KILL "$RFS_PID" 2>/dev/null || true; wait "$RFS_PID" 2>/dev/null || true; RFS_PID=; }

# --- dm-flakey: up/down intervals in seconds; "0 180 1 drop_writes" drops every write from now on, "180 0" is healthy
LOOP=; SECT=; BACKING=
table() { echo "0 $SECT flakey $BACKING 0 $1"; }
load() { dmsetup suspend --nolockfs "$DM_NAME" && dmsetup load "$DM_NAME" --table "$(table "$1")" && dmsetup resume "$DM_NAME"; }
remount() {
  for _ in $(seq 50); do umount "$MNT" 2>/dev/null && break; sleep 0.2; done
  mountpoint -q "$MNT" && { log "cannot unmount $MNT"; exit 3; }
  load "180 0"; mount -o "$MOUNT_OPTS" /dev/mapper/"$DM_NAME" "$MNT"
}
cleanup() {
  set +e
  [ "$NODE_RUNNER" = docker ] && docker kill "$DEL_NAME" >/dev/null 2>&1
  [ -n "${DEL_PID:-}" ] && kill -KILL "$DEL_PID" 2>/dev/null
  down
  mountpoint -q "$MNT" && umount "$MNT"
  dmsetup info "$DM_NAME" >/dev/null 2>&1 && { dmsetup resume "$DM_NAME" 2>/dev/null; dmsetup remove "$DM_NAME"; }
  [ -n "$LOOP" ] && losetup -d "$LOOP"
  [ -z "$KEEP_IMAGE" ] && rm -f "$IMG"
}
trap cleanup EXIT

# Fresh filesystem on the healthy flakey target, mounted on $MNT; parameters to $OUT/params.txt and the log.
setup_fs() {
  modprobe dm_flakey 2>/dev/null || true
  if [ -n "$DEVICE" ]; then BACKING=$DEVICE
  else rm -f "$IMG"; truncate -s "$IMG_SIZE" "$IMG"; LOOP=$(losetup -f --show "$IMG"); BACKING=$LOOP; fi
  SECT=$(blockdev --getsz "$BACKING")
  dmsetup create "$DM_NAME" --table "$(table "180 0")"
  # shellcheck disable=SC2086 # MKFS and MKFS_OPTS are option lists
  $MKFS $MKFS_OPTS /dev/mapper/"$DM_NAME"; mount -o "$MOUNT_OPTS" /dev/mapper/"$DM_NAME" "$MNT"; mkdir -p "$DATA"
  { echo "rustfs $RUSTFS_BIN sha256 $(sha256sum "$RUSTFS_BIN" | cut -c1-16)"; { "$RUSTFS_BIN" --version 2>&1 || true; } | head -1
    echo "kernel $(uname -r); backing $BACKING ($(blockdev --getsize64 "$BACKING") bytes); $MKFS ${MKFS_OPTS}; mount -o $MOUNT_OPTS; runner $NODE_RUNNER"
    echo "$1"
    echo "server env: $MODE_ENV $EXTRA_ENV"; } > "$OUT/params.txt"
  log "output in $OUT"; sed 's/^/  /' "$OUT/params.txt" | tee -a "$OUT/run.log"
}

# Start RustFS on the fresh filesystem and create the bucket and its readiness sentinel.
init_bucket() {
  up
  for _ in $(seq $((READY_TIMEOUT * 10))); do
    s3load init "$BUCKET" 2>/dev/null && return 0
    kill -0 "$RFS_PID" || { log "RustFS exited; see $OUT/rustfs.out"; exit 3; }; sleep 0.1
  done
  log "cannot create the bucket; see $OUT/rustfs.out"; exit 3
}
# put <prefix> <from> <to> <label>
put_keys() { local p; p=$(s3load put "$BUCKET" "$1" "$2" "$3") || { log "prepare failed: $p"; exit 3; }; log "$4: $p"; }

# Hash of the bucket tree on disk (names, types, sizes), or of one subtree of it: tree [path under the bucket].
tree() { (cd "$DATA" && find "$BUCKET/${1:-}" -printf "%P %y %s\n" 2>/dev/null) | sort | sha256sum | cut -c1-16; }
settled() { local a b; a=$(tree "${1:-}"); while sleep 5; b=$(tree "${1:-}"); [ "$a" != "$b" ]; do a=$b; done; echo "$b"; }
