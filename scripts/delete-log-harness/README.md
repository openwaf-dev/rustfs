# Delete-log power-cut harness

Power-cut test for the per-drive delete log (RFC rustfs/rustfs#10197, PR rustfs/rustfs#10223). It checks the
durability boundary of a delete: a delete that got its response before the power went out must stay deleted after the
restart, whatever the request size, and nothing else may be lost or damaged. It also measures delete throughput on the
same filesystem stack (ext4 or XFS), so the delete log on and off, or two binaries (for example one more sync per
batch), can be compared on the same disk.

## What one run does

1. Creates an ext4 (or XFS, `FS=xfs`) filesystem on a loop file (or on `DEVICE`) behind a device-mapper `flakey` target, starts a
   single-drive RustFS on it and writes `OBJECTS` keys (`OBJ_SIZE` bytes each; the contents derive from a random seed,
   so the check needs no copy of the data). Then a clean stop.
2. For each of `ROUNDS` rounds, on its own slice of `OBJECTS / ROUNDS` keys:
   - starts RustFS (delete-log replay runs here) and `CONCURRENCY` clients that delete the slice, `BATCH` keys per
     request (`1` = DeleteObject, more = DeleteObjects). Each client appends a key to `ackedN.txt.sent` before sending
     it and to `ackedN.txt` with a millisecond timestamp once the response confirms it;
   - cuts the power: either mid-run (`CUT_DELAY + uniform [0, CUT_SPAN)` seconds after the first request is sent) or
     right after the last response. The cut time is read first, then dm-flakey is switched to `drop_writes` (every
     write from now on is dropped, like a power loss), RustFS gets SIGKILL, the filesystem is unmounted (its dirty
     pages are written to the dead device and lost), the device is made healthy again and mounted (filesystem journal
     replay).
3. Starts RustFS and GETs every key of every round, then waits until the bucket tree on disk stops changing and hashes
   it. Stops cleanly, starts again and repeats: both starts must give the same answers and the same tree.
4. Read-after-delete on `RAD_KEYS` other keys: DeleteObject, then LIST with the key as prefix and HEAD, for each key.
5. Writes `summary.json` and exits 0 if the run passed, 1 if it found a durability violation.

Only deletes confirmed **before** the cut count as confirmed. A response that leaves while the device is being
switched, or right after, belongs to a delete whose writes may already be dropped.

## Requirements

- Linux with the `dm_flakey` module (`modprobe dm_flakey`), run as root. The delete log itself needs Linux 5.8 or
  newer.
- `dmsetup`, `losetup`, `blockdev`, `mkfs.ext4` (or `mkfs.xfs`), `mount`, `mountpoint`, `awk`, `sha256sum`
  (util-linux, e2fsprogs or xfsprogs, lvm2/device-mapper).
- Node.js 24 or newer, or Docker (the script then uses `node:24-alpine`). The S3 client is pinned by
  `package-lock.json` and installed with `npm ci` into `$WORKDIR/js` on first use (needs registry access once).
- A RustFS binary built from the branch under test (Linux).
- About `IMG_SIZE` (4 GiB) of free space under `WORKDIR` and a free local `PORT`.

## Usage

```sh
# Delete log on, DeleteObjects of 100, five cuts (odd rounds mid-run, even rounds after the last response)
sudo RUSTFS_BIN=/path/to/rustfs SERVER_MODE=log BATCH=100 ./powercut.sh

# Same with 1 MiB log segments, so cuts also land on segment rotation and the checkpoint
sudo RUSTFS_BIN=/path/to/rustfs SERVER_MODE=log SEGMENT_MIB=1 BATCH=100 ./powercut.sh

# One by one, cutting only mid-run, in a narrow window so the cut lands inside the deletes
sudo RUSTFS_BIN=/path/to/rustfs SERVER_MODE=log BATCH=1 CUT_AT=mid CUT_DELAY=0.2 CUT_SPAN=0.5 ./powercut.sh

# Control: no delete log and RUSTFS_DURABILITY_MODE=relaxed. It must FAIL with reappeared > 0;
# if it passes, the cuts are not landing where they should and a clean log run proves nothing.
sudo RUSTFS_BIN=/path/to/rustfs SERVER_MODE=relaxed BATCH=1 CUT_AT=mid ./powercut.sh
```

Every run writes to `$WORKDIR/out/<UTC time>-<mode>-b<batch>/` (or `OUT`): `run.log`, `params.txt` (binary hash,
kernel, settings), `summary.json`, `verify1.jsonl`/`verify2.jsonl` (one line per round and start), `ackedN.txt`,
`ackedN.txt.sent`, `cutN`, `deleterN.json` and RustFS's own output (`rustfs.out`, `rustfs-logs/`).

## Variables

| Variable | Default | Meaning |
|---|---|---|
| `RUSTFS_BIN` | (required) | RustFS binary to test |
| `SERVER_MODE` | `log` | `log`: `RUSTFS_DELETE_LOG_ENABLE=true`; `legacy`: delete log off, default durability; `relaxed`: delete log off and `RUSTFS_DURABILITY_MODE=relaxed` (the control) |
| `BATCH` | `100` | keys per delete request: `1` = DeleteObject, more = DeleteObjects |
| `ROUNDS` | `5` | power cuts in the run |
| `CUT_AT` | `alternate` | `alternate`: odd rounds mid-run, even rounds right after the last response; `mid`; `end` |
| `CUT_DELAY`, `CUT_SPAN` | `0.2`, `1` | mid-run cut at `CUT_DELAY + uniform [0, CUT_SPAN)` s after the first delete request is sent |
| `SEGMENT_MIB` | binary default (64) | `RUSTFS_DELETE_LOG_SEGMENT_MIB` in `log` mode; `1` makes rotation and checkpoints frequent |
| `EXTRA_ENV` | empty | more server environment, space-separated `KEY=VALUE` (e.g. `RUSTFS_DELETE_LOG_GROUP_WAIT_MICROS=200`) |
| `OBJECTS` | `30000` | keys deleted over all rounds (`OBJECTS / ROUNDS` per round) |
| `OBJ_SIZE` | `1024` | object size in bytes |
| `CONCURRENCY` | `16` | parallel delete clients (and verify readers) |
| `RAD_KEYS` | `1000` | read-after-delete keys; `0` skips the step |
| `WORKDIR` | `/var/tmp/rustfs-powercut` | loop file (`<DM_NAME>.img`), mount point (`mnt-<DM_NAME>`), Node dependencies and output |
| `IMG_SIZE` | `4G` | size of the loop file |
| `FS` | `ext4` | `ext4` or `xfs` |
| `MKFS_OPTS`, `MOUNT_OPTS` | empty, `defaults` | extra `mkfs` options and mount options (e.g. ext4 `commit=5` or `data=journal`) |
| `DEVICE`, `WIPE_DEVICE` | empty | test on a real block device instead of a loop file; its contents are destroyed, so `WIPE_DEVICE` must repeat the same path |
| `KEEP_IMAGE` | empty | keep the loop file after the run (it is deleted by default) |
| `PORT` | `9300` | RustFS listens on `127.0.0.1:PORT` |
| `DM_NAME` | `rustfs-powercut` | device-mapper target name; runs with different `DM_NAME` and `PORT` can share a machine |
| `NODE_RUNNER`, `NODE_IMAGE` | `auto`, `node:24-alpine` | `host` (Node ≥ 24 on the PATH), `docker`, or `auto` (host if new enough, else Docker) |
| `READY_TIMEOUT` | `300` | seconds to wait for RustFS to serve the bucket after a start |
| `OUT` | under `WORKDIR/out` | output directory |

Credentials and the content seed are random for each run; nothing is read from the host besides the binary.

`lib.sh` holds what `powercut.sh` and `enospc.sh` share (setup, RustFS start/stop, the Node runner); `ab.sh` drives
`powercut.sh`.

## Counters

Per round and start, in `verifyN.jsonl` (`summary.json` adds them up over the rounds):

| Counter | Meaning | Allowed |
|---|---|---|
| `ackedBeforeCut` | deletes confirmed before the cut | — |
| `deletedOk` | confirmed before the cut and gone | — |
| `reappeared` | confirmed before the cut and **back after the restart** | must be 0 |
| `aliveOk` | never sent, still there | — |
| `lost` | never sent, but **gone** | must be 0 |
| `corrupt` | present with contents that differ from what was written | must be 0 |
| `inflightGone`, `inflightAlive` | sent but not confirmed before the cut: either outcome is valid | any |
| `ackedAfterCut`, `lateGone`, `lateAlive` | subset of in-flight keys whose response arrived after the cut time (during or after the switch to `drop_writes`). Diagnostic: an early version of this harness counted these as confirmed and reported false reappearances | any |
| `errors` | GETs that failed with something other than 404 | must be 0 |

`summary.json` also has `inflightAtCut`, `secondStartSameAnswers` (both starts gave identical per-round answers),
`secondStartSameTree` (bucket tree identical after the second start: recovery is idempotent), `readAfterDelete`
(`listedAfterDelete` and `headAfterDelete` must be 0), `replayWarnings` (delete-log replays that rebuilt transactions,
from RustFS's warn-level log) and `pass`.

`deleterN.json` (rounds cut after the last response) has the delete throughput of that round: `acked`, `elapsedMs`
(first request to last response) and `objPerSec`.

## The relaxed control

`SERVER_MODE=relaxed` turns the delete log off and lets RustFS skip the syncs of the legacy delete path. Deletes
confirmed shortly before the cut then live only in the page cache, and the cut throws them away: the run must report
`reappeared > 0` and exit 1. Run it on the same machine and settings as the real test; if it passes, the cut timing or
the device stack is not exercising what the test claims to test.

## Full disk (`enospc.sh`)

A delete whose INTENT reaches the log (its segments are preallocated, so appending needs no new space) and whose
staging then fails with ENOSPC must not leave anything that breaks the next start or later deletes. `enospc.sh` checks
that on a small filesystem (`IMG_SIZE=1G`, its own `DM_NAME=rustfs-enospc`; give it another `PORT` to run next to
`powercut.sh`):

1. writes `OBJECTS` keys under `p/` and `DELETES` under `q/`, fills the filesystem, deletes `DELETES / 10` keys (the
   first ENOSPC releases RustFS's delete reserve), fills it again and deletes the rest of the first `DELETES` keys.
   RustFS must stay up (`diedDuringDeletes` false; `handoverFailures` counts `Delete log handover failed`);
2. stops RustFS (`STOP=kill`, SIGKILL, by default; `STOP=clean` for SIGTERM) and counts how many of the failed keys the
   delete-log segment bytes still name, in live or stale records (`failedKeysNamedInLog`, diagnostic);
3. starts it with the disk still full (`startedOnFullDisk`, diagnostic), stops it again, frees the space and starts it
   (`startedAfterFree`, must be true);
4. checks every `p/` key (confirmed deletes gone, failed ones present or gone but never corrupt, the rest intact),
   deletes the `q/` keys (all must be confirmed and gone: the log keeps working), stops, counts what the segments still
   name (`failedKeysNamedInLogLater`), starts again and checks `p/` once more (same answers, same tree).

`SEGMENT_MIB=1` makes the `q/` deletes rotate segments, so a segment pinned by an orphan INTENT would show up there.

```sh
sudo RUSTFS_BIN=/path/to/rustfs SERVER_MODE=log BATCH=1 SEGMENT_MIB=1 PORT=9301 ./enospc.sh
```

## Measuring throughput (delete log on and off, sync cost per batch)

`CUT_AT=end` cuts every round right after its last response, so each round gives a full-run throughput in
`deleterN.json` on the dm-flakey stack (the flakey target in its healthy state passes requests straight through). Each
run still checks durability. With a loop file, FLUSH requests reach the host filesystem as `fsync` of the image file;
`DEVICE` measures on a real disk instead.

`ab.sh` runs that A/B: `powercut.sh` with `CUT_AT=end` for every mode in `MODES` (default `legacy log`: delete log off,
then on) and every request size in `BATCHES` (default `1 100`), `RUNS` times (default 3), reversing the order of the
modes on every other run so drift does not favour one side. Every run gets a fresh filesystem. It prints and writes
`ab.tsv` under `AB_OUT`: per run, the acked keys over the summed delete time of its rounds, and whether the run passed
the durability check. `ROUNDS` (5) and `OBJECTS` (100000) apply as in `powercut.sh`; so do `FS`, `MOUNT_OPTS`,
`EXTRA_ENV` and the rest. To compare two binaries instead, run it once per binary with `MODES=log`.

```sh
sudo RUSTFS_BIN=/path/to/rustfs ./ab.sh                    # ext4, delete log off/on, DeleteObject and DeleteObjects of 100
sudo RUSTFS_BIN=/path/to/rustfs FS=xfs ./ab.sh             # same on XFS
```

## Reference results

### PR rustfs/rustfs#10223 (`b8eacb14c`), this script

One 32-vCPU VM (Ubuntu, kernel 6.8, ext4 on a 4 GiB loop file on a virtual disk), release build, default log
segments, three cuts per row (two mid-run, one after the last response), 10,000 keys per round, 16 clients:

| Mode | Requests | Confirmed before the cut | Reappeared | Lost | Corrupt | Second start | Read-after-delete |
|---|---|---|---|---|---|---|---|
| `log` | DeleteObject | 10,794 | 0 | 0 | 0 | same answers, same tree | 0 of 1,000 |
| `log` | DeleteObjects of 100 | 9,812 | 0 | 0 | 0 | same answers, same tree | 0 of 1,000 |
| `relaxed` (control) | DeleteObject | 11,839 | **1,490** | 0 | 0 | same answers, same tree | 0 of 1,000 |

`enospc.sh` (`SEGMENT_MIB=1`, 5,000 keys, 1,000 deletes, SIGKILL) on the same build:

- `log`, DeleteObject: the 900 deletes on the full disk fail cleanly; no replayed transactions, all keys intact,
  later deletes fine. Pass.
- `legacy` (log off), DeleteObjects of 100: same. Pass.
- `log`, DeleteObjects of 100 (twice, same result): RustFS aborts during the deletes on the full disk
  (`Delete log handover failed`, `StorageFull`, then `Aborted`). After the space is freed the replay rebuilds 149–150
  `prepared` transactions for deletes that all failed; after that first start 55 of those keys answer 404, and after a
  second start all 900 are back. No confirmed delete reappears and nothing is corrupt, but the first and second start
  disagree. Fails.

A start with the disk still full does not get ready on this build or on upstream `main`.

### Earlier runs (our branches, predecessor script)

Our runs on a 24-vCPU VM, RustFS limited to 4 CPUs and 4 GiB by a cgroup, ext4 on a 4 GiB loop file, with the
predecessor of this script: same steps and counters, rclone-loaded 1 KiB objects, and the mid-run cut at 0.5 + uniform
[0, 2) s (or the window shown) after the launch of the deleter container instead of after its first request. Five cuts
per row (odd rounds mid-run, even rounds after the last response), 6,000 keys per round, 16 clients. The two
`perf/delete-log` rows ran before the cut time was read ahead of the switch, so they count late responses as confirmed:
a stricter check, still 0 reappeared.

| Code | Requests | Log segment | Confirmed before the cut | In flight at the cut | Reappeared | Lost | Corrupt | Tree after 2nd start |
|---|---|---|---|---|---|---|---|---|
| delete log, RFC code before its rebase (`perf/delete-log`) | DeleteObjects of 100 | 64 MiB | 23,100 | 3,300 | 0 | 0 | 0 | identical |
| delete log, RFC code before its rebase (`perf/delete-log`) | DeleteObjects of 100 | 1 MiB | 18,400 | 4,400 | 0 | 0 | 0 | identical |
| delete log, in-place transaction (`perf/delete-inplace`, proposed as `pr/delete-log-inplace`) | DeleteObject | 64 MiB | 20,040 | 224 | 0 | 0 | 0 | identical |
| delete log, in-place transaction | DeleteObject | 1 MiB | 21,044 | 222 | 0 | 0 | 0 | identical |
| delete log, in-place transaction | DeleteObjects of 100 | 64 MiB | 17,600 | 5,600 | 0 | 0 | 0 | identical |
| delete log, in-place transaction | DeleteObjects of 100 | 1 MiB, mid cut at 0.5–1.3 s | 18,900 | 5,900 | 0 | 0 | 0 | identical |
| delete log, in-place transaction | DeleteObjects of 100 | 1 MiB, mid cut at 0.5–0.9 s | 12,000 | 5,000 | 0 | 0 | 0 | identical |
| **control:** no delete log, `RUSTFS_DURABILITY_MODE=relaxed` | DeleteObject | — | 18,457 | 208 | **1,418** | 0 | 0 | identical |

Read-after-delete (1,000 keys) was 0 listed and 0 found by HEAD in every row. A SIGKILL-only variant (no power cut,
5 rounds, 30,000 keys, DeleteObject and DeleteObjects) gave 30,000 confirmed, 30,000 gone, 0 reappeared, 0 lost.
