// S3 side of the delete-log power-cut harness (see README.md). Run by powercut.sh; usable on its own.
//
// Environment: ENDPOINT (http://127.0.0.1:9300), AK, SK, SEED (object contents are derived from SEED and the key, so
// the verifier needs no copy of the data), OBJ_SIZE (bytes, 1024), CONCURRENCY (16).
//
//   node s3load.mjs init   <bucket>                                     create the bucket and its readiness sentinel
//   node s3load.mjs ready  <bucket> <timeout_s>                         wait until the sentinel can be read back
//   node s3load.mjs put    <bucket> <prefix> <from> <to>                write keys <prefix>o<from>.bin .. o<to-1>.bin
//   node s3load.mjs delete <bucket> <prefix> <from> <to> <batch> <ack_file> <start_file>
//        Delete the keys with CONCURRENCY workers, <batch> keys per request (1 = DeleteObject, >1 = DeleteObjects).
//        Every key is appended to <ack_file>.sent before its request is sent, and to <ack_file> as "<ms> <key>" once
//        the response confirms it. <start_file> is written just before the first request goes out.
//   node s3load.mjs verify <bucket> <prefix> <from> <to> <ack_file> <cut_ms>
//        GET every key and classify it against the keys confirmed before <cut_ms> (one JSON line).
//   node s3load.mjs rad    <bucket> <prefix> <from> <to>
//        Read-after-delete: DeleteObject, then LIST with the key as prefix and HEAD, for every key.
//   node s3load.mjs summary <verify1.jsonl> <verify2.jsonl> <tree1> <tree2> <rad_json> <replays> <mode> <batch> <rounds>
//        Totals over the rounds and the verdict (pass) as one JSON line.
import { S3Client, CreateBucketCommand, PutObjectCommand, DeleteObjectsCommand, DeleteObjectCommand, GetObjectCommand,
  HeadObjectCommand, ListObjectsV2Command } from "@aws-sdk/client-s3"
import { NodeHttpHandler } from "@smithy/node-http-handler"
import { appendFileSync, readFileSync, writeFileSync, existsSync } from "node:fs"
import { createHash } from "node:crypto"
import http from "node:http"

const env = (k, d) => process.env[k] ?? d
const ENDPOINT = env("ENDPOINT", "http://127.0.0.1:9300"), SEED = env("SEED", "")
const SIZE = Number(env("OBJ_SIZE", "1024")), CONC = Number(env("CONCURRENCY", "16"))
if (!SEED) throw new Error("SEED is required")
const s3 = new S3Client({ region: "us-east-1", endpoint: ENDPOINT, forcePathStyle: true, maxAttempts: 1,
  requestHandler: new NodeHttpHandler({ httpAgent: new http.Agent({ keepAlive: true, maxSockets: Math.max(CONC, 64) }),
    requestTimeout: 30000 }),
  credentials: { accessKeyId: env("AK"), secretAccessKey: env("SK") } })
const status = (e) => e?.$metadata?.httpStatusCode
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

const [cmd, bucket, prefix, fromS, toS, ...rest] = process.argv.slice(2)
const from = Number(fromS), to = Number(toS)
const key = (i) => `${prefix}o${String(i).padStart(6, "0")}.bin`
const SENTINEL = "sentinel"
// Deterministic content: SHA-256(SEED/key/n) blocks, truncated to OBJ_SIZE.
const content = (k) => {
  const out = Buffer.alloc(SIZE)
  for (let off = 0, n = 0; off < SIZE; off += 32, n++) createHash("sha256").update(`${SEED}/${k}/${n}`).digest().copy(out, off)
  return out
}
// Run fn(i) for i in [from, to) with `workers` concurrent workers.
const pool = async (workers, fn) => {
  let next = from
  await Promise.all(Array.from({ length: workers }, async () => { while (next < to) await fn(next++) }))
}

if (cmd === "init") {
  try { await s3.send(new CreateBucketCommand({ Bucket: bucket })) }
  catch (e) { if (!["BucketAlreadyOwnedByYou", "BucketAlreadyExists"].includes(e.name)) throw e }
  await s3.send(new PutObjectCommand({ Bucket: bucket, Key: SENTINEL, Body: content(SENTINEL) }))
} else if (cmd === "ready") {
  const deadline = Date.now() + Number(prefix) * 1000
  for (;;) {
    try {
      const r = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: SENTINEL }))
      if (Buffer.from(await r.Body.transformToByteArray()).equals(content(SENTINEL))) break
      throw new Error("sentinel content differs")
    } catch (e) { if (Date.now() > deadline) { console.error(`not ready: ${e.name ?? e}`); process.exit(1) } await sleep(100) }
  }
} else if (cmd === "put") {
  let errors = 0
  await pool(64, async (i) => {
    const k = key(i)
    for (let a = 0; ; a++) {
      try { await s3.send(new PutObjectCommand({ Bucket: bucket, Key: k, Body: content(k) })); return }
      catch (e) { if (a === 4) { errors++; return } await sleep(200) }
    }
  })
  console.log(JSON.stringify({ put: to - from, errors }))
  if (errors) process.exit(1)
} else if (cmd === "delete") {
  const [batchS, file, startFile] = rest, batch = Number(batchS)
  let next = from, acked = 0, failed = 0, t0 = 0, tLast = 0
  const worker = async () => { while (next < to) {
    const start = next; next += batch
    const keys = Array.from({ length: Math.min(batch, to - start) }, (_, j) => key(start + j))
    appendFileSync(file + ".sent", keys.join("\n") + "\n")
    if (!t0) { t0 = Date.now(); writeFileSync(startFile, `${t0}\n`) }
    try {
      let ok
      if (batch > 1) {
        const r = await s3.send(new DeleteObjectsCommand({ Bucket: bucket, Delete: { Objects: keys.map((Key) => ({ Key })) } }))
        ok = (r.Deleted ?? []).map((d) => d.Key)
        failed += keys.length - ok.length
      } else { await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: keys[0] })); ok = keys }
      const ts = Date.now()
      if (ok.length) appendFileSync(file, ok.map((k) => `${ts} ${k}`).join("\n") + "\n")
      acked += ok.length; tLast = ts
    } catch { failed += keys.length; await sleep(300) }
  } }
  await Promise.all(Array.from({ length: CONC }, worker))
  const ms = tLast ? tLast - t0 : null
  console.log(JSON.stringify({ acked, failed, elapsedMs: ms, objPerSec: ms > 0 ? Math.round((acked * 1000) / ms) : null }))
} else if (cmd === "verify") {
  const [file, cutS] = rest, cut = Number(cutS)
  const lines = existsSync(file) ? readFileSync(file, "utf8").split("\n").filter(Boolean).map((l) => l.split(" ")) : []
  const acked = new Set(lines.filter(([ts]) => Number(ts) < cut).map(([, k]) => k))
  const late = new Set(lines.filter(([ts]) => Number(ts) >= cut).map(([, k]) => k))
  const sent = new Set(existsSync(file + ".sent") ? readFileSync(file + ".sent", "utf8").split("\n").filter(Boolean) : [])
  const c = { checked: to - from, ackedBeforeCut: acked.size, ackedAfterCut: late.size, deletedOk: 0, reappeared: 0,
    aliveOk: 0, lost: 0, corrupt: 0, inflightGone: 0, inflightAlive: 0, lateAlive: 0, lateGone: 0, errors: 0 }
  await pool(CONC, async (i) => {
    const k = key(i)
    let body
    try { const r = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: k })); body = Buffer.from(await r.Body.transformToByteArray()) }
    catch (e) { if (status(e) === 404) body = null; else { c.errors++; return } }
    if (body && !body.equals(content(k))) c.corrupt++
    if (acked.has(k)) body ? c.reappeared++ : c.deletedOk++
    else if (!sent.has(k)) body ? c.aliveOk++ : c.lost++
    else { body ? c.inflightAlive++ : c.inflightGone++; if (late.has(k)) body ? c.lateAlive++ : c.lateGone++ }
  })
  console.log(JSON.stringify(c))
} else if (cmd === "rad") {
  const c = { rad: to - from, deleted: 0, listedAfterDelete: 0, headAfterDelete: 0, errors: 0 }
  await pool(CONC, async (i) => {
    const k = key(i)
    try {
      await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: k })); c.deleted++
      const l = await s3.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: k, MaxKeys: 10 }))
      if ((l.Contents ?? []).some((o) => o.Key === k)) c.listedAfterDelete++
      try { await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: k })); c.headAfterDelete++ }
      catch (e) { if (status(e) !== 404) c.errors++ }
    } catch { c.errors++ }
  })
  console.log(JSON.stringify(c))
} else if (cmd === "summary") {
  const [v1, v2, t1, t2, radS, replays, mode, batchS, roundsS] = process.argv.slice(3)
  const read = (f) => readFileSync(f, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l))
  const r1 = read(v1), r2 = read(v2), rad = JSON.parse(radS)
  const s = r1.reduce((a, r) => { for (const [k, v] of Object.entries(r)) a[k] = (a[k] ?? 0) + v; return a }, {})
  const sameAnswers = JSON.stringify(r1) === JSON.stringify(r2)
  const radBad = (rad.listedAfterDelete ?? 0) + (rad.headAfterDelete ?? 0) + (rad.errors ?? 0)
  console.log(JSON.stringify({ mode, batch: Number(batchS), rounds: Number(roundsS), ackedBeforeCut: s.ackedBeforeCut,
    deletedOk: s.deletedOk, reappeared: s.reappeared, lost: s.lost, corrupt: s.corrupt,
    inflightAtCut: s.inflightAlive + s.inflightGone, inflightGone: s.inflightGone, errors: s.errors,
    secondStartSameAnswers: sameAnswers, secondStartSameTree: t1 === t2, readAfterDelete: rad,
    replayWarnings: Number(replays),
    pass: s.reappeared === 0 && s.lost === 0 && s.corrupt === 0 && s.errors === 0 && sameAnswers && t1 === t2 && radBad === 0 }))
} else {
  console.error("usage: see the header of s3load.mjs"); process.exit(2)
}
