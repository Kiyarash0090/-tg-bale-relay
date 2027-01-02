// tg-bale-relay Worker (second Cloudflare account): Telegram user-account
// channel monitoring via MTProto + forwarding to Bale, controlled entirely
// from the Bale bot by the single admin. Plus a two-way group relay
// (Bale group <-> Telegram group) through a SEPARATE Telegram bot
// (TG_BOT_TOKEN secret, inert until set); the user session is never
// used for group relay.
//
// Free-plan shape: one Durable Object (SQLite) holds all state/settings/
// queue/temp chunks; cron + DO alarm drive bounded steps (one
// getDifference, a time-boxed burst of parallel 1MB download chunks
// over reusable MTProto connections, or a burst of Bale part uploads).
// Reconnecting per chunk cost ~0.55s/chunk (~0.9MB/s ceiling); a pool
// of 8 persistent connections removes that fixed cost. Large files are
// chunk-downloaded, stored-zipped and split into 15MB parts.

import { invoke, MtConnection, parseSession, wrapInitConnection } from "./mtproto.js";
import {
  b64, unb64, encodeGetState, encodeGetDifference, encodeGetChannelDifference,
  encodeExportAuthorization, encodeImportAuthorization, encodeGetFile,
  encodeGetChannelMessages, encodeGetChannelHistory, parseChannelHistory,
  encodeReadHistory, parseBool,
  encodeGetDialogs, parseDialogsPage, parseDialogsHeads,
  parseDifference, parseChannelDifference,
  parseGetState, parseExportedAuthorization, parseUploadFile, parseChannelMessages,
  encodeResolveUsername, parseResolvedPeer,
  encodeContactsSearch, parseContactsFound,
  encodeJoinChannel, encodeImportChatInvite, encodeGetHistory,
  encodeSendMessageSelf, encodeSendMediaSelf,
  encodeUploadSaveFilePart, encodeUploadSaveBigFilePart,
  encodeGetMessages, parseUpdates, encodeGetChannels, parseChats,
  buildInputMediaUploadedDocument, buildInputMediaUploadedPhoto,
  buildDocumentAttributeVideo, buildDocumentAttributeAudio,
  buildDocumentAttributeImageSize,
} from "./tl.js";
import { createAuthKey } from "./authkey.js";
import {
  pairRoute, findRouteByTg, findRouteByBale, routeLabel, isBotAuthored,
  commandOf, isGroupChat, composeRelayBody, pickBotMedia, classifyTgError,
  isTooBigForBotApi, BALE_UPLOAD_SAFE_BYTES, RELAY_ALBUM_DELAY_MS,
  pickBotSpecial, specialPayload, specialFallbackText,
  parseTelegramPostLink, renderTemplate, idReplyText, relaySendAttempts,
  DEFAULT_HEADER_TEMPLATE, DEFAULT_FORWARD_TEMPLATE,
} from "./relay.js";
import {
  parseAddChannelInput, validateDirectUrl, directFileMeta,
  summaryText, replyLinkLine, fmtSize,
} from "./features.js";


// Fetch with a timeout whose timer is CANCELLED when the response
// arrives. AbortSignal.timeout leaves its internal timer pending
// for the full limit even after a fast response, and a pending
// setTimeout blocks Durable Object hibernation -- so every Bale/TG
// fetch billed up to 60s of idle duration and, with a 10s alarm
// chain, the object effectively never slept (exact CF duration
// ~150 GB-s/h idle, ~340 busy, vs ~20-30 for the checks alone).
// Owning the AbortController lets us clearTimeout in finally.
// The timer covers time-to-response; body streaming afterwards is
// real pending I/O and legitimately keeps the object awake.
export async function fetchWithTimeout(url, init = {}, timeoutMs = 60_000) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), timeoutMs);
  try {
    return await fetch(url, { ...init, signal: ctl.signal });
  } finally { clearTimeout(timer); }
}

const BALE_API = "https://tapi.bale.ai";
const TG_API = "https://api.telegram.org";
// Telegram user ids allowed to command the relay bot, from the
// TG_ADMIN_IDS var (comma-separated). Silent to everyone else.
const TG_ADMIN_IDS_DEFAULT = [];
const ROUTE_COMMANDS = ["/link", "/on", "/off", "/unlink"];
const CHUNK = 1024 * 1024; // MTProto download chunk (getFile max, % 1024 == 0)
const DOWNLOAD_BURST_MS = 9_000; // parallel batches per alarm tick (<10s monitor cadence)
const ALBUM_WAIT_MS = 2_500; // album grouping wait after last item
const ALBUM_WAIT_MAX_MS = 6_000; // hard cap from first item (no reset creep)
const CAPTION_HOLD_MS = 7_000; // captionless media: wait for late caption edit
const DOWNLOAD_PARALLEL = 1; // sequential reused connection: 4.38MB/s measured;
// 8 parallel getFile RPCs immediately trigger FLOOD_WAIT_1
const UPLOAD_BURST_MS = 9_000; // Bale parts back-to-back per alarm tick
const JOB_ALARM_MS = 100; // next job step wake-up (was 1000)
const ROW_NEW = 4 * 1024 * 1024; // new jobs: 4MB rows, buffered (quarter chunk writes)
const DOWNLOAD_FLUSH_BYTES = 8 * 1024 * 1024; // persist progress every 8MB
const QUOTA_DAILY_WRITES = 100_000; // DO free-tier rows written / account / day
const QUOTA_PERSIST_EVERY_WRITES = 100; // batched counter flush threshold
const QUOTA_PERSIST_INTERVAL_MS = 5 * 60_000; // ...or at least this often
// Free-plan daily limits shown in /status + Bale status menu. All
// counters are internal and piggyback on the existing quota-record
// flush: showing limits adds no DO writes of its own. Exact
// account-wide numbers come from Cloudflare GraphQL Analytics, but
// ONLY when the admin presses the Bale status button (one outbound
// subrequest, 5-min in-memory cache, scoped Analytics-Read token).
const LIMIT_DEFS = {
  workerRequests: 100_000, doRequests: 100_000, doDurationGbS: 13_000,
  rowsWritten: QUOTA_DAILY_WRITES, rowsRead: 5_000_000,
  storedBytes: 5 * 1024 * 1024 * 1024, observabilityEvents: 200_000,
};
const LIMIT_RESET = "00:00 UTC (03:30 Asia/Tehran)";
export function emptyMetrics() {
  return { workerRequests: 0, doRequests: 0, doAlarms: 0, rowsRead: 0,
    logEvents: 0, durationMs: 0 };
}
export function mergeMetrics(base, delta) {
  const out = emptyMetrics();
  for (const k of Object.keys(out)) {
    out[k] = Math.max(0, (base && base[k]) || 0) + Math.max(0, (delta && delta[k]) || 0);
  }
  return out;
}
export function maxMetrics(a, b) {
  const out = emptyMetrics();
  for (const k of Object.keys(out)) out[k] = Math.max((a && a[k]) || 0, (b && b[k]) || 0);
  return out;
}
const pctOf = (used, limit) => limit ? Math.round(used / limit * 1000) / 10 : 0;
export function buildLimits({ writes = 0, metrics = {}, storedBytes = null,
    exact = null } = {}) {
  const m = { ...emptyMetrics(), ...metrics };
  const entry = (key, used, kind, note, extra = {}) => ({
    used: Math.round(used), limit: LIMIT_DEFS[key],
    percent: pctOf(used, LIMIT_DEFS[key]),
    resetsAt: LIMIT_RESET, kind, note, ...extra,
  });
  const ex = exact || {};
  const pick = (key, internalUsed, internalKind, note) =>
    typeof ex[key] === "number"
      ? entry(key, ex[key], "cloudflare-exact",
          "Cloudflare GraphQL Analytics, account-wide, fetched on Bale status press; may lag a few minutes")
      : entry(key, internalUsed, internalKind, note);
  return {
    source: exact ? "cloudflare-exact+internal" : "internal",
    fetchedAt: exact ? exact.fetchedAt : null,
    workerRequests: pick("workerRequests", m.workerRequests, "estimate",
      "this Worker only, routed requests counted in DO; Cloudflare counts account-wide incl. other Workers"),
    doRequests: pick("doRequests", m.doRequests, "estimate",
      "this DO fetch+alarm invocations; Cloudflare counts account-wide",
      { alarms: m.doAlarms }),
    doDurationGbS: pick("doDurationGbS", m.durationMs / 1000 * 0.125, "estimate",
      "DO wall time x 0.125GB; Cloudflare exact only via Analytics/dashboard"),
    rowsWritten: pick("rowsWritten", writes, "exact-internal",
      "internal exact count for this DO; Cloudflare counts account-wide"),
    rowsRead: pick("rowsRead", m.rowsRead, "estimate",
      "SQL rows returned + KV get/list counted in DO; index scans may read more"),
    storedBytes: typeof ex.storedBytes === "number"
      ? entry("storedBytes", ex.storedBytes, "cloudflare-exact",
          "Cloudflare GraphQL Analytics account-wide total, not daily",
          { resetsAt: null })
      : entry("storedBytes", storedBytes || 0, "estimate",
          "this DO contents estimate (chunks+seen+KV JSON); total, not daily",
          { resetsAt: null }),
    observabilityEvents: pick("observabilityEvents",
      m.logEvents + m.doRequests + m.workerRequests, "estimate",
      "console log lines + invocations; no GraphQL dataset, Cloudflare exact only in dashboard"),
    cpu: { kind: "note", limit: null, used: null, percent: null,
      resetsAt: null,
      note: "no daily CPU quota on free plan; per-invocation CPU limit applies (Error 1101 when exceeded)" },
  };
}
// Count console lines for the observability estimate. Wrapping once
// at module load; the DO drains the delta into its metrics on flush.
let pendingLogEvents = 0;
let appLogsEnabled = true; // Bale panel toggle; default on
export function setAppLogsEnabled(on) { appLogsEnabled = on !== false; }
for (const level of ["log", "error", "warn"]) {
  const orig = console[level].bind(console);
  console[level] = (...args) => {
    if (!appLogsEnabled) return; // toggle off: zero app console logs
    pendingLogEvents++; orig(...args);
  };
}
const PART = 15 * 1024 * 1024; // Bale upload part size
// Owner-approval summaries (multipart ask / summary+button / direct
// link) live for 24h from creation. Unapproved posts are deleted
// with their summary message; they never download or send.
export const PENDING_APPROVAL_TTL_MS = 24 * 3600_000;
const LEGACY_PENDING_TTL_MS = 48 * 3600_000;
const QUOTA_PENDING_TTL_MS = 72 * 3600_000;
export function pendingApprovalCreatedAt(job) {
  if (!job) return null;
  if (Number.isFinite(job.pendingCreatedAt) && job.pendingCreatedAt > 0) {
    return job.pendingCreatedAt;
  }
  // Existing records predate pendingCreatedAt: their expiry was
  // stamped 48h after creation (72h for quota-pending), so creation
  // is recoverable exactly enough to apply the new 24h rule.
  if (Number.isFinite(job.pendingExpiresAt) && job.pendingExpiresAt > 0) {
    return job.pendingExpiresAt
      - (job.quotaPending ? QUOTA_PENDING_TTL_MS : LEGACY_PENDING_TTL_MS);
  }
  return null;
}
export function isPendingApprovalJob(job) {
  if (!job || job.stage !== "pending" || job.pendingClicked) return false;
  if (typeof job.pendingApproval === "boolean") return job.pendingApproval;
  // Legacy quota-pending records do not say whether a summary/button
  // approval was required; only multipart/direct-link ones certainly
  // were. Pure quota deferrals keep their auto-resume behavior.
  return !job.quotaPending || !!job.multipartAsk || !!job.directLink;
}
export function pendingApprovalExpiresAt(job) {
  if (!isPendingApprovalJob(job)) return null;
  const createdAt = pendingApprovalCreatedAt(job);
  return createdAt === null ? null : createdAt + PENDING_APPROVAL_TTL_MS;
}
export function isPendingApprovalExpired(job, now = Date.now()) {
  const expiresAt = pendingApprovalExpiresAt(job);
  return expiresAt !== null && now >= expiresAt;
}
export function stampPending(job, now = Date.now(), approval = true) {
  job.pendingApproval = !!approval;
  job.pendingCreatedAt = now;
  job.pendingExpiresAt = now
    + (approval ? PENDING_APPROVAL_TTL_MS : QUOTA_PENDING_TTL_MS);
  job.readyAt = job.pendingExpiresAt;
  return job;
}
// EVERY zip this program sends is password-protected (traditional
// ZipCrypto, ZArchiver/RAR/7-Zip compatible); the password rides in
// every part caption. docFallback level 8 = password zip (the first
// and only zip packaging), 9 = same bytes, .txt outer names, used
// only if Bale still permission_denies the password zip itself.
const ZIP_PASSWORD = "1234";
const ZIP_PASSWORD_FB = 8;
const ZIP_PASSWORD_TXT_FB = 9;
const ZIP_PASSWORD_CAPTION = `🔐 رمز زیپ: ${ZIP_PASSWORD}`;
// Current packaging invariant: zip jobs are fb8 (password zip) or
// fb9 (.txt outer names); direct jobs carry no fallback level.
// Anything else is a pre-password-zip job: old posts are not kept
// compatible, they are discarded cleanly instead of crashing or
// resending a partial plain set.
export function isLegacyPackagingJob(job) {
  if (!job || job.kind) return false;
  const fb = job.docFallback || 0;
  return (fb > 0 && fb < ZIP_PASSWORD_FB)
    || (job.mode === "zip" && fb < ZIP_PASSWORD_FB)
    || (job.mode === "zip" && job.stage === "stream" && !job.zipStream)
    || !!job.resumePartIdx || !!job.partSize || !!job.deflated;
}
const PAGE = 8;
const MONITOR_FAST_MS = 10_000; // near-realtime: monitoring on + >=1 locked
const MONITOR_SLOW_MS = 55_000; // quota-saving fallback otherwise
const CAP_CHOICES = [20, 50, 100, 200, 500, 1024, 2048];
const DEFAULT_CAP_MB = 100;
const MAX_CAP_MB = 2048; // 2GB button/manual post-link ceiling
export function capLabel(capMB) {
  const cap = Number(capMB) || DEFAULT_CAP_MB;
  if (cap === 1024) return "1GB";
  if (cap === 2048) return "2GB";
  return `${cap}MB`;
}
const BALE_BACKOFF_MS = [30_000, 60_000, 120_000, 300_000, 600_000];
const BALE_PERMANENT_MAX_ATTEMPTS = 3;
const QUOTA_RESCUE_LARGE_BYTES = 19_000_000; // >70%: defer above Bale cap size
const QUOTA_RESCUE_SMALL_BYTES = 5 * 1024 * 1024; // >90%: only <=5MB media now
const FANOUT_BATCH = 10; // recipient copy wave size (per-item copyMessage)
const FANOUT_PARALLEL = 3; // recipients copied concurrently
const SWEEP_PARALLEL = 6; // one wave per sweep batch (~6 locked/10), flood-guarded
// DO duration is billed for wall-clock time while the object is awake
// OR idle-but-unable-to-hibernate. An OPEN OUTBOUND WebSocket blocks
// hibernation, so a monitor connection held between 10s checks bills
// 0.125 GB-s every second around the clock (~10,800 GB-s/day, 83% of
// the free cap) even though each check runs <1s. Measured live:
// 2,110 GB-s in ~4.5h = continuous awake. Therefore the monitor
// connection is closed at the end of every tick and reopened on the
// next check; the ~0.3-0.5s reconnect inside the tick is far cheaper
// than billing the 9 idle seconds between checks. Same for the
// download pool when the next wake is not imminent.
const MONITOR_CONN_MAX_AGE_MS = 90_000; // within-tick reuse safety age
const BALE_POLL_SLOW_MS = 300_000; // webhook healthy: poll every 5 min
const BALE_POLL_FAST_WINDOW_MS = 600_000; // poll found updates: stay fast 10m
const SETTINGS_FLUSH_MS = 90_000;
const MT_STATE_FLUSH_MS = 300_000;
const READ_PENDING_FLUSH_MS = 120_000;
const READ_MARK_COALESCE_MS = 120_000;
const CACHE_FLUSH_MS = 120_000;
const CACHED_KV_KEYS = new Set(["pending-channel-diff",
  "pending-history-recovery", "bale-down-until", "quota-rescue",
  "channels-refresh", "channels-refresh-result", "bale-recipients",
  "group-routes", "template-settings", "bale-update-offset"]);
// Conditional Bale polling: normally one getUpdates per 5 min (webhook
// is primary). If a poll actually finds updates the webhook missed,
// fast polling resumes for a window; a fresh webhook delivery proves
// the webhook healthy again and returns polling to slow.
export function balePollIntervalMs(now, fastUntil, gapMs) {
  return now < (fastUntil || 0) ? (gapMs || 2_000) : BALE_POLL_SLOW_MS;
}
const PART_UPLOAD_STAGGER_MS = 2_500; // 2nd parallel part starts later
const DELETE_PARALLEL = 5; // concurrent deleteMessage calls
// Run fn over items with a concurrency cap; failures are isolated
// per item and returned as settled results in input order.
export async function mapParallel(items, cap, fn) {
  const out = new Array(items.length);
  let next = 0;
  const workers = Array.from(
    { length: Math.max(1, Math.min(cap, items.length)) },
    async () => {
      for (;;) {
        const i = next++;
        if (i >= items.length) return;
        try { out[i] = { status: "fulfilled", value: await fn(items[i], i) }; }
        catch (reason) { out[i] = { status: "rejected", reason }; }
      }
    });
  await Promise.all(workers);
  return out;
}
// Upload two parts concurrently, but start the second only after a
// stagger (its download/materialize may run during the stagger via
// waitStagger), so Bale usually records part N before part N+1 while
// their network waits still overlap. Both outcomes are always
// awaited and returned in part order, even if one fails.
export async function runStaggeredPair(firstFn, secondFn,
    staggerMs = PART_UPLOAD_STAGGER_MS,
    sleep = (ms) => new Promise((r) => setTimeout(r, ms))) {
  const startedAt = Date.now();
  const waitStagger = async () => {
    const remain = staggerMs - (Date.now() - startedAt);
    if (remain > 0) await sleep(remain);
  };
  const first = Promise.resolve().then(firstFn);
  const second = Promise.resolve().then(() => secondFn(waitStagger));
  const [a, b] = await Promise.allSettled([first, second]);
  return [a, b];
}
const ALBUM_MEMORY_CAP = BALE_UPLOAD_SAFE_BYTES; // never hold >19MB album in RAM
export function concatBytes(parts) {
  if (!parts.length) return new Uint8Array(0);
  if (parts.length === 1) return parts[0]; // no copy for single segment
  const total = parts.reduce((a, x) => a + x.length, 0);
  const out = new Uint8Array(total);
  let off = 0;
  for (const part of parts) { out.set(part, off); off += part.length; }
  return out;
}
// Zip uploads get a neutral random filename (never the original
// title/filename); generated once per job and persisted on it so all
// parts share one base name. Inner filenames stay unchanged.
export function randomZipBase() {
  const bytes = new Uint8Array(8);
  crypto.getRandomValues(bytes);
  return "file_" + [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
}
export function faNum(n) {
  return String(n).replace(/[0-9]/g, (d) => "۰۱۲۳۴۵۶۷۸۹"[Number(d)]);
}
export function zipPartLine(partIdx, partCount) {
  return `📦 بخش ${faNum(partIdx + 1)} از ${faNum(partCount)}`;
}
// Spanned (multi-disk) ZIP delivery: data disks are named
// file_<random>.z01/.z02/... and ONE small final disk
// file_<random>.zip carries only the central directory + EOCD, so
// opening that small .zip in ZArchiver/RAR/7-Zip joins and extracts
// every part from the same folder. partCount here counts ALL upload
// steps (data disks + final disk); captions number only data disks.
export function spannedFinalLine(dataCount) {
  return `📦 برای استخراج این فایل را باز کنید (${faNum(dataCount)} بخش)`;
}
export function zipUploadName(base, idx, partCount, fb = 0, spanned = false) {
  const txtOuter = fb === ZIP_PASSWORD_TXT_FB;
  const partTag = `part${String(idx + 1).padStart(3, "0")}`;
  if (spanned && partCount > 1) {
    if (idx >= partCount - 1) {
      return txtOuter ? `${base}.zip.txt` : `${base}.zip`;
    }
    const zTag = `z${String(idx + 1).padStart(2, "0")}`;
    return txtOuter ? `${base}.${zTag}.txt` : `${base}.${zTag}`;
  }
  const ext = txtOuter ? "txt" : "zip";
  return partCount > 1 ? `${base}.${partTag}.${ext}` : `${base}.${ext}`;
}
// Split direct-file parts share one persisted random prefix per file
// (e.g. file_<random>.mp4.part001), never the original filename.
// Estimated Bale part count for a prepared job: zip splits the whole
// archive, direct splits each oversize file. Albums of single-part
// files are not "multi-part" and never trigger the ask-first flow.
export function multipartPartCount(job, zipTotal = null) {
  const files = (job && job.files) || [];
  if (!files.length) return 1;
  if (job.mode === "zip") {
    const total = zipTotal !== null ? zipTotal
      : files.reduce((a, f) => a + (f.size || 0), 0);
    return Math.max(1, Math.ceil(total / PART));
  }
  let parts = 0;
  for (const f of files) {
    if ((f.size || 0) > PART) parts += Math.ceil(f.size / PART);
  }
  return Math.max(1, parts);
}
export function splitPartPrefix(file) {
  if (file.splitPrefix) return file.splitPrefix;
  const m = /\.([A-Za-z0-9]{1,10})$/.exec(file.fileName || "");
  file.splitPrefix = randomZipBase() + (m ? `.${m[1].toLowerCase()}` : "");
  return file.splitPrefix;
}
export function splitPartName(file, partIdx, partCount) {
  if (partCount <= 1) return file.fileName;
  const partTag = `part${String(partIdx + 1).padStart(3, "0")}`;
  return `${splitPartPrefix(file)}.${partTag}`;
}
export function quotaRescueLevel(count, limit = QUOTA_DAILY_WRITES) {
  const pct = limit ? count / limit * 100 : 0;
  return pct >= 90 ? 2 : pct >= 70 ? 1 : 0;
}
export function sweepBatchSize(lockedCount, idleMs, rescueLevel = 0) {
  if (!lockedCount) return 0;
  const full = Math.max(3, Math.ceil(lockedCount / 10));
  if (rescueLevel >= 2) return 1;
  if (rescueLevel === 1 || idleMs > 3600_000) return 1;
  if (idleMs > 600_000) return Math.max(1, Math.ceil(full / 3));
  return Math.min(full, lockedCount);
}
export function jobEstimatedBytes(job) {
  if (!job) return 0;
  if (job.totalSize) return job.totalSize;
  const fromFiles = (job.files || []).reduce((a, f) => a + (f.size || 0), 0);
  if (fromFiles) return fromFiles;
  return (job.messages || []).reduce((a, m) =>
    a + ((m.media && (m.media.size || (m.media.attached && m.media.attached.size))) || 0), 0);
}
export function quotaAllowsJob(job, level) {
  if (!level || !job) return true;
  // Recipient copies defer FIRST in rescue (>70%): owner delivery and
  // monitoring keep going; copies resume after the daily reset.
  if (job.kind === "fanout") return false;
  if (job.stage === "pending") return true;
  if ((job.sentIds || []).length || (job.partIdx || 0) > 0) return true; // finish started post
  const bytes = jobEstimatedBytes(job);
  if (!bytes) return true; // text/special/unknown prepare (prepare re-checks)
  if (level === 1) return bytes <= QUOTA_RESCUE_LARGE_BYTES;
  return bytes <= QUOTA_RESCUE_SMALL_BYTES;
}
// Fan-out is the lowest queue priority: owner posts, relay and
// monitoring always run before recipient copies.
export function isSmallDocAlbumJob(job) {
  if (!job) return false;
  const grouped = job.isDocAlbum
    || (job.messages || []).filter((m) => m.groupedId).length > 1;
  return !!grouped && jobEstimatedBytes(job) <= BALE_UPLOAD_SAFE_BYTES;
}
export function jobRank(job) {
  if (job.kind === "fanout") return 4;
  if (job.stage === "prepare") return 0;
  if (job.mode === "text"
      || (job.kind === "group-relay" && !(job.files || []).length)) return 1;
  // Small document album: immediate priority, never behind a large
  // transfer or ordinary small posts.
  if (isSmallDocAlbumJob(job)) return 1;
  // Small posts (incl. a small document-album zip) jump ahead of a
  // large file transfer instead of waiting behind it.
  return jobEstimatedBytes(job) > PART ? 3 : 2;
}
// Grouped document album: files go individually and consecutively
// from the start (never zipped just for being an album).
export function isDocumentAlbumFiles(files) {
  return Array.isArray(files) && files.length > 1
    && !isAlbumFiles(files)
    && !files.some((f) => f.sticker);
}
// Per-recipient fan-out state lives inside the ONE aggregate job.
export function normalizeFanoutRecipients(job) {
  return job.fanoutRecipients || [];
}
export function albumResultShape(result) {
  const items = Array.isArray(result) ? result
    : (result && Array.isArray(result.messages) ? result.messages : []);
  return items.map((it) => Object.keys(it || {}).sort().join("+")).join(" | ");
}
export function fanoutAlbumChunks(album) {
  const chunks = [];
  const media = (album && album.media) || [];
  for (let i = 0; i < media.length; i += 10) {
    chunks.push(media.slice(i, i + 10).map((m, j) => ({
      type: m.type, media: m.fileId,
      ...(i === 0 && j === 0 && album.caption
        ? { caption: album.caption } : {}),
    })));
  }
  return chunks;
}
// Multipart album groups for recipient fan-out: at most 10 items and
// at most `cap` total bytes per sendMediaGroup request (Bale's 20MB
// bot cap, with the existing 19MB safety margin). Returns arrays of
// file indexes. A single item larger than the cap cannot ride in an
// album upload at all, so the whole grouping is null and the caller
// falls back to per-item copies of the owner's messages.
export function fanoutAlbumGroups(files, cap = ALBUM_MEMORY_CAP) {
  const groups = [];
  let group = [];
  let bytes = 0;
  for (let i = 0; i < (files || []).length; i++) {
    const size = files[i].size || 0;
    if (size > cap) return null;
    if (group.length && (group.length >= 10 || bytes + size > cap)) {
      groups.push(group);
      group = [];
      bytes = 0;
    }
    group.push(i);
    bytes += size;
  }
  if (group.length) groups.push(group);
  return groups;
}
// Album-eligible post: >1 photo/video items, each within Bale's
// upload cap. Total may exceed the cap: owner upload slices it
// into sendMediaGroup groups (fanoutAlbumGroups), never singles.
export function isAlbumFiles(files) {
  return Array.isArray(files) && files.length > 1
    && files.every((f) => !f.sticker && !f.voice && !f.round
      && (f.kind === "photo" || f.kind === "video" || f.isVideo)
      && (f.size || 0) <= BALE_UPLOAD_SAFE_BYTES);
}
// Extensions that always go to Bale as password ZIP (spanned
// .z01+small .zip when multipart), whatever the channel zip toggle
// says. Configured in the Bale bot; default preserves the historic
// behaviour (APK always zipped). An explicitly saved empty list
// means "nothing forced" and is respected.
export const DEFAULT_COMPRESS_EXTS = ["apk"];
export const MAX_COMPRESS_EXTS = 50;
export function normalizeCompressExt(input) {
  const ext = String(input || "").trim().toLowerCase().replace(/^\.+/, "");
  return /^[a-z0-9]+(?:[._-][a-z0-9]+)*$/.test(ext) && ext.length <= 20
    ? ext : null;
}
export function compressExts(settings) {
  const raw = settings && settings.compressExts;
  if (!Array.isArray(raw)) return [...DEFAULT_COMPRESS_EXTS];
  return [...new Set(raw.map(normalizeCompressExt).filter(Boolean))]
    .slice(0, MAX_COMPRESS_EXTS);
}
// Native photo/sticker/voice/video-note media is never forced into
// ZIP by extension; a document (incl. a video/audio document) whose
// filename ends with a configured extension is.
export function fileForcesZip(file, exts) {
  if (!file || file.sticker || file.voice || file.round) return false;
  if (file.kind === "photo" || file.kind === "sticker") return false;
  const name = String(file.fileName || file.filename || "").toLowerCase();
  if (!name) return false;
  return (exts || []).some((ext) => name.endsWith(`.${ext}`));
}
export function filesForceZip(files, exts) {
  return (files || []).some((f) => fileForcesZip(f, exts));
}

// ---------- CRC32 (for stored ZIP) ----------
// Slicing-by-8: eight tables process 8 bytes per step instead of
// one; output is byte-identical to the classic byte-at-a-time CRC32.
const CRC_TABLE = new Uint32Array(256);
for (let n = 0; n < 256; n++) {
  let c = n;
  for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
  CRC_TABLE[n] = c;
}
const CRC_TABLES = [CRC_TABLE];
for (let k = 1; k < 8; k++) {
  const prev = CRC_TABLES[k - 1];
  const table = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    table[n] = (prev[n] >>> 8) ^ CRC_TABLE[prev[n] & 0xff];
  }
  CRC_TABLES.push(table);
}
export function crcUpdate(crc, data) {
  let c = crc ^ 0xffffffff;
  const len = data.length;
  let i = 0;
  const [t0, t1, t2, t3, t4, t5, t6, t7] = CRC_TABLES;
  for (; i + 8 <= len; i += 8) {
    const lo = (c ^ (data[i] | (data[i + 1] << 8)
      | (data[i + 2] << 16) | (data[i + 3] << 24))) >>> 0;
    const hi = (data[i + 4] | (data[i + 5] << 8)
      | (data[i + 6] << 16) | (data[i + 7] << 24)) >>> 0;
    c = (t7[lo & 0xff] ^ t6[(lo >>> 8) & 0xff]
      ^ t5[(lo >>> 16) & 0xff] ^ t4[lo >>> 24]
      ^ t3[hi & 0xff] ^ t2[(hi >>> 8) & 0xff]
      ^ t1[(hi >>> 16) & 0xff] ^ t0[hi >>> 24]) >>> 0;
  }
  for (; i < len; i++) c = t0[(c ^ data[i]) & 0xff] ^ (c >>> 8);
  return (c ^ 0xffffffff) >>> 0;
}
export function crcUpdatePieces(crc, pieces) {
  let out = crc;
  for (const piece of pieces) out = crcUpdate(out, piece);
  return out;
}

const esc = (s) => String(s ?? "").replace(/[<>&]/g, (c) => ({ "<": "&lt;", ">": "&gt;", "&": "&amp;" }[c]));
// Bale does not render parse_mode=HTML: it shows the markup literally,
// which breaks links like t.me/proxy?...&amp;port=... . Every Bale-bound
// text/caption is flattened to plain text at the bale() boundary:
// tags stripped first (escaped user text like &lt;b&gt; survives),
// entities unescaped last (&amp; -> & restores proxy links).
const htmlToPlain = (s) => String(s ?? "")
  .replace(/<br\s*\/?>/gi, "\n")
  .replace(/<[^>]+>/g, "")
  .replace(/&lt;/g, "<").replace(/&gt;/g, ">")
  .replace(/&quot;/g, '"').replace(/&#0?39;/g, "'")
  .replace(/&amp;/g, "&");
const trunc = (s, n) => (s && s.length > n ? s.slice(0, n - 1) + "…" : s || "");
const fmtMB = (bytes) => `${(bytes / 1048576).toFixed(bytes >= 10485760 ? 0 : 1)}MB`;
async function sha256Hex(text) {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, "0")).join("");
}


// ---------- caption hyperlink expansion ----------
// Telegram textUrl entities hide the URL behind link text; Bale captions
// show it expanded on its own line: 🔗 <link text> (<url>). Offsets are
// UTF-16 code units = JS string indexes, so slicing is emoji-safe.
export function expandEntities(text, entities) {
  const src = String(text || "");
  const links = (entities || [])
    .filter((e) => e && e.kind === "textUrl" && e.url
      && Number.isInteger(e.offset) && Number.isInteger(e.length)
      && e.offset >= 0 && e.length > 0 && e.offset + e.length <= src.length)
    .sort((a, b) => a.offset - b.offset || b.length - a.length);
  if (!links.length) return src;
  let out = "";
  let pos = 0;
  for (const e of links) {
    if (e.offset < pos) continue; // overlapping entity: first one wins
    const label = src.slice(e.offset, e.offset + e.length).trim();
    const url = String(e.url).trim();
    out += src.slice(pos, e.offset);
    if (!label || label === url || label.includes(url)) {
      out += label || url; // already visible: do not duplicate
    } else {
      // Put the expanded link on its own line unless it already is.
      out = out.replace(/[ \t]+$/, "");
      const before = out.length && !out.endsWith("\n") ? "\n" : "";
      out += `${before}🔗 ${label} (${url})`;
    }
    pos = e.offset + e.length;
  }
  out += src.slice(pos);
  return out.replace(/\n{3,}/g, "\n\n");
}
export function expandedText(msg) {
  return expandEntities(msg && msg.text, msg && msg.entities);
}
// Late caption: channels sometimes post media captionless and add the
// caption via edit 4-5s later. Fresh captionless media is held ~7s
// from post time, then messages are re-fetched before prepare/send.
export function isCaptionlessMedia(messages) {
  const list = messages || [];
  return list.some((m) => m && m.media)
    && !list.some((m) => expandedText(m).trim());
}
export function captionHoldUntil(messages, now = Date.now()) {
  if (!isCaptionlessMedia(messages)) return 0;
  const newest = Math.max(0, ...(messages || []).map((m) => (m.date || 0) * 1000));
  const until = (newest || now) + CAPTION_HOLD_MS;
  return until > now ? until : 0;
}
export function captionFromMessages(messages) {
  let caption = "";
  for (const msg of messages || []) {
    const text = expandedText(msg);
    if (text && !caption) caption = text;
    else if (text && text !== caption
        && !caption.split("\n").includes(text)) caption += `\n${text}`;
  }
  return caption;
}

// ---------- Bale error classification ----------
// Transient = Bale/network trouble that can heal: the job must stay in
// queue indefinitely. Permanent = payload/account problem that retrying
// will never fix: bounded attempts, then park with a record.
export function classifyBaleError(err) {
  const status = err && err.baleStatus;
  const desc = String((err && err.message) || err || "").toLowerCase();
  if (err && err.baleMethod) {
    // Unsupported method (live 2026-12-31: Bale sendPoll answered
    // "Not Implemented (Coming soon...)"): retrying can never heal
    // it, so it must NOT be treated as a Bale outage (that blocked
    // the whole queue behind a false "Bale unavailable" warning).
    // Permanent lets special-message paths fall back to text at once.
    if (status === 501
        || /not implemented|coming soon|handler not found|method not (found|supported)|unsupported method|unknown method/.test(desc)) {
      return "permanent";
    }
    if (status === 429 || status === 408 || (status >= 500 && status <= 599)) return "transient";
    if (/too many requests|retry after|timeout|timed out|temporarily|service unavailable|bad gateway|gateway timeout|internal server error|no message_id/.test(desc)) return "transient";
    if (status >= 400 && status < 500) return "permanent";
    if (!status) return "transient"; // fetch itself failed: network/DNS/TLS
    return "transient";
  }
  return null; // not a Bale error
}
export function baleBackoffMs(attempt) {
  const base = BALE_BACKOFF_MS[Math.min(attempt, BALE_BACKOFF_MS.length - 1)];
  return Math.round(base * (0.85 + Math.random() * 0.3)); // ±15% jitter
}
// Bale rejects some documents outright (Forbidden: permission_denied) —
// e.g. a stored ZIP carrying an .apk, or a filename/extension it does
// not allow. That is not a reason to park the post: the upload paths
// walk a repackaging fallback chain (neutral name -> renamed inner
// extension -> neutral outer extension -> smaller parts) and only
// park when every variant was refused.
export function isBalePermissionDenied(err) {
  return !!(err && err.baleMethod
    && /permission_denied|forbidden/i.test(String(err.message || err)));
}
const BLOCKED_EXTS = new Set(["apk", "exe", "msi", "bat", "cmd", "com",
  "scr", "jar", "dmg", "pkg", "deb", "rpm", "sh", "ps1", "vbs", "js",
  "wsf", "hta", "cpl", "dll", "sys", "appimage"]);
// Rename a blocked extension to a neutral one of the SAME length
// (.apk -> .bin) so ZIP segment offsets/part boundaries do not move
// when the fallback kicks in mid-upload.
export function neutralInnerName(name) {
  const m = /^(.*)\.([A-Za-z0-9]{1,10})$/.exec(String(name || ""));
  if (!m || !BLOCKED_EXTS.has(m[2].toLowerCase())) return name;
  const ext = "bin".slice(0, m[2].length).padEnd(m[2].length, "n");
  return `${m[1]}.${ext}`;
}

export class MtProtoState {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.busy = false;
    this.processingJobs = new Set(); // job ids in-flight (tick vs relay lane)
    this.albumLocks = new Map(); // per-album buffer mutex (concurrent updates)
    this.relayAlbumReady = new Map(); // relay album key -> flush timestamp
    this.baleOutageKnown = undefined; // cached: skip storage reads per send
    this.savedCheckMem = 0; this.lastSeenPrune = 0; this.mtPersistAt = 0;
    // Recipient fan-out is MEMORY-ONLY by owner decision: no DB job,
    // no delivery record. Restart/outage may lose pending copies.
    this.fanoutQueue = []; this.fanoutSeq = 0;
    this.fanoutSeenMem = new Map();
    this.relayAlbumMem = null; // key -> stored album (loaded once)
    this.lastSweepAtMem = new Map(); // channelId -> last safety sweep
    this.deliveryLogMem = new Map(); // jobId -> aggregated delivery log
    this.jobsMem = null; this.jobsLoadPromise = null;
    this.kvMem = new Map(); // pending-diff/history + bale-down-until
    this.kvLoad = new Map(); this.kvGen = new Map();
    this.monitorConn = null; this.monitorConnAt = 0;
    this.awakeActive = 0; this.socketOpen = 0; this.awakeSince = 0; // union wall-time tracker
    this.lastBaleWebhookAt = 0; this.balePollFastUntil = 0;
    this.channelsPersistAt = 0;
    this.sql = ctx.storage.sql;
    this.ensureWithoutRowidTables();
  }

  // WITHOUT ROWID: chunks/seen have composite/text primary keys;
  // a rowid table would also maintain a separate PK index, doubling
  // internal writes. Migration is one transaction (atomic: either
  // the old tables remain untouched or the new ones are complete),
  // runs once, and preserves every queued chunk/seen row. Rollback
  // is simply redeploying the previous code: it reads the same
  // columns and CREATE TABLE IF NOT EXISTS is a no-op.
  ensureWithoutRowidTables() {
    const defs = {
      chunks: "job TEXT NOT NULL, file INTEGER NOT NULL, idx INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY (job, file, idx)",
      seen: "k TEXT PRIMARY KEY, ts INTEGER NOT NULL",
    };
    for (const [table, cols] of Object.entries(defs)) {
      let existing = null;
      for (const r of this.sql.exec(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", table)) {
        existing = r.sql;
      }
      if (!existing) {
        this.sql.exec(`CREATE TABLE ${table} (${cols}) WITHOUT ROWID`);
      } else if (!/WITHOUT ROWID/i.test(existing)) {
        const migrate = () => {
          this.sql.exec(`CREATE TABLE ${table}_wr (${cols}) WITHOUT ROWID`);
          this.sql.exec(`INSERT INTO ${table}_wr SELECT * FROM ${table}`);
          this.sql.exec(`DROP TABLE ${table}`);
          this.sql.exec(`ALTER TABLE ${table}_wr RENAME TO ${table}`);
        };
        if (this.ctx.storage.transactionSync) {
          this.ctx.storage.transactionSync(migrate);
        } else migrate();
      }
    }
  }

  // ---------- storage helpers ----------
  async get(key, fallback) {
    this.bumpMetric("rowsRead", 1);
    const v = await this.ctx.storage.get(key);
    return v === undefined ? fallback : v;
  }
  async listKv(opts) {
    const map = await this.ctx.storage.list(opts);
    this.bumpMetric("rowsRead", Math.max(1, map.size));
    return map;
  }

  // ---------- rows-written quota accounting ----------
  // Every put/delete/setAlarm/SQL write bumps an in-memory counter.
  // The counter persists batched (every 100 writes / 5 min in tick,
  // and always before a status read when dirty) so accounting stays
  // cheap. Invariant: a count shown to the user is already stored,
  // and stored counts only move up within a UTC day, so a DO restart
  // can never make the displayed quota go backwards. (Previously the
  // counter flushed only every 500 writes / 30 min and status read
  // the unflushed in-memory value; a restart lost that delta and the
  // percentage visibly dropped, e.g. 1.7% -> 1.5%.)
  bumpWrites(n = 1) {
    const day = new Date().toISOString().slice(0, 10);
    if (!this.quotaMem || this.quotaMem.day !== day) {
      this.quotaMem = { day, count: 0, warned70: false, warned90: false,
        persisted: 0, persistAt: 0, loaded: false,
        metrics: emptyMetrics(), metricsPersisted: emptyMetrics() };
    }
    this.quotaMem.count += n;
  }
  bumpMetric(key, n = 1) {
    this.bumpWrites(0); // ensure today's quotaMem exists
    if (key in this.quotaMem.metrics) this.quotaMem.metrics[key] += n;
  }
  // Internal duration estimate = UNION of invocation wall time.
  // Previously alarm/fetch each added their own elapsed time in a
  // finally AFTER the tick's quota persist, so (a) overlapping
  // invocations double-counted, (b) the delta sat unpersisted and
  // was lost on every deploy/eviction, and (c) idle-awake time held
  // by the open monitor WebSocket was never counted at all -- hence
  // 301 GB-s internal vs 2,110 exact. Now: enter/exit refcounting,
  // snapshot into metrics before every persist/status, and the open
  // socket that caused idle billing is closed each tick (above).
  awakeNowActive() { return this.awakeActive > 0 || this.socketOpen > 0; }
  awakeEnter() {
    if (!this.awakeNowActive()) this.awakeSince = Date.now();
    this.awakeActive++;
  }
  socketOpened() {
    if (!this.awakeNowActive()) this.awakeSince = Date.now();
    this.socketOpen++;
  }
  socketClosed() {
    this.socketOpen = Math.max(0, this.socketOpen - 1);
    if (!this.awakeNowActive()) this.snapshotAwake();
  }
  snapshotAwake() {
    if (!this.awakeSince) return;
    const now = Date.now();
    if (now > this.awakeSince) {
      this.bumpMetric("durationMs", now - this.awakeSince);
    }
    this.awakeSince = this.awakeNowActive() ? now : 0;
  }
  awakeExit() {
    this.awakeActive = Math.max(0, this.awakeActive - 1);
    if (!this.awakeNowActive()) this.snapshotAwake();
  }
  drainLogEvents() {
    if (pendingLogEvents) {
      this.bumpMetric("logEvents", pendingLogEvents);
      pendingLogEvents = 0;
    }
  }
  // Serialize load/persist/status so concurrent callers cannot merge
  // or overwrite each other's snapshots. bumpWrites stays synchronous
  // and may run during a flush; those writes simply stay dirty for
  // the next flush and are never part of a displayed snapshot.
  quotaLocked(fn) {
    const run = () => fn();
    const next = (this.quotaChain || Promise.resolve()).then(run, run);
    this.quotaChain = next.catch(() => {});
    return next;
  }
  async loadQuotaCounterLocked() {
    for (;;) {
      const day = new Date().toISOString().slice(0, 10);
      if (this.quotaMem && this.quotaMem.day === day && this.quotaMem.loaded) {
        return this.quotaMem;
      }
      const stored = await this.get("quota-writes", null);
      // A bump after UTC midnight replaces quotaMem with the new day;
      // never clobber it with the old day's merge.
      if (this.quotaMem && this.quotaMem.day !== day) continue;
      const mem = this.quotaMem && this.quotaMem.day === day
        ? this.quotaMem : { day, count: 0, warned70: false, warned90: false,
            persisted: 0, persistAt: 0, loaded: false,
            metrics: emptyMetrics(), metricsPersisted: emptyMetrics() };
      // Before the first load, mem.count is only the delta written
      // since this DO instance started; add it on top of the stored
      // total instead of max()-ing it away.
      const base = stored && stored.day === day ? (stored.count || 0) : 0;
      mem.count = base + mem.count;
      mem.persisted = base;
      const storedMetrics = stored && stored.day === day
        ? stored.metrics : null;
      mem.metrics = mergeMetrics(storedMetrics, mem.metrics);
      mem.metricsPersisted = mergeMetrics(storedMetrics, null);
      if (stored && stored.day === day) {
        mem.warned70 = mem.warned70 || !!stored.warned70;
        mem.warned90 = mem.warned90 || !!stored.warned90;
      }
      mem.loaded = true;
      this.quotaMem = mem;
      return mem;
    }
  }
  async loadQuotaCounter() {
    return this.quotaLocked(() => this.loadQuotaCounterLocked());
  }
  async persistQuotaCounterLocked(force = false) {
    this.snapshotAwake();
    this.drainLogEvents();
    const q = await this.loadQuotaCounterLocked();
    const dirty = q.count - q.persisted;
    const metricsDirty = Object.keys(q.metrics).some(
      (k) => q.metrics[k] > (q.metricsPersisted[k] || 0));
    // Metrics (esp. durationMs) flush on the same 5-min cadence even
    // when no rows were written, so a deploy/eviction loses at most
    // ~5 min of duration instead of everything since the last write.
    const metricsDue = metricsDirty
      && Date.now() - q.persistAt >= QUOTA_PERSIST_INTERVAL_MS;
    if (dirty <= 0 && !force && !metricsDue) return q;
    if (!force && !metricsDue && dirty < QUOTA_PERSIST_EVERY_WRITES
        && Date.now() - q.persistAt < QUOTA_PERSIST_INTERVAL_MS) return q;
    // Re-read before writing: if storage already holds a higher
    // count (stale in-memory state), adopt it and never regress it.
    const stored = await this.get("quota-writes", null);
    if (stored && stored.day === q.day) {
      q.count = Math.max(q.count, stored.count || 0);
      q.persisted = Math.max(q.persisted, stored.count || 0);
      q.warned70 = q.warned70 || !!stored.warned70;
      q.warned90 = q.warned90 || !!stored.warned90;
      q.metrics = maxMetrics(q.metrics, stored.metrics);
      q.metricsPersisted = maxMetrics(q.metricsPersisted, stored.metrics);
      if (q.count <= q.persisted && !force && !metricsDue) {
        q.count = q.persisted;
        q.persistAt = Date.now();
        return q;
      }
      if (q.count <= q.persisted && (force || metricsDue)
          && !Object.keys(q.metrics).some(
            (k) => q.metrics[k] > (q.metricsPersisted[k] || 0))) {
        q.count = q.persisted;
        q.persistAt = Date.now();
        return q;
      }
    }
    // The snapshot includes this put itself (+1), so the stored
    // value is exact and a status read can safely display it.
    const snapshot = q.count + 1;
    await this.ctx.storage.put("quota-writes", {
      day: q.day, count: snapshot,
      warned70: q.warned70, warned90: q.warned90,
      metrics: { ...q.metrics },
    });
    q.persisted = snapshot;
    q.metricsPersisted = { ...q.metrics };
    q.count = Math.max(q.count, snapshot);
    q.persistAt = Date.now();
    if (q.day === new Date().toISOString().slice(0, 10)) {
      await this.checkQuotaRescue(q).catch((err) =>
        console.error("quota rescue check failed", String((err && err.message) || err)));
    }
    return q;
  }
  async persistQuotaCounter(force = false) {
    return this.quotaLocked(() => this.persistQuotaCounterLocked(force));
  }
  async quotaStatus() {
    // Flush first when dirty and display the persisted snapshot, not
    // the live in-memory count: whatever is shown survives a restart.
    const q = await this.persistQuotaCounter(true);
    const shown = Math.max(q.persisted, 0);
    return {
      day: q.day, writesToday: shown, dailyLimit: QUOTA_DAILY_WRITES,
      percent: Math.round(shown / QUOTA_DAILY_WRITES * 1000) / 10,
      resetsAt: "00:00 UTC",
      metrics: { ...q.metrics },
    };
  }
  async storedBytesCached() {
    if (this.storedBytesAt && Date.now() - this.storedBytesAt < 300_000) {
      return this.storedBytesMem;
    }
    // DO SQLite exposes neither dbstat nor pragma_page_count, so
    // estimate from contents: chunk blobs + seen rows + KV JSON.
    // Cached 5 min, status-only; exact total comes from Cloudflare
    // Analytics on Bale status press when its storage dataset has data.
    try {
      let bytes = 0;
      for (const r of this.sqlExec(
        "SELECT COALESCE(SUM(LENGTH(data)),0) AS b, COUNT(*) AS n FROM chunks")) {
        bytes += r.b + r.n * 64;
      }
      for (const r of this.sqlExec("SELECT COUNT(*) AS n FROM seen")) {
        bytes += r.n * 64;
      }
      const kv = await this.listKv({});
      for (const [k, v] of kv) {
        bytes += k.length + JSON.stringify(v).length + 64;
      }
      if (bytes) this.storedBytesMem = bytes;
    } catch { this.storedBytesMem = this.storedBytesMem || 0; }
    this.storedBytesAt = Date.now();
    return this.storedBytesMem;
  }
  async limitsStatus(exact = null, quota = null) {
    const q = quota || await this.quotaStatus();
    return buildLimits({ writes: q.writesToday, metrics: q.metrics,
      storedBytes: await this.storedBytesCached(), exact });
  }
  // Exact account-wide numbers from Cloudflare GraphQL Analytics.
  // Called ONLY from the Bale status button/command; one outbound
  // subrequest, 5-min in-memory cache (no DO write), scoped
  // Analytics-Read token secret. Any failure -> null (internal
  // estimates are shown instead, labeled as such).
  async cfExactLimits() {
    if (this.cfExactMem && Date.now() - this.cfExactMem.at < 300_000) {
      return this.cfExactMem.data;
    }
    const token = this.env.CF_ANALYTICS_TOKEN;
    const acct = this.env.CF_ACCOUNT_ID;
    if (!token || !acct) return null;
    const now = new Date();
    const start = new Date(Date.UTC(now.getUTCFullYear(),
      now.getUTCMonth(), now.getUTCDate()));
    const query = `query($acct:String!,$start:Time!,$end:Time!){
      viewer{accounts(filter:{accountTag:$acct}){
        workersInvocationsAdaptive(limit:100,filter:{datetime_geq:$start,datetime_lt:$end}){sum{requests}}
        durableObjectsInvocationsAdaptiveGroups(limit:100,filter:{datetime_geq:$start,datetime_lt:$end}){sum{requests}}
        durableObjectsPeriodicGroups(limit:100,filter:{datetime_geq:$start,datetime_lt:$end}){sum{rowsRead rowsWritten duration}}
        durableObjectsStorageGroups(limit:100,filter:{datetime_geq:$start,datetime_lt:$end}){max{storedBytes}}
      }}}`;
    try {
      const res = await fetchWithTimeout("https://api.cloudflare.com/client/v4/graphql", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`,
          "content-type": "application/json" },
        body: JSON.stringify({ query, variables: {
          acct, start: start.toISOString(), end: now.toISOString() } }),
      }, 15_000);
      const body = await res.json().catch(() => null);
      const a = body && body.data && body.data.viewer
        && body.data.viewer.accounts && body.data.viewer.accounts[0];
      if (!a) throw new Error("graphql empty");
      const sum = (rows, field) => (rows || []).reduce(
        (t, r) => t + ((r.sum && r.sum[field]) || 0), 0);
      const stored = (a.durableObjectsStorageGroups || []).reduce(
        (t, r) => Math.max(t, (r.max && r.max.storedBytes) || 0), 0);
      const data = {
        fetchedAt: now.toISOString(),
        workerRequests: sum(a.workersInvocationsAdaptive, "requests"),
        doRequests: sum(a.durableObjectsInvocationsAdaptiveGroups, "requests"),
        rowsRead: sum(a.durableObjectsPeriodicGroups, "rowsRead"),
        rowsWritten: sum(a.durableObjectsPeriodicGroups, "rowsWritten"),
        doDurationGbS: sum(a.durableObjectsPeriodicGroups, "duration"),
        ...(stored ? { storedBytes: stored } : {}),
      };
      this.cfExactMem = { at: Date.now(), data };
      return data;
    } catch (err) {
      console.error("cf analytics fetch failed",
        String((err && err.message) || err).slice(0, 120));
      this.cfExactMem = { at: Date.now(), data: null };
      return null;
    }
  }
  quotaLevel() {
    return this.quotaMem ? quotaRescueLevel(this.quotaMem.count) : 0;
  }
  // Quota rescue: notify + pin BEFORE deferring anything. One notice
  // per threshold episode; on reset/recovery unpin + resume queue.
  async checkQuotaRescue(q = null) {
    const quota = q || await this.loadQuotaCounter();
    const level = quotaRescueLevel(quota.count);
    this.quotaRescueLevelMem = level;
    if (!level && this.quotaRescueStateKnown === false) return level;
    let state = await this.cachedKv("quota-rescue", null);
    this.quotaRescueStateKnown = !!state;
    if (state && state.day !== quota.day) {
      await this.endQuotaRescue(state, quota);
      state = null;
    }
    if (!level) {
      if (state) await this.endQuotaRescue(state, quota);
      return level;
    }
    if (state && (state.level || 0) >= level) return level;
    const pct = Math.round(quota.count / QUOTA_DAILY_WRITES * 100);
    const deferred = level >= 2
      ? "از حالا فقط متن و فایل‌های کوچک (تا ۵ مگ) فوری ارسال می‌شوند؛ کپی گیرنده‌ها و بقیه کارها در صف می‌مانند و حذف نمی‌شوند."
      : "از حالا کپی پست‌ها برای گیرنده‌ها عقب می‌افتد و فایل‌های بزرگ‌تر از ۱۹ مگ با دکمه دانلود/در صف نگه داشته می‌شوند؛ ارسال اصلی به خودت، متن و فایل‌های کوچک عادی ادامه پیدا می‌کند و چیزی حذف نمی‌شود.";
    const text = `⚠️ <b>حالت نجات سهمیه فعال شد</b>\n\n`
      + `مصرف سهمیه دیتابیس امروز به حدود ${pct.toLocaleString("fa-IR")}٪ رسیده است `
      + `(${quota.count.toLocaleString("fa-IR")} از ${QUOTA_DAILY_WRITES.toLocaleString("fa-IR")} نوشتن).\n`
      + `${deferred}\n`
      + `سهمیه ساعت ۰۳:۳۰ بامداد (به وقت تهران) برمی‌گردد و کارهای عقب‌افتاده خودکار ادامه پیدا می‌کنند.`;
    let msgId = state && state.msgId;
    let pinned = !!(state && state.pinned);
    let pinError = state && state.pinError;
    try {
      const result = await this.baleSend(text);
      msgId = result && result.message_id;
      if (msgId) {
        try {
          await this.bale("pinChatMessage", {
            chat_id: this.adminId(), message_id: msgId,
            disable_notification: true,
          });
          pinned = true; pinError = null;
        } catch (err) {
          pinned = false;
          pinError = String((err && err.message) || err).slice(0, 160);
          console.error("quota rescue pin failed", pinError);
        }
      }
    } catch (err) {
      console.error("quota rescue notice failed",
        String((err && err.message) || err).slice(0, 160));
    }
    if (level >= 1) quota.warned70 = true;
    if (level >= 2) quota.warned90 = true;
    await this.put("quota-rescue", {
      day: quota.day, level, msgId: msgId || null, pinned,
      pinError: pinError || null, at: Date.now(), percent: pct,
    });
    return level;
  }
  async endQuotaRescue(state, quota) {
    if (state && state.msgId && state.pinned) {
      await this.bale("unpinChatMessage", {
        chat_id: this.adminId(), message_id: state.msgId,
      }).catch((err) => console.error("quota rescue unpin failed",
        String((err && err.message) || err).slice(0, 160)));
    }
    await this.del("quota-rescue");
    // Resume anything rescue deferred (button-pending and queued).
    for (const job of await this.listJobs()) {
      if (job.quotaDeferred || job.quotaPending || job.kind === "fanout") {
        if (await this.expirePendingApproval(job)) continue;
        job.quotaDeferred = false;
        if (job.stage === "pending" && job.quotaPending) {
          job.quotaPending = false;
          if (isPendingApprovalJob(job)) {
            // Still needs the owner's دانلود و ارسال tap. Keep the
            // ORIGINAL 24h deadline from summary creation; quota
            // rescue ending does not grant another day.
            job.pendingApproval = true;
            job.pendingCreatedAt = pendingApprovalCreatedAt(job);
            job.pendingExpiresAt = pendingApprovalExpiresAt(job);
            job.readyAt = job.pendingExpiresAt;
          } else {
            job.pendingClicked = true;
            job.stage = "prepare";
            delete job.pendingApproval;
            delete job.pendingCreatedAt;
            delete job.pendingExpiresAt;
            job.readyAt = Date.now();
          }
        } else {
          job.readyAt = Date.now();
        }
        await this.saveJob(job, true);
      }
    }
    await this.baleSend(
      "✅ سهمیه دیتابیس برگشت؛ حالت نجات خاموش شد و کارهای عقب‌افتاده ادامه پیدا می‌کنند.")
      .catch(() => {});
    await this.alarmAt(Date.now() + 100).catch(() => {});
  }
  async put(key, value) {
    this.bumpWrites(1);
    if (CACHED_KV_KEYS.has(key)) {
      this.kvGen.set(key, (this.kvGen.get(key) || 0) + 1);
      this.kvMem.set(key, structuredClone(value));
    }
    if (key.startsWith("relay-album:") && this.relayAlbumMem) {
      this.relayAlbumMem.set(key, structuredClone(value));
    }
    return this.ctx.storage.put(key, value);
  }
  async del(key) {
    this.bumpWrites(1);
    this.kvGen.set(key, (this.kvGen.get(key) || 0) + 1);
    this.kvMem.delete(key);
    if (key.startsWith("relay-album:") && this.relayAlbumMem) {
      this.relayAlbumMem.delete(key);
    }
    return this.ctx.storage.delete(key);
  }
  // Hot-path KV reads served from memory after first load; put/del
  // keep the cache coherent, restart reloads from storage.
  async cachedKv(key, fallback) {
    const clone = (v) => (v === null || typeof v !== "object")
      ? v : structuredClone(v);
    if (this.kvMem.has(key)) return clone(this.kvMem.get(key));
    if (!this.kvLoad.has(key)) {
      const gen = this.kvGen.get(key) || 0;
      this.kvLoad.set(key, (async () => {
        try {
          const v = await this.get(key, fallback);
          // A put/del that raced the first load wins: never let the
          // stale loaded value overwrite newer cached state (this
          // could resurrect an empty recipients/routes list).
          if ((this.kvGen.get(key) || 0) === gen && !this.kvMem.has(key)) {
            this.kvMem.set(key, clone(v));
          }
          return this.kvMem.has(key) ? this.kvMem.get(key) : v;
        } finally { this.kvLoad.delete(key); }
      })());
    }
    return clone(await this.kvLoad.get(key));
  }
  async readPending() {
    if (!this.readPendingMem) {
      this.readPendingMem = await this.get("read-pending", {});
    }
    return this.readPendingMem;
  }
  async alarmAt(when) {
    // Dedupe: an already-scheduled sooner alarm makes a later one
    // pointless; each setAlarm is a row written.
    if (this.nextAlarmAt && this.nextAlarmAt > Date.now() - 1000
        && (this.nextAlarmAt <= when + 500
          || Math.abs(this.nextAlarmAt - when) < 500)) return;
    this.nextAlarmAt = when;
    this.bumpWrites(1);
    return this.ctx.storage.setAlarm(when);
  }
  sqlExec(query, ...args) {
    const cur = this.sql.exec(query, ...args);
    if (/^\s*(INSERT|UPDATE|DELETE|REPLACE)/i.test(query)) {
      this.bumpWrites(cur.rowsWritten || 0);
      return cur;
    }
    if (/^\s*(SELECT|PRAGMA)/i.test(query)) {
      const self = this;
      let yielded = 0;
      return (function* () {
        try {
          for (const row of cur) { yielded++; yield row; }
        } finally {
          self.bumpMetric("rowsRead",
            Math.max(yielded, cur.rowsRead || 0));
        }
      })();
    }
    return cur;
  }
  async settings() {
    if (!this.settingsMem) {
      this.settingsMem = await this.get("settings", { monitoring: true });
      setAppLogsEnabled(this.settingsMem.logsEnabled !== false);
    }
    return this.settingsMem;
  }
  // Batched state persistence: pts/settings/delivery bookkeeping used
  // to write a row per tiny change. Cache in memory, flush at most
  // every 90s (structural/user changes pass force=true).
  async saveSettings(settings, force = false) {
    this.settingsMem = settings;
    if (force || Date.now() - (this.settingsPersistAt || 0) > SETTINGS_FLUSH_MS) {
      this.settingsPersistAt = Date.now();
      this.settingsDirty = false;
      await this.put("settings", settings);
    } else this.settingsDirty = true;
  }
  channelsStructuralSig(channels) {
    return JSON.stringify((channels || []).map((c) => {
      const { pts, lastAcceptedId, lastDeliveredId, ...rest } = c;
      return rest;
    }));
  }
  async saveChannels(channels, force = false) {
    this.channelsMem = channels;
    const sig = this.channelsStructuralSig(channels);
    const structural = sig !== this.channelsPersistedSig;
    if (force || structural) {
      this.channelsPersistAt = Date.now();
      this.channelsDirty = false;
      this.channelsPersistedSig = sig;
      await this.put("channels", channels);
    } else this.channelsDirty = true;
  }
  async flushChannelsVolatile() {
    if (!this.channelsMem) return;
    const volatile = {};
    for (const c of this.channelsMem) {
      volatile[String(c.id)] = [c.pts || 0, c.lastAcceptedId || 0,
        c.lastDeliveredId || 0];
    }
    this.channelsPersistAt = Date.now();
    this.channelsDirty = false;
    await this.put("channels-volatile", volatile);
  }
  async flushBatchedState(force = false) {
    const now = Date.now();
    if (this.settingsDirty && this.settingsMem
        && (force || now - (this.settingsPersistAt || 0) > SETTINGS_FLUSH_MS)) {
      await this.saveSettings(this.settingsMem, true);
    }
    if (this.channelsDirty && this.channelsMem
        && (force || now - (this.channelsPersistAt || 0) > SETTINGS_FLUSH_MS)) {
      await this.flushChannelsVolatile();
    }
    if (this.lastDeliveryDirty && this.lastDeliveryMem
        && (force || now - (this.lastDeliveryPersistAt || 0) > CACHE_FLUSH_MS)) {
      this.lastDeliveryPersistAt = now;
      this.lastDeliveryDirty = false;
      await this.put("last-delivery", this.lastDeliveryMem);
    }
    if (this.readPendingDirty && this.readPendingMem
        && (force || now - (this.readPendingPersistAt || 0) > READ_PENDING_FLUSH_MS)) {
      this.readPendingPersistAt = now;
      this.readPendingDirty = false;
      await this.put("read-pending", this.readPendingMem);
    }
    if (this.relayLinksDirty && this.relayLinksMem
        && (force || now - (this.relayLinksPersistAt || 0) > CACHE_FLUSH_MS)) {
      this.relayLinksPersistAt = now;
      this.relayLinksDirty = false;
      await this.put("relay-links", this.relayLinksMem);
    }
    if (this.fileCacheDirty && this.fileCacheMem
        && (force || now - (this.fileCachePersistAt || 0) > CACHE_FLUSH_MS)) {
      this.fileCachePersistAt = now;
      this.fileCacheDirty = false;
      await this.put("bale-file-cache", this.fileCacheMem);
    }
  }
  // Resume baseline: turning monitoring back on must NOT transfer
  // posts published while it was off. The baseline timestamp is set
  // at the off->on transition; acceptMessages drops anything older,
  // and monitoringResyncStep re-syncs account + per-channel pts to
  // "now" before normal monitoring resumes. Jobs already queued
  // before turning off are untouched and keep delivering.
  monitoringBaselineSec(settings) {
    const at = settings && settings.monitoringBaselineAt;
    return at ? Math.floor(at / 1000) : 0;
  }
  async setMonitoring(enabled, now = Date.now(), opts = {}) {
    const settings = await this.settings();
    if (!enabled) {
      settings.monitoring = false;
      settings.monitoringOffAt = now;
      delete settings.monitoringResync;
      await this.saveSettings(settings, true);
      return settings;
    }
    if (settings.monitoring) return settings; // already on: no re-baseline
    const channels = await this.channels();
    settings.monitoring = true;
    settings.monitoringBaselineAt = now;
    settings.monitoringResync = {
      baselineAt: now,
      startedAt: now,
      accountDone: false,
      dialogsDone: false,
      dialogOffsetDate: 0,
      dialogOffsetId: 0,
      dialogOffsetPeer: null,
      dialogSeenKeys: [],
      dialogPages: 0,
      remaining: channels.filter((c) => c.locked).map((c) => String(c.id)),
      done: [],
      failed: [],
      attempts: {},
      nextAt: 0,
    };
    await this.saveSettings(settings, true);
    // Recovery queues from before/during the off period must not
    // resurrect off-period posts after resume. Queued jobs stay.
    await this.del("pending-channel-diff");
    await this.del("pending-history-recovery");
    const mt = await this.mt();
    if (mt.slicePending) {
      delete mt.slicePending;
      await this.put("mtproto-state", mt);
    }
    await this.alarmAt(now + 100).catch(() => {});
    // Start notice goes out NOW, in the tap invocation itself. The
    // pts resync continues in the background (baseline date filter
    // already blocks off-period posts); waiting for 50+ channels to
    // sync made this message arrive minutes late.
    if (opts.notify !== false) {
      await this.baleSend(
        "▶️ مانیتورینگ شروع شد؛ پست‌های مدت خاموشی منتقل نمی‌شوند.")
        .catch((err) => console.error("monitoring start notice failed",
          String((err && err.message) || err)));
    }
    return settings;
  }
  // Monitor connection shared by all lanes WITHIN one tick, then
  // closed at tick end (open outbound socket blocks hibernation and
  // bills idle duration; see MONITOR_CONN_MAX_AGE_MS note).
  async openMonitorConnection() {
    const cur = this.monitorConn;
    if (cur && !cur.closed
        && Date.now() - this.monitorConnAt < MONITOR_CONN_MAX_AGE_MS) {
      return cur;
    }
    if (cur) { try { cur.close(); } catch {} this.monitorConn = null; }
    const r = await this.resolveDcAuth(null);
    const conn = await MtConnection.open(null, {
      auth: r.auth, serverSalt: r.serverSalt, apiId: r.apiId,
      timeoutMs: 25_000,
      onSocketOpen: () => this.socketOpened(),
      onSocketClose: () => this.socketClosed(),
    });
    this.monitorConn = conn;
    this.monitorConnAt = Date.now();
    return conn;
  }
  dropMonitorConnection(conn) {
    if (conn && this.monitorConn === conn) this.monitorConn = null;
    if (conn) { try { conn.close(); } catch {} }
  }
  // Zip default: OFF for a channel that was never explicitly configured;
  // an explicit toggle sets zipConfigured and persists across
  // unlock/relock.
  zipEnabled(c) { return !!(c && c.zipConfigured && c.zip !== false); }
  async channels() {
    if (this.channelsMem) return this.channelsMem;
    const [channels, volatile] = await Promise.all([
      this.get("channels", []), this.get("channels-volatile", {})]);
    for (const c of channels) {
      const v = volatile[String(c.id)];
      if (v) {
        c.pts = Math.max(c.pts || 0, v[0] || 0);
        c.lastAcceptedId = Math.max(c.lastAcceptedId || 0, v[1] || 0);
        c.lastDeliveredId = Math.max(c.lastDeliveredId || 0, v[2] || 0);
      }
    }
    this.channelsMem = channels;
    this.channelsPersistedSig = this.channelsStructuralSig(channels);
    return channels;
  }
  // Refresh registry from Telegram dialogs so channels joined after the
  // initial login appear without re-login. Existing entries keep
  // locked/settings/pts; only title/username/accessHash are updated.
  // Channels absent from dialogs are kept (archived/folder/left views
  // must not silently drop a locked channel). One 50-dialog page per
  // alarm tick: a full getDialogs parse in a fetch invocation exceeded
  // the free-plan CPU limit (Error 1101).
  async startChannelRefresh(notify) {
    const existing = await this.cachedKv("channels-refresh", null);
    if (existing) return { started: false, alreadyRunning: true };
    await this.put("channels-refresh", {
      offsetDate: 0, offsetId: 0, offsetPeer: null, seenKeys: [],
      added: 0, updated: 0, dialogsSeen: 0, pages: 0,
      notify: !!notify, startedAt: Date.now(),
    });
    await this.alarmAt(Date.now() + 100);
    return { started: true };
  }
  async channelRefreshStep() {
    const st = await this.cachedKv("channels-refresh", null);
    if (!st) return;
    try {
      const res = await this.rpc(
        encodeGetDialogs({ offsetDate: st.offsetDate, offsetId: st.offsetId,
          offsetPeer: st.offsetPeer, limit: 50 }),
        { decode: parseDialogsPage });
      st.pages++;
      st.dialogsSeen += res.dialogs.length;
      const channels = await this.channels();
      const byId = new Map(channels.map((c) => [String(c.id), c]));
      for (const fresh of res.channels) {
        const cur = byId.get(String(fresh.id));
        if (cur) {
          if (cur.title !== fresh.title || cur.username !== fresh.username
            || String(cur.accessHash) !== String(fresh.accessHash)
            || cur.kind !== (fresh.kind || "channel")) {
            cur.title = fresh.title;
            cur.username = fresh.username;
            if (fresh.accessHash) cur.accessHash = String(fresh.accessHash);
            cur.kind = fresh.kind || "channel";
            cur.isGroup = !!fresh.isGroup;
            st.updated++;
          }
        } else {
          const entry = {
            id: String(fresh.id),
            accessHash: fresh.accessHash ? String(fresh.accessHash) : null,
            kind: fresh.kind || "channel", isGroup: !!fresh.isGroup,
            title: fresh.title, username: fresh.username,
            locked: false, zip: false, zipConfigured: false,
            capMB: DEFAULT_CAP_MB, pts: 0,
          };
          channels.push(entry);
          byId.set(entry.id, entry);
          st.added++;
        }
      }
      await this.saveChannels(channels);
      const last = res.dialogs[res.dialogs.length - 1];
      const key = last && `${last.peerKind}:${last.peerId}:${last.topMessage}`;
      const msg = last && res.messages.find((m) => m.peerKind === last.peerKind
        && String(m.peerId) === String(last.peerId) && m.id === last.topMessage);
      const done = !last || res.dialogs.length < 50 || !msg
        || st.seenKeys.includes(key) || st.pages >= 20;
      if (done) {
        await this.del("channels-refresh");
        const result = { total: channels.length, added: st.added,
          updated: st.updated, dialogsSeen: st.dialogsSeen, pages: st.pages,
          locked: channels.filter((c) => c.locked).length, at: Date.now() };
        await this.put("channels-refresh-result", result);
        console.log("channels refreshed", JSON.stringify(result));
        if (st.notify) {
          const view = this.channelList(channels, 0, false);
          await this.baleSend(
            `🔄 لیست کانال‌ها به‌روز شد: ${result.total} کانال (${result.added} کانال جدید).\n\n${view.text}`,
            view.markup).catch((err) => console.error("refresh notify failed",
              String((err && err.message) || err)));
        }
        return;
      }
      st.seenKeys.push(key);
      st.offsetDate = msg.date;
      st.offsetId = last.topMessage;
      st.offsetPeer = { kind: last.peerKind, id: last.peerId,
        accessHash: res.peerAccess.get(`${last.peerKind}:${last.peerId}`) || 0 };
      await this.put("channels-refresh", st);
    } catch (err) {
      console.error("channel refresh failed", String((err && err.message) || err));
      await this.del("channels-refresh");
      await this.put("channels-refresh-result",
        { error: String((err && err.message) || err), at: Date.now() });
      if (st.notify) {
        await this.baleSend("⚠️ به‌روزرسانی لیست کانال‌ها ناموفق بود؛ دوباره تلاش کن.")
          .catch(() => {});
      }
    }
  }
  async mt() {
    if (!this.mtMem) this.mtMem = await this.get("mtproto-state", {});
    return this.mtMem;
  }
  adminId() { return String(this.env.BALE_ADMIN_ID || ""); }
  tgAdminIds() {
    const fromEnv = String(this.env.TG_ADMIN_IDS || "")
      .split(/[,\s]+/).map((s) => s.trim()).filter(Boolean);
    return new Set([...TG_ADMIN_IDS_DEFAULT, ...fromEnv]);
  }

  // Bale owner = BALE_ADMIN_ID secret, the only admin with full
  // settings access. Everyone else who receives channel posts is a
  // plain recipient: only /id and a simple /start answer them, no
  // menu/settings, and manual t.me / direct-link content never goes
  // to them. Owner is always recipient #1 and cannot be removed.
  // Each extra recipient: {id, enabled, title}. Fan-out copies the
  // owner's delivered messages with copyMessage, so files upload once.
  async recipients() {
    let list = await this.cachedKv("bale-recipients", []);
    list = Array.isArray(list) ? list.filter((r) => r && r.id) : [];
    return list;
  }
  async saveRecipients(list) {
    await this.put("bale-recipients", list);
  }
  async isBaleAdmin(id) { // owner only
    return !!id && String(id) === this.adminId();
  }
  async isRecipient(id) {
    return !!id && String(id) !== this.adminId()
      && (await this.recipients()).some((r) => String(r.id) === String(id));
  }
  async templateSettings() {
    const t = await this.cachedKv("template-settings", {});
    return {
      header: typeof t.header === "string" && t.header
        ? t.header : DEFAULT_HEADER_TEMPLATE,
      forward: typeof t.forward === "string" && t.forward
        ? t.forward : DEFAULT_FORWARD_TEMPLATE,
      captionPrefix: typeof t.captionPrefix === "string" ? t.captionPrefix : "",
      showSender: t.showSender !== false,
    };
  }
  async saveTemplateSettings(t) {
    await this.put("template-settings", t);
  }
  postLinkFor(channelId, username, msgId) {
    return username
      ? `https://t.me/${username}${msgId ? `/${msgId}` : ""}`
      : `https://t.me/c/${channelId}${msgId ? `/${msgId}` : ""}`;
  }
  // Bale-Markdown hyperlink to the original Telegram post, appended as
  // the very last line of every forwarded post (text and caption).
  postHyperlink(job) {
    const msgId = (job.messages && job.messages[0] && job.messages[0].id)
      || job.id;
    if (!job.channelId && !job.username) return "";
    const url = job.directUrl
      || this.postLinkFor(job.channelId, job.username, msgId);
    const safe = url.replace(/\(/g, "%28").replace(/\)/g, "%29");
    return `🔗 [مشاهده پست در تلگرام](${safe})`;
  }
  // Link to the post this one replies to (same channel unless the
  // reply header names another peer). Empty when not a reply.
  replyLinkFor(job) {
    const m = (job.messages || []).find((x) => x && x.replyToMsgId);
    if (!m) return "";
    const peer = m.replyToPeer;
    if (peer && peer.kind === "channel" && String(peer.id) !== String(job.channelId)) {
      return `https://t.me/c/${peer.id}/${m.replyToMsgId}`;
    }
    return this.postLinkFor(job.channelId, job.username, m.replyToMsgId);
  }
  headerFor(job) {
    const t = job.template || {};
    const msgId = (job.messages && job.messages[0] && job.messages[0].id) || null;
    const link = job.username
      ? `https://t.me/${job.username}${msgId ? `/${msgId}` : ""}`
      : `https://t.me/c/${job.channelId}${msgId ? `/${msgId}` : ""}`;
    return renderTemplate(t.header || DEFAULT_HEADER_TEMPLATE, {
      title: job.title || "", username: job.username || "",
      link, id: String(job.channelId || ""),
    }) || `📢 ${job.title || ""}`;
  }
  // /id is open to everyone; trivial per-user rate limit via seen table.
  idRateLimited(platform, chatId, userId) {
    const bucket = Math.floor(Date.now() / 60_000);
    const key = `id-rate:${platform}:${chatId}:${userId}:${bucket}`;
    if (this.isSeen(key, 0)) return true;
    this.markSeen(key, 0);
    return false;
  }
  // Group-admin check for route commands, fail-closed (original relay
  // behavior): an unverifiable caller must not re-point a route.
  async isBaleGroupAdmin(chatId, userId) {
    if (await this.isBaleAdmin(userId)) return true;
    try {
      const member = await this.bale("getChatMember", {
        chat_id: chatId, user_id: userId,
      });
      return member && (member.status === "administrator"
        || member.status === "creator");
    } catch { return false; }
  }
  async isTgGroupAdmin(chatId, userId) {
    if (userId && this.tgAdminIds().has(String(userId))) return true;
    try {
      const member = await this.tgBot("getChatMember", {
        chat_id: chatId, user_id: userId,
      });
      return member && (member.status === "administrator"
        || member.status === "creator");
    } catch { return false; }
  }

  // Near-realtime cadence: 10s only while monitoring is on and at least
  // one channel is locked; otherwise slow polling saves free quota.
  monitorIntervalMs(settings, channels) {
    const locked = channels.some((c) => c.locked);
    return settings.monitoring && locked ? MONITOR_FAST_MS : MONITOR_SLOW_MS;
  }
  // Earliest time the next getDifference may run, honoring flood/backoff.
  nextMonitorAt(settings, channels, s) {
    const due = (s.lastCheck || 0) + this.monitorIntervalMs(settings, channels);
    return Math.max(due, s.floodUntil || 0, s.backoffUntil || 0);
  }

  // ---------- Bale API ----------
  async bale(method, payload, form) {
    // Plain text only for Bale (see htmlToPlain): drop parse_mode and
    // flatten text/caption/media captions on every send path.
    if (payload && typeof payload === "object") {
      if ("parse_mode" in payload) delete payload.parse_mode;
      if (typeof payload.text === "string") payload.text = htmlToPlain(payload.text);
      if (typeof payload.caption === "string") payload.caption = htmlToPlain(payload.caption);
      if (Array.isArray(payload.media)) {
        for (const item of payload.media) {
          if (item && typeof item === "object") {
            delete item.parse_mode;
            if (typeof item.caption === "string") item.caption = htmlToPlain(item.caption);
          }
        }
      }
    }
    if (form) {
      if (form.has("parse_mode")) form.delete("parse_mode");
      const formCaption = form.get("caption");
      if (typeof formCaption === "string") form.set("caption", htmlToPlain(formCaption));
      const formMedia = form.get("media");
      if (typeof formMedia === "string") {
        try {
          const media = JSON.parse(formMedia);
          if (Array.isArray(media)) {
            for (const item of media) {
              if (item && typeof item === "object") {
                delete item.parse_mode;
                if (typeof item.caption === "string") item.caption = htmlToPlain(item.caption);
              }
            }
            form.set("media", JSON.stringify(media));
          }
        } catch { /* leave malformed media untouched */ }
      }
    }
    if (!this.env.BALE_BOT_TOKEN) {
      const err = new Error(`bale ${method}: BALE_BOT_TOKEN not set`);
      err.baleMethod = method; err.baleStatus = 0; // transient: queue waits
      throw err;
    }
    if (form) {
      let total = 0;
      for (const v of form.values()) if (v instanceof Blob) total += v.size;
      if (total > BALE_UPLOAD_SAFE_BYTES) {
        const err = new Error(
          `bale ${method}: upload ${total} bytes exceeds 20MB bot cap`);
        err.baleMethod = method; err.baleStatus = 413;
        throw err;
      }
    }
    const url = `${BALE_API}/bot${this.env.BALE_BOT_TOKEN}/${method}`;
    const init = form
      ? { method: "POST", body: form }
      : {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(payload),
        };
    let res;
    try {
      res = await fetchWithTimeout(url, init, 60_000);
    } catch (cause) {
      const err = new Error(`bale ${method}: network ${String((cause && cause.message) || cause).slice(0, 120)}`);
      err.baleMethod = method; err.baleStatus = 0;
      throw err;
    }
    const data = await res.json().catch(() => ({}));
    if (!data.ok) {
      const retryAfter = data.parameters && data.parameters.retry_after;
      const err = new Error(`bale ${method}: ${data.description || res.status}` +
        (retryAfter ? ` retry after ${retryAfter}` : ""));
      err.baleMethod = method;
      err.baleStatus = res.status;
      err.baleRetryAfter = retryAfter || null;
      throw err;
    }
    // A send only counts as delivered when Bale confirms with a message_id.
    if (/^send/.test(method)) {
      const ids = (Array.isArray(data.result) ? data.result : [data.result])
        .map((m) => m && m.message_id).filter((v) => v !== undefined && v !== null);
      if (!ids.length) {
        const err = new Error(`bale ${method}: ok but no message_id`);
        err.baleMethod = method; err.baleStatus = res.status;
        throw err;
      }
      await this.noteBaleRecovered();
    }
    return data.result;
  }
  // One warning attempt per Bale outage episode (it can only land once
  // Bale is back, so the recovery notice below is the reliable signal).
  async noteBaleOutage(job, err) {
    const episode = await this.get("bale-outage", null);
    if (episode) return episode;
    const fresh = { since: Date.now(), jobId: job ? job.id : null,
      error: String((err && err.message) || err).slice(0, 160) };
    await this.put("bale-outage", fresh);
    this.baleOutageKnown = true;
    console.error("bale outage episode started", fresh.error);
    // One warning attempt per episode. If Bale is fully down it cannot
    // land; the recovery notice below is then the signal.
    await this.warn("بله در دسترس نیست؛ پست‌ها در صف می‌مانند و بعد از رفع مشکل ارسال می‌شوند.");
    return fresh;
  }
  async noteBaleRecovered() {
    if (this.baleOutageKnown === false) return;
    const episode = await this.get("bale-outage", null);
    const pendingNotice = await this.get("bale-recovery-notice", null);
    if (!episode && !pendingNotice) { this.baleOutageKnown = false; return; }
    this.baleOutageKnown = true;
    const jobs = await this.listJobs();
    if (episode) {
      await this.del("bale-outage");
      await this.del("bale-down-until");
      console.log("bale recovered, queued jobs", jobs.length);
    }
    const since = (episode && episode.since) || (pendingNotice && pendingNotice.since);
    if (jobs.length > 1) {
      // Do not interleave the notice between parts of a multi-part
      // upload; send it when the queue has drained to the last job.
      if (!pendingNotice) {
        await this.put("bale-recovery-notice", { since });
      }
      return;
    }
    await this.del("bale-recovery-notice");
    const mins = Math.max(1, Math.round((Date.now() - since) / 60_000));
    try {
      await this.bale("sendMessage", {
        chat_id: this.adminId(), parse_mode: "HTML",
        text: `✅ بله دوباره در دسترس است؛ ارسال صف ادامه پیدا کرد. ` +
          `(اختلال حدود ${mins} دقیقه)`,
      });
    } catch (err) {
      console.error("bale recovery notice failed", String((err && err.message) || err));
    }
  }

  // ---------- Bale file_id cache ----------
  // Repeated media re-sends by Bale file_id: no download, no chunk
  // rows, no byte upload. Key = stable TG media identity + size +
  // name/mime (reuse keeps original name); accessHash/fileReference
  // rotate and are excluded. Map capped at 500, persisted batched.
  baleCacheKey(file) {
    if (!file || !file.size || file.size > PART) return null;
    if (file.location && file.location.id) {
      return `mt:${file.location.type}:${file.location.id}:${file.size}`
        + `:${file.location.thumbSize || ""}:${file.fileName || ""}:${file.mime || ""}`;
    }
    if (file.fileId) return `tgfile:${file.fileId}:${file.size}`;
    return null;
  }
  async baleFileCache() {
    if (!this.fileCacheMem) {
      this.fileCacheMem = await this.get("bale-file-cache", {});
    }
    return this.fileCacheMem;
  }
  async baleCacheLookup(files) {
    const cache = await this.baleFileCache();
    const hits = [];
    for (const f of files) {
      const key = this.baleCacheKey(f);
      const hit = key && cache[key];
      if (!hit || !hit.fileId) return null;
      hits.push({ key, ...hit });
    }
    return hits.length ? hits : null;
  }
  async baleCacheStore(file, method, field, result) {
    const key = this.baleCacheKey(file);
    if (!key || !result) return;
    const media = field === "photo"
      ? (Array.isArray(result.photo) ? result.photo[result.photo.length - 1] : null)
      : result[field];
    if (!media || !media.file_id) return;
    const cache = await this.baleFileCache();
    if (this.fileCacheCount === undefined) {
      this.fileCacheCount = Object.keys(cache).length;
    }
    if (!cache[key]) this.fileCacheCount++;
    cache[key] = { fileId: media.file_id, method, field, at: Date.now() };
    while (this.fileCacheCount > 500) {
      for (const k in cache) { delete cache[k]; break; }
      this.fileCacheCount--;
    }
    this.fileCacheDirty = true;
  }
  async baleCacheEvict(hits) {
    const cache = await this.baleFileCache();
    for (const h of hits || []) delete cache[h.key];
    this.fileCacheDirty = true;
  }
  async recordDelivery(job, method, result, opts = {}) {
    const ids = (Array.isArray(result) ? result : [result])
      .map((m) => m && m.message_id).filter((v) => v !== undefined && v !== null);
    // Remember every message sent to the owner for this job so the
    // recipient fan-out can copyMessage them without re-uploading.
    if (job && ids.length && job.kind !== "fanout" && !opts.skipSentIds) {
      job.sentIds = [...(job.sentIds || []), ...ids];
      // postmsgs mapping persists once in completeJob.
    }
    this.lastDeliveryMem = {
      at: Date.now(), method, ok: true, messageIds: ids,
      jobId: job ? job.id : null,
      channelId: job ? String(job.channelId) : null,
      msgIds: job ? (job.messages || []).map((m) => m.id) : [],
    };
    this.lastDeliveryDirty = true;
    // Aggregate per job: one log line at job completion instead of
    // one per part/message (observability events on big files).
    if (job && job.id) {
      const agg = this.deliveryLogMem.get(job.id)
        || { methods: {}, ids: [] };
      agg.methods[method] = (agg.methods[method] || 0) + 1;
      agg.ids.push(...ids);
      this.deliveryLogMem.set(job.id, agg);
    } else {
      console.log("bale delivered", method, "message_ids", ids.join(","));
    }
  }
  // Multipart delivery with ordered sentIds: a parallel part that
  // lands before its predecessor is held in partSentIds and flushed
  // into sentIds only in part order, so recipient copies and the
  // delete mapping keep part order even after an out-of-order retry.
  async recordPartDelivery(job, key, nextKey, method, result) {
    await this.recordDelivery(job, method, result, { skipSentIds: true });
    const ids = (Array.isArray(result) ? result : [result])
      .map((m) => m && m.message_id).filter((v) => v !== undefined && v !== null);
    if (!job.partSentIds) job.partSentIds = {};
    if (!job.partSentCursor) job.partSentCursor = key;
    job.partSentIds[key] = { ids, nextKey };
    while (job.partSentCursor && job.partSentIds[job.partSentCursor]) {
      const cur = job.partSentIds[job.partSentCursor];
      job.sentIds = [...(job.sentIds || []), ...cur.ids];
      delete job.partSentIds[job.partSentCursor];
      job.partSentCursor = cur.nextKey;
    }
    if (!Object.keys(job.partSentIds).length) delete job.partSentIds;
  }
  async deliveredMap(channelId) {
    if (!this.deliveredMapMem) this.deliveredMapMem = new Map();
    const key = String(channelId);
    if (!this.deliveredMapMem.has(key)) {
      this.deliveredMapMem.set(key,
        await this.get(`delivered-map:${key}`, { ids: [], maxId: 0, posts: {} }));
    }
    return this.deliveredMapMem.get(key);
  }
  async markJobDelivered(job) {
    const maxId = Math.max(0, ...job.messages.map((m) => m.id));
    if (/^\d+$/.test(String(job.channelId)) && maxId) {
      const key = `delivered-map:${job.channelId}`;
      const cur = await this.deliveredMap(job.channelId);
      cur.ids = [...new Set([...(cur.ids || []),
        ...job.messages.map((m) => m.id)])].slice(-200);
      cur.maxId = Math.max(cur.maxId || 0, maxId);
      cur.at = Date.now();
      // postmsgs merged into delivered-map: one record per channel
      // carries delete-button message ids (last 50 posts).
      if (job.kind !== "group-relay" && job.sentIds?.length) {
        cur.posts = cur.posts || {};
        cur.posts[String((job.messages[0] && job.messages[0].id) || job.id)] = {
          chatId: this.adminId(), ids: [...new Set(job.sentIds)],
          msgIds: job.messages.map((m) => m.id),
          title: job.title || null, at: Date.now(),
        };
        const keys = Object.keys(cur.posts);
        for (const k of keys.slice(0, Math.max(0, keys.length - 50))) {
          delete cur.posts[k];
        }
      }
      await this.put(key, cur);
      const pending = await this.readPending();
      const curP = pending[String(job.channelId)];
      pending[String(job.channelId)] = {
        maxId: Math.max(maxId, (curP && curP.maxId) || 0),
        // Coalesce read marks: first delivery opens a ~2min window,
        // later deliveries in it just raise maxId (one readHistory).
        readyAt: (curP && curP.readyAt) || Date.now() + READ_MARK_COALESCE_MS,
        attempts: (curP && curP.attempts) || 0,
      };
      this.readPendingDirty = true;
      const channels = await this.channels();
      const ch = channels.find((c) => String(c.id) === String(job.channelId));
      if (ch && maxId > (ch.lastDeliveredId || 0)) {
        ch.lastDeliveredId = maxId;
        await this.saveChannels(channels);
      }
    }
  }
  async isDelivered(channelId, msgId) {
    const map = await this.deliveredMap(channelId);
    // Exact ids only: maxId is a watermark, NOT proof every earlier
    // post was delivered (a missed post below a later delivery must
    // stay recoverable, never silently treated as delivered).
    return !!(map && (map.ids || []).includes(Number(msgId)));
  }
  // Send any caption overflow text, then finish. Returns true when the
  // job is fully delivered and deleted.
  async completeJob(job) {
    if (job.captionOverflow && !job.captionOverflowSent) {
      const full = `📢 <b>${esc(job.title)}</b>\n\n${esc(job.captionOverflow)}`;
      const chunks = [];
      for (let i = 0; i < full.length; i += 3800) chunks.push(full.slice(i, i + 3800));
      job.captionTextIdx = job.captionTextIdx || 0;
      const result = await this.baleSend(chunks[job.captionTextIdx] || chunks[0],
        job.captionTextIdx >= chunks.length - 1 ? this.deleteButton(job) : null);
      await this.recordDelivery(job, "sendMessage(caption)", result);
      job.captionTextIdx++;
      if (job.captionTextIdx < chunks.length) { await this.saveJob(job); return false; }
      job.captionOverflowSent = true;
    }
    if (job.captionFollowUp !== undefined && !job.captionFollowUpSent) {
      // Sticker attribution: sendSticker has no caption, so the channel
      // title (+ caption text if any) follows as its own message. It is
      // part of the job: delivery/read-mark only after it lands too.
      const body = job.captionFollowUp
        ? `📢 <b>${esc(job.title)}</b>\n\n${esc(job.captionFollowUp)}`
        : `📢 <b>${esc(job.title)}</b>`;
      const chunks = [];
      for (let i = 0; i < body.length; i += 3800) chunks.push(body.slice(i, i + 3800));
      job.captionTextIdx = job.captionTextIdx || 0;
      const result = await this.baleSend(chunks[job.captionTextIdx] || chunks[0],
        job.captionTextIdx >= chunks.length - 1 ? this.deleteButton(job) : null);
      await this.recordDelivery(job, "sendMessage(sticker-caption)", result);
      job.captionTextIdx++;
      if (job.captionTextIdx < chunks.length) { await this.saveJob(job); return false; }
      job.captionFollowUpSent = true;
    }
    await this.markJobDelivered(job); // incl. delete-button mapping
    // Recipient fan-out: copy the owner's delivered messages to every
    // enabled extra recipient as its own queued job, so one blocked
    // recipient never blocks the owner delivery or the other copies.
    // Fan-out to recipients. Manual t.me link
    // transfers go ONLY to the owner, and a channel whose
    // «ارسال به بقیه» toggle is off stays owner-only too.
    if (!job.noFanout && !job.manualLink && job.shareToOthers !== false
        && job.sentIds && job.sentIds.length) {
      const seenIds = new Set([this.adminId()]);
      const extras = [];
      for (const r of await this.recipients()) {
        if (r.enabled === false || seenIds.has(String(r.id))) continue;
        seenIds.add(String(r.id)); extras.push(r);
      }
      if (extras.length) {
        this.queueFanoutMem({
          kind: "fanout", stage: "fanout",
          channelId: `fanout:${job.channelId}`,
          title: job.title, username: job.username || null,
          messages: job.messages.map((m) => ({ id: m.id })),
          sourceChat: this.adminId(),
          sourceIds: [...job.sentIds],
          ...(job.albumFanout ? { albumFanout: job.albumFanout } : {}),
          fanoutRecipients: extras.map((r) => ({
            id: String(r.id), title: r.title || null,
            next: 0, attempts: 0, transientAttempts: 0,
            readyAt: 0, resultIds: [], missing: 0, status: "pending",
          })),
          totalSize: 0, readyAt: Date.now(),
        });
        await this.alarmAt(Date.now() + 100).catch(() => {});
      }
    }
    if (job.needsDeleteFollowup && !job.deleteFollowupSent) {
      // Albums (sendMediaGroup) cannot carry an inline button, so a
      // small follow-up carries 🗑; it deletes itself with the post.
      const result = await this.baleSend(
        `📢 <b>${esc(job.title)}</b>`, this.deleteButton(job));
      await this.recordDelivery(job, "sendMessage(delete-button)", result);
      job.deleteFollowupSent = true;
    }
    await this.deleteJob(job);
    return true;
  }
  // Copy owner-delivered messages to extra recipients from ONE
  // aggregate job: per-item copyMessage (Bale has no copyMessages
  // handler, live-verified "handler not found", so never try it),
  // up to FANOUT_PARALLEL recipients at once, per-recipient order
  // preserved. Transient trouble (incl. 429 retry_after) defers only that
  // recipient; a permanent error retries 3 rounds, then warns the
  // owner naming the recipient and skips it. Owner-deleted source
  // messages skip silently.
  // Shared album buffers for recipient fan-out: when the whole album
  // fits the 19MB memory cap, download it from Telegram ONCE and let
  // every recipient send sendMediaGroup multipart from the same
  // in-memory buffers (parallel waves of FANOUT_PARALLEL). The
  // promise lives on the memory-only fan-out job, so concurrent and
  // later recipients share one download; a failed download clears
  // the promise so a retry can fetch again. Buffers are dropped
  // when the fan-out job finishes. Returns null for albums over the
  // cap (caller streams group-by-group per recipient instead).
  async fanoutAlbumBuffers(job, album, pseudo) {
    const tgFiles = album.tgFiles || [];
    const total = tgFiles.reduce((a, f) => a + (f.size || 0), 0);
    if (total > ALBUM_MEMORY_CAP) return null;
    if (!job._albumSharedPromise) {
      job._albumSharedPromise = (async () => {
        const settled = await mapParallel(tgFiles, 4,
          (f, i) => this.downloadRange(pseudo, i, 0, f.size));
        const failed = settled.find((r) => r.status === "rejected");
        if (failed) throw failed.reason;
        const buffers = settled.map((r) => r.value);
        return buffers;
      })().catch((err) => {
        job._albumSharedPromise = null;
        throw err;
      });
    }
    return job._albumSharedPromise;
  }
  // Album to one recipient as a real media group. First try the
  // owner's Bale file_ids (no bytes); if Bale's owner result had
  // none, or Bale rejects file_id media, send sendMediaGroup
  // multipart attach:// from the shared buffers downloaded once
  // from Telegram (albums over the memory cap stream group-by-group
  // per recipient). Singles are only the caller's last-resort
  // fallback. Returns items delivered; r.next advances per
  // confirmed chunk, never re-sends.
  async sendFanoutAlbum(job, r, album) {
    let sentCount = 0;
    const note = (result, chunkLen, mode) => {
      const items = Array.isArray(result) ? result
        : (result && Array.isArray(result.messages) ? result.messages : [result]);
      const ids = items.map((m) => m && m.message_id)
        .filter((v) => v !== undefined && v !== null);
      if (!ids.length) {
        const err = new Error("bale sendMediaGroup(fanout): ok but no message_id");
        err.baleMethod = "sendMediaGroup"; err.baleStatus = 502;
        throw err;
      }
      (r.resultIds ||= []).push(...ids);
      sentCount += ids.length;
      r.next += ids.length;
      return ids.length >= chunkLen;
    };
    if (album.media && album.media.length) {
      try {
        for (const chunk of fanoutAlbumChunks(album)) {
          const result = await this.bale("sendMediaGroup", {
            chat_id: r.id, media: JSON.stringify(chunk),
          });
          if (!note(result, chunk.length, "file_id")) return sentCount;
        }
        return sentCount;
      } catch (err) {
        if (sentCount > 0 || classifyBaleError(err) === "transient") throw err;
        console.log("fanout album file_id rejected, re-upload fallback",
          String((err && err.message) || err).slice(0, 160));
      }
    } else {
      console.log("fanout album no file_ids, re-upload from telegram",
        album.count, "items");
    }
    const tgFiles = album.tgFiles || [];
    if (tgFiles.length !== album.count) {
      throw new Error("fanout album: no file_ids and no tg specs");
    }
    const pseudo = {
      channelId: String(job.channelId).replace(/^fanout:/, ""),
      files: tgFiles,
    };
    const groups = fanoutAlbumGroups(tgFiles);
    if (!groups) {
      // One item alone exceeds Bale's upload cap: it cannot ride in
      // a multipart album. Throwing here lets the caller copy the
      // owner's messages singly (the owner got split parts).
      throw new Error("fanout album: item exceeds Bale upload cap");
    }
    // Whole album within the memory cap: one shared download for
    // all recipients. Over the cap: download each group per
    // recipient and drop it after the send, so RAM stays bounded.
    const shared = await this.fanoutAlbumBuffers(job, album, pseudo);
    for (const group of groups) {
      const form = new FormData();
      form.append("chat_id", r.id);
      const media = [];
      for (let i = 0; i < group.length; i++) {
        const idx = group[i];
        const f = tgFiles[idx];
        const data = shared
          ? shared[idx]
          : await this.downloadRange(pseudo, idx, 0, f.size);
        form.append(`file${i}`,
          new Blob([data], { type: f.mime || "application/octet-stream" }),
          f.fileName || `file${i}`);
        media.push({
          type: f.kind === "photo" ? "photo" : "video",
          media: `attach://file${i}`,
          ...(idx === 0 && album.caption
            ? { caption: album.caption } : {}),
        });
      }
      form.append("media", JSON.stringify(media));
      const result = await this.bale("sendMediaGroup", null, form);
      if (!note(result, group.length, shared ? "shared" : "reupload")) break;
    }
    return sentCount;
  }
  async fanoutCopyRecipient(job, r, deadline) {
    const sourceIds = job.sourceIds || [];
    const album = job.albumFanout;
    while (r.next < sourceIds.length && Date.now() < deadline) {
      // Album segment: one sendMediaGroup per recipient from the
      // owner's file_ids, so recipients get an album, not singles.
      if (album && !r.albumDone && r.next >= album.start
          && r.next < album.start + album.count) {
        if (r.next > album.start) {
          // Partial album already advanced: earlier items went as
          // singles; finish the rest the same way, no re-send.
          r.albumDone = true;
        } else {
          try {
            const sentCount = await this.sendFanoutAlbum(job, r, album);
            r.albumDone = true;
            if (sentCount < album.count) r.albumPartial = true;
            r.attempts = 0; r.transientAttempts = 0; r.readyAt = 0;
            continue;
          } catch (err) {
            const desc = String((err && err.message) || err);
            if (classifyBaleError(err) === "transient"
                && r.next === album.start) {
              r.transientAttempts = (r.transientAttempts || 0) + 1;
              r.readyAt = Date.now() + (err.baleRetryAfter
                ? (Number(err.baleRetryAfter) + 1) * 1000
                : baleBackoffMs(r.transientAttempts - 1));
              return;
            }
            // Permanent rejection (or failure after a partial album):
            // never re-send the whole album; remaining items copy
            // singly so the post still arrives.
            console.log("fanout album rejected, single-copy fallback",
              desc.slice(0, 120));
            r.albumDone = true; r.albumFallback = true;
            continue;
          }
        }
      }
      let batchEnd = r.next + FANOUT_BATCH;
      if (album && !r.albumDone && r.next < album.start) {
        batchEnd = Math.min(batchEnd, album.start);
      }
      const batch = sourceIds.slice(r.next, batchEnd);
      try {
        for (const sourceId of batch) {
          try {
            const result = await this.bale("copyMessage", {
              chat_id: r.id,
              from_chat_id: job.sourceChat,
              message_id: sourceId,
            });
            if (result && result.message_id !== undefined) {
              (r.resultIds ||= []).push(result.message_id);
            }
          } catch (err) {
            if (/message not found|message_id_invalid/i
                .test(String((err && err.message) || err))) {
              console.log("fanout source message gone, skipping", sourceId);
              r.missing = (r.missing || 0) + 1;
            } else throw err;
          }
          r.next++;
        }
        r.attempts = 0; r.transientAttempts = 0; r.readyAt = 0;
      } catch (err) {
        const desc = String((err && err.message) || err);
        if (classifyBaleError(err) === "transient") {
          r.transientAttempts = (r.transientAttempts || 0) + 1;
          r.readyAt = Date.now() + (err.baleRetryAfter
            ? (Number(err.baleRetryAfter) + 1) * 1000
            : baleBackoffMs(r.transientAttempts - 1));
          return;
        }
        r.attempts = (r.attempts || 0) + 1;
        r.error = desc.slice(0, 160);
        if (r.attempts >= BALE_PERMANENT_MAX_ATTEMPTS) {
          r.status = "error";
          if (!r.warned) {
            r.warned = true;
            await this.warnPost(job,
              `ارسال پست کانال «${job.title}» به گیرنده ${r.title || r.id} (${r.id}) ناموفق بود: ${desc.slice(0, 140)}`)
              .catch(() => {});
          }
        } else {
          r.readyAt = Date.now() + 30_000 * r.attempts;
        }
        return;
      }
    }
    if (r.next >= sourceIds.length) r.status = "ok";
  }
  // Memory-only fan-out queue (owner decision: recipient copies are
  // NOT recorded in the database). In-process dedupe by
  // channel+first msg+source ids prevents a re-triggered completeJob
  // from copying twice in the same process; a restart loses pending
  // copies (accepted tradeoff).
  queueFanoutMem(job) {
    const key = `${job.channelId}:${(job.messages[0] || {}).id || ""}`
      + `:${(job.sourceIds || []).join(",")}`;
    const now = Date.now();
    for (const [k, ts] of this.fanoutSeenMem) {
      if (now - ts > 6 * 3600_000) this.fanoutSeenMem.delete(k);
    }
    if (this.fanoutSeenMem.has(key)) return false;
    this.fanoutSeenMem.set(key, now);
    job.id = `fanout-mem-${++this.fanoutSeq}`;
    this.fanoutQueue.push(job);
    return true;
  }
  async processFanoutMem() {
    const job = this.fanoutQueue[0]; // strict post order
    if (!job) return false;
    if (!quotaAllowsJob(job, this.quotaRescueLevelMem || 0)) {
      job.readyAt = Date.now() + 60_000; // rescue: defer in memory
      return false;
    }
    if ((job.readyAt || 0) > Date.now()) return false;
    const done = await this.fanoutStep(job);
    if (done) {
      job._albumSharedPromise = null; // drop shared album buffers
      this.fanoutQueue.shift();
    }
    return true;
  }
  async fanoutStep(job) {
    const recipients = normalizeFanoutRecipients(job);
    const deadline = Date.now() + 8_000;
    for (;;) {
      const now = Date.now();
      const ready = recipients.filter((r) => r.status === "pending"
        && (r.readyAt || 0) <= now);
      if (!ready.length) break;
      await Promise.all(ready.slice(0, FANOUT_PARALLEL)
        .map((r) => this.fanoutCopyRecipient(job, r, deadline)));
      if (Date.now() >= deadline) break;
    }
    const pending = recipients.filter((r) => r.status === "pending");
    if (pending.length) {
      job.readyAt = Math.min(
        ...pending.map((r) => Math.max(r.readyAt || 0, Date.now() + 100)));
      return false;
    }
    return true;
  }
  // channels.readHistory for delivered posts: batched (coalesce
  // window preserved), over the persistent monitoring connection
  // (no fresh connection), parallel cap 4. Failures retry with
  // backoff and never affect delivery.
  async processReadMarks() {
    const pending = await this.readPending();
    const now = Date.now();
    const due = Object.entries(pending).filter(([, v]) => (v.readyAt || 0) <= now);
    if (!due.length) return false;
    const channels = await this.channels();
    const byId = new Map(channels.map((c) => [String(c.id), c]));
    const conn = await this.openMonitorConnection();
    let flooded = false;
    try {
      for (let i = 0; i < due.length && !flooded; i += 4) {
        const wave = due.slice(i, i + 4);
        await Promise.all(wave.map(async ([channelId, v]) => {
          const ch = byId.get(channelId);
          if (!ch) { delete pending[channelId]; return; }
          try {
            await conn.call(encodeReadHistory(ch.id, ch.accessHash, v.maxId),
              { decode: parseBool, timeoutMs: 25_000 });
            // A newer delivery may have raised maxId meanwhile.
            if (pending[channelId] && pending[channelId].maxId <= v.maxId) {
              delete pending[channelId];
            }
                } catch (err) {
            v.attempts = (v.attempts || 0) + 1;
            v.readyAt = Date.now() + Math.min(600_000, 30_000 * 2 ** Math.min(v.attempts, 5));
            console.error("readHistory failed", channelId,
              String((err && err.message) || err).slice(0, 120));
            if (/FLOOD/.test(String(err.message))) flooded = true;
            if (/transport|timeout|closed/i.test(String(err.message))) {
              this.dropMonitorConnection(conn);
            }
          }
        }));
      }
    } finally {
      this.readPendingDirty = true;
      await this.flushBatchedState(true).catch(() => {});
    }
    return true;
  }
  // 🗑 button under every channel post delivered to the owner.
  // Callback carries channel+first msg id; the full list of Bale
  // message ids for the post accumulates in DO via recordDelivery.
  deleteButton(job) {
    if (!job || job.kind === "fanout" || job.kind === "group-relay"
        || !job.messages || !job.messages.length
        || !/^\d+$/.test(String(job.channelId))) return null;
    return { inline_keyboard: [[{
      text: "🗑 حذف",
      callback_data: `del:${job.channelId}:${(job.messages[0] && job.messages[0].id) || job.id}`,
    }]] };
  }
  // 🗑 pressed: delete the post's Bale message(s) from the owner chat
  // and its DB records (mapping, delivery marks, queued job/chunks,
  // parked record). The seen-table row stays as a minimal tombstone
  // so monitoring/sweep never re-forwards the deleted post.
  async deleteDeliveredPost(channelId, msgId) {
    const key = `postmsgs:${channelId}:${msgId}`;
    const dmap = await this.deliveredMap(channelId);
    const rec = (dmap.posts && dmap.posts[String(msgId)])
      || await this.get(key, null);
    const ids = (rec && rec.ids) || [];
    const chatId = (rec && rec.chatId) || this.adminId();
    // Delete all of the post's Bale messages concurrently (cap 5);
    // one failure never blocks the rest, transient failures retry
    // once after retry_after/backoff. DB cleanup + tombstone below
    // run regardless, exactly as before.
    const results = await mapParallel(ids, DELETE_PARALLEL, async (id) => {
      try {
        await this.bale("deleteMessage", { chat_id: chatId, message_id: id });
      } catch (err) {
        if (classifyBaleError(err) !== "transient") throw err;
        const wait = Math.min(10_000,
          ((err && err.baleRetryAfter) || 1) * 1000);
        await new Promise((r) => setTimeout(r, wait));
        await this.bale("deleteMessage", { chat_id: chatId, message_id: id });
      }
      return id;
    });
    let deleted = 0;
    results.forEach((r, i) => {
      if (r.status === "fulfilled") deleted++;
      else console.error("deleteMessage failed", ids[i],
        String((r.reason && r.reason.message) || r.reason).slice(0, 120));
    });
    const msgIds = (rec && rec.msgIds) || [Number(msgId)];
    for (const m of msgIds) {
      this.markSeen(channelId, m); // tombstone: never re-forward
    }
    await this.del(key);
    if (dmap.posts && dmap.posts[String(msgId)]) {
      delete dmap.posts[String(msgId)];
      await this.put(`delivered-map:${channelId}`, dmap);
    }
    for (const j of await this.listJobs()) {
      if (String(j.channelId) === String(channelId)
          && j.messages.some((m) => msgIds.includes(m.id))) {
        await this.deleteJob(j);
      }
    }
    this.fanoutQueue = this.fanoutQueue.filter((j) =>
      !(String(j.channelId) === `fanout:${channelId}`
        && j.messages.some((m) => msgIds.includes(m.id))));
    const parked = await this.listKv({ prefix: "parked:" });
    for (const [k, v] of parked.entries()) {
      if (v && String(v.channelId) === String(channelId)
          && (v.msgIds || []).some((m) => msgIds.includes(m))) {
        await this.del(k);
      }
    }
    console.log("post deleted by button", channelId, msgId,
      "bale messages", deleted, "/", ids.length);
    return { deleted, total: ids.length };
  }
  async baleSend(text, markup, chatId) {
    return this.bale("sendMessage", {
      chat_id: chatId || this.adminId(), text, parse_mode: "HTML",
      ...(markup ? { reply_markup: markup } : {}),
    });
  }
  async warn(text) {
    try {
      const result = await this.baleSend(`⚠️ ${esc(text)}`);
      await this.recordDelivery(null, "sendMessage(warn)", result);
    } catch (err) {
      console.error("bale warn failed", String((err && err.message) || err));
    }
  }
  // Warning about a specific post: same text, with the post hyperlink
  // as the very last line (errors, over-cap skips, failed recipients).
  async warnPost(job, text) {
    const link = this.postHyperlink(job);
    try {
      const result = await this.baleSend(
        `⚠️ ${esc(text)}${link ? `\n\n${link}` : ""}`);
      await this.recordDelivery(null, "sendMessage(warn)", result);
    } catch (err) {
      console.error("bale warn failed", String((err && err.message) || err));
    }
  }

  // ---------- two-way group relay (Bale group <-> TG group) ----------
  // Separate Telegram BOT (TG_BOT_TOKEN); the MTProto user session is
  // never used here. Routes/settings live in DO storage and are managed
  // from the Bale bot. Relay jobs ride the same persistent queue.
  async groupRoutes() { return this.cachedKv("group-routes", []); }
  async saveGroupRoutes(routes) {
    await this.put("group-routes", routes);
  }
  tgBotConfigured() { return !!this.env.TG_BOT_TOKEN; }

  async tgBot(method, payload, form) {
    if (!this.tgBotConfigured()) {
      const err = new Error(`tg ${method}: TG_BOT_TOKEN not set`);
      err.tgMethod = method; err.tgStatus = 0;
      throw err;
    }
    const url = `${TG_API}/bot${this.env.TG_BOT_TOKEN}/${method}`;
    const init = form
      ? { method: "POST", body: form }
      : {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(payload || {}),
        };
    let res;
    try {
      res = await fetchWithTimeout(url, init, 60_000);
    } catch (cause) {
      const err = new Error(`tg ${method}: network ${String((cause && cause.message) || cause).slice(0, 120)}`);
      err.tgMethod = method; err.tgStatus = 0;
      throw err;
    }
    const data = await res.json().catch(() => ({}));
    if (!data.ok) {
      const retryAfter = data.parameters && data.parameters.retry_after;
      const err = new Error(`tg ${method}: ${data.description || res.status}` +
        (retryAfter ? ` retry after ${retryAfter}` : ""));
      err.tgMethod = method;
      err.tgStatus = res.status;
      err.tgRetryAfter = retryAfter || null;
      throw err;
    }
    if (/^send/.test(method)) {
      const ids = (Array.isArray(data.result) ? data.result : [data.result])
        .map((m) => m && m.message_id).filter((v) => v !== undefined && v !== null);
      if (!ids.length) {
        const err = new Error(`tg ${method}: ok but no message_id`);
        err.tgMethod = method; err.tgStatus = res.status;
        throw err;
      }
    }
    return data.result;
  }

  // Reply threading: remember source -> copy and copy -> source so a
  // reply on either side attaches to the counterpart message.
  async relayLinks() {
    if (!this.relayLinksMem) {
      this.relayLinksMem = await this.get("relay-links", {});
    }
    return this.relayLinksMem;
  }
  async rememberRelayLink(direction, srcChat, srcMsgId, destChat, destMsgId) {
    if (destMsgId === undefined || destMsgId === null) return;
    const reverse = direction === "tg2bale" ? "bale2tg" : "tg2bale";
    const links = await this.relayLinks();
    if (this.relayLinksCount === undefined) {
      this.relayLinksCount = Object.keys(links).length;
    }
    for (const k of [`${direction}:${srcChat}:${srcMsgId}:${destChat}`,
      `${reverse}:${destChat}:${destMsgId}:${srcChat}`]) {
      if (!links[k]) this.relayLinksCount++;
    }
    links[`${direction}:${srcChat}:${srcMsgId}:${destChat}`] = String(destMsgId);
    links[`${reverse}:${destChat}:${destMsgId}:${srcChat}`] = String(srcMsgId);
    while (this.relayLinksCount > 2000) {
      for (const k in links) { delete links[k]; break; }
      this.relayLinksCount--;
    }
    this.relayLinksDirty = true;
  }
  async relayReplyTarget(direction, srcChat, repliedMsgId, destChat) {
    if (!repliedMsgId) return null;
    const links = await this.relayLinks();
    const direct = links[`${direction}:${srcChat}:${repliedMsgId}:${destChat}`];
    if (direct) return Number(direct);
    const reverse = direction === "tg2bale" ? "bale2tg" : "tg2bale";
    const origin = links[`${reverse}:${destChat}:${repliedMsgId}:${srcChat}`];
    return origin ? Number(origin) : null;
  }

  // Enqueue one relay message (or a flushed album) as a queue job.
  // Dedupe by direction+chat+message in the seen table: webhook/poll
  // redelivery collapses, and a relayed copy can never re-enter.
  async enqueueRelay(direction, route, messages, receivedAt = Date.now()) {
    const srcChat = direction === "tg2bale" ? route.tg : route.bale;
    const destChat = direction === "tg2bale" ? route.bale : route.tg;
    const fresh = [];
    for (const m of messages) {
      const key = `relay:${direction}:${srcChat}:${m.message_id}`;
      if (this.isSeen(key, 0)) continue;
      this.markSeen(key, 0);
      fresh.push(m);
    }
    if (!fresh.length) return null;
    const first = fresh[0];
    const sentAt = first.date ? first.date * 1000 : null;
    const tpl = await this.templateSettings();
    const body = composeRelayBody(first, direction === "tg2bale" ? "telegram" : "bale",
      expandEntities, {
        showSender: tpl.showSender,
        forwardTemplate: tpl.forward,
        captionPrefix: tpl.captionPrefix,
      });
    const mediaItems = fresh.map((m) => {
      const media = pickBotMedia(m);
      return media ? { msgId: m.message_id, ...media } : null;
    }).filter(Boolean);
    // Poll/location/venue/contact/dice carry no downloadable file;
    // they are re-sent natively at the destination (fresh poll/dice).
    const special = mediaItems.length ? null : pickBotSpecial(first);
    const replied = fresh.find((m) => m.reply_to_message
      && m.reply_to_message.message_id !== undefined);
    const job = {
      kind: "group-relay",
      direction,
      routeId: route.id,
      // channelId doubles as the per-route ordering lane in tick().
      channelId: `relay:${route.id}:${direction}`,
      title: direction === "tg2bale" ? (route.tgTitle || "گروه تلگرام")
        : (route.baleTitle || "گروه بله"),
      srcChat: String(srcChat),
      destChat: String(destChat),
      messages: fresh.map((m) => ({ id: m.message_id })),
      body,
      special,
      mediaItems,
      replyToSrcId: replied ? replied.reply_to_message.message_id : null,
      totalSize: mediaItems.reduce((a, f) => a + (f.size || 0), 0),
      readyAt: Date.now(),
      receivedAt,
      sentAt,
      stage: mediaItems.length ? "relay-download" : "relay-upload",
      fileIdx: 0,
      files: mediaItems.map((f) => ({
        ...f, downloaded: 0, crc: 0, done: false, rowSize: ROW_NEW,
        fileName: f.filename,
      })),
    };
    if (direction === "tg2bale" && job.files.length) {
      const hits = await this.baleCacheLookup(job.files);
      if (hits) { job.baleCache = hits; job.stage = "relay-upload"; }
    }
    const enqueued = await this.enqueue(job);
    // Realtime lane: attempt delivery NOW, inside the webhook/poll
    // invocation that received the message, instead of waiting for an
    // alarm tick that may be queued behind monitor sweeps and channel
    // download bursts (that queueing cost 5-14s per relay message).
    // The persistent job already exists, so a failure here simply
    // leaves it queued with backoff — outage behavior is unchanged.
    // Order per route lane is preserved: if an earlier relay job for
    // the same lane is still queued, this one waits its turn in tick.
    const earlier = (await this.listJobs()).some((j) =>
      j.id < enqueued.id && j.kind === "group-relay"
      && String(j.channelId) === String(enqueued.channelId));
    if (!earlier) await this.processRelayNow(enqueued);
    else await this.alarmAt(Date.now() + 100).catch(() => {});
    return enqueued;
  }

  // Drive one relay job through download+upload immediately, looping
  // stages until it is delivered, parked, or scheduled for retry.
  async processRelayNow(job) {
    for (let i = 0; i < 6; i++) {
      const cur = this.jobsMem ? this.jobsMem.get(job.id) || null
        : await this.get(`job:${job.id}`, null);
      if (!cur) return true; // delivered or parked
      if ((cur.readyAt || 0) > Date.now()) break; // retry scheduled
      if (cur.direction === "tg2bale" && cur.stage === "relay-upload"
          && (await this.get("bale-down-until", 0)) > Date.now()) break;
      await this.processJobStep(cur);
    }
    const left = this.jobsMem ? this.jobsMem.get(job.id) || null
      : await this.get(`job:${job.id}`, null);
    if (left) await this.alarmAt(Date.now() + 100).catch(() => {});
    return !left;
  }

  // Album items arrive as separate updates; buffer briefly, then one
  // job carries the whole group. Tick flushes due albums.
  async withAlbumLock(key, fn) {
    const prev = this.albumLocks.get(key) || Promise.resolve();
    let release;
    const cur = new Promise((r) => { release = r; });
    this.albumLocks.set(key, prev.then(() => cur));
    await prev;
    try { return await fn(); }
    finally {
      release();
      if (this.albumLocks.get(key) === cur) this.albumLocks.delete(key);
    }
  }
  async bufferRelayAlbum(direction, route, message) {
    const srcChat = direction === "tg2bale" ? route.tg : route.bale;
    const key = `relay-album:${direction}:${srcChat}:${message.media_group_id}`;
    // Album items arrive as concurrent webhook invocations; the
    // get-push-put must be serialized or items overwrite each other.
    let readyAt = 0;
    await this.withAlbumLock(key, async () => {
      const stored = this.relayAlbumMem && this.relayAlbumMem.has(key)
        ? structuredClone(this.relayAlbumMem.get(key))
        : await this.get(key, null);
      const items = stored && Array.isArray(stored.items) ? stored.items : [];
      if (!items.some((m) => m.message_id === message.message_id)) items.push(message);
      readyAt = Date.now() + RELAY_ALBUM_DELAY_MS;
      await this.put(key, {
        direction, routeId: route.id, items, readyAt,
      });
      this.relayAlbumReady.set(key, readyAt);
    });
    // Do not sleep inside this invocation: DO duration counts the
    // whole grouping window for every album item. The persisted
    // readyAt + alarm wakes a tick ~1.2s after the last item, and
    // tick flushes due albums before the other lanes. A busy tick
    // may delay the flush by seconds; completeness is preserved
    // because flushRelayAlbums re-checks readyAt under the lock.
    await this.alarmAt(readyAt + 50).catch(() => {});
  }
  async flushRelayAlbums() {
    // Load persisted relay albums once per DO instance; afterwards
    // bufferRelayAlbum/flush keep this map coherent via put/del, so
    // the 10s tick no longer lists the relay-album prefix every time.
    // A restart reloads from storage, so buffered albums survive.
    if (!this.relayAlbumMem) {
      this.relayAlbumMem = new Map(await this.listKv({ prefix: "relay-album:" }));
    }
    if (!this.relayAlbumMem.size) return false;
    const map = new Map(this.relayAlbumMem);
    const now = Date.now();
    let flushed = false;
    let nextReadyAt = Infinity;
    for (const [key, initial] of map.entries()) {
      if (!initial) { this.relayAlbumReady.delete(key); continue; }
      this.relayAlbumReady.set(key, initial.readyAt || 0);
      if ((initial.readyAt || 0) > now) {
        nextReadyAt = Math.min(nextReadyAt, initial.readyAt);
        continue;
      }
      // Claim under the album lock and re-check readiness: a late item
      // may have extended readyAt after the list snapshot.
      const stored = await this.withAlbumLock(key, async () => {
        const cur = this.relayAlbumMem && this.relayAlbumMem.has(key)
          ? structuredClone(this.relayAlbumMem.get(key))
          : await this.get(key, null);
        if (!cur || (cur.readyAt || 0) > Date.now()) return null;
        await this.del(key);
        return cur;
      });
      if (!stored) {
        // Late item extended the window (or another flush claimed
        // it): refresh the in-memory schedule from storage.
        const cur = this.relayAlbumMem && this.relayAlbumMem.has(key)
          ? this.relayAlbumMem.get(key) : await this.get(key, null);
        if (cur && (cur.readyAt || 0) > Date.now()) {
          this.relayAlbumReady.set(key, cur.readyAt);
          nextReadyAt = Math.min(nextReadyAt, cur.readyAt);
        } else this.relayAlbumReady.delete(key);
        continue;
      }
      this.relayAlbumReady.delete(key);
      const routes = await this.groupRoutes();
      const route = routes.find((r) => r.id === stored.routeId);
      if (!route || !route.enabled) continue;
      const items = [...stored.items].sort((a, b) => a.message_id - b.message_id);
      await this.enqueueRelay(stored.direction, route, items);
      flushed = true;
    }
    if (nextReadyAt !== Infinity) {
      await this.alarmAt(nextReadyAt + 50).catch(() => {});
    }
    return flushed;
  }

  async downloadBotFile(direction, file) {
    // tg2bale: download via TG bot (20MB getFile cap).
    // bale2tg: download via Bale bot.
    const isTg = direction === "tg2bale";
    const api = isTg ? TG_API : BALE_API;
    const token = isTg ? this.env.TG_BOT_TOKEN : this.env.BALE_BOT_TOKEN;
    const infoRes = await fetchWithTimeout(
      `${api}/bot${token}/getFile?file_id=${encodeURIComponent(file.fileId)}`,
      {}, 30_000);
    const info = await infoRes.json().catch(() => ({}));
    if (!info.ok) {
      const err = new Error(`${isTg ? "tg" : "bale"} getFile: ${info.description || infoRes.status}`);
      if (isTg) { err.tgMethod = "getFile"; err.tgStatus = infoRes.status; }
      else { err.baleMethod = "getFile"; err.baleStatus = infoRes.status; }
      throw err;
    }
    const path = info.result && info.result.file_path;
    if (!path) throw new Error("getFile returned no file_path");
    const res = await fetchWithTimeout(`${api}/file/bot${token}/${path}`,
      {}, 120_000);
    if (!res.ok) {
      const err = new Error(`bot file download: ${res.status}`);
      if (isTg) { err.tgMethod = "download"; err.tgStatus = res.status; }
      else { err.baleMethod = "download"; err.baleStatus = res.status; }
      throw err;
    }
    return new Uint8Array(await res.arrayBuffer());
  }

  async relayDownloadStep(job) {
    // No temp storage: bytes are fetched in relayUploadStep and held
    // only in memory (<=19MB per album slice). The persistent job is
    // the queue; on outage/crash the file is simply re-downloaded.
    for (const file of job.files || []) {
      if (isTooBigForBotApi(file.size, job.direction)) {
        file.tooBig = true; file.done = true;
      }
    }
    job.stage = "relay-upload";
    job.fileIdx = 0;
    await this.saveJob(job);
  }
  async relayBytes(job, file) {
    if (file.tooBig) return null;
    const data = await this.downloadBotFile(job.direction, file);
    if (isTooBigForBotApi(data.length, job.direction)) {
      file.tooBig = true; file.done = true;
      return null;
    }
    file.size = data.length;
    return data;
  }
  // Download a set of relay files in parallel, bounded by total bytes
  // in flight (not just file count): <=19MB and <=4 at a time.
  async relayBytesParallel(job, files) {
    const out = new Array(files.length);
    let i = 0;
    while (i < files.length) {
      const batch = [];
      let bytes = 0;
      while (i < files.length && batch.length < 4
          && (!batch.length || bytes + (files[i].size || 0) <= ALBUM_MEMORY_CAP)) {
        bytes += files[i].size || 0;
        batch.push(i++);
      }
      await Promise.all(batch.map(async (idx) => {
        out[idx] = await this.relayBytes(job, files[idx]);
      }));
    }
    return out;
  }

  async relaySendText(job, text, replyTo) {
    const payload = {
      chat_id: job.destChat, text: text.slice(0, 4096),
      parse_mode: "HTML", disable_web_page_preview: true,
      ...(replyTo ? { reply_to_message_id: replyTo } : {}),
    };
    try {
      return job.direction === "tg2bale"
        ? await this.bale("sendMessage", payload)
        : await this.tgBot("sendMessage", payload);
    } catch (err) {
      if (!replyTo) throw err;
      // Quoted message may be gone; losing the anchor beats losing
      // the message (original relay behavior).
      console.error("relay reply anchor rejected, retrying without",
        String((err && err.message) || err).slice(0, 120));
      const { reply_to_message_id, ...plain } = payload;
      return job.direction === "tg2bale"
        ? this.bale("sendMessage", plain)
        : this.tgBot("sendMessage", plain);
    }
  }

  async relayUploadStep(job) {
    const destIsBale = job.direction === "tg2bale";
    const send = (method, payload, form) => destIsBale
      ? this.bale(method, payload, form) : this.tgBot(method, payload, form);
    const replyTo = await this.relayReplyTarget(
      job.direction, job.srcChat, job.replyToSrcId, job.destChat);
    const files = (job.files || []).filter((f) => !f.tooBig);
    const tooBig = (job.files || []).filter((f) => f.tooBig);
    const sentIds = [];
    let caption = job.body ? job.body.slice(0, 1024) : null;
    if (destIsBale && files.some((f) => f.kind === "video_note")) {
      caption = [caption, "🎥 ویدیومسیج"].filter(Boolean).join("\n\n").slice(0, 1024);
    }

    if (destIsBale && job.baleCache && files.length) {
      try {
        for (let i = 0; i < job.baleCache.length; i++) {
          const h = job.baleCache[i];
          const payload = { chat_id: job.destChat, [h.field]: h.fileId };
          if (i === 0 && caption && h.method !== "sendSticker") {
            payload.caption = caption; payload.parse_mode = "HTML";
          }
          if (i === 0 && replyTo) payload.reply_to_message_id = replyTo;
          const result = await this.bale(h.method, payload);
          if (result && result.message_id !== undefined) {
            sentIds.push(result.message_id);
          }
        }
      } catch (err) {
        if (classifyBaleError(err) === "transient") throw err;
        await this.baleCacheEvict(job.baleCache);
        delete job.baleCache;
        job.stage = "relay-download";
        await this.saveJob(job, true);
        return false;
      }
      await Promise.all(job.messages.flatMap((src) => sentIds.map((destId) =>
        this.rememberRelayLink(job.direction, job.srcChat, src.id,
          job.destChat, destId))));
      await this.deleteJob(job);
      return true;
    }
    if (tooBig.length && !job.tooBigNoted) {
      const names = tooBig.map((f) => f.filename || "فایل").join("، ");
      const limit = destIsBale ? "20MB" : "50MB";
      await this.relaySendText(job,
        `${job.body ? `${job.body}\n\n` : ""}⚠️ فایل «${esc(names)}» از سقف ${limit} ربات بزرگ‌تر است و منتقل نشد.`,
        replyTo);
      await this.warn(
        `رله گروه: فایل ${names} از سقف ربات بزرگ‌تر بود و منتقل نشد.`);
      job.tooBigNoted = true;
      await this.saveJob(job);
    }

    if (!files.length && job.special && !job.specialSent) {
      // Attribution first (sender line etc.), then the native special
      // message. A permanent API rejection falls back to readable
      // text so the post is never silently dropped; transient trouble
      // rethrows and the queue retries.
      if (job.body) {
        const note = await this.relaySendText(job, job.body, replyTo);
        if (note && note.message_id !== undefined) sentIds.push(note.message_id);
        job.body = null;
        await this.saveJob(job);
      }
      const sp = specialPayload(job.special, destIsBale);
      const method = sp ? sp.method : "sendMessage";
      const payload = sp ? sp.payload
        : { text: esc(specialFallbackText(job.special) || "پیام ویژه") };
      try {
        const result = await send(method, {
          chat_id: job.destChat, ...payload,
          ...(replyTo ? { reply_to_message_id: replyTo } : {}),
        });
        if (result && result.message_id !== undefined) {
          sentIds.push(result.message_id);
        }
      } catch (err) {
        const cls = destIsBale ? classifyBaleError(err) : classifyTgError(err);
        if (cls === "transient") throw err;
        console.error("relay special rejected, text fallback", method,
          String((err && err.message) || err).slice(0, 140));
        const result = await this.relaySendText(
          job, esc(specialFallbackText(job.special)), replyTo);
        if (result && result.message_id !== undefined) {
          sentIds.push(result.message_id);
        }
      }
      job.specialSent = true;
      await this.saveJob(job);
    } else if (!files.length) {
      if (job.body && !tooBig.length) {
        const result = await this.relaySendText(job, job.body, replyTo);
        sentIds.push(result.message_id);
      }
    } else if (files.length > 1
        && files.every((f) => f.kind === "photo" || f.kind === "video")) {
      // Album as media groups: max 10 per group and, for Bale, total
      // blob bytes per request under the 20MB bot upload cap.
      const albumSlices = [];
      {
        let cur = [], curBytes = 0;
        for (const f of files) {
          const sz = f.size || 0;
          if (cur.length && (cur.length >= 10
              || curBytes + sz > ALBUM_MEMORY_CAP)) {
            albumSlices.push(cur); cur = []; curBytes = 0;
          }
          cur.push(f); curBytes += sz;
        }
        if (cur.length) albumSlices.push(cur);
      }
      for (let start = 0; start < albumSlices.length; start++) {
        const slice = albumSlices[start];
        const sliceData = await this.relayBytesParallel(job, slice);
        const form = new FormData();
        form.append("chat_id", job.destChat);
        const media = slice.map((f, i) => {
          const data = sliceData[i];
          form.append(`file${i}`,
            new Blob([data], { type: f.mime || "application/octet-stream" }), f.filename);
          return {
            type: f.kind, media: `attach://file${i}`,
            ...(start === 0 && i === 0 && caption
              ? { caption, parse_mode: "HTML" } : {}),
          };
        });
        form.append("media", JSON.stringify(media));
        if (start === 0 && replyTo) form.append("reply_to_message_id", String(replyTo));
        let result;
        try {
          result = await send("sendMediaGroup", null, form);
        } catch (err) {
          if (!(start === 0 && replyTo)) throw err;
          const retry = new FormData();
          retry.append("chat_id", job.destChat);
          retry.append("media", JSON.stringify(media));
          slice.forEach((f, i) => {
            retry.append(`file${i}`, new Blob(
              [sliceData[i]],
              { type: f.mime || "application/octet-stream" }), f.filename);
          });
          result = await send("sendMediaGroup", null, retry);
        }
        for (const m of (Array.isArray(result) ? result : [result])) {
          if (m && m.message_id !== undefined) sentIds.push(m.message_id);
        }
      }
    } else {
      for (let i = 0; i < files.length; i++) {
        const file = files[i];
        const data = await this.relayBytes(job, file);
        if (!data) continue; // too big: noted above / on retry
        // Voice stays voice both ways; a Telegram video note has no
        // Bale equivalent, so to Bale it goes as a round sendVideo
        // (width/height/duration preserved), to Telegram as a real
        // sendVideoNote. Sticker fallbacks live in relaySendAttempts.
        const attempts = relaySendAttempts(file, destIsBale);
        // Bale permission_denied on a document: retry same bytes with
        // neutral names (.bin, then .txt) before giving up.
        if (destIsBale && attempts.some(([m]) => m === "sendDocument")) {
          attempts.push(
            ["sendDocument", "document", `file_${file.msgId || i}.bin`,
              "application/octet-stream"],
            ["sendDocument", "document", `file_${file.msgId || i}.txt`,
              "text/plain"]);
        }
        let result = null, lastErr = null;
        for (const [method, field, nameOverride, mimeOverride] of attempts) {
          const form = new FormData();
          form.append("chat_id", job.destChat);
          if (i === 0 && caption && method !== "sendSticker") {
            form.append("caption", caption);
            form.append("parse_mode", "HTML");
          }
          if (method === "sendSticker" && file.emoji) form.append("emoji", file.emoji);
          if (file.duration && (method === "sendVideo" || method === "sendAudio"
              || method === "sendVoice" || method === "sendVideoNote")) {
            form.append(method === "sendVideoNote" ? "length" : "duration",
              String(Math.round(file.duration)));
          }
          if (method === "sendVideo") {
            if (file.width) form.append("width", String(file.width));
            if (file.height) form.append("height", String(file.height));
            form.append("supports_streaming", "true");
          }
          if (method === "sendAudio") {
            if (file.title) form.append("title", file.title);
            if (file.performer) form.append("performer", file.performer);
          }
          if (i === 0 && replyTo) form.append("reply_to_message_id", String(replyTo));
          form.append(field,
            new Blob([data], { type: mimeOverride || file.mime || "application/octet-stream" }),
            nameOverride || file.filename);
          try {
            result = await send(method, null, form);
            break;
          } catch (err) {
            lastErr = err;
            console.error("relay media attempt failed", method,
              String((err && err.message) || err).slice(0, 140));
            // Transient destination trouble must retry the SAME method
            // from the queue, not downgrade voice->document etc.
            const cls = destIsBale ? classifyBaleError(err) : classifyTgError(err);
            if (cls === "transient") throw err;
          }
        }
        if (!result) throw lastErr;
        if (result.message_id !== undefined) sentIds.push(result.message_id);
        if (destIsBale) {
          const used = attempts[0];
          await this.baleCacheStore(file, used[0], used[1], result)
            .catch(() => {});
        }
        // Sticker carries no caption: attribution follows as text.
        if (i === 0 && caption && file.sticker) {
          const note = await this.relaySendText(job, caption, null);
          if (note && note.message_id !== undefined) sentIds.push(note.message_id);
        }
      }
    }

    await Promise.all(job.messages.flatMap((src) => sentIds.map((destId) =>
      this.rememberRelayLink(
        job.direction, job.srcChat, src.id, job.destChat, destId))));
    const deliveredAt = Date.now();
    const latencyMs = job.receivedAt ? deliveredAt - job.receivedAt : null;
    this.lastRelayMem = {
      at: deliveredAt, direction: job.direction, routeId: job.routeId,
      messageIds: sentIds, receivedAt: job.receivedAt || null, latencyMs,
      ageMs: job.sentAt ? deliveredAt - job.sentAt : null,
    };
    console.log("relay delivered", job.direction, job.routeId,
      "message_ids", sentIds.join(","), "latencyMs", latencyMs);
    await this.deleteJob(job);
    return true;
  }

  // Route commands from inside a Bale group (admin only, silent else).
  async handleBaleGroupCommand(command, message) {
    const chatId = String(message.chat.id);
    const reply = (text) => this.bale("sendMessage", { chat_id: chatId, text });
    const parts = String(message.text || "").trim().split(/\s+/);
    const routes = await this.groupRoutes();
    if (command === "/id") {
      await reply(idReplyText("بله", message.chat, message.from));
      return;
    }
    if (command === "/link") {
      const target = parts[1];
      if (!target || !/^-?\d+$/.test(target)) {
        await reply("شناسه‌ی گروه تلگرام را بفرست:\n/link -1001234567890\n\nشناسه را از همان گروه تلگرام با دستور /id بگیر.");
        return;
      }
      const { routes: next, route, existed } = pairRoute(routes, target, chatId, {
        baleTitle: message.chat.title || null,
      });
      await this.saveGroupRoutes(next);
      await reply(`${existed ? "مسیر این گروه به‌روزرسانی شد" : "مسیر ساخته شد"} و روشن است.\n\n${routeLabel(route)}`);
      return;
    }
    const route = findRouteByBale(routes, chatId);
    if (!route) {
      await reply("این گروه هنوز مسیری ندارد. با /link و شناسه‌ی گروه تلگرام بساز.");
      return;
    }
    if (command === "/on" || command === "/off") {
      route.enabled = command === "/on";
      await this.saveGroupRoutes(routes);
      await reply(`${route.enabled ? "رله روشن شد." : "رله خاموش شد."}\n\n${routeLabel(route)}`);
    } else if (command === "/unlink") {
      await this.saveGroupRoutes(routes.filter((r) => r.id !== route.id));
      await reply("مسیر این گروه حذف شد.");
    }
  }

  // Telegram bot updates: group relay + admin /id and route commands.
  // Every update outcome is recorded (metadata only, no content) so a
  // silent bot is diagnosable from /status instead of guesswork.
  async handleTgBotUpdate(update) {
    const msg = update.message || update.channel_post;
    const diag = {
      at: new Date().toISOString(),
      updateId: typeof update.update_id === "number" ? update.update_id : null,
      kind: update.message ? "message"
        : update.channel_post ? "channel_post"
        : update.my_chat_member ? "my_chat_member" : "other",
      chatType: (msg && msg.chat && msg.chat.type) || null,
      chatId: (msg && msg.chat && String(msg.chat.id)) || null,
      fromId: (msg && msg.from && String(msg.from.id)) || null,
      command: msg ? commandOf(msg) : null,
      outcome: null,
    };
    try {
      // Atomic claim before any reply/side effect (webhook retries
      // and concurrent copies collapse to exactly one handling).
      if (!(await this.claimUpdate("tg", update.update_id))) {
        diag.outcome = "ignored:duplicate";
        return { ok: true, ignored: "duplicate" };
      }
      const result = await this.handleTgBotUpdateInner(update);
      diag.outcome = result.handled ? `handled:${result.handled}`
        : `ignored:${result.ignored || "unknown"}`;
      return result;
    } catch (err) {
      diag.outcome = `error:${String((err && err.message) || err).slice(0, 160)}`;
      throw err;
    } finally {
      console.log("tg update", diag.kind, diag.command || "-",
        diag.chatType || "-", diag.outcome);
      this.lastTgUpdateMem = diag;
    }
  }

  async handleTgBotUpdateInner(update) {
    const msg = update.message || update.channel_post;
    if (!msg || !msg.chat) return { ok: true, ignored: "no-message" };
    const chat = msg.chat;
    const fromId = msg.from && String(msg.from.id);
    const isAdmin = !!fromId && this.tgAdminIds().has(fromId);
    // Anonymous group admins post as GroupAnonymousBot (1087968824)
    // with sender_chat = the group itself. They may ask /id and
    // /start (read-only info), but route changes still need the
    // real admin account.
    const isAnonymousAdmin = fromId === "1087968824"
      && msg.sender_chat && String(msg.sender_chat.id) === String(chat.id);
    const command = commandOf(msg);
    if (command === "/id") {
      // Open to everyone: chat id + own user id/username only.
      if (!isAnonymousAdmin
          && this.idRateLimited("tg", chat.id, fromId || "anon")) {
        return { ok: true, ignored: "id-rate-limited" };
      }
      await this.tgBot("sendMessage", {
        chat_id: chat.id,
        text: idReplyText("تلگرام", chat, isAnonymousAdmin ? null : msg.from),
        disable_web_page_preview: true,
      });
      return { ok: true, handled: "id" };
    }
    if (command === "/start" || command === "/help") {
      if (!isAdmin && !isAnonymousAdmin) {
        return { ok: true, ignored: "non-admin" };
      }
      const text = "🤖 ربات رله گروه‌ها فعال است.\n"
        + `شناسه‌ی این چت: ${chat.id}\n`
        + "تنظیمات مسیرها در ربات بله انجام می‌شود؛ "
        + "برای وصل‌کردن این گروه، همین شناسه را در ربات بله وارد کن.\n"
        + "لینک یک پست تلگرام را هم در چت خصوصی بفرستی، به بله منتقلش می‌کنم.";
      await this.tgBot("sendMessage", {
        chat_id: chat.id, text, disable_web_page_preview: true,
      });
      return { ok: true, handled: command.slice(1) };
    }
    if (chat.type === "private") {
      if (!isAdmin) return { ok: true, ignored: "non-admin" };
      const link = parseTelegramPostLink(msg.text || "");
      if (link) {
        if (msg.message_id !== undefined && !this.claimOnce(
          `linkmsg:tg:${chat.id}:${msg.message_id}`)) {
          return { ok: true, ignored: "duplicate-link" };
        }
        await this.tgBot("sendMessage", {
          chat_id: chat.id, text: "⏳ در حال انتقال پست به بله…",
          disable_web_page_preview: true,
        }).catch(() => {});
        const result = await this.fetchPostByLink(link);
        await this.tgBot("sendMessage", {
          chat_id: chat.id,
          text: result.ok
            ? "✅ پست در صف انتقال به بله قرار گرفت."
            : `⚠️ ${result.error}`,
          disable_web_page_preview: true,
        }).catch(() => {});
        return { ok: true, handled: "post-link" };
      }
      await this.tgBot("sendMessage", {
        chat_id: chat.id,
        text: "🤖 ربات رله گروه‌ها فعال است.\nتنظیمات مسیرها در ربات بله انجام می‌شود.\nبرای گرفتن شناسه گروه، در همان گروه /id بفرست.\nلینک پست تلگرام بفرستی، به بله منتقلش می‌کنم.",
        disable_web_page_preview: true,
      });
      return { ok: true, handled: "private" };
    }
    if (!isGroupChat(chat)) return { ok: true, ignored: "chat-type" };
    if (ROUTE_COMMANDS.includes(command)) {
      // Owner accounts or this group's own admins may manage its route.
      if (isAnonymousAdmin
          || !(await this.isTgGroupAdmin(chat.id, fromId))) {
        return { ok: true, ignored: "non-admin" };
      }
      await this.handleTgGroupCommand(command, msg);
      return { ok: true, handled: command };
    }
    if (command || isBotAuthored(msg)) return { ok: true, ignored: "command-or-bot" };
    const routes = await this.groupRoutes();
    const route = findRouteByTg(routes, chat.id);
    if (!route || !route.enabled) return { ok: true, ignored: "no-route" };
    if (!route.tgTitle && chat.title) {
      route.tgTitle = chat.title;
      await this.saveGroupRoutes(routes);
    }
    if (msg.media_group_id) await this.bufferRelayAlbum("tg2bale", route, msg);
    else await this.enqueueRelay("tg2bale", route, [msg]);
    return { ok: true, handled: "relay" };
  }

  async handleTgGroupCommand(command, message) {
    const chatId = String(message.chat.id);
    const reply = (text) => this.tgBot("sendMessage", {
      chat_id: chatId, text, disable_web_page_preview: true,
    });
    const parts = String(message.text || "").trim().split(/\s+/);
    const routes = await this.groupRoutes();
    if (command === "/link") {
      const target = parts[1];
      if (!target || !/^-?\d+$/.test(target)) {
        await reply("شناسه‌ی گروه بله را بفرست:\n/link -1001234567890\n\nشناسه را از گروه بله با دستور /id بگیر.");
        return;
      }
      const { routes: next, route, existed } = pairRoute(routes, chatId, target, {
        tgTitle: message.chat.title || null,
      });
      await this.saveGroupRoutes(next);
      await reply(`${existed ? "مسیر این گروه به‌روزرسانی شد" : "مسیر ساخته شد"} و روشن است.\n\n${routeLabel(route)}`);
      return;
    }
    const route = findRouteByTg(routes, chatId);
    if (!route) {
      await reply("این گروه هنوز مسیری ندارد. با /link و شناسه‌ی گروه بله بساز.");
      return;
    }
    if (command === "/on" || command === "/off") {
      route.enabled = command === "/on";
      await this.saveGroupRoutes(routes);
      await reply(`${route.enabled ? "رله روشن شد." : "رله خاموش شد."}\n\n${routeLabel(route)}`);
    } else if (command === "/unlink") {
      await this.saveGroupRoutes(routes.filter((r) => r.id !== route.id));
      await reply("مسیر این گروه حذف شد.");
    }
  }

  async tgBotInfo() {
    if (!this.tgBotConfigured()) return { configured: false };
    const me = await this.tgBot("getMe", {});
    const info = await this.tgBot("getWebhookInfo", {});
    let url = null;
    try {
      const u = new URL(info && info.url);
      url = `${u.protocol}//${u.host}${u.pathname.replace(/\/[0-9a-f]{16,}$/i, "/<hash>")}`;
    } catch { url = info && info.url ? "<unparsable>" : null; }
    return {
      configured: true,
      username: me && me.username,
      canJoinGroups: !!(me && me.can_join_groups),
      canReadAllGroupMessages: !!(me && me.can_read_all_group_messages),
      webhook: {
        url,
        pendingUpdateCount: (info && info.pending_update_count) ?? null,
        lastErrorDate: (info && info.last_error_date)
          ? new Date(info.last_error_date * 1000).toISOString() : null,
        lastErrorMessage: (info && info.last_error_message) || null,
      },
    };
  }
  async tgBotSetup(baseUrl) {
    if (!this.tgBotConfigured()) return { configured: false };
    const hash = (await sha256Hex(this.env.TG_BOT_TOKEN)).slice(0, 32);
    const base = String(this.env.WORKER_BASE_URL || baseUrl || "")
      .replace(/\/$/, "");
    if (!base) return { configured: true, error: "base url unknown" };
    const url = `${base}/tg/${hash}`;
    const result = await this.tgBot("setWebhook", {
      url,
      allowed_updates: ["message", "channel_post", "my_chat_member"],
      drop_pending_updates: true,
    });
    return { configured: true, setWebhook: result, ...(await this.tgBotInfo()) };
  }

  // ---------- MTProto RPC with per-DC auth ----------
  // Resolve auth for a DC (creating/importing authorization for media DCs
  // once, cached in DO). Returns everything needed to open connections.
  async resolveDcAuth(dcId = null) {
    const apiId = Number(this.env.TG_API_ID);
    const home = parseSession(this.env.MT_SESSION);
    const target = dcId || home.dcId;
    if (target === home.dcId) {
      const s = await this.mt();
      return {
        apiId, target, auth: home, serverSalt: s.serverSalt,
        initialized: !!s.initialized,
        persist: async (serverSalt) => {
          const cur = await this.mt();
          if (cur.initialized && cur.serverSalt === serverSalt
              && cur.dc === home.dcId) return; // no real change: no row write
          const next = { ...cur, initialized: true, serverSalt, dc: home.dcId };
          this.mtMem = next;
          await this.put("mtproto-state", next);
        },
      };
    }
    if (!this.dcAuthMem) this.dcAuthMem = await this.get("dc-auth", {});
    const all = this.dcAuthMem;
    let entry = all[target];
    if (!entry) {
      const { authKey, serverSalt } = await createAuthKey(target);
      entry = { authKey: b64(authKey), serverSalt, initialized: false, authorized: false };
      all[target] = entry;
      await this.put("dc-auth", all);
    }
    const auth = { dcId: target, authKey: unb64(entry.authKey) };
    console.log("dc auth resolve", target, "authorized", !!entry.authorized);
    if (!entry.authorized) {
      const exported = await this.rpc(encodeExportAuthorization(target), {
        decode: parseExportedAuthorization,
      });
      const importBody = wrapInitConnection(
        encodeImportAuthorization(exported.id, unb64(exported.bytes)), apiId);
      const imported = await invoke(null, importBody, {
        auth, serverSalt: entry.serverSalt, timeoutMs: 25_000, decode: () => ({ ok: true }),
      });
      console.log("dc auth imported", target);
      entry.authorized = true;
      entry.initialized = true;
      entry.serverSalt = imported.serverSalt;
      all[target] = entry;
      await this.put("dc-auth", all);
    }
    return {
      apiId, target, auth, serverSalt: entry.serverSalt,
      initialized: !!entry.initialized,
      persist: async (serverSalt) => {
        if (!this.dcAuthMem) this.dcAuthMem = await this.get("dc-auth", {});
        const cur = this.dcAuthMem;
        if (cur[target] && !(cur[target].initialized
            && cur[target].serverSalt === serverSalt)) {
          cur[target].initialized = true;
          cur[target].serverSalt = serverSalt;
          await this.put("dc-auth", cur);
        }
      },
    };
  }

  // Transport error -404 = auth key not found on that DC: the cached
  // cross-DC entry is stale/invalid (e.g. saved before import finished
  // or revoked server-side). Drop it so resolveDcAuth recreates the
  // key and re-imports authorization on the next attempt. Home DC is
  // never invalidated here (that would be the user session itself).
  async invalidateDcAuth(dcId) {
    const home = parseSession(this.env.MT_SESSION);
    if (!dcId || dcId === home.dcId) return false;
    this.closeDownloadPool();
    if (!this.dcAuthMem) this.dcAuthMem = await this.get("dc-auth", {});
    const all = this.dcAuthMem;
    console.log("dc auth invalidate check", dcId, "keys", Object.keys(all).join(","));
    if (!all[dcId]) return false;
    delete all[dcId];
    await this.put("dc-auth", all);
    console.log("dc auth invalidated", dcId);
    return true;
  }

  async rpc(body, { dcId = null, decode = null } = {}) {
    const r = await this.resolveDcAuth(dcId);
    const wrapped = r.initialized ? body : wrapInitConnection(body, r.apiId);
    const result = await invoke(null, wrapped, {
      auth: r.auth, serverSalt: r.serverSalt, timeoutMs: 25_000, decode,
    });
    await r.persist(result.serverSalt);
    return result.value;
  }

  // Pool of reusable MTProto connections for parallel chunk download.
  // Kept on the DO instance across alarm ticks; dead connections are
  // replaced individually. Opening is parallel, so pool warm-up costs
  // one connection setup (~0.5s), not eight.
  async downloadPool(dcId, size = DOWNLOAD_PARALLEL) {
    const target = dcId || parseSession(this.env.MT_SESSION).dcId;
    if (this.dlPool && this.dlPool.dcId !== target) this.closeDownloadPool();
    if (!this.dlPool) {
      const r = await this.resolveDcAuth(target);
      const conns = await Promise.all(Array.from({ length: size }, () =>
        MtConnection.open(null, {
          auth: r.auth, serverSalt: r.serverSalt, apiId: r.apiId, timeoutMs: 25_000,
          onSocketOpen: () => this.socketOpened(),
          onSocketClose: () => this.socketClosed(),
        })));
      this.dlPool = { dcId: target, conns, persist: r.persist };
      return this.dlPool;
    }
    const pool = this.dlPool;
    while (pool.conns.length < size) {
      const r = await this.resolveDcAuth(target);
      pool.persist = r.persist;
      pool.conns.push(await MtConnection.open(null, {
        auth: r.auth, serverSalt: r.serverSalt, apiId: r.apiId, timeoutMs: 25_000,
        onSocketOpen: () => this.socketOpened(),
        onSocketClose: () => this.socketClosed(),
      }));
    }
    for (let i = 0; i < pool.conns.length; i++) {
      if (pool.conns[i].closed) {
        const r = await this.resolveDcAuth(target);
        pool.persist = r.persist;
        pool.conns[i] = await MtConnection.open(null, {
          auth: r.auth, serverSalt: r.serverSalt, apiId: r.apiId, timeoutMs: 25_000,
          onSocketOpen: () => this.socketOpened(),
          onSocketClose: () => this.socketClosed(),
        });
      }
    }
    return pool;
  }
  closeDownloadPool() {
    if (!this.dlPool) return;
    const pool = this.dlPool;
    this.dlPool = null;
    const alive = pool.conns.find((c) => !c.closed) || pool.conns[0];
    if (alive && pool.persist) pool.persist(alive.serverSalt).catch(() => {});
    for (const c of pool.conns) c.close();
  }
  // An open download socket blocks DO hibernation and bills idle
  // duration every second, even though the next monitor wake is
  // only 10s away. Keep the pool ONLY while a download/stream job
  // is actively running or ready to run immediately, or a part
  // prefetch / fan-out album download is in flight; otherwise
  // close it at tick end. Reopen is one parallel setup (~0.3-0.5s)
  // at the next transfer, inside that tick.
  closeDownloadPoolIfIdle(jobs = [], now = Date.now()) {
    if (!this.dlPool) return;
    if (this.processingJobs && this.processingJobs.size) return;
    if (this.partPrefetch && this.partPrefetch.size) return;
    const ready = (jobs || []).some((j) => j
      && (j.stage === "download" || j.stage === "stream")
      && (j.readyAt || 0) <= now + 1000);
    if (!ready) this.closeDownloadPool();
  }

  // ---------- queue ----------
  async enqueue(job) {
    if (!this.jobSeqMem) {
      const existing = await this.listJobs();
      this.jobSeqMem = Math.max(await this.get("job-seq", 0),
        ...existing.map((j) => Number(j.id) || 0));
    }
    const seq = ++this.jobSeqMem;
    job.id = String(seq).padStart(10, "0");
    job.attempts = 0;
    job.stage = job.stage || "prepare";
    job.readyAt = job.readyAt || Date.now();
    await this.put(`job:${job.id}`, job);
    if (this.jobsMem) this.jobsMem.set(job.id, job);
    return job;
  }
  // In-memory queue cache: loaded once from storage, then enqueue/
  // save/delete keep it coherent. Tick hot paths no longer list the
  // whole job prefix from DB several times per invocation. Returned
  // job objects are the cached references (mutations are visible);
  // durability still comes from put() in enqueue/saveJob.
  async listJobs() {
    if (!this.jobsMem) {
      if (!this.jobsLoadPromise) {
        this.jobsLoadPromise = this.listKv({ prefix: "job:" })
          .then((map) => {
            this.jobsMem = new Map(
              [...map.values()].map((j) => [j.id, j]));
            return this.jobsMem;
          })
          .finally(() => { this.jobsLoadPromise = null; });
      }
      await this.jobsLoadPromise;
    }
    return [...this.jobsMem.values()]
      .sort((a, b) => a.id.localeCompare(b.id));
  }
  async saveJob(job, force = false) {
    // Part progress: persist every 4 parts or 60s, not every 15MiB
    // part. Restart may resend at most 3 parts (accepted tradeoff).
    if (!force && this.jobSaveMem) {
      const prev0 = this.jobSaveMem.get(job.id);
      if (prev0 && prev0.stage === job.stage
          && prev0.fileIdx === (job.fileIdx || 0)
          && (job.partIdx || 0) > (prev0.partIdx || 0)
          && (job.partIdx || 0) - (prev0.partIdx || 0) < 4
          && Date.now() - prev0.at < 60_000
          && prev0.attempts === job.attempts
          && prev0.docFallback === job.docFallback) {
        if (this.jobsMem) this.jobsMem.set(job.id, job);
        return;
      }
    }
    const sig = [job.stage, job.fileIdx, job.partIdx, job.attempts,
      job.baleAttempts, job.tgAttempts, job.readyAt, job.docFallback,
      job.textIdx, job.specialIdx, job.captionTextIdx].join("|");
    const downloaded = (job.files || []).reduce(
      (a, f) => a + (f.downloaded || 0), 0);
    const prev = this.jobSaveMem && this.jobSaveMem.get(job.id);
    if (!force && prev && prev.sig === sig
        && downloaded - prev.downloaded < DOWNLOAD_FLUSH_BYTES
        && Date.now() - prev.at < 60_000) {
      if (this.jobsMem) this.jobsMem.set(job.id, job);
      return;
    }
    if (!this.jobSaveMem) this.jobSaveMem = new Map();
    this.jobSaveMem.set(job.id, { sig, downloaded, at: Date.now(),
      stage: job.stage, fileIdx: job.fileIdx || 0,
      partIdx: job.partIdx || 0, attempts: job.attempts,
      docFallback: job.docFallback });
    if (this.jobsMem) this.jobsMem.set(job.id, job);
    await this.put(`job:${job.id}`, job);
  }
  async deleteJob(job) {
    const agg = this.deliveryLogMem.get(job.id);
    if (agg) {
      this.deliveryLogMem.delete(job.id);
      console.log("bale delivered job", job.id,
        Object.entries(agg.methods).map(([m, n]) => `${m}x${n}`).join(" "),
        "message_ids", agg.ids.join(","));
    }
    if (this.jobsMem) this.jobsMem.delete(job.id);
    this.sqlExec("DELETE FROM chunks WHERE job = ?", job.id);
    await this.del(`job:${job.id}`);
    if (job.albumKey) await this.del(job.albumKey);
  }
  // Normalize a legacy approval record onto the 24h rule, based on
  // its inferred creation time. Returns true when it was expired and
  // deleted. Approved jobs (pendingClicked / no longer pending) and
  // pure quota deferrals are untouched.
  async expirePendingApproval(job, now = Date.now()) {
    if (!isPendingApprovalJob(job)) return false;
    const createdAt = pendingApprovalCreatedAt(job);
    const expiresAt = pendingApprovalExpiresAt(job);
    if (createdAt === null || expiresAt === null) return false;
    if (now < expiresAt) {
      if (job.pendingApproval !== true
          || job.pendingCreatedAt !== createdAt
          || job.pendingExpiresAt !== expiresAt
          || job.readyAt !== expiresAt) {
        job.pendingApproval = true;
        job.pendingCreatedAt = createdAt;
        job.pendingExpiresAt = expiresAt;
        job.readyAt = expiresAt;
        await this.saveJob(job, true);
      }
      return false;
    }
    // Delete the summary first (best effort): if the DO dies between
    // the two, the job record remains and expiry retries instead of
    // leaving an orphan summary with live-looking buttons.
    if (job.summaryMsgId) {
      await this.bale("deleteMessage", {
        chat_id: this.adminId(), message_id: job.summaryMsgId,
      }).catch((err) => console.error("pending summary delete failed",
        job.id, String((err && err.message) || err).slice(0, 120)));
    }
    // Tombstone like an explicit cancel, so monitoring/sweep never
    // re-forwards the same post and recreates the summary.
    for (const m of job.messages || []) {
      if (/^\d+$/.test(String(job.channelId))) {
        this.markSeen(job.channelId, m.id);
      }
    }
    console.log("pending approval expired", job.id, job.title);
    await this.deleteJob(job);
    return true;
  }

  sqlOne(query, ...args) {
    // DO SQL cursor one() throws when there are no rows; a missing row is
    // the normal case here (unseen post, unwritten chunk), not an error.
    for (const row of this.sqlExec(query, ...args)) return row;
    return null;
  }

  isSeen(channelId, msgId) {
    return !!this.sqlOne("SELECT k FROM seen WHERE k = ?", `${channelId}:${msgId}`);
  }
  markSeen(channelId, msgId) {
    this.sqlExec("INSERT OR IGNORE INTO seen (k, ts) VALUES (?, ?)",
      `${channelId}:${msgId}`, Date.now());
  }
  // Atomic claim: insert-or-ignore in DO SQLite, decided by
  // rowsWritten, with no await between check and insert. Webhook and
  // getUpdates polling deliver the same Bale update concurrently;
  // the old read-last-id / handle / write-last-id sequence let both
  // copies through (duplicate /help replies, duplicate manual-link
  // jobs). Exactly one caller wins the claim, the rest are no-ops.
  claimOnce(key) {
    const cur = this.sqlExec(
      "INSERT OR IGNORE INTO seen (k, ts) VALUES (?, ?)", key, Date.now());
    return (cur.rowsWritten || 0) > 0;
  }
  async claimUpdate(platform, updateId) {
    if (typeof updateId !== "number") return true;
    // Floor = highest id handled before claim-based dedupe existed;
    // anything at/below it was already processed by the old scheme.
    if (!this.updFloorMem) this.updFloorMem = {};
    let floor = this.updFloorMem[platform];
    if (floor === undefined) {
      floor = await this.get(`upd-floor:${platform}`, null);
      if (floor === null) {
        floor = await this.get(platform === "bale"
          ? "bale-last-update-id" : "tg-bot-last-update-id", 0);
        await this.put(`upd-floor:${platform}`, floor);
      }
      this.updFloorMem[platform] = floor;
    }
    if (updateId <= floor) return false;
    return this.claimOnce(`upd:${platform}:${updateId}`);
  }

  // Serializes enqueue/dedupe while monitor RPC paths run in
  // parallel: getDifference, sweep and Saved fetch concurrently,
  // but acceptance (seen/queued checks + enqueue) is one-at-a-time
  // in arrival order, so no post can be enqueued twice.
  async acceptMessages(messages) {
    const run = (this.acceptChain || Promise.resolve())
      .then(() => this.acceptMessagesInner(messages));
    this.acceptChain = run.catch(() => {});
    return run;
  }
  async acceptMessagesInner(messages) {
    const baselineSec = this.monitoringBaselineSec(await this.settings());
    const channels = await this.channels();
    const byId = new Map(channels.map((c) => [String(c.id), c]));
    const queued = new Set((await this.listJobs()).flatMap((j) =>
      j.messages.map((m) => `${j.channelId}:${m.id}`)));
    let changed = false;
    const groups = new Map();
    // Burst guarantee: process each channel's posts oldest-first, so a
    // back-to-back burst enqueues (and therefore sends) in post order
    // regardless of the order the difference returned them in.
    const ordered = [...messages].sort((a, b) =>
      String(a.peerId).localeCompare(String(b.peerId)) || a.id - b.id);
    for (const msg of ordered) {
      if (msg.peerKind !== "channel" && msg.peerKind !== "chat") continue;
      const ch = byId.get(String(msg.peerId));
      if (!ch || !ch.locked) continue;
      if (msg.peerKind === "chat" && ch.kind !== "chat") continue;
      if (msg.pts) {
        if (ch.pts && msg.pts - ch.pts > (msg.ptsCount || 1)
            && !(baselineSec && msg.date && msg.date < baselineSec)) {
          const pending = await this.cachedKv("pending-channel-diff", []);
          if (!pending.some((p) => p.channelId === ch.id)) {
            pending.push({ channelId: ch.id, pts: ch.pts });
            await this.put("pending-channel-diff", pending);
          }
        }
        if (!ch.pts || msg.pts > ch.pts) { ch.pts = msg.pts; changed = true; }
      }
      // Per-channel watermark replaces per-post seen rows for singles:
      // id <= lastAccepted/lastDelivered was already handled. Albums
      // are the exception (parts can arrive out of order / incomplete)
      // and deleted-post tombstones still use seen rows.
      // Watermark alone must not skip a recent post: if an earlier
      // post was missed while a later one was accepted/delivered,
      // the missed one stays recoverable for 48h (dedupe below via
      // delivered ids / queue / seen). Older posts keep the cheap
      // watermark skip so history replays cannot duplicate.
      if (!msg.groupedId
          && msg.id <= Math.max(ch.lastAcceptedId || 0,
            ch.lastDeliveredId || 0)
          && (!msg.date || msg.date < Date.now() / 1000 - 48 * 3600)) continue;
      if (this.isSeen(ch.id, msg.id)) continue;
      if (queued.has(`${ch.id}:${msg.id}`)) continue;
      // Published before the resume baseline (i.e. while monitoring
      // was off): never transfer. Mark seen + advance the accepted
      // watermark so sweep/history recovery does not revisit it.
      if (baselineSec && msg.date && msg.date < baselineSec) {
        if (msg.groupedId) this.markSeen(ch.id, msg.id);
        if (msg.id > (ch.lastAcceptedId || 0)) {
          ch.lastAcceptedId = msg.id;
          changed = true;
        }
        continue;
      }
      if (await this.isDelivered(ch.id, msg.id)) continue;
      const key = msg.groupedId ? `album:${ch.id}:${msg.groupedId}` : `single:${ch.id}:${msg.id}`;
      if (!groups.has(key)) groups.set(key, { ch, messages: [], groupedId: msg.groupedId });
      groups.get(key).messages.push(msg);
    }
    if (groups.size) this.lastActivityAt = Date.now();
    if (changed) await this.saveChannels(channels);
    for (const [key, group] of groups) {
      group.messages.sort((a, b) => a.id - b.id);
      if (group.groupedId) {
        const existingId = await this.get(key, null);
        if (existingId) {
          const job = await this.get(`job:${existingId}`, null);
          // Album spanning the resume baseline: pre-baseline parts
          // already queued keep delivering as their own job; the
          // post-baseline parts must not merge into it (and vice
          // versa the old job must not delete the new mapping).
          if (job && job.stage === "prepare" && baselineSec
              && job.messages.some((m) => m.date && m.date < baselineSec)) {
            job.albumKey = null;
            await this.saveJob(job);
          } else if (job && job.stage === "prepare") {
            const have = new Set(job.messages.map((m) => m.id));
            for (const m of group.messages) if (!have.has(m.id)) job.messages.push(m);
            job.messages.sort((a, b) => a.id - b.id);
            // Album items arrive together in one difference; wait
            // at most ~5s after the last merged item for stragglers
            // (the old 15-20s window made doc albums arrive late).
            job.albumFirstAt = job.albumFirstAt || Date.now();
            job.readyAt = Math.min(Date.now() + ALBUM_WAIT_MS,
              job.albumFirstAt + ALBUM_WAIT_MAX_MS);
            const hold = captionHoldUntil(job.messages);
            if (hold) {
              job.captionHoldUntil = hold;
              job.readyAt = Math.max(job.readyAt, hold);
            } else delete job.captionHoldUntil;
            await this.saveJob(job);
            await this.noteAccepted(group.ch.id, group.messages);
            for (const m of group.messages) this.markSeen(group.ch.id, m.id);
            continue;
          }
        }
        const hold = captionHoldUntil(group.messages);
        const job = await this.enqueue({
          channelId: group.ch.id, title: group.ch.title, username: group.ch.username || null,
          messages: group.messages, albumKey: key,
          albumFirstAt: Date.now(),
          captionHoldUntil: hold || undefined,
          readyAt: Math.max(Date.now() + ALBUM_WAIT_MS, hold),
        });
        await this.put(key, job.id);
        await this.noteAccepted(group.ch.id, group.messages);
        for (const m of group.messages) this.markSeen(group.ch.id, m.id);
      } else {
        const hold = captionHoldUntil(group.messages);
        await this.enqueue({
          channelId: group.ch.id, title: group.ch.title, username: group.ch.username || null, messages: group.messages,
          captionHoldUntil: hold || undefined,
          readyAt: hold || Date.now(),
        });
        await this.noteAccepted(group.ch.id, group.messages);
        // No per-post seen row: watermark + queued/delivered dedupe.
      }
    }
  }

  async noteAccepted(channelId, messages) {
    const maxId = Math.max(0, ...messages.map((m) => m.id));
    if (!maxId) return;
    const channels = await this.channels();
    const ch = channels.find((c) => String(c.id) === String(channelId));
    if (ch && maxId > (ch.lastAcceptedId || 0)) {
      ch.lastAcceptedId = maxId;
      await this.saveChannels(channels);
    }
  }

  // Recover unseen posts of one channel from history, newest page first,
  // walking older until `stopAfterId` (already accepted/delivered) or
  // `sinceTs` (first-sync window). Bounded pages per call; a pending
  // cursor continues on later ticks so a burst larger than one page is
  // never dropped. Returns true when fully caught up.
  async recoverChannelHistory(ch, { stopAfterId = 0, sinceTs = 0, offsetId = 0, maxPages = 20 } = {}) {
    // History pages arrive newest-first; collect every page first and
    // enqueue once, oldest-first, so a burst keeps post order.
    const collected = [];
    let offset = offsetId;
    let caughtUp = false;
    for (let page = 0; page < maxPages; page++) {
      const messages = await this.rpc(
        encodeGetChannelHistory(ch.id, ch.accessHash, 100, offset),
        { decode: parseChannelHistory });
      const real = messages.filter((m) => m && m.id)
        .sort((a, b) => b.id - a.id);
      if (!real.length) { caughtUp = true; break; }
      collected.push(...real.filter((m) =>
        m.id > stopAfterId && (!sinceTs || m.date >= sinceTs)));
      const oldest = real[real.length - 1];
      if (oldest.id <= stopAfterId) { caughtUp = true; break; }
      if (sinceTs && oldest.date < sinceTs) { caughtUp = true; break; }
      if (real.length < 100) { caughtUp = true; break; }
      offset = oldest.id;
    }
    if (collected.length) {
      await this.acceptMessages(collected.map((m) => ({
        ...m, peerKind: "channel", peerId: String(ch.id),
      })));
    }
    if (caughtUp) return true;
    const pending = await this.cachedKv("pending-history-recovery", []);
    const item = { channelId: ch.id, stopAfterId, sinceTs, offsetId: offset };
    const idx = pending.findIndex((x) => String(x.channelId) === String(ch.id));
    if (idx >= 0) pending[idx] = item; else pending.push(item);
    await this.put("pending-history-recovery", pending);
    return false;
  }
  async historyRecoveryStep() {
    const pending = await this.cachedKv("pending-history-recovery", []);
    if (!pending.length) return false;
    const item = pending[0];
    const channels = await this.channels();
    const ch = channels.find((c) => String(c.id) === String(item.channelId));
    if (!ch || !ch.locked) {
      pending.shift();
      await this.put("pending-history-recovery", pending);
      return true;
    }
    pending.shift();
    await this.put("pending-history-recovery", pending);
    try {
      await this.recoverChannelHistory(ch, item);
    } catch (err) {
      // Cursor must survive transient RPC failures; dedupe makes a
      // replayed page harmless.
      const again = await this.cachedKv("pending-history-recovery", []);
      if (!again.some((x) => String(x.channelId) === String(item.channelId))) {
        again.push({ ...item, readyAt: Date.now() + 60_000 });
        await this.put("pending-history-recovery", again);
      }
      throw err;
    }
    return true;
  }

  // ---------- monitoring ----------
  // Off->on resync: re-baseline account + locked-channel pts to now
  // WITHOUT enqueueing off-period history. Posts published at/after
  // the baseline that already exist by the time a channel is synced
  // (resync delayed by flood/backoff, rapid toggle) are still
  // accepted via the date filter; only older posts are skipped.
  // Bounded batches per tick; progress persists in settings, so a
  // DO reset or flood wait resumes exactly where it stopped.
  async monitoringResyncStep() {
    const settings = await this.settings();
    const resync = settings.monitoringResync;
    if (!settings.monitoring || !resync) return false;
    if ((resync.nextAt || 0) > Date.now()) return false;
    const baselineSec = Math.floor((resync.baselineAt || Date.now()) / 1000);
    const deadline = Date.now() + 8_000; // bounded step, monitor keeps cadence
    let conn = null;
    try {
      conn = await this.openMonitorConnection();
      if (!resync.accountDone) {
        const state = await conn.call(encodeGetState(),
          { decode: parseGetState, timeoutMs: 25_000 });
        const mt = await this.mt();
        await this.put("mtproto-state", {
          ...mt, pts: state.pts, qts: state.qts, date: state.date,
          seq: state.seq, slicePending: undefined,
          floodUntil: undefined, backoffUntil: undefined, errorStreak: 0,
        });
        resync.accountDone = true;
        await this.saveSettings(settings);
        // Fall through: channel sync continues in this same step, and
        // normal monitoring may already run between resync steps --
        // the baseline date filter blocks off-period posts, so post
        // acceptance no longer waits for every channel to sync.
      }
      // Channels locked while off (or during resync) join the sync.
      let channels = await this.channels();
      const lockedIds = channels.filter((c) => c.locked)
        .map((c) => String(c.id));
      for (const id of lockedIds) {
        if (!resync.remaining.includes(id) && !resync.done.includes(id)
            && !resync.failed.includes(id)) resync.remaining.push(id);
      }
      resync.remaining = resync.remaining.filter((id) =>
        lockedIds.includes(id));

      // Bulk phase: one getDialogs page carries dialog pts + top
      // message for ~50 chats at once. A locked channel whose top
      // post predates the baseline is synced from that alone -- no
      // per-channel RPC. Only channels with a post-baseline top post
      // (or absent from dialogs) fall through to the per-channel
      // phase below. This turns 52 sequential RPCs into ~2.
      while (!resync.dialogsDone && resync.remaining.length
          && Date.now() < deadline) {
        const res = await conn.call(encodeGetDialogs({
          offsetDate: resync.dialogOffsetDate || 0,
          offsetId: resync.dialogOffsetId || 0,
          offsetPeer: resync.dialogOffsetPeer || null, limit: 50,
        }), { decode: parseDialogsPage, timeoutMs: 25_000 });
        resync.dialogPages = (resync.dialogPages || 0) + 1;
        channels = await this.channels();
        const byId = new Map(channels.map((c) => [String(c.id), c]));
        let channelsChanged = false;
        for (const d of res.dialogs) {
          const id = String(d.peerId);
          if (!resync.remaining.includes(id)) continue;
          const ch = byId.get(id);
          if (!ch || !ch.locked) continue;
          const top = res.messages.find((m) =>
            m.peerKind === d.peerKind && String(m.peerId) === id
            && m.id === d.topMessage);
          if (!top || !top.date || top.date >= baselineSec) continue;
          if (d.peerKind === "channel" && d.pts) ch.pts = d.pts;
          if (d.topMessage > (ch.lastAcceptedId || 0)) {
            ch.lastAcceptedId = d.topMessage;
          }
          channelsChanged = true;
          resync.remaining = resync.remaining.filter((x) => x !== id);
          resync.done.push(id);
        }
        if (channelsChanged) {
          await this.saveChannels(channels);
        }
        const last = res.dialogs[res.dialogs.length - 1];
        const key = last
          && `${last.peerKind}:${last.peerId}:${last.topMessage}`;
        const msg = last && res.messages.find((m) =>
          m.peerKind === last.peerKind
          && String(m.peerId) === String(last.peerId)
          && m.id === last.topMessage);
        if (!last || res.dialogs.length < 50 || !msg
            || (resync.dialogSeenKeys || []).includes(key)
            || resync.dialogPages >= 20) {
          resync.dialogsDone = true;
        } else {
          resync.dialogSeenKeys = [...(resync.dialogSeenKeys || []), key];
          resync.dialogOffsetDate = msg.date;
          resync.dialogOffsetId = last.topMessage;
          resync.dialogOffsetPeer = { kind: last.peerKind, id: last.peerId,
            accessHash: res.peerAccess.get(
              `${last.peerKind}:${last.peerId}`) || 0 };
        }
        await this.saveSettings(settings);
      }

      // Per-channel phase for whatever bulk sync could not cover:
      // parallel RPC waves of 4 on the one persistent connection
      // (fetch in parallel, process sequentially so storage writes
      // stay ordered), several waves per step within the deadline.
      while (resync.dialogsDone && resync.remaining.length
          && Date.now() < deadline) {
        const batch = resync.remaining.slice(0, 4);
        channels = await this.channels();
        const byId = new Map(channels.map((c) => [String(c.id), c]));
        const fetched = await Promise.all(batch.map(async (channelId) => {
          const ch = byId.get(channelId);
          if (!ch || !ch.locked || ch.kind === "chat" || !ch.accessHash) {
            return { channelId, skip: true };
          }
          try {
            // pts=1 -> channelDifferenceTooLong: dialog pts/top +
            // recent messages, without walking the whole gap.
            const diff = await conn.call(
              encodeGetChannelDifference(ch.id, ch.accessHash, 1, 100),
              { decode: parseChannelDifference, timeoutMs: 25_000 });
            return { channelId, ch, diff };
          } catch (err) {
            return { channelId, ch, err };
          }
        }));
        for (const item of fetched) {
          const { channelId } = item;
          if (item.skip) {
            resync.remaining = resync.remaining.filter((id) => id !== channelId);
            resync.done.push(channelId);
            continue;
          }
          if (item.err) {
            const text = String((item.err && item.err.message) || item.err);
            if (/FLOOD_WAIT_(\d+)/.test(text)) throw item.err;
            if (/transport|timeout|closed/i.test(text)) throw item.err;
            resync.attempts[channelId] = (resync.attempts[channelId] || 0) + 1;
            console.error("resync channel failed", channelId,
              resync.attempts[channelId], text.slice(0, 120));
            if (resync.attempts[channelId] >= 5) {
              // Do not block monitoring forever on one broken
              // channel; the baseline date filter still protects
              // it when the sweep reaches it later.
              resync.remaining = resync.remaining
                .filter((id) => id !== channelId);
              resync.failed.push(channelId);
              await this.warn(
                `همگام‌سازی کانال «${item.ch.title}» هنگام شروع مانیتورینگ ناموفق بود؛ بررسی چرخشی بعداً آن را پوشش می‌دهد.`);
            } else {
              // Retry after the other channels, without stalling all.
              resync.remaining = [...resync.remaining
                .filter((id) => id !== channelId), channelId];
            }
            continue;
          }
          const { ch, diff } = item;
          const messages = diff.messages || [];
          const after = messages.filter((m) => m.date >= baselineSec);
          const before = messages.filter((m) => m.date < baselineSec);
          for (const m of before) this.markSeen(ch.id, m.id);
          if (after.length) {
            await this.acceptMessages(after.map((m) => ({
              ...m, peerKind: "channel", peerId: String(ch.id),
            })));
          }
          // A full recent page entirely at/after the baseline may
          // hide more post-baseline posts behind it (long resync
          // delay): recover those from history, baseline-bounded.
          if (messages.length >= 100 && !before.length) {
            const pending = await this.cachedKv("pending-history-recovery", []);
            const pItem = { channelId: ch.id, stopAfterId: 0,
              sinceTs: baselineSec, offsetId: 0 };
            const idx = pending.findIndex((x) =>
              String(x.channelId) === String(ch.id));
            if (idx >= 0) pending[idx] = pItem; else pending.push(pItem);
            await this.put("pending-history-recovery", pending);
          }
          channels = await this.channels();
          const fresh = channels.find((c) => String(c.id) === channelId);
          if (fresh) {
            if (diff.pts) fresh.pts = diff.pts;
            const skippedTop = before.reduce((a, m) => Math.max(a, m.id), 0);
            const top = diff.topMessage || 0;
            const watermark = after.length ? skippedTop
              : Math.max(skippedTop, top);
            if (watermark > (fresh.lastAcceptedId || 0)) {
              fresh.lastAcceptedId = watermark;
            }
            await this.saveChannels(channels);
          }
          resync.remaining = resync.remaining.filter((id) => id !== channelId);
          resync.done.push(channelId);
        }
        await this.saveSettings(settings);
      }

      if (!resync.remaining.length) {
        const durationMs = Date.now()
          - (resync.startedAt || resync.baselineAt || Date.now());
        const failedCount = (resync.failed || []).length;
        settings.monitoringLastResyncMs = durationMs;
        delete settings.monitoringResync;
        await this.saveSettings(settings);
        // The start notice already went out at tap time; only report
        // completion when sync was slow or partially failed, so the
        // common case is exactly one message.
        if (durationMs > 60_000 || failedCount) {
          await this.baleSend(
            "✅ همگام‌سازی مانیتورینگ کامل شد."
            + (failedCount
              ? ` (${failedCount} کانال با بررسی چرخشی پوشش داده می‌شود.)`
              : ""))
            .catch((err) => console.error("resync complete notice failed",
              String((err && err.message) || err)));
        }
        await this.alarmAt(Date.now() + 100).catch(() => {});
        console.log("monitoring resync complete, baseline", baselineSec,
          "durationMs", durationMs, "failed", failedCount);
      }
      return true;
    } catch (err) {
      const text = String((err && err.message) || err);
      const flood = /FLOOD_WAIT_(\d+)/.exec(text);
      const mt = await this.mt();
      if (flood) {
        mt.floodUntil = Date.now() + Number(flood[1]) * 1000;
        resync.nextAt = mt.floodUntil;
      } else {
        mt.backoffUntil = Date.now() + 5_000;
        resync.nextAt = mt.backoffUntil;
      }
      await this.put("mtproto-state", mt);
      await this.saveSettings(settings);
      console.error("monitoring resync failed", text.slice(0, 160));
      if (/transport|timeout|closed/i.test(text)) this.dropMonitorConnection(conn);
      return true;
    } finally {
      // Monitor connection closed at tick end (duration billing).
    }
  }

  async monitor() {
    // Acceptance waits only for the account re-baseline (getState);
    // per-channel pts sync continues in the background while the
    // baseline date filter drops off-period posts.
    const settings0 = await this.settings();
    if (!settings0.monitoring
        || (settings0.monitoringResync
          && !settings0.monitoringResync.accountDone)) return;
    const s = await this.mt();
    const started = performance.now();
    const next = { ...s, lastCheck: Date.now(), checks: (s.checks || 0) + 1 };
    let conn = null;
    try {
      conn = await this.openMonitorConnection();
      // Sweep + Saved fetch concurrently with getDifference on the
      // same persistent connection (independent pts/state); only
      // acceptance is serialized (acceptMessages lock).
      const sweepPromise = this.sweepChannels(next, conn).catch((err) =>
        console.error("channel sweep failed", String(err && err.message || err)));
      const savedPromise = settings0.savedMonitoring
        ? this.savedCheck(conn, next).catch((err) =>
            console.error("saved check failed", String((err && err.message) || err)))
        : Promise.resolve();
      if (!s.pts || !(s.date || s.stateDate)) {
        const state = await conn.call(encodeGetState(), { decode: parseGetState, timeoutMs: 25_000 });
        Object.assign(next, {
          pts: state.pts, qts: state.qts, date: state.date, seq: state.seq,
        });
      } else {
        // Drain difference slices in this invocation (bounded), so a
        // burst of posts across many locked channels cannot leave a
        // slice pending behind a long download job. State advances
        // only after each slice's messages are durably enqueued.
        let cur = { pts: s.pts, date: s.date || s.stateDate, qts: s.qts || 0 };
        for (let slice = 0; slice < 20; slice++) {
          const diff = await conn.call(encodeGetDifference(cur),
            { decode: parseDifference, timeoutMs: 25_000 });
          if (diff.kind === "tooLong") {
            const state = await conn.call(encodeGetState(), { decode: parseGetState, timeoutMs: 25_000 });
            Object.assign(next, {
              pts: state.pts, qts: state.qts, date: state.date, seq: state.seq,
            });
            delete next.slicePending;
            await this.warn("مانیتورینگ از همگام‌سازی عقب افتاده بود و بدون ارسال پست‌های قدیمی از نو همگام شد؛ پست‌های جاافتاده کانال‌های قفل‌شده با بررسی چرخشی بازیابی می‌شوند.");
            break;
          }
          if (diff.kind === "empty") {
            next.date = diff.date; next.seq = diff.seq;
            delete next.slicePending;
            break;
          }
          if (diff.messages && diff.messages.length) {
            this.lastActivityAt = Date.now();
            next.lastActivityAt = this.lastActivityAt;
          }
          await this.acceptMessages(diff.messages);
          Object.assign(next, {
            pts: diff.state.pts, qts: diff.state.qts,
            date: diff.state.date, seq: diff.state.seq,
          });
          cur = { pts: diff.state.pts, date: diff.state.date, qts: diff.state.qts };
          if (diff.kind !== "slice") { delete next.slicePending; break; }
          next.slicePending = true;
        }
      }
      await Promise.all([sweepPromise, savedPromise]);
      next.lastOk = true;
      next.lastOkAt = Date.now();
      next.error = null;
      next.errorStreak = 0;
      delete next.floodUntil;
      delete next.backoffUntil;
      // Update/link claims live 30 days (webhook redelivery window);
      // ordinary seen rows prune at 7 days as before.
      if (Date.now() - this.lastSeenPrune > 86400_000) {
        this.lastSeenPrune = Date.now();
        this.sqlExec(
          "DELETE FROM seen WHERE ts < ? AND k NOT LIKE 'upd:%' AND k NOT LIKE 'linkmsg:%'",
          Date.now() - 7 * 86400_000);
        this.sqlExec(
          "DELETE FROM seen WHERE ts < ? AND (k LIKE 'upd:%' OR k LIKE 'linkmsg:%')",
          Date.now() - 30 * 86400_000);
      }
    } catch (err) {
      next.lastOk = false;
      next.error = `${(err && err.name) || "Error"}: ${String((err && err.message) || err).slice(0, 160)}`;
      const flood = /FLOOD_WAIT_(\d+)/.exec(next.error);
      next.errorStreak = (s.errorStreak || 0) + 1;
      if (flood) {
        next.floodUntil = Date.now() + Number(flood[1]) * 1000;
      } else {
        const backoff = Math.min(300_000, MONITOR_FAST_MS * 2 ** next.errorStreak);
        next.backoffUntil = Date.now() + backoff;
      }
      console.error("monitor failed", next.error, "streak", next.errorStreak);
      if (/transport|timeout|closed/i.test(next.error)) {
        this.dropMonitorConnection(conn);
      }
    }
    // Monitor connection closed at tick end (duration billing).
    next.rpcMs = Math.round(performance.now() - started);
    const current = await this.mt();
    const merged = { ...current, ...next };
    this.mtMem = merged;
    // Checkpoint monitor state every ~5 min. pts/qts alone do not
    // force a write: after a restart recent posts are rechecked and
    // watermark/delivered/queued dedupe prevents duplicates. Errors,
    // flood/backoff and pending slices persist immediately.
    if (merged.error !== current.error || merged.slicePending
        || merged.floodUntil !== current.floodUntil
        || merged.backoffUntil !== current.backoffUntil
        || Date.now() - this.mtPersistAt > MT_STATE_FLUSH_MS) {
      this.mtPersistAt = Date.now();
      await this.put("mtproto-state", merged);
    }
  }

  // Fast detection: ONE getDialogs page carries every dialog's top
  // message id. A locked channel with a new post jumps to the top of
  // the dialog list, so comparing topMessage against the accepted
  // watermark detects it in the same 10s check; only changed
  // channels get a getChannelDifference fetch. This replaces the
  // ~90s rotating-sweep discovery latency (6 of 52 channels per
  // check) with <=10s detection at the cost of one extra RPC per
  // check. The rotating sweep stays as a slower safety net for
  // channels absent from the first dialogs page / album stragglers.
  async sweepChannels(next, sharedConn = null) {
    const baselineSec = this.monitoringBaselineSec(await this.settings());
    const channels = await this.channels();
    const locked = channels.filter((c) => c.locked && c.kind !== "chat"
      && c.accessHash);
    if (!locked.length) return;
    const conn = sharedConn || await this.openMonitorConnection();
    const fetchedIds = new Set();
    const seenFreshIds = new Set(); // in fast page, no new top post
    if (Date.now() >= (this.dialogsFloodUntil || 0)
        && (this.quotaRescueLevelMem || 0) < 2) {
      try {
        // Light page: limit 10 + head-only parse. A channel with new
        // posts (burst included) jumps to the top of the dialog list,
        // so it surfaces here in the same check; its posts are then
        // fetched in full via getChannelDifference pagination in
        // sweepBatch. Anything pushed off-page by >10 simultaneously
        // active dialogs is caught by the rotating sweep below.
        const res = await conn.call(encodeGetDialogs({ limit: 10 }),
          { decode: parseDialogsHeads, timeoutMs: 25_000 });
        const byId = new Map(locked.map((c) => [String(c.id), c]));
        const changed = [];
        for (const d of res.dialogs) {
          if (d.peerKind !== "channel") continue;
          const ch = byId.get(String(d.peerId));
          if (!ch || !d.topMessage) continue;
          const watermark = Math.max(ch.lastAcceptedId || 0,
            ch.lastDeliveredId || 0);
          if (d.topMessage <= watermark) {
            seenFreshIds.add(String(ch.id));
            continue;
          }
          const top = res.messages.find((m) =>
            m.peerKind === "channel" && String(m.peerId) === String(d.peerId)
            && m.id === d.topMessage);
          // Pre-baseline top post: nothing to fetch (off-period).
          if (top && baselineSec && top.date && top.date < baselineSec) {
            seenFreshIds.add(String(ch.id));
            continue;
          }
          changed.push(ch);
        }
        if (changed.length) {
          this.lastActivityAt = Date.now();
          next.lastActivityAt = this.lastActivityAt;
          for (const ch of changed) {
            fetchedIds.add(String(ch.id));
            this.lastSweepAtMem.set(String(ch.id), Date.now());
          }
          await this.sweepBatch(changed, conn, baselineSec);
        }
      } catch (err) {
        const text = String((err && err.message) || err);
        const flood = /FLOOD_WAIT_(\d+)/.exec(text);
        if (flood) {
          this.dialogsFloodUntil = Date.now() + Number(flood[1]) * 1000;
          console.error("getDialogs flood, fast detection paused",
            flood[1], "s; rotating sweep continues");
        } else {
          console.error("getDialogs fast detection failed",
            text.slice(0, 120));
        }
      }
    }
    // Rotating safety sweep, skipping channels the fast path just
    // fetched. getDialogs above already detects new top posts every
    // check, so the sweep is only a safety net (channels off the
    // first dialogs page, album stragglers): run it every 3rd check
    // instead of every check. Full cycle ~4.5 min instead of ~90s;
    // normal/album detection latency is unchanged (getDialogs path).
    if ((next.checks || 0) % 3 !== 0) return;
    const idleMs = Date.now() - Math.max(this.lastActivityAt || 0,
      next.lastActivityAt || 0);
    let batchSize = sweepBatchSize(locked.length, idleMs,
      this.quotaRescueLevelMem || this.quotaLevel());
    if ((this.quotaRescueLevelMem || 0) >= 2 || idleMs > 3600_000) {
      this.sweepSkip = (this.sweepSkip || 0) + 1;
      if (this.sweepSkip % 3 !== 0) return;
    }
    let cursor = next.sweepCursor || 0;
    const batch = [];
    // Safety sweep only channels absent from the fast dialogs page,
    // plus seen channels whose last safety sweep is stale (>30 min,
    // so a missed post below the watermark is still recovered), a
    // never-synced channel (no pts), or one with a pending album /
    // pending difference recovery. Seen-fresh channels are skipped
    // this cycle without backfilling, which is where the RPC saving
    // comes from; fast detection latency is unchanged.
    const pendingAlbumChannels = new Set((await this.listJobs())
      .filter((j) => j.albumKey && j.stage === "prepare")
      .map((j) => String(j.channelId)));
    const pendingDiffChannels = new Set([
      ...(await this.cachedKv("pending-channel-diff", [])),
      ...(await this.cachedKv("pending-history-recovery", [])),
    ].map((x) => String(x.channelId)));
    for (let i = 0; i < Math.min(batchSize, locked.length); i++) {
      const ch = locked[(cursor + i) % locked.length];
      const id = String(ch.id);
      if (fetchedIds.has(id)) continue;
      if (seenFreshIds.has(id) && ch.pts
          && !pendingAlbumChannels.has(id)
          && !pendingDiffChannels.has(id)
          && Date.now() - (this.lastSweepAtMem.get(id) || 0) < 1800_000) {
        continue;
      }
      batch.push(ch);
    }
    next.sweepCursor = (cursor + Math.min(batchSize, locked.length))
      % locked.length;
    if (batch.length) {
      await this.sweepBatch(batch, conn, baselineSec);
      for (const ch of batch) this.lastSweepAtMem.set(String(ch.id), Date.now());
    }
  }

  async sweepBatch(batch, conn, baselineSec) {
    let changed = false;
    try {
      // Fetch first differences in parallel waves (cap 4) on the one
      // persistent connection; process sequentially in batch order so
      // enqueue/pts writes stay ordered and nothing is missed.
      const fetched = [];
      for (let i = 0; i < batch.length; i += SWEEP_PARALLEL) {
        const wave = batch.slice(i, i + SWEEP_PARALLEL);
        fetched.push(...await Promise.all(wave.map(async (ch) => {
          try {
            // pts=1 yields channelDifferenceTooLong with dialog pts +
            // recent messages, which initializes a never-synced channel.
            const diff = await conn.call(
              encodeGetChannelDifference(ch.id, ch.accessHash, ch.pts || 1, 20),
              { decode: parseChannelDifference, timeoutMs: 25_000 });
            return { ch, diff };
          } catch (err) { return { ch, err }; }
        })));
        if (fetched.some((f) => f.err && /FLOOD/.test(String(f.err.message)))) break;
      }
      for (const { ch, diff: firstDiff, err: fetchErr } of fetched) {
        if (fetchErr) {
          if (/FLOOD/.test(String(fetchErr.message))) break;
          continue;
        }
        let diff = firstDiff;
        if (diff.kind === "tooLong") {
          // Burst-safe recovery: never cap at N posts. A channel that
          // was already synced recovers everything newer than the last
          // accepted/delivered post; a never-synced channel recovers
          // the last 2h (no history flood on first lock). History
          // pagination continues via pending cursor if needed.
          const stopAfterId = Math.max(ch.lastAcceptedId || 0, ch.lastDeliveredId || 0);
          const sinceTs = Math.max(ch.pts ? 0 : Date.now() / 1000 - 7200,
            baselineSec);
          const oldest = (diff.messages || []).reduce(
            (a, m) => Math.min(a, m.id), Infinity);
          const oldestDate = (diff.messages || []).reduce(
            (a, m) => Math.min(a, m.date || Infinity), Infinity);
          const mayHaveMore = (diff.messages || []).length >= 20
            && oldest > stopAfterId
            && (!sinceTs || oldestDate >= sinceTs);
          if (!mayHaveMore) {
            const fresh = (diff.messages || []).filter((m) =>
              m.id > stopAfterId && (!sinceTs || m.date >= sinceTs));
            if (fresh.length) {
              await this.acceptMessages(fresh.map((m) => ({
                ...m, peerKind: "channel", peerId: String(ch.id),
              })));
            }
          }
          if (mayHaveMore) {
            // Recovery walks all pages and enqueues oldest-first.
            const pending = await this.cachedKv("pending-history-recovery", []);
            const item = { channelId: ch.id, stopAfterId, sinceTs, offsetId: 0 };
            const idx = pending.findIndex((x) => String(x.channelId) === String(ch.id));
            if (idx >= 0) pending[idx] = item; else pending.push(item);
            await this.put("pending-history-recovery", pending);
          } else if (!ch.pts && sinceTs) {
            for (const m of diff.messages || []) {
              if (m.date < sinceTs) this.markSeen(ch.id, m.id);
            }
          }
          if (diff.pts && diff.pts !== ch.pts) { ch.pts = diff.pts; changed = true; }
        } else {
          if (diff.messages && diff.messages.length) {
            await this.acceptMessages(diff.messages.map((m) => ({
              ...m, peerKind: m.peerKind || "channel",
              peerId: m.peerId || String(ch.id),
            })));
          }
          if (diff.pts && diff.pts !== ch.pts) { ch.pts = diff.pts; changed = true; }
          // Non-final difference: keep continuing until final (bounded
          // pages per sweep; pts only advances past enqueued batches,
          // so a later sweep resumes exactly where this one stopped).
          let guard = 0;
          while (diff.kind === "difference" && diff.final === false && guard++ < 25) {
            const more = await conn.call(
              encodeGetChannelDifference(ch.id, ch.accessHash, ch.pts, 20),
              { decode: parseChannelDifference, timeoutMs: 25_000 }).catch(() => null);
            if (!more) break;
            if (more.messages && more.messages.length) {
              await this.acceptMessages(more.messages.map((m) => ({
                ...m, peerKind: m.peerKind || "channel",
                peerId: m.peerId || String(ch.id),
              })));
            }
            if (more.pts && more.pts !== ch.pts) { ch.pts = more.pts; changed = true; }
            diff = more;
            if (more.kind !== "difference") break;
          }
        }
      }
    } finally {
      // Monitor connection closed at tick end, not here.
      if (changed) {
        const fresh = await this.channels();
        const ptsById = new Map(batch.map((c) => [String(c.id), c.pts]));
        for (const c of fresh) {
          if (ptsById.has(String(c.id))) c.pts = ptsById.get(String(c.id));
        }
        await this.saveChannels(fresh);
      }
    }
  }

  async channelDifferenceStep() {
    const pending = await this.cachedKv("pending-channel-diff", []);
    if (!pending.length) return false;
    const item = pending[0];
    const channels = await this.channels();
    const ch = channels.find((c) => String(c.id) === String(item.channelId));
    if (!ch) {
      pending.shift();
      await this.put("pending-channel-diff", pending);
      return true;
    }
    const diff = await this.rpc(
      encodeGetChannelDifference(ch.id, ch.accessHash, item.pts),
      { decode: parseChannelDifference });
    if (diff.kind === "tooLong") {
      // Gap too large for difference: recover from history everything
      // newer than the last accepted/delivered post (burst-safe,
      // paginated), instead of dropping it.
      const stopAfterId = Math.max(ch.lastAcceptedId || 0, ch.lastDeliveredId || 0);
      const sinceTs = Math.max(stopAfterId ? 0 : Date.now() / 1000 - 7200,
        this.monitoringBaselineSec(await this.settings()));
      await this.recoverChannelHistory(ch, { stopAfterId, sinceTs });
      if (diff.pts) ch.pts = Math.max(ch.pts || 0, diff.pts);
      pending.shift();
    } else {
      await this.acceptMessages(diff.messages.map((m) => ({ ...m, pts: diff.pts, ptsCount: 1 })));
      if (diff.pts) ch.pts = Math.max(ch.pts || 0, diff.pts);
      if (diff.kind === "empty" || diff.final !== false) pending.shift();
      else item.pts = diff.pts;
    }
    const fresh = await this.channels();
    const freshCh = fresh.find((c) => String(c.id) === String(ch.id));
    if (freshCh && ch.pts) freshCh.pts = Math.max(freshCh.pts || 0, ch.pts);
    await this.saveChannels(fresh);
    await this.put("pending-channel-diff", pending);
    return true;
  }

  // ---------- summary + download button (defer media) ----------
  mediaKindLabel(job) {
    const files = job.files || [];
    if (!files.length) return "متن";
    if (files.length > 1) return `آلبوم (${files.length} فایل)`;
    const f = files[0];
    if (f.sticker) return "استیکر";
    if (f.voice) return "ویس";
    if (f.round) return "ویدیومسیج";
    if (f.kind === "photo") return "عکس";
    if (f.isVideo || f.kind === "video") return "ویدیو";
    if ((f.mime || "").startsWith("audio/")) return "صدا";
    if ((f.mime || "").startsWith("image/")) return "عکس";
    return "فایل";
  }
  async sendPendingSummary(job) {
    const postLink = job.directUrl || (job.messages && job.messages.length
      ? this.postLinkFor(job.channelId, job.username, (job.messages[0] && job.messages[0].id) || job.id)
      : "");
    const text = summaryText({
      title: job.title, mediaKind: this.mediaKindLabel(job),
      sizeBytes: job.totalSize || 0,
      filename: (job.files && job.files[0] && job.files[0].fileName) || "",
      caption: job.caption || "", postLink,
      replyLink: this.replyLinkFor(job),
    });
    const partCount = job.partCountEstimate || 1;
    const fullText = (partCount > 1
      ? `${text}\n📦 فایل چندبخشی است: ${faNum(partCount)} بخش`
        + (job.multipartAsk ? "\nدانلود و ارسال شود؟" : "")
      : text)
      + (job.mode === "zip" ? `\n${ZIP_PASSWORD_CAPTION}` : "");
    const result = await this.baleSend(esc(fullText), {
      inline_keyboard: [[
        { text: "⬇️ دانلود و ارسال", callback_data: `dl:${job.id}` },
        { text: "❌ لغو", callback_data: `dlc:${job.id}` },
      ]],
    });
    job.summaryMsgId = result && result.message_id;
    job.summaryText = fullText;
  }

  // Re-fetch job messages so a caption/entity/reply added by edit
  // after discovery is picked up. Best-effort: keep old messages on
  // any failure. Manual links already fetch latest, so skip them.
  async refreshJobMessages(job) {
    if (job.manualLink || job.directLink || !(job.messages || []).length) return false;
    const channels = await this.channels();
    const ch = channels.find((c) => String(c.id) === String(job.channelId))
      || job.manualChannel || {};
    const ids = job.messages.map((m) => m.id);
    const fresh = ch.accessHash !== undefined && ch.kind !== "chat"
      ? await this.rpc(encodeGetChannelMessages(
          job.channelId, ch.accessHash, ids),
        { decode: parseChannelMessages })
      : await this.rpc(encodeGetMessages(ids),
        { decode: parseChannelMessages });
    const byId = new Map((fresh || []).filter((m) => m && m.id)
      .map((m) => [m.id, m]));
    if (!byId.size) return false;
    job.messages = job.messages.map((m) => byId.get(m.id) || m);
    return true;
  }
  async refreshCaptionBeforeSend(job) {
    if (job.caption || job.headSent || (job.sentIds || []).length
        || job.captionLateRefreshed || !(job.files || []).length) return;
    job.captionLateRefreshed = true;
    try {
      if (!(await this.refreshJobMessages(job))) return;
    } catch { return; }
    const caption = captionFromMessages(job.messages);
    if (!caption) return;
    job.caption = caption;
    if (job.hasSticker && job.mode !== "zip") {
      job.captionFollowUp = caption;
      job.captionFollowUpSent = false;
    }
    if (caption.length > 900 && this.captionFor(job).length >= 1024) {
      job.captionShort = caption.split("\n")
        .filter((l) => l.startsWith("🔗 ")).join("\n");
      job.captionOverflow = caption;
      job.captionTextIdx = 0;
    }
    await this.saveJob(job, true);
  }

  // ---------- job preparation ----------
  async prepareJob(job) {
    if (job.directLink) {
      const meta = job.directMeta || {};
      job.template = await this.templateSettings();
      const size = meta.sizeBytes || 0;
      job.files = [{
        msgId: 0, kind: meta.kind || "document",
        isVideo: meta.kind === "video",
        sticker: meta.kind === "sticker",
        stickerKind: meta.kind === "sticker" ? "static" : null,
        mime: meta.mime || "application/octet-stream",
        fileName: meta.filename || "file.bin",
        size, downloaded: 0, crc: 0, done: false, rowSize: ROW_NEW,
      }];
      job.specials = [];
      job.caption = meta.filename || "";
      job.totalSize = size;
      job.shareToOthers = false;
      job.hasSticker = meta.kind === "sticker";
      const extZip = fileForcesZip(job.files[0],
        compressExts(await this.settings()));
      job.mode = (size > BALE_UPLOAD_SAFE_BYTES || extZip) && !(job.hasSticker && size <= BALE_UPLOAD_SAFE_BYTES)
        ? "zip" : "direct";
      // Multipart files go as spanned ZIP: .z01.. data disks
      // plus one small final .zip disk that joins/extracts them.
      if (size > PART && !job.hasSticker) {
        job.spannedZip = true;
        job.mode = "zip";
      }
      if (job.mode === "zip") {
        job.docFallback = ZIP_PASSWORD_FB; job.encDownload = true;
        job.zipStream = true;
      }
      job.partCountEstimate = job.spannedZip
        ? this.zipSegments(job, { spanned: true }).dataDisks
        : Math.max(1, Math.ceil(size / PART));
      if (job.hasSticker) {
        job.captionFollowUp = job.caption;
        job.captionFollowUpSent = false;
      }
      // Direct links always summary+button first (24h to approve).
      job.stage = "pending";
      stampPending(job, Date.now(), true);
      job.fileIdx = 0; job.partIdx = 0; job.textIdx = 0;
      await this.saveJob(job);
      await this.sendPendingSummary(job);
      await this.saveJob(job, true);
      return;
    }
    const channels = await this.channels();
    const ch = channels.find((c) => String(c.id) === String(job.channelId))
      || job.manualChannel || {};
    const capMB = job.manualCapMB || ch.capMB || DEFAULT_CAP_MB;
    job.template = await this.templateSettings();
    if (!job.username && ch.username) job.username = ch.username;
    if (!job.captionRefreshed && isCaptionlessMedia(job.messages)) {
      job.captionRefreshed = true;
      await this.refreshJobMessages(job).catch(() => false);
    }
    const files = [];
    const specials = [];
    const caption = captionFromMessages(job.messages);
    for (const msg of job.messages) {
      if (msg.media && msg.media.special) {
        // Poll/location/venue/contact/dice: re-sent natively, no file.
        specials.push(msg.media.special);
        if (msg.media.attached) {
          files.push({
            msgId: msg.id, ...msg.media.attached,
            downloaded: 0, crc: 0, done: false, rowSize: ROW_NEW,
          });
        }
      } else if (msg.media) {
        files.push({
          msgId: msg.id, ...msg.media,
          downloaded: 0, crc: 0, done: false, rowSize: ROW_NEW,
        });
      }
    }
    job.caption = caption;
    job.shareToOthers = !job.manualLink && ch.shareToOthers !== false;
    job.files = files;
    job.specials = specials;
    job.totalSize = files.reduce((a, f) => a + (f.size || 0), 0);
    const settings = await this.settings();
    const extZip = filesForceZip(files, compressExts(settings));
    // Stickers always go as stickers, whatever the channel zip
    // toggle says. sendSticker carries no caption, so channel
    // attribution + any caption follow as a text message.
    job.hasSticker = files.some((f) => f.sticker);
    job.mode = !files.length && specials.length ? "special"
      : !files.length ? "text"
      : files.every((f) => f.sticker) ? "sticker"
      : job.hasSticker && !extZip ? "direct"
      : specials.length ? "direct"
      : (job.forceEncrypted || this.zipEnabled(ch) || extZip) ? "zip" : "direct";
    if (job.forceEncrypted) job.docFallback = ZIP_PASSWORD_FB;
    if (job.hasSticker && job.mode !== "zip") {
      job.captionFollowUp = caption;
      job.captionFollowUpSent = false;
    }
    if (job.totalSize > capMB * 1048576) {
      await this.warnPost(job,
        `پست کانال «${job.title}» حجم ${fmtMB(job.totalSize)} دارد و از سقف ${capLabel(capMB)} این کانال بیشتر است؛ ارسال نشد.`);
      console.log("job skipped over cap", job.id, job.totalSize);
      await this.deleteJob(job);
      return;
    }
    // Bale media caption limit is 1024: keep head + expanded link lines
    // in the caption and send the full caption as a follow-up message.
    if (files.length && !job.hasSticker && caption && this.captionFor(job).length >= 1024
        && caption.length > 900) {
      const linkLines = caption.split("\n").filter((l) => l.startsWith("🔗 "));
      job.captionShort = linkLines.join("\n");
      job.captionOverflow = caption;
      job.captionTextIdx = 0;
    }
    // Album posts always go as a Bale album (sliced into
    // sendMediaGroup groups under the 19MB cap when large), even
    // if the channel zip toggle is on; only an item over the cap
    // or forced encryption falls back to spanned ZIP.
    job.isAlbum = isAlbumFiles(files) && !specials.length && !extZip
      && !job.forceEncrypted;
    if (job.isAlbum) job.mode = "direct";
    // Document/mixed grouped album stays individual consecutive
    // files, even if the channel zip toggle is on.
    const groupedAlbum = (job.messages || []).some((m) => m.groupedId);
    job.isDocAlbum = groupedAlbum && !specials.length && !extZip
      && isDocumentAlbumFiles(files);
    if (job.isDocAlbum) job.mode = "direct";
    // Multipart files go as spanned ZIP (.z01.. data disks +
    // one small final .zip disk), whatever the channel zip toggle
    // says; single-part files keep their current format.
    const estParts = multipartPartCount(job,
      job.mode === "zip" ? this.zipSegments(job).total : null);
    if (!job.isAlbum && !job.isDocAlbum && estParts > 1
        && (job.mode === "zip" || job.mode === "direct")
        && !job.hasSticker) {
      job.spannedZip = true;
      job.mode = "zip";
    }
    // Every zip is password-protected from the first attempt.
    // Encrypt DURING download: only encrypted rows are stored, no
    // raw copy + second encrypt pass (see initEncFile).
    if (job.mode === "zip") {
      job.docFallback = ZIP_PASSWORD_FB; job.encDownload = true;
      job.zipStream = files.every((f) => f.location || f.cached);
    }
    // Multi-part files ask the owner first (channel/saved/group
    // monitored posts only; manual/direct links are user-initiated).
    job.partCountEstimate = job.isAlbum
      ? Math.max((fanoutAlbumGroups(files) || []).length,
          Math.ceil(job.totalSize / PART))
      : job.spannedZip
        ? this.zipSegments(job, { spanned: true }).dataDisks
        : estParts;
    job.multipartAsk = !job.manualLink && !job.directLink
      && job.partCountEstimate > 1;
    // Quota rescue >70%: large media becomes summary+button/deferred
    // (auto-resumes on reset); >90% anything over 5MB waits in queue.
    const rescueLevel = this.quotaRescueLevelMem || this.quotaLevel();
    if (files.length && rescueLevel && !job.pendingClicked
        && !quotaAllowsJob({ ...job, totalSize: job.totalSize }, rescueLevel)) {
      job.stage = "pending";
      job.quotaPending = true;
      // Multipart/summary-button posts still need owner approval and
      // expire 24h after the summary; a pure quota deferral (no
      // approval needed) keeps the 72h auto-resume record.
      stampPending(job, Date.now(),
        !!(job.multipartAsk || job.directLink || settings.deferMedia));
      job.fileIdx = 0; job.partIdx = 0; job.textIdx = 0;
      await this.saveJob(job);
      await this.sendPendingSummary(job);
      await this.saveJob(job, true);
      return;
    }
    // ارسال با دکمه: media posts (and always direct links) first get
    // a summary + download button; the file downloads only on click.
    // Unapproved records + summaries auto-delete after 24h.
    if (files.length && !job.pendingClicked
        && (job.directLink || settings.deferMedia || job.multipartAsk)) {
      job.stage = "pending";
      stampPending(job, Date.now(), true);
      job.fileIdx = 0;
      job.partIdx = 0;
      job.textIdx = 0;
      await this.saveJob(job);
      await this.sendPendingSummary(job);
      await this.saveJob(job, true);
      return;
    }
    if (files.length && (job.mode === "direct" || job.mode === "sticker")
        && !job.directLink) {
      const hits = await this.baleCacheLookup(files);
      if (hits) job.baleCache = hits;
    }
    // Small doc album downloads its files in parallel (download
    // stage) instead of streaming them one-by-one at upload time.
    const streamable = files.length && !job.baleCache
      && !isSmallDocAlbumJob(job)
      && (["direct", "sticker"].includes(job.mode)
        || (job.mode === "zip" && job.zipStream))
      && files.every((f) => f.location || f.cached);
    job.stage = !files.length || job.baleCache ? "upload"
      : streamable ? "stream" : "download";
    job.fileIdx = 0;
    job.partIdx = 0;
    job.textIdx = 0;
    await this.saveJob(job);
  }

  async refreshFileReference(job, file) {
    const channels = await this.channels();
    const ch = channels.find((c) => String(c.id) === String(job.channelId));
    if (!ch) throw new Error("channel missing for refresh");
    const messages = await this.rpc(
      encodeGetChannelMessages(ch.id, ch.accessHash, [file.msgId]),
      { decode: parseChannelMessages });
    const media = messages[0] && messages[0].media;
    if (!media) throw new Error("message media gone");
    file.location = media.location;
    file.dcId = media.dcId;
    if (media.size) file.size = media.size;
  }

  rowSize(job, fileIdx) { return job.files[fileIdx].rowSize || ROW_NEW; }

  storeChunk(job, fileIdx, offset, data) {
    const rowSize = this.rowSize(job, fileIdx);
    const write = () => {
      let pos = 0;
      while (pos < data.length) {
        const rowIdx = Math.floor((offset + pos) / rowSize);
        const rowOff = (offset + pos) % rowSize;
        const take = Math.min(rowSize - rowOff, data.length - pos);
        const isLast = offset + pos + take >= (job.files[fileIdx].size || 0);
        if (rowOff === 0 && (take === rowSize || isLast)) {
          // Full-row overwrite: no read-modify-write needed.
          this.sqlExec(
            "INSERT OR REPLACE INTO chunks (job,file,idx,data) VALUES (?,?,?,?)",
            job.id, fileIdx, rowIdx, data.subarray(pos, pos + take));
        } else {
          let row = new Uint8Array(rowSize);
          const existing = this.sqlOne(
            "SELECT data FROM chunks WHERE job=? AND file=? AND idx=?",
            job.id, fileIdx, rowIdx);
          if (existing) row.set(new Uint8Array(existing.data));
          row.set(data.subarray(pos, pos + take), rowOff);
          const stored = isLast ? row.subarray(0, rowOff + take) : row;
          this.sqlExec(
            "INSERT OR REPLACE INTO chunks (job,file,idx,data) VALUES (?,?,?,?)",
            job.id, fileIdx, rowIdx, stored);
        }
        pos += take;
      }
    };
    if (this.ctx.storage.transactionSync) this.ctx.storage.transactionSync(write);
    else write();
  }

  // Store buffered download pieces without first concatenating the
  // whole buffer: rows are assembled only at row granularity (one
  // copy into the DB blob), and a piece that exactly fills a row is
  // stored as a subarray with no copy at all. Row-write count is
  // identical to storeChunk on the joined bytes.
  storeChunkPieces(job, fileIdx, offset, pieces, opts = {}) {
    const rowSize = opts.rowSize || this.rowSize(job, fileIdx);
    const fileSize = opts.fileSize !== undefined ? opts.fileSize
      : (job.files[fileIdx].size || 0);
    const write = () => {
      let pos = offset;
      let rowIdx = Math.floor(pos / rowSize);
      let rowSegs = [];
      let rowEnd = 0;
      const flushRow = () => {
        if (!rowEnd) return;
        const rowStart = rowIdx * rowSize;
        const isLast = rowStart + rowEnd >= fileSize;
        if (rowSegs.length === 1 && rowSegs[0].off === 0
            && (rowEnd === rowSize || isLast || opts.exactPartial)) {
          this.sqlExec(
            "INSERT OR REPLACE INTO chunks (job,file,idx,data) VALUES (?,?,?,?)",
            job.id, fileIdx, rowIdx, rowSegs[0].data);
        } else {
          const row = new Uint8Array(
            opts.exactPartial || (rowSegs[0].off === 0 && isLast)
              ? rowEnd : rowSize);
          if (rowSegs[0].off > 0) {
            const existing = this.sqlOne(
              "SELECT data FROM chunks WHERE job=? AND file=? AND idx=?",
              job.id, fileIdx, rowIdx);
            if (existing) row.set(new Uint8Array(existing.data));
          }
          for (const seg of rowSegs) row.set(seg.data, seg.off);
          const stored = (isLast || opts.exactPartial)
              && rowSegs[0].off === 0
            ? row.subarray(0, rowEnd) : row;
          this.sqlExec(
            "INSERT OR REPLACE INTO chunks (job,file,idx,data) VALUES (?,?,?,?)",
            job.id, fileIdx, rowIdx, stored);
        }
        rowSegs = []; rowEnd = 0;
      };
      for (const piece of pieces) {
        let p = 0;
        while (p < piece.length) {
          const curRow = Math.floor(pos / rowSize);
          if (curRow !== rowIdx) { flushRow(); rowIdx = curRow; }
          const rowOff = pos - rowIdx * rowSize;
          const take = Math.min(rowSize - rowOff, piece.length - p);
          rowSegs.push({ off: rowOff, data: piece.subarray(p, p + take) });
          rowEnd = Math.max(rowEnd, rowOff + take);
          pos += take; p += take;
          if (rowOff + take >= rowSize) flushRow();
        }
      }
      flushRow();
    };
    if (this.ctx.storage.transactionSync) this.ctx.storage.transactionSync(write);
    else write();
  }

  readRange(job, fileIdx, start, end) {
    const rowSize = this.rowSize(job, fileIdx);
    const out = new Uint8Array(end - start);
    const firstRow = Math.floor(start / rowSize);
    const lastRow = Math.floor((end - 1) / rowSize);
    let pos = start;
    for (const row of this.sqlExec(
      "SELECT idx, data FROM chunks WHERE job=? AND file=? AND idx>=? AND idx<=? ORDER BY idx",
      job.id, fileIdx, firstRow, lastRow)) {
      const data = new Uint8Array(row.data);
      const rowStart = row.idx * rowSize;
      const from = Math.max(start, rowStart);
      const to = Math.min(end, rowStart + data.length);
      if (from >= to) continue;
      out.set(data.subarray(from - rowStart, to - rowStart), from - start);
      pos = to;
    }
    if (pos < end) throw new Error("temp chunk missing");
    return out;
  }
  // Raw chunk rows for derived data (encrypted copies live at
  // fileIdx 200+i so originals stay untouched).
  storeRawChunk(job, fileIdx, offset, data, rowSize) {
    let pos = 0;
    while (pos < data.length) {
      const rowIdx = Math.floor((offset + pos) / rowSize);
      const rowOff = (offset + pos) % rowSize;
      const take = Math.min(rowSize - rowOff, data.length - pos);
      if (rowOff === 0) {
        this.sqlExec(
          "INSERT OR REPLACE INTO chunks (job,file,idx,data) VALUES (?,?,?,?)",
          job.id, fileIdx, rowIdx, data.subarray(pos, pos + take));
      } else {
        const existing = this.sqlOne(
          "SELECT data FROM chunks WHERE job=? AND file=? AND idx=?",
          job.id, fileIdx, rowIdx);
        const row = new Uint8Array(rowOff + take);
        if (existing) row.set(new Uint8Array(existing.data).subarray(0, rowOff));
        row.set(data.subarray(pos, pos + take), rowOff);
        this.sqlExec(
          "INSERT OR REPLACE INTO chunks (job,file,idx,data) VALUES (?,?,?,?)",
          job.id, fileIdx, rowIdx, row);
      }
      pos += take;
    }
  }
  readRangeRaw(job, fileIdx, start, end, rowSize) {
    const out = new Uint8Array(end - start);
    const firstRow = Math.floor(start / rowSize);
    const lastRow = Math.floor((end - 1) / rowSize);
    let pos = start;
    for (const row of this.sqlExec(
      "SELECT idx, data FROM chunks WHERE job=? AND file=? AND idx>=? AND idx<=? ORDER BY idx",
      job.id, fileIdx, firstRow, lastRow)) {
      const data = new Uint8Array(row.data);
      const rowStart = row.idx * rowSize;
      const from = Math.max(start, rowStart);
      const to = Math.min(end, rowStart + data.length);
      if (from >= to) continue;
      out.set(data.subarray(from - rowStart, to - rowStart), from - start);
      pos = to;
    }
    if (pos < end) throw new Error("temp chunk missing");
    return out;
  }
  // One alarm tick downloads in a burst: batches of DOWNLOAD_PARALLEL
  // 1MB chunks fetched concurrently over reusable MTProto connections,
  // stored in order, progress saved after every batch (job state from
  // the old sequential pipeline is fully compatible: offsets are
  // arbitrary and only ever advance contiguously). The burst stays
  // under the 10s monitor cadence; monitoring preempts the next tick.
  // Small document album: download up to 4 small files concurrently
  // (one MTProto connection each) instead of one RPC round-trip per
  // file in sequence; uploads then go consecutively in album order.
  async downloadSmallAlbumParallel(job) {
    const files = job.files || [];
    const pending = files.map((f, i) => ({ f, i }))
      .filter(({ f }) => !f.done);
    const byDc = new Map();
    for (const item of pending) {
      const dc = item.f.dcId || 0;
      if (!byDc.has(dc)) byDc.set(dc, []);
      byDc.get(dc).push(item);
    }
    for (const { i } of pending) await this.initEncFile(job, i);
    for (const [dc, items] of byDc) {
      const pool = await this.downloadPool(dc || null,
        Math.min(4, items.length));
      const results = await mapParallel(items, 4, async ({ f, i }, slot) => {
        const conn = pool.conns[slot % pool.conns.length];
        if (f.cached && !f.downloaded) {
          const data = unb64(f.cached);
          if (this.encActive(job)) this.storeDownloadPieces(job, i, 0, [data]);
          else this.storeChunk(job, i, 0, data);
          f.crc = crcUpdate(0, data);
          f.downloaded = data.length; f.size = data.length;
          f.done = true; delete f.cached;
          return;
        }
        const pieces = [];
        let offset = 0;
        while (!f.size || offset < f.size) {
          let limit = CHUNK;
          while (limit > 1024 && offset % limit !== 0) limit /= 2;
          const data = await conn.call(
            encodeGetFile(f.location, offset, limit),
            { decode: parseUploadFile, timeoutMs: 60_000 });
          if (!data.length) throw new Error("empty file chunk");
          const remaining = f.size ? f.size - offset : data.length;
          pieces.push(data.length > remaining
            ? data.subarray(0, remaining) : data);
          offset += pieces[pieces.length - 1].length;
          if (data.length < limit) break;
        }
        this.storeDownloadPieces(job, i, 0, pieces);
        if (!this.encActive(job)) f.crc = crcUpdatePieces(0, pieces);
        f.downloaded = offset; f.size = offset; f.done = true;
      });
      const failed = results.find((r) => r.status === "rejected");
      if (failed) {
        this.closeDownloadPool();
        await this.saveJob(job, true);
        throw failed.reason;
      }
    }
    job.stage = "upload"; job.fileIdx = 0; job.partIdx = 0;
    this.closeDownloadPool();
    await this.saveJob(job, true);
  }
  async downloadStep(job) {
    if (!job.baleCache && !job.directLink
        && (job.mode === "direct" || job.mode === "sticker")) {
      const hits = await this.baleCacheLookup(job.files || []);
      if (hits) {
        job.baleCache = hits;
        job.stage = "upload"; job.fileIdx = 0; job.partIdx = 0;
        await this.saveJob(job, true);
        return;
      }
    }
    if (isSmallDocAlbumJob(job) && !job.directLink
        && (job.files || []).length > 1
        && job.files.every((f) => f.done || (!f.downloaded
          && (f.cached || f.location) && (f.size || 0) <= 4 * 1048576))) {
      await this.downloadSmallAlbumParallel(job);
      return;
    }
    const deadline = Date.now() + DOWNLOAD_BURST_MS;
    let refreshes = 0;
    // In-memory download buffer: chunks accumulate to 8MB before any
    // chunk-row insert or progress save (rows-written budget). A
    // crash redoes at most the buffered bytes; persisted downloaded/
    // crc only advance at flush, so redo is exact.
    let dlBuf = [], dlBufBytes = 0, dlBufFileIdx = -1;
    const flushDl = async (forceSave = false) => {
      if (!dlBufBytes) return;
      const file = job.files[dlBufFileIdx];
      let off = file.downloaded;
      // Row-granular store + CRC over pieces: no joined copy.
      // Zip jobs encrypt here, during download (encrypted rows only).
      this.storeDownloadPieces(job, dlBufFileIdx, off, dlBuf);
      if (!this.encActive(job)) {
        file.crc = crcUpdatePieces(file.crc || 0, dlBuf);
      }
      off += dlBufBytes;
      file.downloaded = off;
      dlBuf = []; dlBufBytes = 0;
      await this.saveJob(job, forceSave);
    };
    for (;;) {
      const file = job.files[job.fileIdx];
      if (!file) { job.stage = "upload"; await this.saveJob(job); return; }
      if (job.directLink) {
        await this.downloadDirectStep(job, file, deadline);
        if (file.done) job.fileIdx++;
        if (job.fileIdx >= job.files.length) {
          job.stage = "upload"; job.fileIdx = 0;
          job.partIdx = 0;
          await this.saveJob(job);
          return;
        }
        await this.saveJob(job);
        return;
      } else if (file.cached && !file.downloaded) {
        const data = unb64(file.cached);
        await this.initEncFile(job, job.fileIdx);
        if (this.encActive(job)) {
          this.storeDownloadPieces(job, job.fileIdx, 0, [data]);
        } else {
          this.storeChunk(job, job.fileIdx, 0, data);
          file.crc = crcUpdate(0, data);
        }
        file.downloaded = data.length;
        file.size = data.length;
        file.done = true;
        delete file.cached;
      } else {
        await this.initEncFile(job, job.fileIdx);
        // Build the next batch of chunk specs. Precise getFile: limit
        // must divide offset (and be a multiple of 1024), else rpc 400
        // LIMIT_INVALID; shrink the first chunk until it divides.
        if (!dlBufBytes && file.downloaded % 1024 !== 0 && !file.done) {
          if (this.encActive(job)) {
            // Stored bytes are encrypted: CRC cannot be recomputed
            // from them. Restart this file's download cleanly.
            file.downloaded = 0; file.crc = 0;
            delete file.encKeys; delete file.encStarted;
            await this.initEncFile(job, job.fileIdx);
          } else {
            // Resume offset must be 1024-aligned for getFile; step
            // back to the boundary and recompute CRC over raw bytes.
            const aligned = Math.floor(file.downloaded / 1024) * 1024;
            let crc = 0;
            for (let p = 0; p < aligned; p += 4 * 1024 * 1024) {
              crc = crcUpdate(crc, this.readRange(job, job.fileIdx, p,
                Math.min(aligned, p + 4 * 1024 * 1024)));
            }
            file.downloaded = aligned; file.crc = crc;
            await this.saveJob(job, true);
          }
        }
        const specs = [];
        let offset = file.downloaded + dlBufBytes;
        while (specs.length < DOWNLOAD_PARALLEL
            && (!file.size || offset < file.size)) {
          let limit = CHUNK;
          while (limit > 1024 && offset % limit !== 0) limit /= 2;
          specs.push({ offset, limit });
          offset += limit;
          if (!file.size) break; // unknown size: one chunk, learn EOF
        }
        if (!specs.length) { file.done = true; }
        else {
          let results;
          try {
            const pool = await this.downloadPool(file.dcId);
            results = await Promise.all(specs.map((s, i) =>
              pool.conns[i % pool.conns.length].call(
                encodeGetFile(file.location, s.offset, s.limit),
                { decode: parseUploadFile, timeoutMs: 60_000 })));
          } catch (err) {
            if (/transport error 404/.test(String(err.message))
                && refreshes < 3) {
              // Auth key not found on the media DC: recreate cross-DC
              // auth, refetch the message for a fresh file reference,
              // and retry the same chunk instead of parking the post.
              refreshes++;
              await this.invalidateDcAuth(file.dcId);
              await this.refreshFileReference(job, file)
                .catch((e) => console.error("file reference refresh failed",
                  String((e && e.message) || e).slice(0, 140)));
              dlBuf = []; dlBufBytes = 0;
              await this.saveJob(job, true);
              continue;
            }
            if (/FILE_REFERENCE_EXPIRED|FILE_REFERENCE_INVALID/.test(String(err.message))
                && refreshes < 2) {
              refreshes++;
              await this.refreshFileReference(job, file);
              dlBuf = []; dlBufBytes = 0;
              await this.saveJob(job, true);
              continue;
            }
            this.closeDownloadPool(); // dead sockets must not be reused
            if (/transport closed|websocket|timeout/i.test(String(err.message))
                && refreshes < 4) {
              refreshes++;
              continue; // retry same batch on a fresh pool, no job penalty
            }
            throw err;
          }
          let batchBytes = 0;
          for (let i = 0; i < specs.length; i++) {
            const data = results[i];
            if (!data.length) throw new Error("empty file chunk");
            const have = file.downloaded + dlBufBytes;
            const remaining = Math.max(0, file.size - have);
            const take = data.length > remaining && remaining > 0
              ? data.subarray(0, remaining) : data;
            if (dlBufFileIdx !== job.fileIdx) {
              dlBuf = []; dlBufBytes = 0; dlBufFileIdx = job.fileIdx;
            }
            dlBuf.push(take); dlBufBytes += take.length;
            batchBytes += take.length;
            if (data.length < specs[i].limit) { // short read = EOF
              file.size = file.downloaded + dlBufBytes;
              file.done = true;
              break;
            }
            if (file.size && file.downloaded + dlBufBytes >= file.size) {
              file.done = true; break;
            }
          }
          // No per-MB/batch download log (observability budget);
          // delivery logs already mark job completion.
        }
      }
      if (file.done || dlBufBytes >= DOWNLOAD_FLUSH_BYTES
          || Date.now() >= deadline) {
        await flushDl(file.done);
      }
      if (file.done) job.fileIdx++;
      if (job.fileIdx >= job.files.length) {
        job.stage = "upload";
        job.fileIdx = 0; // upload indexes files from the start again
        job.partIdx = 0;
        this.closeDownloadPool();
        await this.saveJob(job, true);
        return;
      }
      if (Date.now() >= deadline) return;
    }
  }

  // ---------- ZIP (stored) segments ----------
  // Traditional ZipCrypto (weak, but Bale's content scan cannot read
  // inside; password is shown in the caption). This is the ONLY zip
  // packaging: every zip is sent password-protected.
  zipCryptoKeys(password) {
    const keys = [0x12345678, 0x23456789, 0x34567890];
    const step = (c) => {
      keys[0] = (CRC_TABLE[(keys[0] ^ c) & 0xff] ^ (keys[0] >>> 8)) >>> 0;
      keys[1] = (keys[1] + (keys[0] & 0xff)) >>> 0;
      keys[1] = (Math.imul(keys[1], 134775813) + 1) >>> 0;
      keys[2] = (CRC_TABLE[(keys[2] ^ (keys[1] >>> 24)) & 0xff]
        ^ (keys[2] >>> 8)) >>> 0;
    };
    for (const c of new TextEncoder().encode(password)) step(c);
    return { keys, step };
  }
  zipCryptoEncrypt(password, crc, data) {
    const { keys, step } = this.zipCryptoKeys(password);
    const header = new Uint8Array(12);
    crypto.getRandomValues(header.subarray(0, 11));
    header[11] = (crc >>> 24) & 0xff;
    const out = new Uint8Array(12 + data.length);
    const encByte = (c) => {
      const t = (keys[2] | 2) >>> 0;
      const k = ((Math.imul(t, t ^ 1) >>> 8) & 0xff);
      const e = c ^ k;
      step(c);
      return e;
    };
    for (let i = 0; i < 12; i++) out[i] = encByte(header[i]);
    for (let i = 0; i < data.length; i++) out[12 + i] = encByte(data[i]);
    return out;
  }
  // Encrypt-during-download: the 12-byte ZipCrypto header is
  // written first with check byte = high byte of the DOS mod time
  // (0), which is valid because these entries carry a data
  // descriptor (flag bit 3): extractors then check that byte
  // against the mod time, not the final CRC, so encryption can
  // start before the CRC is known. Only encrypted rows (200+i)
  // are stored; raw bytes never touch the DB. Keys persist on the
  // file at every flush, so a crash redoes at most the buffered
  // bytes and re-encrypts them identically (same header/keys).
  encActive(job) {
    return !!(job && job.encDownload && job.mode === "zip");
  }
  async initEncFile(job, i) {
    const file = job.files[i];
    if (!this.encActive(job) || file.encStarted) return;
    const { keys, step } = this.zipCryptoKeys(ZIP_PASSWORD);
    const header = new Uint8Array(12);
    crypto.getRandomValues(header.subarray(0, 11));
    header[11] = 0; // high byte of DOS mod time 0 (descriptor entry)
    const headEnc = new Uint8Array(12);
    for (let j = 0; j < 12; j++) {
      const t = (keys[2] | 2) >>> 0;
      const k = ((Math.imul(t, t ^ 1) >>> 8) & 0xff);
      headEnc[j] = header[j] ^ k;
      step(header[j]);
    }
    this.storeRawChunk(job, 200 + i, 0, headEnc, ROW_NEW);
    file.encKeys = [...keys];
    file.encStarted = true;
    await this.saveJob(job, true);
  }
  encryptPieces(job, i, pieces) {
    // One pass: CRC32 + ZipCrypto merged, encrypted in place (the
    // download buffers are not reused afterwards), so no second
    // CRC pass and no output copy.
    const file = job.files[i];
    const keys = file.encKeys;
    let c = (file.crc || 0) ^ 0xffffffff;
    for (const data of pieces) {
      for (let j = 0; j < data.length; j++) {
        const plain = data[j];
        c = CRC_TABLE[(c ^ plain) & 0xff] ^ (c >>> 8);
        const t = (keys[2] | 2) >>> 0;
        data[j] = plain ^ ((Math.imul(t, t ^ 1) >>> 8) & 0xff);
        keys[0] = (CRC_TABLE[(keys[0] ^ plain) & 0xff]
          ^ (keys[0] >>> 8)) >>> 0;
        keys[1] = (Math.imul((keys[1] + (keys[0] & 0xff)) >>> 0,
          134775813) + 1) >>> 0;
        keys[2] = (CRC_TABLE[(keys[2] ^ (keys[1] >>> 24)) & 0xff]
          ^ (keys[2] >>> 8)) >>> 0;
      }
    }
    file.crc = (c ^ 0xffffffff) >>> 0;
    return pieces;
  }
  storeDownloadPieces(job, i, offset, pieces) {
    if (this.encActive(job)) {
      const file = job.files[i];
      const enc = this.encryptPieces(job, i, pieces);
      this.storeChunkPieces(job, 200 + i, 12 + offset, enc,
        { rowSize: ROW_NEW, fileSize: file.size ? file.size + 12 : Infinity });
    } else {
      this.storeChunkPieces(job, i, offset, pieces);
    }
  }
  // Chunked password-zip encryption: ZipCrypto state (keys+offset)
  // persists in the job, each call encrypts <=8MB / <=7s.
  async prepareEncrypted(job) {
    if (job.encrypted) return true;
    if (this.encActive(job)
        && (job.files || []).every((f) => f.done && f.encStarted)) {
      job.encrypted = true;
      await this.saveJob(job);
      return true;
    }
    const deadline = Date.now() + 7_000;
    let st = job.encryptState || { i: 0, keys: null, offset: 0, outOff: 0 };
    while (st.i < job.files.length) {
      const file = job.files[st.i];
      if (!st.keys) {
        const { keys, step } = this.zipCryptoKeys(ZIP_PASSWORD);
        const header = new Uint8Array(12);
        crypto.getRandomValues(header.subarray(0, 11));
        header[11] = ((file.crc || 0) >>> 24) & 0xff;
        const headEnc = new Uint8Array(12);
        for (let j = 0; j < 12; j++) {
          const t = (keys[2] | 2) >>> 0;
          const k = ((Math.imul(t, t ^ 1) >>> 8) & 0xff);
          headEnc[j] = header[j] ^ k;
          step(header[j]);
        }
        this.storeRawChunk(job, 200 + st.i, 0, headEnc, ROW_NEW);
        st = { i: st.i, keys: [...keys], offset: 0, outOff: 12 };
      }
      const keys = st.keys;
      const step = (c) => {
        keys[0] = (CRC_TABLE[(keys[0] ^ c) & 0xff] ^ (keys[0] >>> 8)) >>> 0;
        keys[1] = (keys[1] + (keys[0] & 0xff)) >>> 0;
        keys[1] = (Math.imul(keys[1], 134775813) + 1) >>> 0;
        keys[2] = (CRC_TABLE[(keys[2] ^ (keys[1] >>> 24)) & 0xff]
          ^ (keys[2] >>> 8)) >>> 0;
      };
      let doneBytes = 0;
      while (st.offset < file.size && doneBytes < 8 * 1024 * 1024
          && Date.now() < deadline) {
        const end = Math.min(file.size, st.offset + ROW_NEW);
        const data = this.readRange(job, st.i, st.offset, end);
        const enc = new Uint8Array(data.length);
        for (let j = 0; j < data.length; j++) {
          const t = (keys[2] | 2) >>> 0;
          const k = ((Math.imul(t, t ^ 1) >>> 8) & 0xff);
          enc[j] = data[j] ^ k;
          step(data[j]);
        }
        this.storeRawChunk(job, 200 + st.i, st.outOff, enc, ROW_NEW);
        st.outOff += enc.length;
        doneBytes += enc.length;
        st.offset = end;
      }
      st.keys = keys;
      if (st.offset < file.size) {
        job.encryptState = st;
        await this.saveJob(job);
        return false;
      }
      console.log("encrypted file", job.id, st.i, file.size, "->", st.outOff);
      st = { i: st.i + 1, keys: null, offset: 0, outOff: 0 };
      if (Date.now() >= deadline && st.i < job.files.length) {
        job.encryptState = st;
        await this.saveJob(job);
        return false;
      }
    }
    job.encrypted = true;
    delete job.encryptState;
    await this.saveJob(job);
    return true;
  }

  zipSegments(job, opts = {}) {
    const cacheKey = job.id || "";
    const sig = [opts.spanned ? 1 : 0, job.encDownload ? 1 : 0,
      job.title, job.caption || "",
      (job.files || []).map((f) => `${f.fileName}:${f.size}`).join(","),
    ].join("|");
    if (!this.zipSegCache) this.zipSegCache = new Map();
    const hit = this.zipSegCache.get(cacheKey);
    if (hit && hit.sig === sig) return hit.result;
    const enc = new TextEncoder();
    const entries = [];
    const postText = `کانال: ${job.title}\n`
      + (this.replyLinkFor(job)
        ? `${replyLinkLine(this.replyLinkFor(job))}\n` : "")
      + `\n${job.caption || ""}\n`;
    const postBytes = enc.encode(postText);
    const postCrc = crcUpdate(0, postBytes);
    entries.push({
      name: "post.txt",
      flags: 0x0801,
      size: postBytes.length + 12,
      uncompSize: postBytes.length,
      crc: postCrc,
      inline: job.zipPostEnc ? unb64(job.zipPostEnc)
        : this.zipCryptoEncrypt(ZIP_PASSWORD, postCrc, postBytes),
    });
    job.files.forEach((f, i) => {
      entries.push({
        flags: 0x0801 | (job.encDownload ? 0x0008 : 0),
        // Blocked inner extension renamed (.apk -> .bin, same length)
        // so Bale's scan of the central directory cannot reject it.
        name: neutralInnerName(f.fileName || `file_${i + 1}`),
        size: f.size + 12,
        uncompSize: f.size,
        method: 0,
        crc: f.crc >>> 0,
        fileIdx: i,
        rawFileIdx: 200 + i,
      });
    });
    // Dedupe names.
    const seenNames = new Map();
    for (const e of entries) {
      const count = seenNames.get(e.name) || 0;
      seenNames.set(e.name, count + 1);
      if (count) {
        const dot = e.name.lastIndexOf(".");
        e.name = dot > 0 ? `${e.name.slice(0, dot)}_${count}${e.name.slice(dot)}` : `${e.name}_${count}`;
      }
    }
    const segments = [];
    const spanned = !!opts.spanned;
    const partSize = PART;
    let offset = 0;
    if (spanned) {
      // Spanning signature at the very start of disk 0.
      segments.push({ start: 0,
        data: new Uint8Array([0x50, 0x4b, 0x07, 0x08]) });
      offset = 4;
    }
    const central = [];
    for (const e of entries) {
      const nameBytes = enc.encode(e.name);
      const local = new DataView(new ArrayBuffer(30));
      local.setUint32(0, 0x04034b50, true);
      local.setUint16(4, 20, true);
      local.setUint16(6, e.flags || 0x0800, true); // UTF-8 names
      local.setUint16(8, e.method || 0, true); // stored
      // Streaming stored ZIP: CRC/sizes are not known before the
      // download, so local header carries zeros + flag bit 3 and a
      // data descriptor after the entry data carries the real values.
      const descriptor = !!(job.encDownload && !e.inline);
      local.setUint32(14, descriptor ? 0 : e.crc, true);
      local.setUint32(18, descriptor ? 0 : e.size, true);
      local.setUint32(22, descriptor ? 0 : (e.uncompSize || e.size), true);
      local.setUint16(26, nameBytes.length, true);
      segments.push({ start: offset, data: new Uint8Array(local.buffer) });
      offset += 30;
      segments.push({ start: offset, data: nameBytes });
      offset += nameBytes.length;
      e.localOffset = offset - 30 - nameBytes.length;
      // Central directory disk fields: which data disk the local
      // header starts on, and its offset within that disk.
      e.diskStart = spanned ? Math.floor(e.localOffset / partSize) : 0;
      e.localOffsetDisk = spanned
        ? e.localOffset - e.diskStart * partSize : e.localOffset;
      if (e.inline) segments.push({ start: offset, data: e.inline });
      else segments.push({ start: offset, fileIdx: e.fileIdx,
        rawFileIdx: e.rawFileIdx, size: e.size });
      offset += e.size;
      if (descriptor) {
        segments.push({ start: offset, descriptorFileIdx: e.fileIdx,
          size: 16, compSize: e.size, uncompSize: e.uncompSize || e.size });
        offset += 16;
      }
      central.push({ e, nameBytes });
    }
    const centralStart = offset;
    // Spanned: the central directory lives ALONE on the final small
    // disk. Segment coordinates place it at dataDisks*partSize so the
    // existing part slicing yields data disks .z01.. (the last
    // one short) plus one small final disk; the gap between the data
    // stream end and that boundary belongs to no segment.
    const dataDisks = spanned
      ? Math.max(1, Math.ceil(centralStart / partSize)) : 0;
    let coff = spanned ? dataDisks * partSize : offset;
    const centralDiskStart = coff;
    for (const { e, nameBytes } of central) {
      const cd = new DataView(new ArrayBuffer(46));
      cd.setUint32(0, 0x02014b50, true);
      cd.setUint16(4, 20, true);
      cd.setUint16(6, 20, true);
      cd.setUint16(8, e.flags || 0x0800, true);
      cd.setUint16(10, e.method || 0, true);
      cd.setUint32(16, e.crc, true);
      cd.setUint32(20, e.size, true);
      cd.setUint32(24, e.uncompSize || e.size, true);
      cd.setUint16(28, nameBytes.length, true);
      cd.setUint16(34, e.diskStart || 0, true);
      cd.setUint32(42, e.localOffsetDisk ?? e.localOffset, true);
      if (job.encDownload && !e.inline) {
        // Central CRC is only final after the last data part is
        // downloaded; materialize these bytes at part-build time.
        segments.push({ start: coff, centralEntry: e, nameBytes,
          size: 46 + nameBytes.length });
        coff += 46 + nameBytes.length;
      } else {
        segments.push({ start: coff, data: new Uint8Array(cd.buffer) });
        coff += 46;
        segments.push({ start: coff, data: nameBytes });
        coff += nameBytes.length;
      }
    }
    const end = new DataView(new ArrayBuffer(22));
    end.setUint32(0, 0x06054b50, true);
    if (spanned) {
      // This disk = final disk index; central directory starts on
      // this same disk at offset 0.
      end.setUint16(4, dataDisks, true);
      end.setUint16(6, dataDisks, true);
    }
    end.setUint16(8, entries.length, true);
    end.setUint16(10, entries.length, true);
    end.setUint32(12, coff - centralDiskStart, true);
    end.setUint32(16, spanned ? 0 : centralStart, true);
    segments.push({ start: coff, data: new Uint8Array(end.buffer) });
    coff += 22;
    const result = { segments, total: coff,
      dataDisks: spanned ? dataDisks : null,
      partCount: spanned ? dataDisks + 1
        : Math.ceil(coff / partSize) };
    if (cacheKey) {
      if (this.zipSegCache.size > 20) this.zipSegCache.clear();
      this.zipSegCache.set(cacheKey, { sig, result });
    }
    return result;
  }

  // Download an exact byte range of one job file into memory (no temp
  // DB rows). Used by streaming send: each 15MiB Bale part is fetched
  // and uploaded, and a Bale outage re-downloads only that part.
  async downloadRange(job, fileIdx, start, end) {
    const file = job.files[fileIdx];
    if (end <= start) return new Uint8Array(0);
    if (file.cached) return unb64(file.cached).subarray(start, end);
    if (job.directLink) {
      const { res } = await this.fetchDirect(job.directUrl, {
        headers: { range: `bytes=${start}-${end - 1}` },
      });
      if (!res.ok && res.status !== 206) {
        throw new Error(`دانلود لینک مستقیم: پاسخ ${res.status}`);
      }
      let data = new Uint8Array(await res.arrayBuffer());
      if (res.status === 200 && start > 0) data = data.subarray(start);
      data = data.subarray(0, end - start);
      if (data.length < end - start) throw new Error("direct range short read");
      return data;
    }
    // Preallocate the exact range and copy each chunk in once,
    // instead of collecting pieces and concatenating (second copy).
    const out = new Uint8Array(end - start);
    let written = 0;
    // Align down to a 1024 boundary; discard the prefix bytes.
    // (Previously an arbitrary zip-segment offset shrank limit below
    // 1024 and Telegram answered rpc 400 OFFSET_INVALID.)
    let offset = Math.floor(start / 1024) * 1024;
    let skip = start - offset;
    let refreshes = 0;
    while (offset < end) {
      let limit = CHUNK;
      while (limit > 1024 && offset % limit !== 0) limit /= 2;
      let data;
      try {
        const pool = await this.downloadPool(file.dcId);
        data = await pool.conns[0].call(
          encodeGetFile(file.location, offset, limit),
          { decode: parseUploadFile, timeoutMs: 60_000 });
      } catch (err) {
        if (/transport error 404/.test(String(err.message)) && refreshes < 3) {
          refreshes++;
          await this.invalidateDcAuth(file.dcId);
          await this.refreshFileReference(job, file).catch(() => {});
          continue;
        }
        if (/FILE_REFERENCE_EXPIRED|FILE_REFERENCE_INVALID|OFFSET_INVALID|LIMIT_INVALID/.test(String(err.message))
            && refreshes < 2) {
          refreshes++;
          await this.refreshFileReference(job, file).catch(() => {});
          continue;
        }
        this.closeDownloadPool();
        if (/transport closed|websocket|timeout/i.test(String(err.message))
            && refreshes < 4) { refreshes++; continue; }
        throw err;
      }
      if (!data.length) {
        if (offset + skip >= end) break;
        throw new Error("empty file chunk");
      }
      const usable = data.subarray(Math.min(skip, data.length));
      const take = usable.subarray(0, Math.min(usable.length, end - offset - skip));
      if (take.length) { out.set(take, written); written += take.length; }
      offset += data.length;
      skip = 0;
      if (data.length < limit && offset < end) {
        throw new Error("file range short read");
      }
    }
    return written === out.length ? out : out.subarray(0, written);
  }
  centralBytes(e, nameBytes, crc) {
    const cd = new DataView(new ArrayBuffer(46));
    cd.setUint32(0, 0x02014b50, true);
    cd.setUint16(4, 20, true);
    cd.setUint16(6, 20, true);
    cd.setUint16(8, e.flags || 0x0800, true);
    cd.setUint16(10, e.method || 0, true);
    cd.setUint32(16, crc >>> 0, true);
    cd.setUint32(20, e.size, true);
    cd.setUint32(24, e.uncompSize || e.size, true);
    cd.setUint16(28, nameBytes.length, true);
    cd.setUint16(34, e.diskStart || 0, true);
    cd.setUint32(42, e.localOffsetDisk ?? e.localOffset, true);
    return concatBytes([new Uint8Array(cd.buffer), nameBytes]);
  }
  descriptorBytes(crc, compSize, uncompSize) {
    const b = new DataView(new ArrayBuffer(16));
    b.setUint32(0, 0x08074b50, true);
    b.setUint32(4, crc >>> 0, true);
    b.setUint32(8, compSize, true);
    b.setUint32(12, uncompSize, true);
    return new Uint8Array(b.buffer);
  }
  // Bale packaging fallback beyond neutral name needs stored bytes
  // (password): drop streaming, re-download into temp rows.
  switchToStoredDownload(job) {
    job.stage = "download";
    job.fileIdx = 0;
    job.partIdx = 0;
    delete job.partDone; delete job.partSentIds;
    delete job.partSentCursor;
    delete job.encrypted; delete job.encryptState;
    if (job.mode === "zip") job.encDownload = true;
    for (const f of job.files || []) {
      f.downloaded = 0; f.done = false; f.crc = 0;
      delete f.encKeys; delete f.encStarted;
    }
    this.closeDownloadPool();
  }
  // Packaging restart (boundaries/bytes change): the previously
  // delivered part set is superseded. Delete those Bale messages
  // (best effort, parallel) and clear delivery records so the user
  // never sees duplicate part 2 from each fallback level, and the
  // new set is the only one in chat. Capped via job.fbRestarts.
  async restartPackaging(job, reason) {
    const ids = [...new Set([...(job.sentIds || []),
      ...Object.values(job.partSentIds || {}).flatMap((v) => v.ids || [])])];
    job.fbRestarts = (job.fbRestarts || 0) + 1;
    job.sentIds = [];
    job.partIdx = 0;
    delete job.partDone; delete job.partSentIds; delete job.partSentCursor;
    if (this.partPrefetch) this.partPrefetch.delete(job.id);
    console.error("packaging restart", job.id, reason,
      "restarts", job.fbRestarts, "deleting superseded", ids.length);
    if (ids.length) {
      await mapParallel(ids, DELETE_PARALLEL, async (id) => {
        await this.bale("deleteMessage",
          { chat_id: this.adminId(), message_id: id });
      }).catch(() => {});
    }
  }
  // Full streaming password zip: download + CRC + ZipCrypto +
  // upload overlap part by part, no temp DB rows. Per-part state
  // snapshots (keys/crc per file) persist on the job BEFORE the
  // part is sent, so a crash/retry regenerates byte-identical
  // parts; delivered parts are never resent (part cursor/done).
  zipStreamInit(job) {
    if (!job.zipPartStates) job.zipPartStates = {};
    if (!job.zipPostEnc) {
      const seg = this.zipSegments(job, { spanned: !!job.spannedZip });
      const inline = seg.segments.find((x) => x.data && x.start > 30);
      // post.txt inline is the segment after its local header+name;
      // find it via a fresh segment scan for the first data segment
      // longer than a header whose entry is post.txt (start<200).
      const postSeg = seg.segments.find((x) => x.data
        && x.data.length > 12 && x.start < 200
        && x.start > 30);
      if (postSeg) job.zipPostEnc = b64(postSeg.data);
    }
    for (const f of job.files || []) {
      if (!f.zipHeader) {
        const header = new Uint8Array(12);
        crypto.getRandomValues(header.subarray(0, 11));
        header[11] = 0; // descriptor entry: check byte = mod time
        f.zipHeader = [...header];
      }
    }
    if (!job.zipPartStates[0]) {
      job.zipPartStates[0] = (job.files || []).map(() => ({
        keys: [...this.zipCryptoKeys(ZIP_PASSWORD).keys], crc: 0,
      }));
    }
    job.encrypted = true;
  }
  async zipStreamPart(job, partIdx) {
    this.zipStreamInit(job);
    const { segments, total, partCount } = this.zipSegments(job,
      { spanned: !!job.spannedZip });
    const state = structuredClone(job.zipPartStates[partIdx]);
    if (!state) throw new Error("zip stream state missing");
    const start = partIdx * PART;
    const end = Math.min(total, start + PART);
    const parts = [];
    for (const seg of segments) {
      const segSize = seg.data ? seg.data.length : seg.size;
      const segEnd = seg.start + segSize;
      const from = Math.max(start, seg.start);
      const to = Math.min(end, segEnd);
      if (from >= to) continue;
      if (seg.data) {
        parts.push(seg.data.subarray(from - seg.start, to - seg.start));
      } else if (seg.centralEntry) {
        const crc = state[seg.centralEntry.fileIdx]
          ? state[seg.centralEntry.fileIdx].crc : 0;
        const bytes = this.centralBytes(seg.centralEntry, seg.nameBytes, crc);
        parts.push(bytes.subarray(from - seg.start, to - seg.start));
      } else if (seg.descriptorFileIdx !== undefined) {
        const desc = this.descriptorBytes(
          state[seg.descriptorFileIdx].crc,
          seg.compSize, seg.uncompSize);
        parts.push(desc.subarray(from - seg.start, to - seg.start));
      } else {
        // Encrypted file data: seg range = [header 12][raw bytes].
        const i = seg.fileIdx;
        const st = state[i];
        const file = job.files[i];
        const segFrom = from - seg.start;
        const segTo = to - seg.start;
        const out = new Uint8Array(segTo - segFrom);
        let pos = 0;
        const encryptInto = (plain, crcTrack) => {
          let c = st.crc ^ 0xffffffff;
          for (let j = 0; j < plain.length; j++) {
            const b = plain[j];
            if (crcTrack) c = CRC_TABLE[(c ^ b) & 0xff] ^ (c >>> 8);
            const t = (st.keys[2] | 2) >>> 0;
            out[pos++] = b ^ ((Math.imul(t, t ^ 1) >>> 8) & 0xff);
            st.keys[0] = (CRC_TABLE[(st.keys[0] ^ b) & 0xff]
              ^ (st.keys[0] >>> 8)) >>> 0;
            st.keys[1] = (Math.imul((st.keys[1]
              + (st.keys[0] & 0xff)) >>> 0, 134775813) + 1) >>> 0;
            st.keys[2] = (CRC_TABLE[(st.keys[2]
              ^ (st.keys[1] >>> 24)) & 0xff] ^ (st.keys[2] >>> 8)) >>> 0;
          }
          if (crcTrack) st.crc = (c ^ 0xffffffff) >>> 0;
        };
        if (segFrom < 12) {
          encryptInto(new Uint8Array(file.zipHeader)
            .subarray(segFrom, Math.min(12, segTo)), false);
        }
        if (segTo > 12) {
          const rawFrom = Math.max(0, segFrom - 12);
          const rawTo = segTo - 12;
          const raw = await this.downloadRange(job, i, rawFrom, rawTo);
          if (raw.length < rawTo - rawFrom) {
            throw new Error("file range short read");
          }
          encryptInto(raw, true);
        }
        parts.push(out);
      }
    }
    // Persist next part's snapshot before this part is sent; keep
    // only the last two snapshots (retry of N or N+1).
    job.zipPartStates[partIdx + 1] = state;
    for (const k of Object.keys(job.zipPartStates)) {
      if (Number(k) < partIdx) delete job.zipPartStates[k];
    }
    await this.saveJob(job, true);
    return { parts, total, partCount };
  }
  zipPartBytes(job, partIdx) {
    const { segments, total, partCount: segPartCount } = this.zipSegments(job,
      { spanned: !!job.spannedZip });
    const start = partIdx * PART;
    const end = Math.min(total, start + PART);
    const parts = [];
    for (const seg of segments) {
      const segSize = seg.data ? seg.data.length : seg.size;
      const segEnd = seg.start + segSize;
      const from = Math.max(start, seg.start);
      const to = Math.min(end, segEnd);
      if (from >= to) continue;
      if (seg.data) parts.push(seg.data.subarray(from - seg.start, to - seg.start));
      else if (seg.centralEntry) {
        const bytes = this.centralBytes(seg.centralEntry, seg.nameBytes,
          job.files[seg.centralEntry.fileIdx].crc || 0);
        parts.push(bytes.subarray(from - seg.start, to - seg.start));
      } else if (seg.descriptorFileIdx !== undefined) {
        const desc = this.descriptorBytes(
          job.files[seg.descriptorFileIdx].crc || 0,
          seg.compSize, seg.uncompSize);
        parts.push(desc.subarray(from - seg.start, to - seg.start));
      } else if (seg.rawFileIdx !== null && seg.rawFileIdx !== undefined) {
        parts.push(this.readRangeRaw(job, seg.rawFileIdx,
          from - seg.start, to - seg.start, ROW_NEW));
      } else {
        parts.push(this.readRange(job, seg.fileIdx, from - seg.start, to - seg.start));
      }
    }
    return { parts, total, partCount: segPartCount };
  }

  captionFor(job, extra = "", priorityLine = "") {
    if (!this.captionCache) this.captionCache = new Map();
    const cacheKey = `${job.id}|${extra}|${priorityLine}|${job.caption || ""}`;
    const hit = this.captionCache.get(cacheKey);
    if (hit !== undefined) return hit;
    const out = this.captionForInner(job, extra, priorityLine);
    if (this.captionCache.size > 100) this.captionCache.clear();
    this.captionCache.set(cacheKey, out);
    return out;
  }
  captionForInner(job, extra = "", priorityLine = "") {
    const head = this.headerFor(job);
    const prefix = (job.template && job.template.captionPrefix) || "";
    const roundNote = (job.files || []).some((f) => f.round)
      ? "🎥 ویدیومسیج" : "";
    const body = [prefix,
      job.captionShort !== undefined ? job.captionShort : job.caption,
      replyLinkLine(this.replyLinkFor(job)),
      roundNote, priorityLine, extra, this.postHyperlink(job)]
      .filter(Boolean).join("\n");
    const full = body ? `${head}\n\n${body}` : head;
    if (full.length <= 1024) return full;
    // Preserve expanded link lines and the priority line (zip part
    // number); truncate the rest around them.
    const lines = full.split("\n");
    const keep = (l) => l.startsWith("🔗 ") || l.startsWith("↩️ ")
      || l.startsWith("🔐 ") || (priorityLine && l === priorityLine);
    const linkLines = lines.filter(keep);
    const other = lines.filter((l) => !keep(l)).join("\n");
    const linksText = linkLines.join("\n");
    const room = 1024 - linksText.length - 2;
    if (room > 40) return `${trunc(other, room)}\n${linksText}`;
    return trunc(full, 1024);
  }

  partKey(fileIdx, partIdx) { return `${fileIdx || 0}:${partIdx || 0}`; }
  // partSentCursor is the next UNDELIVERED contiguous part, updated
  // the moment Bale confirms a part. If a crash/error struck after
  // delivery but before partIdx advanced, the persisted cursor is
  // ahead of partIdx: resume from the cursor, never resend a
  // delivered part. (Live bug: pair delivery + crash in CRC commit
  // resent parts 1-2 on every retry.)
  async normalizePartCursor(job) {
    const m = /^(\d+):(\d+)$/.exec(job.partSentCursor || "");
    if (!m) return;
    const curFile = Number(m[1]), curPart = Number(m[2]);
    const fileIdx = job.fileIdx || 0, partIdx = job.partIdx || 0;
    if (curFile < fileIdx
        || (curFile === fileIdx && curPart <= partIdx)) return;
    job.fileIdx = curFile;
    job.partIdx = curPart;
    job.attempts = 0;
    // Duplicate deliveries from the crash loop appended extra
    // message ids; the first curPart ids are the real parts in
    // order (zip mode: one message per part, nothing before them).
    if (job.mode === "zip" && curFile === 0
        && (job.sentIds || []).length > curPart) {
      job.sentIds = job.sentIds.slice(0, curPart);
    }
    console.log("resume from delivered-part cursor", job.id,
      job.partSentCursor);
    await this.saveJob(job, true);
  }
  // Advance past parts already delivered out of order by a parallel
  // pair (partDone), so a retry never resends them. Returns true
  // when the job finished, false to keep uploading, null if the
  // current part still needs uploading.
  async normalizePartDone(job) {
    if ((!job.partDone || !job.partDone.length) && !job.partSentIds) {
      return null;
    }
    let advanced = false;
    for (;;) {
      const key = this.partKey(job.fileIdx || 0, job.partIdx || 0);
      const at = (job.partDone || []).indexOf(key);
      // A part recorded in partSentIds was confirmed by Bale and
      // persisted immediately; never resend it after a reset.
      if (at < 0 && !(job.partSentIds && job.partSentIds[key])) break;
      if (at >= 0) job.partDone.splice(at, 1);
      advanced = true;
      if (job.mode === "zip") {
        const partCount = this.zipPartCount(job);
        job.partIdx++;
        if (job.partIdx >= partCount) {
          if (!job.partDone || !job.partDone.length) delete job.partDone;
          return this.completeJob(job);
        }
      } else {
        const file = (job.files || [])[job.fileIdx || 0];
        if (!file) break;
        const partCount = Math.max(1, Math.ceil(file.size / PART));
        job.partIdx++;
        if (job.partIdx >= partCount) {
          job.partIdx = 0;
          job.fileIdx = (job.fileIdx || 0) + 1;
          if ((job.fileIdx || 0) >= (job.files || []).length) {
            if (!job.partDone || !job.partDone.length) delete job.partDone;
            return this.finishUpload(job);
          }
        }
      }
    }
    if (!job.partDone || !job.partDone.length) delete job.partDone;
    if (advanced) { await this.saveJob(job, true); return false; }
    return null;
  }
  zipPartCount(job) {
    return this.zipSegments(job,
      { spanned: !!job.spannedZip }).partCount;
  }
  async prepareZipPartDesc(job, idx) {
    const fb = job.docFallback || 0;
    const { parts, partCount } = job.zipStream
      ? await this.zipStreamPart(job, idx)
      : this.zipPartBytes(job, idx);
    if (!job.zipBase) job.zipBase = randomZipBase();
    return { kind: "zip", fileIdx: 0, idx, partCount, parts, fb,
      key: this.partKey(0, idx),
      nextKey: idx + 1 < partCount ? this.partKey(0, idx + 1) : null };
  }
  // Caption notes + priority line for one zip upload step. Spanned
  // jobs: data disks are numbered بخش X از Y (Y = data disks), the
  // small final .zip disk carries the extraction instruction.
  zipCaptionParts(job, idx, partCount, fb) {
    const txtOuter = fb === ZIP_PASSWORD_TXT_FB;
    const spanned = !!job.spannedZip && partCount > 1;
    const isFinal = spanned && idx >= partCount - 1;
    const notes = [];
    if (idx === 0) {
      const renamed = (job.files || [])
        .filter((f) => neutralInnerName(f.fileName || "") !== (f.fileName || ""))
        .map((f) => `${f.fileName} ← ${neutralInnerName(f.fileName)}`);
      if (renamed.length) {
        notes.push(`⚠️ نام فایل داخل زیپ تغییر کرده (${renamed.join("، ")}). بعد از استخراج، پسوند را به حالت اول برگردان.`);
      }
    }
    notes.push(ZIP_PASSWORD_CAPTION);
    if (isFinal) {
      notes.push(txtOuter
        ? "⚠️ پسوند فایل‌ها .txt است؛ .txt را از همه بردار تا بخش‌ها .z01 و… و این فایل .zip شود، همه را در یک پوشه بگذار و این فایل زیپ را با ZArchiver یا RAR یا 7-Zip باز کن."
        : "همه بخش‌ها و این فایل را در یک پوشه بگذار و این فایل زیپ را با ZArchiver یا RAR یا 7-Zip باز کن تا همه به هم بچسبند و استخراج شوند.");
    } else if (idx === 0 && txtOuter) {
      notes.push(spanned
        ? "⚠️ پسوند بخش‌ها .txt است؛ بعد از دانلود همه، .txt را از اسم همه بردار."
        : "⚠️ پسوند بخش‌ها .txt است؛ بعد از دانلود همه بخش‌ها، آن‌ها را به هم بچسبان و پسوند فایل نهایی را .zip کن.");
    }
    const priority = isFinal
      ? spannedFinalLine(partCount - 1)
      : zipPartLine(idx, spanned ? partCount - 1 : partCount);
    return { notes, priority };
  }
  zipPartForm(job, desc) {
    const fb = desc.fb;
    const txtOuter = fb === ZIP_PASSWORD_TXT_FB;
    const mime = txtOuter ? "text/plain" : "application/zip";
    const name = zipUploadName(job.zipBase, desc.idx, desc.partCount,
      fb, !!job.spannedZip);
    const form = new FormData();
    form.append("chat_id", this.adminId());
    form.append("document", new Blob(desc.parts, { type: mime }), name);
    const { notes, priority } = this.zipCaptionParts(
      job, desc.idx, desc.partCount, fb);
    form.append("caption", this.captionFor(job, notes.join("\n"), priority));
    if (desc.idx >= desc.partCount - 1 && this.deleteButton(job)) {
      form.append("reply_markup", JSON.stringify(this.deleteButton(job)));
    }
    return form;
  }
  async prepareDirectPartDesc(job, fileIdx, idx) {
    const file = job.files[fileIdx];
    const partCount = Math.max(1, Math.ceil(file.size / PART));
    const start = idx * PART;
    const end = Math.min(file.size, start + PART);
    let data;
    if (job.stage === "stream") {
      const pf = this.partPrefetch && this.partPrefetch.get(job.id);
      if (pf && pf.kind === "direct" && pf.fileIdx === fileIdx
          && pf.partIdx === idx) {
        this.partPrefetch.delete(job.id);
        data = await pf.promise.catch(() => null);
      }
      if (!data) data = await this.downloadRange(job, fileIdx, start, end);
    } else {
      data = this.readRange(job, fileIdx, start, end);
    }
    const name = splitPartName(file, idx, partCount);
    const nextKey = idx + 1 < partCount ? this.partKey(fileIdx, idx + 1)
      : (fileIdx + 1 < (job.files || []).length
        ? this.partKey(fileIdx + 1, 0) : null);
    return { kind: "direct", fileIdx, idx, partCount, data, file, name,
      key: this.partKey(fileIdx, idx), nextKey };
  }
  directPartForm(job, desc) {
    const blobMime = desc.file.mime || "application/octet-stream";
    const form = new FormData();
    form.append("chat_id", this.adminId());
    form.append("document",
      new Blob([desc.data], { type: blobMime }), desc.name);
    form.append("caption", this.captionFor(job, "",
      zipPartLine(desc.idx, desc.partCount)));
    if (desc.fileIdx >= (job.files || []).length - 1
        && desc.idx >= desc.partCount - 1 && this.deleteButton(job)) {
      form.append("reply_markup", JSON.stringify(this.deleteButton(job)));
    }
    return form;
  }
  startPartPrefetch(job, desc) {
    // Pipeline: fetch the direct part after the pair while both upload.
    // Buffered parts are capped at 3 (pair + this prefetch).
    if (!this.partPrefetch) this.partPrefetch = new Map();
    if (desc.kind !== "direct" || job.stage !== "stream") return;
    let fileIdx = desc.fileIdx, idx = desc.idx + 1;
    if (idx >= desc.partCount) { fileIdx++; idx = 0; }
    const nf = (job.files || [])[fileIdx];
    if (!nf || nf.sticker) return;
    const start = idx * PART;
    const end = Math.min(nf.size, start + PART);
    if (end <= start) return;
    const promise = this.downloadRange(job, fileIdx, start, end);
    promise.catch(() => {});
    this.partPrefetch.set(job.id,
      { kind: "direct", fileIdx, partIdx: idx, promise });
  }
  // Staggered parallel upload of parts N and N+1 (zip or direct
  // split). Returns true (job done), false (more parts), or null
  // when the pair path does not apply and the single-step path
  // should run. Password-zip parts pair from stored encrypted
  // bytes; a permission_denied restarts once as the same password
  // zip with .txt outer names, deleting the superseded set.
  async uploadPairStep(job) {
    const fb = job.docFallback || 0;
    if (job.baleCache) return null;
    if (job.mode === "zip" && !job.encrypted && !job.zipStream) {
      return null; // single path runs prepareEncrypted first
    }
    if (job.stage !== "stream" && job.stage !== "upload") return null;
    const idx = job.partIdx || 0;
    const fileIdx = job.fileIdx || 0;
    let kind = null, partCount = 0;
    if (job.mode === "zip") {
      if (job.stage === "stream" && !job.zipStream) return null;
      kind = "zip";
      partCount = this.zipPartCount(job);
    } else if (job.mode === "direct") {
      const file = (job.files || [])[fileIdx];
      if (!file || file.sticker || job.hasSticker) return null;
      kind = "direct";
      partCount = Math.max(1, Math.ceil(file.size / PART));
    } else return null;
    if (idx + 1 >= partCount) return null;
    // Spanned final .zip disk is tiny and would land in chat before
    // the last 15MiB data disk; send it alone, after that disk.
    if (kind === "zip" && job.spannedZip && idx + 1 >= partCount - 1) {
      return null;
    }
    if ((job.partDone || []).includes(this.partKey(fileIdx, idx + 1))
        || (job.partSentIds
          && (job.partSentIds[this.partKey(fileIdx, idx)]
            || job.partSentIds[this.partKey(fileIdx, idx + 1)]))) {
      return null; // a part already delivered; single path + normalize
    }
    const hadZipBase = !!job.zipBase;
    const file0 = (job.files || [])[fileIdx];
    const hadPrefix = !!(file0 && file0.splitPrefix);
    const d1 = kind === "zip"
      ? await this.prepareZipPartDesc(job, idx)
      : await this.prepareDirectPartDesc(job, fileIdx, idx);
    if ((!hadZipBase && job.zipBase)
        || (!hadPrefix && file0 && file0.splitPrefix)) {
      await this.saveJob(job, true); // persist random name before send
    }
    let d2 = null;
    if (!job.partSentCursor) job.partSentCursor = d1.key;
    // Record + persist EACH part the moment Bale confirms it, not
    // after both pair uploads settle. Live bug (post 1213): a code
    // update reset the DO mid-pair; Bale had accepted parts 1-2 but
    // neither was recorded yet, so the retry resent both. Serialized
    // through one chain so concurrent saves cannot overwrite a newer
    // snapshot with an older one.
    let recordChain = Promise.resolve();
    const recordNow = (desc, result) => {
      recordChain = recordChain.then(async () => {
        if (desc.recorded) return;
        desc.recorded = true;
        const label = kind === "zip"
          ? `sendDocument(zip-fb${fb})` : "sendDocument";
        await this.recordPartDelivery(job, desc.key, desc.nextKey,
          label, result);
        await this.saveJob(job, true);
      });
      return recordChain;
    };
    const settled = await runStaggeredPair(
      async () => {
        const result = await this.bale("sendDocument", null,
          kind === "zip" ? this.zipPartForm(job, d1)
            : this.directPartForm(job, d1));
        await recordNow(d1, result);
        return result;
      },
      async (waitStagger) => {
        // Download/materialize part N+1 during part N's upload and
        // the stagger, then start its upload a bit later.
        d2 = kind === "zip"
          ? await this.prepareZipPartDesc(job, idx + 1)
          : await this.prepareDirectPartDesc(job, fileIdx, idx + 1);
        await waitStagger();
        this.startPartPrefetch(job, d2);
        const result = await this.bale("sendDocument", null,
          kind === "zip" ? this.zipPartForm(job, d2)
            : this.directPartForm(job, d2));
        await recordNow(d2, result);
        return result;
      });
    const descs = [d1, d2];
    let permission = false;
    let firstError = null;
    let anySuccess = false;
    for (let i = 0; i < 2; i++) {
      const s = settled[i];
      const desc = descs[i];
      if (s.status === "fulfilled") {
        anySuccess = true;
        if (desc && !desc.recorded) await recordNow(desc, s.value);
      } else {
        console.error("bale parallel part failed", kind, desc && desc.idx,
          String((s.reason && s.reason.message) || s.reason).slice(0, 160));
        if (isBalePermissionDenied(s.reason)) {
          permission = true;
          // No packaging left after the .txt password zip: surface
          // it as a permanent error instead of looping the pair.
          if (kind === "zip" && fb >= ZIP_PASSWORD_TXT_FB && !firstError) {
            firstError = s.reason;
          }
        } else if (!firstError) firstError = s.reason;
      }
    }
    const bothOk = settled.every((s) => s.status === "fulfilled");
    if (bothOk) {
      job.partIdx = idx + 2;
    } else if (settled[0].status === "fulfilled") {
      job.partIdx = idx + 1;
    } else if (settled[1].status === "fulfilled" && d2) {
      // Out-of-order delivery: remember it durably so the retry of
      // part N never resends part N+1.
      job.partDone = [...new Set([...(job.partDone || []), d2.key])];
      job.partIdx = idx;
    }
    if (permission) {
      if (kind === "zip" && fb === ZIP_PASSWORD_FB) {
        // Password zip itself denied: same password zip, .txt outer
        // names, superseded set deleted — never a plain set.
        job.docFallback = ZIP_PASSWORD_TXT_FB;
        await this.restartPackaging(job, "pair-password-zip-txt");
      } else if (kind === "direct") {
        // Direct file denied: straight to password zip, no plain
        // renamed-direct ladder.
        job.mode = "zip";
        job.docFallback = ZIP_PASSWORD_FB;
        job.spannedZip = job.totalSize > PART;
        job.fileIdx = 0;
        job.zipStream = true; job.encDownload = true;
        delete job.zipPartStates; delete job.zipPostEnc;
        for (const f of job.files || []) delete f.zipHeader;
        await this.restartPackaging(job, "pair-direct-to-password-zip");
      }
      // fb9 denied: no further packaging; permanent-error path parks.
      if (this.partPrefetch) this.partPrefetch.delete(job.id);
      console.error("bale parallel permission_denied, fallback level",
        job.docFallback, "part", job.partIdx);
    }
    if (bothOk && job.partIdx >= partCount) {
      if (kind === "zip") return this.completeJob(job);
      job.partIdx = 0;
      job.fileIdx = fileIdx + 1;
      if (job.fileIdx >= (job.files || []).length) {
        return this.finishUpload(job);
      }
      await this.saveJob(job);
      return false;
    }
    if (anySuccess) job.attempts = 0;
    // Delivered-part progress is persisted IMMEDIATELY (force):
    // a crash after Bale confirmed a part must never resend it.
    await this.saveJob(job, anySuccess || permission);
    if (firstError) throw firstError;
    return false;
  }

  async uploadOneStep(job) {
    if (job.mode === "text" || job.mode === "special") {
      if (!job.headSent) {
        const prefix = (job.template && job.template.captionPrefix) || "";
        const full = `<b>${esc(this.headerFor(job))}</b>`
          + (prefix ? `\n${esc(prefix)}` : "")
          + (job.caption ? `\n\n${esc(job.caption)}` : "")
          + (this.replyLinkFor(job)
            ? `\n${esc(replyLinkLine(this.replyLinkFor(job)))}` : "")
          + (this.postHyperlink(job)
            ? `\n\n${this.postHyperlink(job)}` : "");
        const chunks = [];
        for (let i = 0; i < full.length; i += 3800) chunks.push(full.slice(i, i + 3800));
        const result = await this.baleSend(chunks[job.textIdx] || chunks[0],
          job.textIdx >= chunks.length - 1 ? this.deleteButton(job) : null);
        await this.recordDelivery(job, "sendMessage", result);
        job.textIdx++;
        if (job.textIdx < chunks.length) { await this.saveJob(job); return false; }
        job.headSent = true;
        await this.saveJob(job);
        if (job.mode === "text") { await this.completeJob(job); return true; }
        return false;
      }
      // Native special messages (poll/location/venue/contact/dice),
      // one per step; permanent rejection -> readable text fallback.
      const special = (job.specials || [])[job.specialIdx || 0];
      if (!special) { await this.completeJob(job); return true; }
      const sp = specialPayload(special, true);
      const method = sp ? sp.method : "sendMessage";
      const payload = sp ? sp.payload
        : { text: esc(specialFallbackText(special) || "پیام ویژه") };
      try {
        const result = await this.bale(method, {
          chat_id: this.adminId(), ...payload,
        });
        await this.recordDelivery(job, method, result);
      } catch (err) {
        if (classifyBaleError(err) === "transient") throw err;
        console.error("channel special rejected, text fallback", method,
          String((err && err.message) || err).slice(0, 140));
        const result = await this.baleSend(esc(specialFallbackText(special)));
        await this.recordDelivery(job, "sendMessage(special-fallback)", result);
      }
      job.specialIdx = (job.specialIdx || 0) + 1;
      if (job.specialIdx >= (job.specials || []).length) {
        await this.completeJob(job);
        return true;
      }
      await this.saveJob(job);
      return false;
    }
    if (job.baleCache && job.mode !== "zip") {
      try {
        if (job.baleCache.length > 1) {
          const caption = this.captionFor(job);
          const albumStart = (job.sentIds || []).length;
          const groups = fanoutAlbumGroups(job.files || [])
            || job.baleCache.map((_, i) => [i]);
          for (let g = job.cacheAlbumIdx || 0; g < groups.length; g++) {
            if (groups[g].length === 1) {
              const h = job.baleCache[groups[g][0]];
              const payload = { chat_id: this.adminId(), [h.field]: h.fileId };
              if (g === 0) payload.caption = caption;
              const result = await this.bale(h.method, payload);
              await this.recordDelivery(job, `${h.method}(cache-album)`, result);
              job.cacheAlbumIdx = g + 1;
              await this.saveJob(job, true);
              continue;
            }
            const media = groups[g].map((i, j) => ({
              type: job.baleCache[i].field === "photo" ? "photo" : "video",
              media: job.baleCache[i].fileId,
              ...(g === 0 && j === 0 ? { caption } : {}),
            }));
            const result = await this.bale("sendMediaGroup", {
              chat_id: this.adminId(), media: JSON.stringify(media),
            });
            await this.recordDelivery(job, "sendMediaGroup(cache)", result);
            job.cacheAlbumIdx = g + 1;
            await this.saveJob(job, true);
          }
          job.albumFanout = {
            start: albumStart, count: job.baleCache.length, caption,
            media: job.baleCache.map((h) => ({
              type: h.field === "photo" ? "photo" : "video",
              fileId: h.fileId,
            })),
            tgFiles: (job.files || []).map((f) => ({
              msgId: f.msgId, kind: f.kind, isVideo: !!f.isVideo,
              mime: f.mime, fileName: f.fileName, size: f.size,
              location: f.location, dcId: f.dcId,
            })),
          };
          job.needsDeleteFollowup = true;
        } else {
          const h = job.baleCache[0];
          const file = job.files[0];
          const payload = { chat_id: this.adminId(), [h.field]: h.fileId };
          if (!job.hasSticker) payload.caption = this.captionFor(job);
          if (!job.hasSticker && this.deleteButton(job)) {
            payload.reply_markup = this.deleteButton(job);
          }
          if (file && file.duration && h.method === "sendVideo") {
            payload.duration = Math.round(file.duration);
            payload.supports_streaming = true;
          }
          const result = await this.bale(h.method, payload);
          await this.recordDelivery(job, `${h.method}(cache)`, result);
        }
      } catch (err) {
        if (classifyBaleError(err) === "transient") throw err;
        // Stale/invalid file_id: evict and fall back to byte path.
        console.error("bale file_id cache rejected, re-download",
          String((err && err.message) || err).slice(0, 140));
        await this.baleCacheEvict(job.baleCache);
        delete job.baleCache;
        job.stage = "download"; job.fileIdx = 0; job.partIdx = 0;
        for (const f of job.files) { f.downloaded = 0; f.done = false; f.crc = 0; }
        await this.saveJob(job, true);
        return false;
      }
      return this.finishUpload(job);
    }
    if (job.mode === "zip") {
      const fb = job.docFallback || 0;
      let parts, partCount;
      try {
        if (job.zipStream) {
          ({ parts, partCount } = await this.zipStreamPart(
            job, job.partIdx));
        } else {
          if (!job.encrypted) {
            const ready = await this.prepareEncrypted(job);
            if (!ready) return false; // chunked encrypt slice done
          }
          ({ parts, partCount } = this.zipPartBytes(job, job.partIdx));
        }
      } catch (err) {
        if (!/temp chunk missing/.test(String(err && err.message))) throw err;
        // Stored bytes gone: re-download as one fresh set; the
        // superseded parts are deleted so nothing duplicates.
        console.error("temp chunks missing, re-download", job.id, "fb", fb);
        await this.restartPackaging(job, "temp-chunk-missing");
        this.switchToStoredDownload(job);
        await this.saveJob(job, true);
        return false;
      }
      // Every zip is password-protected (ZIP_PASSWORD in caption).
      // The outer filename is always a neutral random string, never
      // the original name/title. Only if Bale permission_denies the
      // password zip itself does the same archive retry with .txt
      // outer names.
      if (!job.zipBase) {
        job.zipBase = randomZipBase();
        await this.saveJob(job, true); // persist before first send
      }
      const txtOuter = fb === ZIP_PASSWORD_TXT_FB;
      const mime = txtOuter ? "text/plain" : "application/zip";
      const name = zipUploadName(job.zipBase, job.partIdx, partCount,
        fb, !!job.spannedZip);
      const form = new FormData();
      form.append("chat_id", this.adminId());
      form.append("document", new Blob(parts, { type: mime }), name);
      {
        // Every part carries a caption with its part number (also
        // single-part zips: بخش ۱ از ۱), keeping channel/caption/
        // link info; the part line survives caption truncation.
        // Spanned final disk carries the extraction instruction.
        const { notes, priority } = this.zipCaptionParts(
          job, job.partIdx, partCount, fb);
        form.append("caption", this.captionFor(job, notes.join("\n"), priority));
      }
      if (job.partIdx >= partCount - 1 && this.deleteButton(job)) {
        form.append("reply_markup", JSON.stringify(this.deleteButton(job)));
      }
      let result;
      try {
        result = await this.bale("sendDocument", null, form);
      } catch (err) {
        if (isBalePermissionDenied(err) && fb === ZIP_PASSWORD_FB) {
          // A denied password zip retries once as the same password
          // zip with .txt outer names (superseded set deleted).
          job.docFallback = ZIP_PASSWORD_TXT_FB;
          await this.restartPackaging(job, "password-zip-txt");
          if (this.partPrefetch) this.partPrefetch.delete(job.id);
          console.error("bale zip permission_denied, fallback level",
            job.docFallback, "part", job.partIdx);
          await this.saveJob(job, true);
          return false; // upload burst retries, new packaging
        }
        throw err;
      }
      await this.recordPartDelivery(job, this.partKey(0, job.partIdx),
        job.partIdx + 1 < partCount ? this.partKey(0, job.partIdx + 1) : null,
        `sendDocument(zip-fb${fb})`, result);
      job.partIdx++;
      job.attempts = 0;
      if (job.partIdx >= partCount) return this.completeJob(job);
      await this.saveJob(job, partCount > 1);
      return false;
    }
    // direct / sticker mode
    const files = job.files;
    // Album: slice into sendMediaGroup groups (<=10 items,
    // <=19MB total each) so a large album never degrades to
    // singles. Progress per group persists; caption on first
    // item of first group only.
    const albumGroups = !job.albumFallback && isAlbumFiles(files)
      ? fanoutAlbumGroups(files) : null;
    if (albumGroups && !job.partIdx) {
      const albumCaption = this.captionFor(job);
      if (!job.albumFanout) {
        job.albumFanout = {
          start: (job.sentIds || []).length, count: files.length,
          caption: albumCaption, media: null,
          tgFiles: files.map((f) => ({
            msgId: f.msgId, kind: f.kind, isVideo: !!f.isVideo,
            mime: f.mime, fileName: f.fileName, size: f.size,
            location: f.location, dcId: f.dcId,
          })),
        };
      }
      for (let g = job.albumGroupIdx || 0; g < albumGroups.length; g++) {
        const group = albumGroups[g];
        if (group.length === 1) {
          // Pairing would exceed Bale's 19MB request cap and a
          // 1-item media group is invalid: send this item as a
          // normal photo/video, rest of album stays grouped.
          const i = group[0]; const f = files[i];
          const data = job.stage === "stream"
            ? await this.downloadRange(job, i, 0, f.size)
            : this.readRange(job, i, 0, f.size);
          const form = new FormData();
          form.append("chat_id", this.adminId());
          const isPhoto = f.kind === "photo";
          form.append(isPhoto ? "photo" : "video",
            new Blob([data], { type: f.mime || "application/octet-stream" }),
            f.fileName);
          if (g === 0) form.append("caption", albumCaption);
          if (!isPhoto) form.append("supports_streaming", "true");
          const result = await this.bale(
            isPhoto ? "sendPhoto" : "sendVideo", null, form);
          await this.recordDelivery(job,
            isPhoto ? "sendPhoto(album-single)" : "sendVideo(album-single)",
            result);
          job.albumGroupIdx = g + 1; job.attempts = 0;
          await this.saveJob(job, true);
          continue;
        }
        const form = new FormData();
        form.append("chat_id", this.adminId());
        const media = [];
        for (let j = 0; j < group.length; j++) {
          const i = group[j]; const f = files[i];
          const data = job.stage === "stream"
            ? await this.downloadRange(job, i, 0, f.size)
            : this.readRange(job, i, 0, f.size);
          form.append(`file${j}`, new Blob([data],
            { type: f.mime || "application/octet-stream" }), f.fileName);
          media.push({
            type: f.kind === "photo" ? "photo" : "video",
            media: `attach://file${j}`,
            ...(g === 0 && j === 0 ? { caption: albumCaption } : {}),
          });
        }
        form.append("media", JSON.stringify(media));
        let result;
        try {
          result = await this.bale("sendMediaGroup", null, form);
        } catch (err) {
          if (classifyBaleError(err) === "transient") throw err;
          console.error("bale album rejected, direct fallback",
            String((err && err.message) || err).slice(0, 140));
          job.albumFallback = true;
          job.fileIdx = group[0]; job.partIdx = 0;
          await this.saveJob(job, true);
          return false;
        }
        await this.recordDelivery(job, "sendMediaGroup", result);
        console.log("album owner result shape", albumResultShape(result),
          "group", g + 1, "of", albumGroups.length);
        if (Array.isArray(result)) {
          for (let j = 0; j < Math.min(result.length, group.length); j++) {
            const f = files[group[j]];
            await this.baleCacheStore(f,
              f.kind === "photo" ? "sendPhoto" : "sendVideo",
              f.kind === "photo" ? "photo" : "video", result[j]);
          }
        }
        job.albumGroupIdx = g + 1;
        job.attempts = 0;
        await this.saveJob(job, true);
      }
      job.needsDeleteFollowup = true;
      return this.finishUpload(job);
    }
    if ((job.fileIdx || 0) >= files.length) { job.fileIdx = 0; job.partIdx = 0; }
    const file = files[job.fileIdx || 0];
    if (!file) { await this.deleteJob(job); return true; }
    const partCount = file.sticker && file.size <= BALE_UPLOAD_SAFE_BYTES ? 1 : Math.max(1, Math.ceil(file.size / PART));
    const start = job.partIdx * PART;
    const end = Math.min(file.size, start + PART);
    let data;
    if (job.stage === "stream") {
      const pf = this.partPrefetch && this.partPrefetch.get(job.id);
      if (pf && pf.kind === "direct"
          && pf.fileIdx === (job.fileIdx || 0) && pf.partIdx === job.partIdx) {
        this.partPrefetch.delete(job.id);
        data = await pf.promise.catch(() => null);
      }
      if (!data) {
        data = await this.downloadRange(job, job.fileIdx || 0, start, end);
      }
      // Pipeline: download the next part/file while this part
      // uploads to Bale (max 2 parts in RAM).
      const nextPart = job.partIdx + 1 < partCount
        ? { fileIdx: job.fileIdx || 0, partIdx: job.partIdx + 1 }
        : ((job.fileIdx || 0) + 1 < files.length
          && !files[(job.fileIdx || 0) + 1].sticker
          ? { fileIdx: (job.fileIdx || 0) + 1, partIdx: 0 } : null);
      if (nextPart) {
        const nf = files[nextPart.fileIdx];
        const nStart = nextPart.partIdx * PART;
        const nEnd = Math.min(nf.size, nStart + PART);
        if (nEnd > nStart) {
          if (!this.partPrefetch) this.partPrefetch = new Map();
          const promise = this.downloadRange(
            job, nextPart.fileIdx, nStart, nEnd);
          promise.catch(() => {});
          this.partPrefetch.set(job.id,
            { kind: "direct", ...nextPart, promise });
        }
      }
    } else {
      data = this.readRange(job, job.fileIdx || 0, start, end);
    }
    // Upload attempts in preference order. Stickers go as stickers;
    // old-relay evidence: Bale sendSticker accepts static webp and
    // animated tgs, but rejects video webm with HTTP 500 while
    // sendAnimation accepts the identical file and plays it animated.
    // We still try sendSticker first for webm and fall back on any
    // Bale rejection, so the sticker arrives either way.
    const attempts = [];
    if (file.sticker && partCount === 1) {
      attempts.push({ method: "sendSticker", field: "sticker",
        label: `sendSticker(${file.stickerKind || "static"})` });
      if (file.stickerKind === "video" || file.stickerKind === "animated") {
        attempts.push({ method: "sendAnimation", field: "animation",
          label: `sendAnimation(sticker-${file.stickerKind})` });
      }
      attempts.push({ method: "sendDocument", field: "document",
        label: `sendDocument(sticker-${file.stickerKind || "static"})` });
    } else {
      let method = "sendDocument", field = "document";
      const extra = {};
      if (partCount === 1 && file.kind === "photo") { method = "sendPhoto"; field = "photo"; }
      else if (partCount === 1 && file.isVideo) {
        method = "sendVideo"; field = "video";
        extra.supports_streaming = "true";
        if (file.duration) extra.duration = String(Math.round(file.duration));
        if (file.w) extra.width = String(file.w);
        if (file.h) extra.height = String(file.h);
      } else if (partCount === 1 && file.voice) {
        method = "sendVoice"; field = "voice";
        if (file.duration) extra.duration = String(Math.round(file.duration));
      }
      else if (partCount === 1 && (file.mime || "").startsWith("audio/")) {
        method = "sendAudio"; field = "audio";
        if (file.duration) extra.duration = String(Math.round(file.duration));
        if (file.title) extra.title = file.title;
        if (file.performer) extra.performer = file.performer;
      }
      attempts.push({ method, field, label: method, extra });
    }
    // Split parts: random persisted prefix + part-number caption on
    // EVERY part (like zip).
    const hadPrefix = !!file.splitPrefix;
    const name = splitPartName(file, job.partIdx, partCount);
    if (!hadPrefix && file.splitPrefix) {
      await this.saveJob(job, true); // persist before first send
    }
    const blobMime = file.mime || "application/octet-stream";
    let result = null, usedLabel = null, lastErr = null;
    for (const attempt of attempts) {
      const form = new FormData();
      form.append("chat_id", this.adminId());
      for (const [k, v] of Object.entries(attempt.extra || {})) form.append(k, v);
      if (attempt.method === "sendSticker" && file.stickerAlt) {
        form.append("emoji", file.stickerAlt);
      }
      form.append(attempt.field,
        new Blob([data], { type: file.sticker ? (file.mime || "application/octet-stream") : blobMime }), name);
      // Caption: split files carry it on EVERY part with the part
      // number as priority line (survives truncation); unsplit files
      // keep caption on first file only. Sticker jobs: attribution
      // follows as text (sendSticker has no caption).
      if (attempt.method !== "sendSticker"
          && (partCount > 1
            || (!job.hasSticker && (job.fileIdx || 0) === 0 && job.partIdx === 0))) {
        form.append("caption", this.captionFor(job, "",
          partCount > 1 ? zipPartLine(job.partIdx, partCount) : ""));
      }
      // 🗑 on the last part of the last file (sticker jobs carry it on
      // the follow-up title message instead).
      if (!job.hasSticker && (job.fileIdx || 0) >= files.length - 1
          && job.partIdx >= partCount - 1 && this.deleteButton(job)) {
        form.append("reply_markup", JSON.stringify(this.deleteButton(job)));
      }
      try {
        result = await this.bale(attempt.method, null, form);
        usedLabel = attempt.label;
        break;
      } catch (err) {
        lastErr = err;
        console.error("bale upload attempt failed", attempt.label,
          String((err && err.message) || err).slice(0, 160));
        // Permission-denied: advance the packaging fallback ladder
        // and retry the same part in the next upload step instead
        // of burning permanent attempts toward parking.
        if (attempt === attempts[attempts.length - 1]
            && isBalePermissionDenied(err) && !file.sticker
            && job.mode !== "zip") {
          // Direct file refused: straight to password ZIP (password
          // in caption), no plain renamed-direct ladder.
          job.mode = "zip";
          job.docFallback = ZIP_PASSWORD_FB;
          job.spannedZip = job.totalSize > PART;
          if (job.stage === "stream") this.switchToStoredDownload(job);
          job.fileIdx = 0;
          await this.restartPackaging(job, "direct-to-password-zip");
          if (this.partPrefetch) this.partPrefetch.delete(job.id);
          console.error("bale direct permission_denied, fallback level",
            job.docFallback);
          await this.saveJob(job);
          return false;
        }
        // Only sticker fallbacks continue; a transient Bale outage on
        // the last attempt propagates so the job stays queued.
        if (attempt === attempts[attempts.length - 1]) throw err;
      }
    }
    if (partCount > 1 || job.partSentCursor) {
      const nextKey = job.partIdx + 1 < partCount
        ? this.partKey(job.fileIdx || 0, job.partIdx + 1)
        : ((job.fileIdx || 0) + 1 < files.length
          ? this.partKey((job.fileIdx || 0) + 1, 0) : null);
      await this.recordPartDelivery(job,
        this.partKey(job.fileIdx || 0, job.partIdx), nextKey,
        usedLabel, result);
    } else {
      await this.recordDelivery(job, usedLabel, result);
    }
    if (partCount === 1) {
      const used = attempts.find((a) => a.label === usedLabel) || attempts[0];
      await this.baleCacheStore(file, used.method, used.field, result);
    }
    job.partIdx++;
    if (partCount > 1) job.attempts = 0;
    if (job.partIdx >= partCount) { job.partIdx = 0; job.fileIdx = (job.fileIdx || 0) + 1; }
    if ((job.fileIdx || 0) >= files.length) return this.finishUpload(job);
    await this.saveJob(job, partCount > 1);
    return false;
  }
  // Files done: if the post also carried a special (poll etc.), send
  // it next as its own step before completing/fanning out.
  async finishUpload(job) {
    if ((job.specials || []).length
        && (job.specialIdx || 0) < job.specials.length
        && job.mode !== "special") {
      job.mode = "special";
      job.headSent = true; // caption already rode on the file
      await this.saveJob(job);
      return false;
    }
    return this.completeJob(job);
  }

  // Upload parts back-to-back for one burst instead of one part per
  // alarm tick; progress is saved after every confirmed part, so an
  // interrupted burst resumes at the next unsent part.
  async uploadStep(job) {
    await this.refreshCaptionBeforeSend(job);
    const deadline = Date.now() + UPLOAD_BURST_MS;
    for (;;) {
      await this.normalizePartCursor(job);
      const normalized = await this.normalizePartDone(job);
      if (normalized !== null) {
        if (normalized || Date.now() >= deadline) return;
        continue;
      }
      const paired = await this.uploadPairStep(job);
      const done = paired !== null ? paired
        : await this.uploadOneStep(job);
      if (done || Date.now() >= deadline) return;
    }
  }

  async processJobStep(job) {
    if (this.processingJobs.has(job.id)) return;
    this.processingJobs.add(job.id);
    try {
      if (isLegacyPackagingJob(job)) {
        console.log("discarding legacy packaging job", job.id,
          job.mode || "-", job.docFallback || 0);
        await this.deleteJob(job);
        return;
      }
      if (job.kind === "group-relay") {
        if (job.stage === "relay-download") await this.relayDownloadStep(job);
        else await this.relayUploadStep(job);
      }
      else if (job.kind === "fanout") { if (await this.fanoutStep(job)) await this.deleteJob(job); }
      else if (job.stage === "prepare") await this.prepareJob(job);
      else if (job.stage === "download") await this.downloadStep(job);
      else if (job.stage === "stream" || job.stage === "upload") {
        await this.uploadStep(job);
      }
      job.baleAttempts = 0;
    } catch (err) {
      job.error = String((err && err.message) || err).slice(0, 200);
      const baleClass = classifyBaleError(err);
      const tgClass = classifyTgError(err);
      const flood = /FLOOD_WAIT_(\d+)|retry after (\d+)/i.exec(job.error);
      const telegramTransient = /FLOOD_WAIT|transport closed|websocket|timeout|OFFSET_INVALID|LIMIT_INVALID|file range short read|empty file chunk/i.test(job.error);
      console.error("job step failed", job.id, job.stage, job.mode || "-",
        baleClass || (telegramTransient ? "telegram-transient" : "other"), job.error);
      await this.put("last-job-error", {
        at: Date.now(), jobId: job.id, stage: job.stage, mode: job.mode || null,
        attempts: job.attempts || 0, baleAttempts: job.baleAttempts || 0,
        error: job.error,
        channelId: String(job.channelId), msgIds: job.messages.map((m) => m.id),
      });
      if (/Durable Object reset|code was updated/i.test(job.error)) {
        // Our own deploy reset the DO mid-step (live post 1213:
        // parts 1-2 delivered, reset during the next pair, then a
        // 30s generic-error backoff looked like a long pause).
        // Delivered parts are already recorded/persisted, so retry
        // almost immediately without burning an attempt.
        job.readyAt = Date.now() + 1_000;
        await this.saveJob(job);
        return;
      }
      if (baleClass === "transient") {
        // Bale outage: the post stays in queue indefinitely, downloaded
        // chunks and part progress preserved, until Bale recovers.
        job.baleAttempts = (job.baleAttempts || 0) + 1;
        const retryMs = err.baleRetryAfter
          ? (Number(err.baleRetryAfter) + 1) * 1000
          : baleBackoffMs(job.baleAttempts - 1);
        job.readyAt = Date.now() + retryMs;
        await this.noteBaleOutage(job, err);
        // Head-of-line gate: later uploads wait too, preserving order
        // and not hammering a down Bale; monitoring/downloads continue.
        await this.put("bale-down-until", job.readyAt);
        await this.saveJob(job);
        return;
      }
      if (tgClass === "transient") {
        // Telegram Bot API outage/429: same indefinite queueing as Bale.
        job.tgAttempts = (job.tgAttempts || 0) + 1;
        job.readyAt = Date.now() + (err.tgRetryAfter
          ? (Number(err.tgRetryAfter) + 1) * 1000
          : baleBackoffMs(job.tgAttempts - 1));
        await this.saveJob(job);
        return;
      }
      if (baleClass === "permanent" || tgClass === "permanent") {
        job.attempts = (job.attempts || 0) + 1;
        if (job.attempts >= BALE_PERMANENT_MAX_ATTEMPTS) {
          await this.parkJob(job, err);
          return;
        }
        job.readyAt = Date.now() + 30_000 * job.attempts;
        await this.saveJob(job);
        return;
      }
      if (/transport error 404/.test(job.error) && job.stage === "download") {
        // Cross-DC auth recovery (invalidate + fresh reference) runs
        // inside downloadStep; give it several job-level rounds with
        // backoff before parking, instead of 5 quick permanent tries.
        job.transientAttempts = (job.transientAttempts || 0) + 1;
        if (job.transientAttempts > 10) { await this.parkJob(job, err); return; }
        job.readyAt = Date.now()
          + Math.min(300_000, 10_000 * 2 ** Math.min(job.transientAttempts, 5));
        await this.saveJob(job);
        return;
      }
      if (telegramTransient) {
        job.transientAttempts = (job.transientAttempts || 0) + 1;
        if (job.transientAttempts > 20) { await this.parkJob(job, err); return; }
        job.readyAt = Date.now() + (flood
          ? (Number(flood[1] || flood[2]) + 1) * 1000
          : Math.min(300_000, 5_000 * 2 ** Math.min(job.transientAttempts, 6)));
        await this.saveJob(job);
        return;
      }
      job.attempts = (job.attempts || 0) + 1;
      if (job.attempts >= 5) {
        await this.parkJob(job, err);
      } else {
        job.readyAt = Date.now() + 30_000 * job.attempts;
        await this.saveJob(job);
      }
    } finally {
      this.processingJobs.delete(job.id);
    }
  }

  // Permanent failure: park with a durable record (never silently
  // dropped, never blocks the queue), warn admin, free temp chunks.
  async parkJob(job, err) {
    await this.put(`parked:${job.id}`, {
      at: Date.now(), jobId: job.id, channelId: String(job.channelId),
      title: job.title, msgIds: job.messages.map((m) => m.id),
      stage: job.stage, mode: job.mode || null,
      attempts: job.attempts || 0,
      error: String((err && err.message) || err).slice(0, 200),
    });
    console.error("job parked", job.id, job.error);
    const fbNote = /permission_denied|forbidden/i.test(job.error || "")
      ? " (همه بسته‌بندی‌های جایگزین بله هم امتحان شد و رد شد)" : "";
    await this.warnPost(job, `ارسال پست کانال «${job.title}» به‌علت خطای دائمی متوقف و ثبت شد: ${job.error}${fbNote}`);
    await this.deleteJob(job);
  }

  // Requeue the latest post of each locked channel that has no confirmed
  // Bale delivery record and is not already queued. Bounded: one post
  // (or one album) per locked channel, never history.
  // Requeue parked posts that were never delivered (e.g. Bale
  // permission_denied before the encrypted-zip fallback existed).
  async recoverParked() {
    const map = await this.listKv({ prefix: "parked:" });
    const channels = await this.channels();
    let enqueued = 0;
    for (const [key, rec] of map.entries()) {
      if (!rec || !rec.msgIds || !rec.msgIds.length) continue;
      const ch = channels.find((c) => String(c.id) === String(rec.channelId));
      if (!ch || !ch.accessHash) continue;
      const pending = [];
      for (const id of rec.msgIds) {
        if (await this.isDelivered(ch.id, id)) continue;
        pending.push(id);
      }
      if (!pending.length) {
        await this.del(key);
        continue;
      }
      try {
        const messages = await this.rpc(
          encodeGetChannelMessages(ch.id, ch.accessHash, pending),
          { decode: parseChannelMessages });
        const real = messages.filter((m) => m && m.id)
          .sort((a, b) => a.id - b.id);
        if (!real.length) continue;
        await this.enqueue({
          channelId: ch.id, title: ch.title,
          username: ch.username || null, messages: real,
          forceEncrypted: /permission_denied|forbidden/i
            .test(rec.error || ""),
          readyAt: Date.now(),
        });
        await this.del(key);
        enqueued++;
        console.log("parked recovered", ch.id, pending.join(","));
      } catch (err) {
        console.error("parked recovery failed", ch.id,
          String((err && err.message) || err).slice(0, 140));
      }
    }
    if (enqueued) {
      await this.alarmAt(Date.now() + 100).catch(() => {});
    }
    return { enqueued };
  }

  async redeliverLatest() {
    const channels = (await this.channels()).filter((c) => c.locked);
    const jobs = await this.listJobs();
    const queued = new Set(jobs.flatMap((j) =>
      j.messages.map((m) => `${j.channelId}:${m.id}`)));
    let enqueued = 0;
    for (const ch of channels) {
      const messages = await this.rpc(
        encodeGetChannelHistory(ch.id, ch.accessHash, 10),
        { decode: parseChannelHistory });
      const real = messages.filter((m) => m && m.id);
      if (!real.length) continue;
      const latest = real.reduce((a, b) => (b.id > a.id ? b : a));
      const group = latest.groupedId
        ? real.filter((m) => m.groupedId === latest.groupedId)
        : [latest];
      group.sort((a, b) => a.id - b.id);
      const pending = [];
      for (const m of group) {
        const key = `${ch.id}:${m.id}`;
        if (queued.has(key)) continue;
        if (await this.isDelivered(ch.id, m.id)) continue;
        pending.push(m);
      }
      if (!pending.length) continue;
      await this.enqueue({
        channelId: ch.id, title: ch.title, username: ch.username || null, messages: pending,
        readyAt: Date.now(),
      });
      enqueued++;
      console.log("redeliver enqueued", ch.id, pending.map((m) => m.id).join(","));
    }
    if (enqueued) await this.alarmAt(Date.now() + 1000);
    return { locked: channels.length, enqueued };
  }

  // Bounded recovery of specific messages of one locked channel
  // (e.g. posts that crashed the parser before a fix). Dedupe by
  // delivery record + queue; each message its own job, oldest first.
  async recoverMessages(channelId, msgIds) {
    const channels = await this.channels();
    const ch = channels.find((c) => String(c.id) === String(channelId));
    if (!ch) return { ok: false, error: "channel not found" };
    if (!ch.locked) return { ok: false, error: "channel not locked" };
    const ids = [...new Set((msgIds || []).map(Number).filter((n) => n > 0))]
      .sort((a, b) => a - b);
    const jobs = await this.listJobs();
    const queued = new Set(jobs.flatMap((j) =>
      j.messages.map((m) => `${j.channelId}:${m.id}`)));
    const messages = await this.rpc(
      encodeGetChannelMessages(ch.id, ch.accessHash, ids),
      { decode: parseChannelMessages });
    const byId = new Map(messages.filter((m) => m && m.id).map((m) => [m.id, m]));
    const enqueued = [], skipped = [];
    for (const id of ids) {
      const m = byId.get(id);
      if (!m) { skipped.push({ id, reason: "not found" }); continue; }
      if (queued.has(`${ch.id}:${id}`)) { skipped.push({ id, reason: "queued" }); continue; }
      if (await this.isDelivered(ch.id, id)) {
        skipped.push({ id, reason: "delivered" }); continue;
      }
      await this.enqueue({ channelId: ch.id, title: ch.title,
        username: ch.username || null, messages: [m] });
      // Clear the parked record for this message, if any.
      const parked = await this.listKv({ prefix: "parked:" });
      for (const [key, rec] of parked.entries()) {
        if (rec && String(rec.channelId) === String(ch.id)
            && (rec.msgIds || []).includes(id)) await this.del(key);
      }
      this.markSeen(ch.id, id);
      enqueued.push(id);
      console.log("recover enqueued", ch.id, id,
        m.media && m.media.sticker ? `sticker-${m.media.stickerKind}` : (m.media && m.media.kind) || "text");
    }
    if (enqueued.length) await this.alarmAt(Date.now() + 1000);
    return { ok: true, enqueued, skipped };
  }

  // ---------- add channel/group by name + auto-join ----------
  async addChannelByInput(text) {
    const parsed = parseAddChannelInput(text);
    if (!parsed) {
      return { ok: false,
        error: "ورودی معتبر نیست؛ یوزرنیم، لینک t.me یا شناسه عددی بفرست." };
    }
    try {
      const channels = await this.channels();
      let found = null;
      if (parsed.kind === "invite") {
        const res = await this.rpc(encodeImportChatInvite(parsed.value),
          { decode: parseUpdates });
        found = (res && res.channels && res.channels[0]) || null;
        if (!found) return { ok: false, error: "عضویت با لینک دعوت انجام نشد." };
      } else if (parsed.kind === "id") {
        const rawId = parsed.value.replace(/^-100/, "");
        found = channels.find((c) => String(c.id) === rawId) || null;
        if (!found) {
          // Not a member yet: exhaust MTProto options by numeric id —
          // channels.getChannels with zero hash, then joinChannel with
          // whatever hash that returned (or zero; public channels
          // sometimes accept it). Only if Telegram refuses all of
          // these do we ask for a username/invite link.
          try {
            const res = await this.rpc(encodeGetChannels(rawId, 0),
              { decode: parseChats });
            found = (res.channels || []).find(
              (c) => String(c.id) === rawId) || (res.channels || [])[0] || null;
          } catch (err) {
            console.log("getChannels by id failed",
              String((err && err.message) || err).slice(0, 120));
          }
          if (!found) {
            found = { id: rawId, accessHash: "0", title: null,
              username: null, kind: "channel", isGroup: false,
              joinByIdOnly: true };
          }
        }
      } else {
        found = channels.find((c) => c.username
          && c.username.toLowerCase() === parsed.value.toLowerCase()) || null;
        // A saved entry with no usable hash (locked but never joined)
        // must not shadow a fresh resolve, which carries the hash.
        if (!found || String(found.accessHash || "0") === "0") {
          const resolved = await this.rpc(
            encodeResolveUsername(parsed.value),
            { decode: parseResolvedPeer });
          found = (resolved.channels || []).find(
            (c) => String(c.id) === String(resolved.peerId))
            || (resolved.channels || [])[0] || null;
          if (!found && resolved.peerKind === "channel" && resolved.peerId) {
            found = { id: String(resolved.peerId), accessHash: "0",
              title: parsed.value, username: parsed.value,
              kind: "channel", isGroup: false };
          }
          if (!found) {
            return { ok: false,
              error: "کانال/گروه عمومی با این یوزرنیم پیدا نشد." };
          }
        }
      }
      // Resolved "min" channels carry accessHash 0 and no membership:
      // fetch the real hash first, otherwise join is skipped and the
      // channel is saved locked but inaccessible (CHANNEL_PRIVATE on
      // every post fetch).
      if (found.kind !== "chat"
          && String(found.accessHash || "0") === "0"
          && parsed.kind === "username") {
        // resolveUsername returned a min channel (no access hash);
        // contacts.search usually carries the full hash.
        try {
          const res = await this.rpc(
            encodeContactsSearch(parsed.value, 5),
            { decode: parseContactsFound });
          console.log("contacts search", parsed.value,
            (res.chats || []).map((c) =>
              `${c.id}:${c.accessHash ? "hash" : "nohash"}:min=${!!c.min}:left=${!!c.left}`).join(","));
          // Search results are left=true (not joined) so they are
          // filtered out of channels; take the hash from chats.
          const real = (res.chats || []).find(
            (c) => String(c.id) === String(found.id) && c.accessHash)
            || (res.channels || []).find((c) => c.username
              && c.username.toLowerCase() === parsed.value.toLowerCase());
          if (real) found = { ...found, ...real,
            accessHash: String(real.accessHash) };
        } catch (err) {
          console.log("contacts search failed",
            String((err && err.message) || err).slice(0, 120));
        }
      }
      if (found.kind !== "chat"
          && String(found.accessHash || "0") === "0") {
        try {
          const res = await this.rpc(encodeGetChannels(found.id, 0),
            { decode: parseChats });
          const real = (res.channels || []).find(
            (c) => String(c.id) === String(found.id))
            || (res.channels || [])[0];
          if (real && String(real.accessHash || "0") !== "0") {
            found = { ...found, ...real,
              accessHash: String(real.accessHash) };
          }
        } catch (err) {
          console.log("getChannels hash fetch failed",
            String((err && err.message) || err).slice(0, 120));
        }
      }
      // Auto-join (no-op error if already member is fine). For a
      // numeric-id add where we only have a zero hash, still try:
      // joining is the whole point when the account is not a member.
      console.log("add channel join", found.id, found.kind,
        "hash", String(found.accessHash || "0") === "0" ? "zero" : "set",
        "left", !!found.left);
      if (found.kind !== "chat") {
        const joinRes = await this.rpc(
          encodeJoinChannel(found.id, found.accessHash || 0),
          { decode: parseUpdates }).catch((err) => {
            if (/USER_ALREADY_PARTICIPANT|already/i
                .test(String(err.message || ""))) return null;
            if (found.joinByIdOnly) {
              throw new Error("JOIN_BY_ID_FAILED:" + String(err.message || ""));
            }
            throw err;
          });
        const joined = joinRes && (joinRes.channels || []).find(
          (c) => String(c.id) === String(found.id));
        if (joined) {
          found = { ...found, ...joined,
            accessHash: joined.accessHash || found.accessHash };
        }
      }
      const fresh = await this.channels();
      let entry = fresh.find((c) => String(c.id) === String(found.id));
      if (!entry) {
        entry = {
          id: String(found.id),
          accessHash: found.accessHash ? String(found.accessHash) : null,
          kind: found.kind || "channel", isGroup: !!found.isGroup,
          title: found.title || parsed.value,
          username: found.username || null,
          locked: true, zip: false, zipConfigured: false,
          capMB: DEFAULT_CAP_MB, pts: 0,
        };
        fresh.push(entry);
      }
      entry.locked = true;
      if (found.title) entry.title = found.title;
      if (found.username) entry.username = found.username;
      if (found.accessHash && String(found.accessHash) !== "0") {
        entry.accessHash = String(found.accessHash);
      }
      if (parsed.zip !== null && parsed.zip !== undefined) {
        entry.zip = !!parsed.zip;
        entry.zipConfigured = true;
      }
      if (parsed.capMB) entry.capMB = parsed.capMB;
      await this.saveChannels(fresh);
      await this.alarmAt(Date.now() + 100).catch(() => {});
      console.log("channel added+joined", entry.id, entry.title);
      return { ok: true, title: entry.title, id: entry.id };
    } catch (err) {
      const text2 = String((err && err.message) || err);
      console.error("add channel failed", text2.slice(0, 160));
      if (/FLOOD/.test(text2)) {
        return { ok: false, error: "تلگرام موقتاً محدود کرده؛ کمی بعد دوباره تلاش کن." };
      }
      if (/INVITE_HASH_EXPIRED|INVITE_HASH_INVALID/.test(text2)) {
        return { ok: false, error: "لینک دعوت معتبر نیست یا منقضی شده است." };
      }
      if (/JOIN_BY_ID_FAILED/.test(text2)) {
        return { ok: false, error: "با شناسه عددی تنها نتوانستم عضوش شوم؛ تلگرام برای عضویت یوزرنیم یا لینک لازم دارد. یوزرنیم (@name) یا لینک t.me کانال را بفرست تا خودکار عضو شوم." };
      }
      if (/CHANNEL_INVALID|ACCESS_HASH_INVALID|PEER_ID_INVALID|CHANNEL_PRIVATE/.test(text2)) {
        return { ok: false, error: `عضویت در کانال ناموفق بود: ${text2.slice(0, 120)}` };
      }
      if (/CHANNEL_PRIVATE|USER_NOT_PARTICIPANT|CHAT_ADMIN_REQUIRED/.test(text2)) {
        return { ok: false, error: "این کانال/گروه خصوصی است و بدون لینک دعوت نمی‌شود عضوش شد." };
      }
      return { ok: false, error: `افزودن ناموفق بود: ${text2.slice(0, 140)}` };
    }
  }

  // ---------- Saved Messages ----------
  async savedCheck(conn = null, mtState = null) {
    const settings = await this.settings();
    const now = Date.now();
    // Saved Messages monitoring is independent of channel monitoring:
    // saved on => ~10s checks even while channel monitoring is off.
    // Saved off => slow check only, so /start typed in Saved Messages
    // can still turn channel monitoring on.
    const interval = settings.savedMonitoring ? 10_000 : MONITOR_SLOW_MS;
    if (now - Math.max(this.savedCheckMem||0, settings.savedCheckAt || 0) < interval) return;
    this.savedCheckMem = now; // memory only: no row write per check
    let messages;
    try {
      messages = conn
        ? await conn.call(encodeGetHistory("self", 20, 0),
            { decode: parseChannelHistory, timeoutMs: 25_000 })
        : await this.rpc(
            encodeGetHistory("self", 20, 0),
            { decode: parseChannelHistory });
    } catch (err) {
      console.error("saved history failed",
        String((err && err.message) || err).slice(0, 140));
      return;
    }
    const real = (messages || []).filter((m) => m && m.id)
      .sort((a, b) => a.id - b.id);
    if (!real.length) return;
    const top = real[real.length - 1].id;
    const st = await this.settings();
    const lastId = mtState && mtState.savedLastId !== undefined
      ? mtState.savedLastId : st.savedLastId;
    if (lastId === undefined || lastId === null) {
      if (mtState) mtState.savedLastId = top;
      else { st.savedLastId = top; await this.saveSettings(st); }
      return;
    }
    const sentIds = new Set((await this.get("saved-sent-ids", []))
      .map(String));
    const fresh = real.filter((m) => m.id > lastId);
    if (top > lastId) {
      if (mtState) { mtState.savedLastId = top; mtState.savedCheckAt = now; }
      else {
        st.savedLastId = top; st.savedCheckAt = now;
        await this.saveSettings(st);
      }
    }
    const groups = new Map();
    for (const m of fresh) {
      // Turning Saved Messages on must not dump the old backlog
      // (including a stale /start or /stop typed while it was off).
      if (st.savedBaselineAt && m.date
          && m.date * 1000 < st.savedBaselineAt - 2000) continue;
      const text = (m.text || "").trim();
      if (text === "/stop" || text === "/start") {
        const want = text === "/start";
        if (!!st.monitoring !== want) {
          await this.setMonitoring(want);
          if (!want) {
            await this.baleSend(
              "⏸ مانیتورینگ از Saved Messages خاموش شد.").catch(() => {});
          }
        }
        continue;
      }
      if (!st.savedMonitoring) continue;
      if (sentIds.has(String(m.id))) continue; // our own /send, no bounce
      const key = m.groupedId ? `g:${m.groupedId}` : `s:${m.id}`;
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(m);
    }
    for (const msgs of groups.values()) {
      await this.enqueue({
        channelId: "saved", title: "پیام‌های ذخیره‌شده", username: null,
        messages: msgs, manualLink: true, shareToOthers: false,
        manualCapMB: MAX_CAP_MB,
        manualChannel: { zip: false, zipConfigured: true,
          capMB: MAX_CAP_MB, shareToOthers: false },
        readyAt: Date.now(),
      });
    }
    if (groups.size) {
      await this.alarmAt(Date.now() + 100).catch(() => {});
    }
  }

  // ---------- /send Bale -> Saved Messages ----------
  async sendToSaved(text, replyMsg) {
    const randomId = () => {
      const b = new Uint8Array(8);
      crypto.getRandomValues(b);
      return new DataView(b.buffer).getBigInt64(0).toString();
    };
    const noteSent = async (res) => {
      const ids = res && res.messageId ? [res.messageId] : [];
      if (ids.length) {
        const cur = await this.get("saved-sent-ids", []);
        await this.put("saved-sent-ids",
          [...cur.map(String), ...ids.map(String)].slice(-200));
      }
      return ids;
    };
    const file = replyMsg ? pickBotMedia(replyMsg) : null;
    if (!file) {
      if (!text) return { ok: false, error: "متن را بعد از /send بنویس یا روی یک فایل ریپلای کن." };
      const res = await this.rpc(
        encodeSendMessageSelf(text.slice(0, 4096), randomId()),
        { decode: parseUpdates });
      await noteSent(res);
      return { ok: true, kind: "text" };
    }
    if (file.size && file.size > 500 * 1048576) {
      return { ok: false, error: "فایل از سقف 500MB بیشتر است." };
    }
    const data = await this.downloadBotFile("bale2tg", file);
    if (data.length > 500 * 1048576) {
      return { ok: false, error: "فایل از سقف 500MB بیشتر است." };
    }
    const fileId = randomId();
    const partSize = 512 * 1024;
    const totalParts = Math.max(1, Math.ceil(data.length / partSize));
    const big = data.length > 10 * 1048576;
    for (let i = 0; i < totalParts; i++) {
      const part = data.subarray(i * partSize,
        Math.min(data.length, (i + 1) * partSize));
      const body = big
        ? encodeUploadSaveBigFilePart(fileId, i, totalParts, part)
        : encodeUploadSaveFilePart(fileId, i, part);
      await this.rpc(body, { decode: parseBool });
    }
    const caption = text || replyMsg.caption || "";
    const inputFile = { id: fileId, parts: totalParts,
      name: file.filename || "file.bin", big };
    let inputMedia;
    if (file.kind === "photo") {
      inputMedia = buildInputMediaUploadedPhoto({ file: inputFile });
    } else {
      const attributes = [];
      if (file.width && file.height) {
        attributes.push(buildDocumentAttributeImageSize(
          file.width, file.height));
      }
      if (file.kind === "video" || file.kind === "animation"
          || file.kind === "video_note") {
        attributes.push(buildDocumentAttributeVideo({
          duration: file.duration || 0, w: file.width || 0,
          h: file.height || 0, supportsStreaming: true,
          roundMessage: file.kind === "video_note",
        }));
      }
      if (file.kind === "audio" || file.kind === "voice") {
        attributes.push(buildDocumentAttributeAudio({
          duration: Math.round(file.duration || 0),
          voice: file.kind === "voice",
          title: file.title || null, performer: file.performer || null,
        }));
      }
      inputMedia = buildInputMediaUploadedDocument({
        file: inputFile,
        mime: file.mime || "application/octet-stream",
        fileName: file.filename || "file.bin", attributes,
      });
    }
    const res = await this.rpc(
      encodeSendMediaSelf(inputMedia, caption.slice(0, 1024), randomId()),
      { decode: parseUpdates });
    await noteSent(res);
    return { ok: true, kind: "file", size: data.length };
  }

  // ---------- direct file link download ----------
  async fetchDirect(url, init = {}) {
    let current = url;
    for (let hop = 0; hop <= 5; hop++) {
      const v = validateDirectUrl(current);
      if (!v.ok) throw new Error(`لینک مستقیم معتبر نیست (${v.error})`);
      const res = await fetchWithTimeout(v.url, {
        ...init, redirect: "manual",
        headers: { "user-agent": "Mozilla/5.0", ...(init.headers || {}) },
      }, 60_000);
      if (res.status >= 500 && hop < 3) {
        // Origin hiccup (e.g. Cloudflare 522): retry a few times.
        await res.body?.cancel().catch(() => {});
        await new Promise((r) => setTimeout(r, 2000 * (hop + 1)));
        continue;
      }
      if ([301, 302, 303, 307, 308].includes(res.status)) {
        const loc = res.headers.get("location");
        await res.body?.cancel().catch(() => {});
        if (!loc) throw new Error("سرور فایل redirect نامعتبر داد.");
        current = new URL(loc, v.url).href;
        continue;
      }
      return { res, finalUrl: v.url };
    }
    throw new Error("تعداد redirectهای لینک بیش از حد مجاز است.");
  }
  async probeDirectLink(url) {
    const { res, finalUrl } = await this.fetchDirect(url, {
      headers: { range: "bytes=0-0" },
    });
    const meta = directFileMeta(finalUrl, res.headers);
    let size = meta.sizeBytes;
    const cr = res.headers.get("content-range") || "";
    const m = /\/(\d+)\s*$/.exec(cr);
    if (m) size = Number(m[1]);
    else if (res.status === 200 && size === null) size = null;
    await res.body?.cancel().catch(() => {});
    if (!res.ok && res.status !== 206) {
      throw new Error(`سرور فایل پاسخ ${res.status} داد.`);
    }
    return { ...meta, sizeBytes: size, finalUrl };
  }
  async handleDirectLink(url) {
    try {
      const meta = await this.probeDirectLink(url);
      if (meta.sizeBytes && meta.sizeBytes > 500 * 1048576) {
        return { ok: false,
          error: `حجم فایل ${fmtSize(meta.sizeBytes)} است و از سقف 500MB بیشتر است.` };
      }
      const job = await this.enqueue({
        kind: "direct-link", directLink: true, directUrl: url,
        directMeta: meta, channelId: "direct", title: "لینک مستقیم",
        username: null, messages: [], shareToOthers: false,
        manualLink: true, readyAt: Date.now(),
      });
      await this.alarmAt(Date.now() + 100).catch(() => {});
      return { ok: true, jobId: job.id, meta };
    } catch (err) {
      return { ok: false,
        error: String((err && err.message) || err).slice(0, 180) };
    }
  }
  async downloadDirectStep(job, file, deadline) {
    await this.initEncFile(job, job.fileIdx);
    const want = Math.min(
      (file.size || job.directMeta?.sizeBytes || 0) - file.downloaded,
      8 * 1024 * 1024);
    const headers = {};
    if (file.downloaded > 0 || want > 0) {
      headers.range = `bytes=${file.downloaded}-${file.downloaded + Math.max(0, want - 1)}`;
    }
    const { res } = await this.fetchDirect(job.directUrl, { headers });
    if (!res.ok && res.status !== 206) {
      throw new Error(`دانلود لینک مستقیم: پاسخ ${res.status}`);
    }
    let skip = (res.status === 200 && file.downloaded > 0)
      ? file.downloaded : 0;
    const reader = res.body.getReader();
    let got = 0;
    let buf = [], bufBytes = 0;
    const flushBuf = () => {
      if (!buf.length) return;
      this.storeDownloadPieces(job, job.fileIdx, file.downloaded, buf);
      if (!this.encActive(job)) {
        file.crc = crcUpdatePieces(file.crc || 0, buf);
      }
      file.downloaded += bufBytes;
      buf = []; bufBytes = 0;
    };
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        let data = value;
        if (skip > 0) {
          if (data.length <= skip) { skip -= data.length; continue; }
          data = data.subarray(skip); skip = 0;
        }
        const have = file.downloaded + bufBytes;
        if (file.size && have + data.length > file.size) {
          data = data.subarray(0, file.size - have);
        }
        if (data.length) {
          buf.push(data); bufBytes += data.length;
          got += data.length;
          if (bufBytes >= DOWNLOAD_FLUSH_BYTES) flushBuf();
        }
        if (file.size && file.downloaded + bufBytes >= file.size) break;
        if (got >= 8 * 1024 * 1024 || Date.now() >= deadline) break;
        if (file.downloaded > 500 * 1048576) {
          throw new Error("حجم فایل از سقف 500MB بیشتر شد.");
        }
      }
    } finally {
      await reader.cancel().catch(() => {});
    }
    flushBuf();
    if (!file.size) file.size = file.downloaded;
    if (file.downloaded >= file.size) file.done = true;
    if (!got && !file.done) throw new Error("دانلود لینک مستقیم متوقف شد.");
    await this.saveJob(job);
  }

  // Manual post-link transfer: admin sends a t.me post link in the
  // Bale bot (or TG bot private chat); fetch via the user session and
  // enqueue through the normal channel pipeline (caption expansion,
  // zip/split/stickers/specials; owner only, never fan-out). Known channels
  // keep their zip/cap settings; unknown/manual cap is 2GB.
  async fetchPostByLink(link) {
    try {
      const channels = await this.channels();
      let ch = null;
      if (link.channelId) {
        ch = channels.find((c) => String(c.id) === String(link.channelId));
        if (!ch) {
          return { ok: false,
            error: "این کانال خصوصی در فهرست کانال‌های اکانت نیست؛ اول با اکانت عضوش شو و لیست کانال‌ها را به‌روز کن." };
        }
      } else if (link.username) {
        ch = channels.find((c) => c.username
          && c.username.toLowerCase() === link.username.toLowerCase());
        if (!ch) {
          // Public channel the account is not a member of: resolve
          // the username (cached — resolveUsername flood-limits
          // quickly) and fetch the post with its access hash.
          ch = await this.get(
            `resolved-channel:${link.username.toLowerCase()}`, null);
        }
        if (!ch) {
          let resolved;
          try {
            resolved = await this.rpc(
              encodeResolveUsername(link.username),
              { decode: parseResolvedPeer });
          } catch (err) {
            const wait = /FLOOD_WAIT_(\d+)/.exec(String(err.message || ""));
            if (wait && Number(wait[1]) <= 65) {
              await new Promise((r) =>
                setTimeout(r, (Number(wait[1]) + 1) * 1000));
              resolved = await this.rpc(
                encodeResolveUsername(link.username),
                { decode: parseResolvedPeer });
            } else if (this.tgBotConfigured()) {
              // resolveUsername flood-limited: the relay bot can
              // still identify a public channel; try fetching the
              // post with a zero access hash (public channels).
              const chat = await this.tgBot("getChat",
                { chat_id: `@${link.username}` }).catch(() => null);
              const cid = chat && String(chat.id).replace(/^-100/, "");
              if (!cid || !/^\d+$/.test(cid)) throw err;
              console.log("post link resolve flood, bot getChat fallback",
                link.username, cid);
              ch = {
                id: cid, accessHash: "0",
                title: chat.title || link.username,
                username: chat.username || link.username,
                locked: false, zip: false, zipConfigured: true,
                capMB: MAX_CAP_MB, pts: 0, manualOnly: true,
                shareToOthers: false,
              };
              resolved = null;
            } else throw err;
          }
          const found = resolved && ((resolved.channels || []).find(
            (c) => String(c.id) === String(resolved.peerId))
            || (resolved.channels || [])[0]);
          if (resolved) {
            console.log("post link resolve", link.username,
              resolved.peerKind, resolved.peerId,
              "channels", (resolved.channels || []).length);
          }
          if (!ch && !found && resolved && resolved.peerKind === "channel"
              && resolved.peerId) {
            // Public channel not joined: resolved chat is "min" and
            // carries no access hash; try fetching with hash 0.
            ch = {
              id: String(resolved.peerId), accessHash: "0",
              title: link.username, username: link.username,
              locked: false, zip: false, zipConfigured: true,
              capMB: MAX_CAP_MB, pts: 0, manualOnly: true,
              shareToOthers: false,
            };
          }
          if (!ch && !found) {
            return { ok: false,
              error: "کانالی با این یوزرنیم پیدا نشد." };
          }
          if (!ch) ch = {
            id: String(found.id), accessHash: String(found.accessHash),
            title: found.title || link.username,
            username: found.username || link.username,
            locked: false, zip: false, zipConfigured: true,
            capMB: MAX_CAP_MB, pts: 0, manualOnly: true, shareToOthers: false,
          };
          if (found) await this.put(
            `resolved-channel:${link.username.toLowerCase()}`, ch);
        }
      }
      if (!ch) return { ok: false, error: "لینک پست معتبر نیست." };
      let messages;
      try {
        messages = await this.rpc(
          encodeGetChannelMessages(ch.id, ch.accessHash, [link.msgId]),
          { decode: parseChannelMessages });
      } catch (err) {
        // Channel saved locked but never actually joined (zero-hash
        // resolve): join now with a fresh hash and retry once.
        if (!/CHANNEL_PRIVATE|CHANNEL_INVALID|USER_NOT_PARTICIPANT/
          .test(String((err && err.message) || err))) throw err;
        // Min-channel resolve carries no hash; contacts.search does
        // (left=true, so read it from chats, not channels).
        if (link.username) {
          const res = await this.rpc(
            encodeContactsSearch(link.username, 5),
            { decode: parseContactsFound }).catch(() => null);
          const real = res && (res.chats || []).find(
            (c) => String(c.id) === String(ch.id) && c.accessHash);
          if (real) ch = { ...ch, accessHash: String(real.accessHash),
            title: real.title || ch.title };
        }
        await this.rpc(encodeJoinChannel(ch.id, ch.accessHash || 0),
          { decode: parseUpdates }).catch((e) => {
            if (!/USER_ALREADY_PARTICIPANT|already/i
              .test(String(e.message || ""))) throw e;
          });
        const fresh = await this.channels();
        const entry = fresh.find((c) => String(c.id) === String(ch.id));
        if (entry && String(ch.accessHash || "0") !== "0") {
          entry.accessHash = String(ch.accessHash);
          await this.saveChannels(fresh);
        }
        messages = await this.rpc(
          encodeGetChannelMessages(ch.id, ch.accessHash, [link.msgId]),
          { decode: parseChannelMessages });
      }
      const main = messages.find((m) => m && m.id === link.msgId);
      console.log("post link messages", ch.id, link.msgId,
        messages.filter((m) => m && m.id).map((m) => m.id).join(","));
      if (!main) {
        return { ok: false,
          error: "پست پیدا نشد؛ شاید حذف شده است. برای کانال خصوصی باید با اکانت عضوش باشی؛ کانال عمومی بدون عضویت هم منتقل می‌شود." };
      }
      let group = [main];
      if (main.groupedId) {
        // Album: fetch neighbors and keep the whole grouped set.
        const ids = [];
        for (let d = -9; d <= 9; d++) {
          if (d && link.msgId + d > 0) ids.push(link.msgId + d);
        }
        const around = await this.rpc(
          encodeGetChannelMessages(ch.id, ch.accessHash, ids),
          { decode: parseChannelMessages }).catch(() => []);
        group = [main, ...around.filter((m) => m && m.id
          && m.groupedId === main.groupedId)]
          .sort((a, b) => a.id - b.id);
        group = [...new Map(group.map((m) => [m.id, m])).values()];
      }
      const known = channels.some((c) => String(c.id) === String(ch.id));
      // Same post already queued (e.g. link sent twice quickly):
      // reuse that job instead of creating a duplicate transfer.
      const queued = (await this.listJobs()).find((j) =>
        j.manualLink && String(j.channelId) === String(ch.id)
        && j.messages.some((m) => m.id === link.msgId));
      if (queued) {
        return { ok: true, jobId: queued.id, count: queued.messages.length,
          title: ch.title, duplicate: true };
      }
      const job = await this.enqueue({
        channelId: ch.id, title: ch.title, username: ch.username || null,
        messages: group, manualLink: true, shareToOthers: false,
        manualCapMB: known ? null : MAX_CAP_MB,
        manualChannel: known ? null : ch,
        readyAt: Date.now(),
      });
      await this.alarmAt(Date.now() + 100).catch(() => {});
      console.log("post link enqueued", job.id, ch.id,
        group.map((m) => m.id).join(","));
      return { ok: true, jobId: job.id, count: group.length, title: ch.title };
    } catch (err) {
      const text = String((err && err.message) || err);
      console.error("post link fetch failed", text.slice(0, 160));
      if (/USERNAME_NOT_OCCUPIED|USERNAME_INVALID/.test(text)) {
        return { ok: false, error: "کانالی با این یوزرنیم پیدا نشد." };
      }
      if (/CHANNEL_PRIVATE|CHANNEL_INVALID|CHAT_ADMIN_REQUIRED|USER_NOT_PARTICIPANT/.test(text)) {
        return { ok: false,
          error: "اکانت به این کانال دسترسی ندارد؛ برای کانال خصوصی باید عضوش باشی." };
      }
      if (/FLOOD/.test(text)) {
        return { ok: false, error: "تلگرام موقتاً محدود کرده؛ کمی بعد دوباره بفرست." };
      }
      return { ok: false, error: `انتقال پست ناموفق بود: ${text.slice(0, 140)}` };
    }
  }

  // ---------- scheduler ----------
  // Pick the next runnable non-relay job. Per-channel order: an upload
  // may not overtake an earlier unfinished job from the same channel
  // (a small post may pass an earlier LARGE transfer); recipient
  // copies keep post order among themselves.
  pickReadyJob(jobs, now, baleDown) {
    // Linear precompute instead of O(n^2) blockedByEarlier scans.
    const earliestByChannel = new Map();
    let earliestFanout = null;
    for (const o of jobs) {
      if (o.stage !== "pending") {
        const k = String(o.channelId);
        const cur = earliestByChannel.get(k);
        if (!cur || o.id < cur.id) earliestByChannel.set(k, o);
      }
      if (o.kind === "fanout"
          && (!earliestFanout || o.id < earliestFanout)) {
        earliestFanout = o.id;
      }
    }
    const blockedByEarlier = (j) => {
      if (j.kind === "fanout" && earliestFanout && earliestFanout < j.id) {
        return true;
      }
      if (!(j.stage === "upload" || j.stage === "stream"
          || j.stage === "relay-upload")) return false;
      const o = earliestByChannel.get(String(j.channelId));
      return !!(o && o.id < j.id
        && !(jobEstimatedBytes(j) <= PART
          && jobEstimatedBytes(o) > PART));
    };
    return jobs
      .filter((j) => j.kind !== "group-relay")
      .filter((j) => j.stage !== "pending")
      .filter((j) => !this.processingJobs.has(j.id))
      .filter((j) => (j.readyAt || 0) <= now)
      .filter((j) => !(baleDown && (j.stage === "upload" || j.stage === "stream"
        || (j.stage === "relay-upload" && j.direction === "tg2bale"))))
      .filter((j) => !blockedByEarlier(j))
      .filter((j) => quotaAllowsJob(j, this.quotaRescueLevelMem || 0))
      .sort((a, b) => jobRank(a) - jobRank(b)
        || (a.totalSize || 0) - (b.totalSize || 0)
        || a.id.localeCompare(b.id))[0] || null;
  }

  async tick() {
    if (this.busy) return;
    this.busy = true;
    const tickStartedAt = Date.now();
    try {
      await this.loadQuotaCounter();
      await this.checkQuotaRescue().catch((err) =>
        console.error("quota rescue tick failed", String((err && err.message) || err)));
      // Relay lane first: group relay is realtime (webhook-driven), so
      // ready relay jobs and due albums run before Bale polling, the
      // monitor sweep and channel download/upload bursts. Immediate
      // processing in enqueueRelay covers most messages; this drains
      // retries and anything that queued behind an earlier lane job.
      await this.flushRelayAlbums().catch((err) =>
        console.error("relay album flush failed", String((err && err.message) || err)));
      // Bale poll runs concurrently with the relay lane below instead
      // of serially before it; awaited before job selection.
      const balePollPromise = this.pollBaleUpdates().catch((err) =>
        console.error("bale poll failed", String((err && err.message) || err)));
      const relayPromise = (async () => {
        const baleDownUntil0 = await this.cachedKv("bale-down-until", 0);
        const relayJobs = (await this.listJobs())
          .filter((j) => j.kind === "group-relay"
            && (j.readyAt || 0) <= Date.now()
            && !this.processingJobs.has(j.id)
            && !(j.direction === "tg2bale" && j.stage === "relay-upload"
              && baleDownUntil0 > Date.now())
            && quotaAllowsJob(j, this.quotaRescueLevelMem || 0));
        const seenLanes = new Set();
        const deadline = Date.now() + 8_000;
        for (const j of relayJobs) {
          if (Date.now() >= deadline) break;
          if (seenLanes.has(j.channelId)) continue; // per-lane order
          seenLanes.add(j.channelId);
          await this.processRelayNow(j);
        }
      })().catch((err) => console.error("relay lane failed", String((err && err.message) || err)));

      {
        const st0 = await this.settings();
        if (!st0.monitoring) {
          await this.savedCheck().catch((err) =>
            console.error("saved check failed", String((err && err.message) || err)));
        }
      }
      const [settings, channels, s, jobs, , readPending] =
        await Promise.all([
          this.settings(), this.channels(), this.mt(), this.listJobs(),
          this.cachedKv("bale-down-until", 0), this.readPending()]);
      const now = Date.now();
      // Per-channel order: an upload may not overtake an earlier
      // unfinished job from the same channel. Other channels' small
      // jobs may still pass a large download.
      // 24h approval expiry (also normalizes legacy 48h records
      // from their inferred creation time; deletes only if already
      // past 24h). Summary message + job record go, nothing sends.
      for (const j of jobs) {
        await this.expirePendingApproval(j, now);
      }
      // Unblock a job queued behind the old false-outage backoff for
      // an unsupported Bale method (e.g. sendPoll "Not Implemented"):
      // the native send never landed, so retrying now only runs the
      // text fallback / permanent path — no duplicate is possible.
      for (const j of jobs) {
        if ((j.readyAt || 0) > now && j.error
            && /not implemented|coming soon|handler not found/i.test(j.error)
            && !j.unsupportedRetryAt) {
          j.unsupportedRetryAt = now;
          j.readyAt = now;
          j.baleAttempts = 0;
          await this.saveJob(j, true);
          await this.del("bale-down-until").catch(() => {});
          await this.del("bale-outage").catch(() => {});
          this.baleOutageKnown = false;
        }
      }
      const readyJob = this.pickReadyJob(jobs,
        now, (await this.cachedKv("bale-down-until", 0)) > now);
      const floodBlocked = (s.floodUntil || 0) > now || (s.backoffUntil || 0) > now;
      const resyncPending = !!(settings.monitoring
        && settings.monitoringResync);
      const resyncAccountDone = !resyncPending
        || !!settings.monitoringResync.accountDone;
      const monitorDue = settings.monitoring && resyncAccountDone
        && !floodBlocked &&
        now >= this.nextMonitorAt(settings, channels, s);
      const readDue = Object.values(readPending)
        .some((v) => (v.readyAt || 0) <= now);
      const readOverdue = Object.values(readPending)
        .some((v) => (v.readyAt || 0) <= now - 30_000);
      // Parallel lanes: monitoring and job lanes run concurrently
      // (network waits overlap; heavy CPU zip stays sequential on
      // the single JS thread). Relay lane + Bale poll already run
      // as promises above. Per-channel order: blockedByEarlier +
      // accept lock.
      let monitorStep = null;
      if (resyncPending && !floodBlocked
          && (settings.monitoringResync.nextAt || 0) <= now
          && (!resyncAccountDone || !monitorDue)) {
        monitorStep = () => this.monitoringResyncStep();
      } else if (s.slicePending && settings.monitoring && resyncAccountDone
          && !floodBlocked) monitorStep = () => this.monitor();
      else if (settings.monitoring && resyncAccountDone
          && await this.cachedKv("pending-channel-diff", [])
        .then((p) => p.length && (p[0].readyAt || 0) <= now)) {
        monitorStep = async () => {
          try { await this.channelDifferenceStep(); }
          catch (err) {
            console.error("channel diff recovery failed",
              String(err && err.message || err));
            const pending = await this.cachedKv("pending-channel-diff", []);
            if (pending.length) {
              pending[0].readyAt = Date.now() + 60_000;
              await this.put("pending-channel-diff", pending);
            }
          }
        };
      } else if (monitorDue) monitorStep = () => this.monitor();
      else if (await this.cachedKv("channels-refresh", null)) {
        monitorStep = () => this.channelRefreshStep();
      } else if (settings.monitoring && resyncAccountDone
          && await this.cachedKv("pending-history-recovery", [])
        .then((p) => p.length && (p[0].readyAt || 0) <= now)) {
        monitorStep = () => this.historyRecoveryStep().catch((err) =>
          console.error("history recovery failed", String(err && err.message || err)));
      }
      this.lastTickRanJob = !!readyJob;
      // Continue the file-job loop inside THIS tick until the next
      // monitor check is due, instead of ending the tick after one
      // ~9s burst and re-waking via a 100ms alarm with full tick
      // overhead (poll/relay/settings/job selection) each time.
      // Each iteration re-picks from the fresh queue, so per-channel
      // order, small-job priority, Bale-outage and quota gates are
      // re-evaluated exactly as a fresh tick would. A new step only
      // starts while >1.5s remains before the monitor deadline, so
      // the 10s check cadence is preserved; the alarm chain in
      // finally still bounds recovery if this invocation dies.
      const jobDeadline = settings.monitoring
        ? Math.max(now + 1_000,
            (monitorDue ? now + MONITOR_FAST_MS
              : this.nextMonitorAt(settings, channels, s)) - 250)
        : now + 30_000;
      const jobStep = async () => {
        let job = readyJob;
        for (;;) {
          if (job) {
            this.lastTickRanJob = true;
            await this.processJobStep(job);
          } else if (await this.processFanoutMem().catch((err) => {
            console.error("fanout failed", String((err && err.message) || err));
            return false;
          })) {
            // fan-out wave ran; loop to re-pick
          } else {
            if (readDue) {
              await this.processReadMarks().catch((err) =>
                console.error("read marks failed", String((err && err.message) || err)));
            }
            return;
          }
          if (Date.now() >= jobDeadline - 1_500) return;
          const freshJobs = await this.listJobs();
          const freshBaleDown = (await this.cachedKv("bale-down-until", 0))
            > Date.now();
          job = this.pickReadyJob(freshJobs, Date.now(), freshBaleDown);
          if (!job && !this.fanoutQueue.length) return;
        }
      };
      const lanesStartedAt = Date.now();
      await Promise.all([
        relayPromise, balePollPromise,
        monitorStep ? monitorStep().catch((err) =>
          console.error("monitor lane failed", String((err && err.message) || err)))
          : Promise.resolve(),
        jobStep().catch((err) =>
          console.error("job lane failed", String((err && err.message) || err))),
        (readDue && readOverdue && readyJob)
          ? this.processReadMarks().catch((err) =>
              console.error("read marks failed", String((err && err.message) || err)))
          : Promise.resolve(),
      ]);
      this.lastTickLanesMs = Date.now() - lanesStartedAt;
    } catch (err) {
      console.error("tick failed", String((err && err.message) || err));
    } finally {
      // Close the monitor WebSocket before going idle: an open
      // outbound socket blocks DO hibernation and bills duration
      // for every idle second until the next check. All monitor-conn
      // users (monitor/sweep/saved/read-marks/resync) run inside this
      // tick, so closing here cannot cut an in-flight RPC. The next
      // check reopens it (~0.3-0.5s inside that tick).
      if (this.monitorConn) this.dropMonitorConnection(this.monitorConn);
      await this.persistQuotaCounter().catch(() => {});
      await this.flushBatchedState().catch(() => {});
      // The alarm chain must self-heal: always reschedule, even if the
      // step above threw, or monitoring would stall until the cron.
      try {
        const [settings, channels, mt, after, pendingDiff, pendingHist, readPending, refresh] =
          await Promise.all([
            this.settings(), this.channels(), this.mt(), this.listJobs(),
            this.cachedKv("pending-channel-diff", []),
            this.cachedKv("pending-history-recovery", []),
            this.readPending(),
            this.cachedKv("channels-refresh", null)]);
        const now = Date.now();
        let delay;
        const floodBlocked = (mt.floodUntil || 0) > now || (mt.backoffUntil || 0) > now;
        const resyncPending = !!(settings.monitoring
          && settings.monitoringResync);
        if (refresh) delay = 100;
        else if (resyncPending && !floodBlocked) delay = 100;
        else if (mt.slicePending && settings.monitoring
            && (!resyncPending || settings.monitoringResync.accountDone)
            && !floodBlocked) delay = 1000;
        else if (settings.monitoring
            && (!resyncPending || settings.monitoringResync.accountDone)
            && ((pendingDiff.length && (pendingDiff[0].readyAt || 0) <= now)
          || (pendingHist.length && (pendingHist[0].readyAt || 0) <= now))) delay = 1000;
        else {
          const monitorDelay = settings.monitoring
            ? Math.max(1000, this.nextMonitorAt(settings, channels, mt) - now)
            : MONITOR_SLOW_MS;
          const resyncDelay = resyncPending
            ? Math.max(1000, (settings.monitoringResync.nextAt || 0) - now)
            : Infinity;
          let jobDelay = Infinity;
          if (after.length) {
            const soonest = Math.min(...after.map((j) => j.readyAt || 0));
            // 100ms re-wake only when a job actually ran this tick
            // (burst continuation). A ready-but-blocked job (Bale
            // outage, quota rescue, per-channel order) must not spin
            // the alarm every 100ms billing duration; 2s is plenty,
            // and the 10s monitor wake bounds it anyway.
            jobDelay = Math.max(
              this.lastTickRanJob ? JOB_ALARM_MS : 2_000, soonest - now);
          }
          const readTimes = Object.values(readPending).map((v) => v.readyAt || 0);
          const readDelay = readTimes.length
            ? Math.max(1000, Math.min(...readTimes) - now) : Infinity;
          // Saved-only mode (channel monitoring off, saved on) still
          // wakes for the ~10s saved check.
          const savedDelay = settings.savedMonitoring && !settings.monitoring
            ? Math.max(1000, (this.savedCheckMem || settings.savedCheckAt || 0)
                + 10_000 - now)
            : Infinity;
          // Idle wake-up: 10s only while something is active
          // (monitoring/saved/jobs); fully idle wakes every 55s.
          const active = settings.monitoring || settings.savedMonitoring
            || after.length || this.fanoutQueue.length;
          const fanoutDelay = this.fanoutQueue.length
            ? Math.max(JOB_ALARM_MS,
              Math.min(...this.fanoutQueue.map((j) => j.readyAt || 0)) - now)
            : Infinity;
          // Relay album grouping window: wake at readyAt to flush
          // instead of sleeping inside the webhook invocation.
          const albumTimes = [...this.relayAlbumReady.values()];
          const albumDelay = albumTimes.length
            ? Math.max(50, Math.min(...albumTimes) + 50 - now)
            : Infinity;
          delay = Math.min(monitorDelay, resyncDelay, jobDelay, readDelay,
            savedDelay, fanoutDelay, albumDelay,
            active ? 10_000 : MONITOR_SLOW_MS);
        }
        // Download-pool sockets also block hibernation: with the
        // 10s monitor wake the old >15s rule never fired, so a pool
        // left over from a finished transfer billed idle duration
        // indefinitely. Close it unless a download/stream job is
        // ready to run immediately (prefetch/fan-out in flight is
        // guarded inside the helper).
        this.closeDownloadPoolIfIdle(after, now);
        this.lastTickMs = Date.now() - tickStartedAt;
        this.lastAlarmDelayMs = delay;
        await this.alarmAt(now + delay);
      } catch (err) {
        console.error("alarm reschedule failed", String((err && err.message) || err));
        await this.alarmAt(Date.now() + MONITOR_SLOW_MS).catch(() => {});
      }
      this.busy = false;
    }
  }
  // Cron is only a backup for the alarm chain: skip the full tick
  // when an alarm is already scheduled in the future (chain healthy)
  // or a tick is running. Run only when no alarm exists or it is
  // overdue by >30s, i.e. the chain is genuinely behind/dead.
  async cronTick() {
    if (this.busy) return { ok: true, skipped: "busy" };
    const alarm = await this.ctx.storage.getAlarm();
    const now = Date.now();
    if (alarm !== null && alarm > now - 30_000) {
      return { ok: true, skipped: "alarm-healthy", alarmAt: alarm };
    }
    await this.tick();
    return { ok: true, skipped: null, alarmAt: alarm };
  }
  async alarm() {
    this.nextAlarmAt = 0;
    this.bumpMetric("doRequests"); this.bumpMetric("doAlarms");
    this.awakeEnter();
    try { await this.tick(); }
    finally { this.awakeExit(); }
  }

  // ---------- Bale settings UI (admin only) ----------
  mainMenu(settings, channels, routes = []) {
    const locked = channels.filter((c) => c.locked).length;
    const activeRoutes = routes.filter((r) => r.enabled).length;
    return {
      text: `🤖 <b>رله تلگرام ← بله</b>\n\n` +
        `مانیتورینگ: ${settings.monitoring ? "🟢 روشن" : "🔴 خاموش"}\n` +
        `کانال‌های قفل‌شده: ${locked} از ${channels.length}\n` +
        `رله گروه‌ها: ${activeRoutes} مسیر روشن از ${routes.length}` +
        `${this.tgBotConfigured() ? "" : " (ربات تلگرام هنوز ست نشده)"}\n\n` +
        `از دکمه‌های زیر تنظیمات را انجام بده.`,
      markup: { inline_keyboard: [
        [{ text: "📋 لیست کانال‌ها", callback_data: "ch:0" }],
        [{ text: `🔒 کانال‌های قفل‌شده (${locked})`, callback_data: "lk:0" }],
        [{ text: `🔗 رله گروه‌ها (${routes.length})`, callback_data: "gr" }],
        [{ text: "👥 گیرنده‌های پست کانال‌ها", callback_data: "rc" }],
        [{ text: "✏️ قالب پیام", callback_data: "tpl" },
         { text: "➕ افزودن کانال/گروه", callback_data: "addch" }],
        [{ text: settings.deferMedia ? "🔘 ارسال با دکمه: روشن" : "🔘 ارسال با دکمه: خاموش",
           callback_data: "defer" },
         { text: settings.savedMonitoring ? "💾 پیام‌های ذخیره‌شده: روشن" : "💾 پیام‌های ذخیره‌شده: خاموش",
           callback_data: "savedmon" }],
        [{ text: settings.monitoring ? "⏸ توقف مانیتورینگ" : "▶️ شروع مانیتورینگ", callback_data: "mon" },
         { text: "📊 وضعیت", callback_data: "st" }],
        [{ text: "🗜 پسوندهای فشرده‌سازی", callback_data: "zx" },
         { text: settings.logsEnabled === false ? "🧾 لاگ‌ها: خاموش" : "🧾 لاگ‌ها: روشن",
           callback_data: "logs" }],
        [{ text: "🔄 به‌روزرسانی لیست کانال‌ها", callback_data: "refresh" }],
        [{ text: "❓ راهنما", callback_data: "help" }],
      ]},
    };
  }
  routesView(routes) {
    const rows = routes.map((r, i) => [
      { text: `${r.enabled ? "🟢" : "🔴"} ${trunc(r.tgTitle || r.tg, 18)} ←→ ${trunc(r.baleTitle || r.bale, 18)}`,
        callback_data: `gr:t:${i}` },
      { text: "🗑", callback_data: `gr:d:${i}` },
    ]);
    rows.push([{ text: "➕ افزودن مسیر", callback_data: "gr:add" }]);
    rows.push([{ text: "🏠 منوی اصلی", callback_data: "m" }]);
    const lines = routes.length
      ? routes.map((r) => `• ${esc(routeLabel(r))}`).join("\n")
      : "هنوز مسیری ساخته نشده.";
    return {
      text: `🔗 <b>رله گروه‌ها</b>\n\n${lines}\n\n` +
        `ربات تلگرام: ${this.tgBotConfigured() ? "🟢 ست شده" : "🔴 هنوز ست نشده"}\n` +
        `برای ساخت مسیر «افزودن مسیر» را بزن؛ شناسه هر گروه را با دستور /id داخل همان گروه بگیر.\n` +
        `داخل گروه بله هم می‌توانی بفرستی: /link شناسه‌گروه‌تلگرام`,
      markup: { inline_keyboard: rows },
    };
  }
  recipientsView(recipients) {
    const rows = recipients.map((r, i) => [
      { text: `${r.enabled === false ? "🔴" : "🟢"} ${trunc(r.title || r.id, 26)}`,
        callback_data: `rc:t:${i}` },
      { text: "🗑", callback_data: `rc:d:${i}` },
    ]);
    rows.push([{ text: "➕ افزودن گیرنده", callback_data: "rc:add" }]);
    rows.push([{ text: "📺 کانال‌های ارسالی به گیرنده‌ها", callback_data: "rcch:0" }]);
    rows.push([{ text: "🏠 منوی اصلی", callback_data: "m" }]);
    const lines = recipients.length
      ? recipients.map((r) =>
        `• ${r.enabled === false ? "🔴 خاموش" : "🟢 روشن"} ${esc(r.title || "")} (${esc(r.id)})`).join("\n")
      : "گیرنده اضافه‌ای نیست؛ پست‌ها فقط برای خودت می‌آید.";
    return {
      text: `👥 <b>گیرنده‌های پست کانال‌ها</b>\n\n` +
        `گیرنده اصلی: خودت (${esc(this.adminId())}) — همیشه روشن و حذف‌نشدنی.\n\n${lines}\n\n` +
        `پست هر کانال قفل‌شده برای گیرنده‌های روشن هم کپی می‌شود (بدون آپلود دوباره فایل)، ` +
        `مگر کانالی که در «کانال‌های ارسالی به گیرنده‌ها» خاموشش کرده باشی؛ آن فقط برای خودت می‌آید. ` +
        `گیرنده به تنظیمات دسترسی ندارد و محتوای لینک دستی و لینک مستقیم فقط برای خودت می‌آید؛ ` +
        `فقط /id و /start ساده برایش کار می‌کند. ` +
        `گیرنده می‌تواند کاربر، گروه یا کانال بله باشد؛ ربات باید به آن چت دسترسی داشته باشد ` +
        `(برای گروه/کانال، ربات را عضو/ادمین کن). شناسه هر چت را با /id داخل همان چت بگیر.`,
      markup: { inline_keyboard: rows },
    };
  }
  recipientsChannelsView(channels, page = 0) {
    const list = channels.filter((c) => c.locked)
      .sort((x, y) => String(x.title).localeCompare(String(y.title)));
    const pages = Math.max(1, Math.ceil(list.length / PAGE));
    page = Math.min(Math.max(0, page), pages - 1);
    const rows = list.slice(page * PAGE, page * PAGE + PAGE).map((c) => [
      { text: `${c.shareToOthers === false ? "🚫" : "🟢"} ${trunc(c.title, 32)}`,
        callback_data: `sh:${c.id}:${page}` },
    ]);
    const nav = [];
    if (page > 0) nav.push({ text: "⬅️ قبلی", callback_data: `rcch:${page - 1}` });
    nav.push({ text: `${page + 1}/${pages}`, callback_data: "noop" });
    if (page < pages - 1) nav.push({ text: "بعدی ➡️", callback_data: `rcch:${page + 1}` });
    rows.push(nav);
    rows.push([{ text: "⬅️ برگشت به گیرنده‌ها", callback_data: "rc" }]);
    rows.push([{ text: "🏠 منوی اصلی", callback_data: "m" }]);
    const off = list.filter((c) => c.shareToOthers === false).length;
    return {
      text: `📺 <b>کانال‌های ارسالی به گیرنده‌ها</b> (${list.length} کانال قفل‌شده)\n\n` +
        `روی هر کانال بزن تا ارسال پستش به گیرنده‌ها روشن/خاموش شود. ` +
        `🟢 یعنی پست برای گیرنده‌ها هم می‌رود؛ 🚫 یعنی فقط برای خودت می‌آید.` +
        (off ? `\nالان ${off} کانال فقط برای خودت می‌آید.` : "") +
        (list.length ? "" : "\n\nهنوز کانال قفل‌شده‌ای نیست."),
      markup: { inline_keyboard: rows },
    };
  }
  templateView(tpl) {
    const preview = renderTemplate(tpl.header, {
      title: "کانال نمونه", username: "sample",
      link: "https://t.me/sample/123", id: "1234567890",
    });
    const fwdPreview = renderTemplate(tpl.forward, {
      title: "کانال نمونه", username: "sample",
      link: "https://t.me/sample/123", id: "1234567890",
    });
    return {
      text: `✏️ <b>قالب پیام</b>\n\n` +
        `سربرگ پست کانال:\n<code>${esc(tpl.header)}</code>\n` +
        `پیش‌نمایش: ${esc(preview)}\n\n` +
        `سربرگ فوروارد در رله گروه:\n<code>${esc(tpl.forward)}</code>\n` +
        `پیش‌نمایش: ${esc(fwdPreview)}\n\n` +
        `پیشوند کپشن: ${tpl.captionPrefix ? `<code>${esc(tpl.captionPrefix)}</code>` : "—"}\n` +
        `نام فرستنده در رله: ${tpl.showSender ? "🟢 نمایش" : "🔴 پنهان"}\n\n` +
        `جای‌نگهدارها: {title} نام کانال، {username} یوزرنیم با @، ` +
        `{link} لینک پست، {id} شناسه کانال.`,
      markup: { inline_keyboard: [
        [{ text: "✏️ سربرگ پست کانال", callback_data: "tpl:header" }],
        [{ text: "✏️ سربرگ فوروارد رله", callback_data: "tpl:forward" }],
        [{ text: "✏️ پیشوند کپشن", callback_data: "tpl:prefix" }],
        [{ text: tpl.showSender ? "👤 نام فرستنده: نمایش" : "👤 نام فرستنده: پنهان",
          callback_data: "tpl:sender" }],
        [{ text: "♻️ برگشت به پیش‌فرض", callback_data: "tpl:reset" }],
        [{ text: "🏠 منوی اصلی", callback_data: "m" }],
      ]},
    };
  }
  compressExtView(settings) {
    const exts = compressExts(settings);
    const rows = [];
    for (let i = 0; i < exts.length; i += 3) {
      rows.push(exts.slice(i, i + 3).map((ext, j) => ({
        text: `🗑 .${ext}`, callback_data: `zx:d:${i + j}`,
      })));
    }
    rows.push([{ text: "➕ افزودن پسوند", callback_data: "zx:add" }]);
    rows.push([{ text: "♻️ برگشت به پیش‌فرض (.apk)", callback_data: "zx:reset" }]);
    rows.push([{ text: "🏠 منوی اصلی", callback_data: "m" }]);
    return {
      text: `🗜 <b>پسوندهای فشرده‌سازی</b>\n\n` +
        `فایل‌هایی با این پسوندها همیشه به‌صورت زیپ رمزدار به بله می‌آیند ` +
        `(🔐 رمز زیپ: 1234)، حتی اگر زیپ کانال خاموش باشد؛ ` +
        `فایل چندبخشی هم زیپ چنددیسکی .z01 و… + زیپ کوچک نهایی می‌شود.\n\n` +
        (exts.length
          ? `پسوندهای فعلی (${exts.length}):\n${exts.map((e) => `• <code>.${esc(e)}</code>`).join("\n")}\n\nبرای حذف، روی پسوند بزن.`
          : "هیچ پسوندی تنظیم نشده؛ هیچ فایلی فقط به‌خاطر پسوندش زیپ نمی‌شود."),
      markup: { inline_keyboard: rows },
    };
  }
  channelList(channels, page, onlyLocked) {
    // Alphabetical so a channel is findable across pages (registry order
    // is dialog order from login time, effectively random to the eye).
    const list = (onlyLocked ? channels.filter((c) => c.locked) : [...channels])
      .sort((a, b) => String(a.title).localeCompare(String(b.title)));
    const pages = Math.max(1, Math.ceil(list.length / PAGE));
    page = Math.min(Math.max(0, page), pages - 1);
    const rows = list.slice(page * PAGE, page * PAGE + PAGE).map((c) => [
      { text: `${c.locked ? "🔒" : "🔓"} ${trunc(c.title, 34)}${c.shareToOthers === false ? " 🚫👥" : ""}`,
        callback_data: `t:${c.id}:${page}:${onlyLocked ? 1 : 0}` },
      { text: "⚙️", callback_data: `s:${c.id}:${page}:${onlyLocked ? 1 : 0}` },
    ]);
    const nav = [];
    if (page > 0) nav.push({ text: "⬅️ قبلی", callback_data: `${onlyLocked ? "lk" : "ch"}:${page - 1}` });
    nav.push({ text: `${page + 1}/${pages}`, callback_data: "noop" });
    if (page < pages - 1) nav.push({ text: "بعدی ➡️", callback_data: `${onlyLocked ? "lk" : "ch"}:${page + 1}` });
    rows.push(nav);
    rows.push([{ text: "🔄 به‌روزرسانی لیست کانال‌ها", callback_data: "refresh" }]);
    rows.push([{ text: "🏠 منوی اصلی", callback_data: "m" }]);
    return {
      text: onlyLocked
        ? `🔒 <b>کانال‌های قفل‌شده</b> (${list.length})\nبرای بازکردن قفل روی اسم کانال بزن.`
        : `📋 <b>کانال‌ها</b> (${list.length})\nبرای قفل‌کردن روی اسم کانال بزن؛ پست‌های جدید کانال قفل‌شده به همین ربات می‌آید.\nبرای پیدا کردن کانال، اسمش را همین‌جا بفرست تا جستجو کنم.`,
      markup: { inline_keyboard: rows },
    };
  }
  channelSearch(channels, query) {
    const q = String(query || "").trim().toLowerCase();
    const hits = channels.filter((c) => q
      && (String(c.title).toLowerCase().includes(q)
        || String(c.username || "").toLowerCase().includes(q)
        || String(c.id) === q.replace(/^-100/, "")))
      .sort((a, b) => String(a.title).localeCompare(String(b.title)))
      .slice(0, 16);
    const rows = hits.map((c) => [
      { text: `${c.locked ? "🔒" : "🔓"} ${trunc(c.title, 34)}`,
        callback_data: `t:${c.id}:0:0` },
      { text: "⚙️", callback_data: `s:${c.id}:0:0` },
    ]);
    rows.push([{ text: "🔄 به‌روزرسانی لیست کانال‌ها", callback_data: "refresh" }]);
    rows.push([{ text: "🏠 منوی اصلی", callback_data: "m" }]);
    return {
      text: hits.length
        ? `🔎 <b>نتیجه جستجو</b> (${hits.length})\nبرای قفل‌کردن روی اسم کانال بزن.`
        : `🔎 کانالی با «${esc(trunc(query, 40))}» پیدا نشد.\nاگر تازه عضوش شدی، «به‌روزرسانی لیست کانال‌ها» را بزن.`,
      markup: { inline_keyboard: rows },
    };
  }
  channelSettings(c, page, onlyLocked) {
    const cap = c.capMB || DEFAULT_CAP_MB;
    return {
      text: `⚙️ <b>${esc(c.title)}</b>\n` +
        (c.username ? `@${esc(c.username)}\n` : "") +
        `\nوضعیت: ${c.locked ? "🔒 قفل‌شده" : "🔓 باز"}\n` +
        `زیپ: ${this.zipEnabled(c) ? "🟢 روشن" : "🔴 خاموش"}\n` +
        `سقف حجم هر پست: ${capLabel(cap)}`,
      markup: { inline_keyboard: [
        [{ text: c.locked ? "🔓 بازکردن قفل" : "🔒 قفل‌کردن", callback_data: `t:${c.id}:${page}:${onlyLocked}:s` }],
        [{ text: this.zipEnabled(c) ? "📦 زیپ: روشن" : "📦 زیپ: خاموش", callback_data: `z:${c.id}:${page}:${onlyLocked}` }],
        CAP_CHOICES.slice(0, 4).map((v) => ({
          text: v === cap ? `✅ ${capLabel(v)}` : capLabel(v),
          callback_data: `c:${c.id}:${v}:${page}:${onlyLocked}`,
        })),
        CAP_CHOICES.slice(4).map((v) => ({
          text: v === cap ? `✅ ${capLabel(v)}` : capLabel(v),
          callback_data: `c:${c.id}:${v}:${page}:${onlyLocked}`,
        })),
        [{ text: "⬅️ برگشت به لیست", callback_data: `${onlyLocked ? "lk" : "ch"}:${page}` }],
      ]},
    };
  }
  async statusText(exact = false) {
    const [settings, channels, s, jobs, lastDelivery, lastJobError] = await Promise.all([
      this.settings(), this.channels(), this.mt(), this.listJobs(),
      this.get("last-delivery", null), this.get("last-job-error", null)]);
    const locked = channels.filter((c) => c.locked).length;
    const exactData = exact ? await this.cfExactLimits() : null;
    const limits = await this.limitsStatus(exactData);
    const faPct = (e) => `${e.percent.toLocaleString("fa-IR")}٪`;
    const faNum = (n) => Math.round(n).toLocaleString("fa-IR");
    const limitLines =
      `📈 <b>سهمیه‌های امروز</b> (${exactData ? "عدد دقیق کلودفلر" : "برآورد داخلی"})\n` +
      `درخواست ورکر: ${faNum(limits.workerRequests.used)} از ۱۰۰٬۰۰۰ (${faPct(limits.workerRequests)})\n` +
      `درخواست دیتابیس: ${faNum(limits.doRequests.used)} از ۱۰۰٬۰۰۰ (${faPct(limits.doRequests)})\n` +
      `زمان اجرای دیتابیس: ${faNum(limits.doDurationGbS.used)} از ۱۳٬۰۰۰ گیگابایت‌ثانیه (${faPct(limits.doDurationGbS)})\n` +
      `نوشتن دیتابیس: ${faNum(limits.rowsWritten.used)} از ۱۰۰٬۰۰۰ (${faPct(limits.rowsWritten)})\n` +
      `خواندن دیتابیس: ${faNum(limits.rowsRead.used)} از ۵٬۰۰۰٬۰۰۰ (${faPct(limits.rowsRead)})\n` +
      `حجم دیتابیس: ${(limits.storedBytes.used / 1048576).toLocaleString("fa-IR", { maximumFractionDigits: 1 })} از ۵٬۱۲۰ مگابایت (${faPct(limits.storedBytes)})\n` +
      `رویدادهای لاگ (برآورد): ${faNum(limits.observabilityEvents.used)} از ۲۰۰٬۰۰۰ (${faPct(limits.observabilityEvents)})\n` +
      `ریست سهمیه‌ها: ۰۳:۳۰ بامداد\n`;
    return `📊 <b>وضعیت</b>\n\n` +
      `مانیتورینگ: ${settings.monitoring ? "🟢 روشن" : "🔴 خاموش"}` +
      `${settings.monitoringResync ? " (در حال همگام‌سازی شروع؛ پست‌های مدت خاموشی رد می‌شوند)" : ""}\n` +
      `کانال قفل‌شده: ${locked} از ${channels.length}\n` +
      `فاصله بررسی: ${settings.monitoring && locked ? "هر ۱۰ ثانیه" : "هر ۵۵ ثانیه"}\n` +
      `آخرین بررسی: ${s.lastCheck ? new Date(s.lastCheck).toLocaleString("fa-IR", { timeZone: "Asia/Tehran" }) : "—"}\n` +
      `آخرین بررسی موفق: ${s.lastOkAt ? new Date(s.lastOkAt).toLocaleString("fa-IR", { timeZone: "Asia/Tehran" }) : "—"}\n` +
      `صف ارسال: ${jobs.length} پست\n` +
      `لاگ‌ها: ${settings.logsEnabled === false ? "🔴 خاموش" : "🟢 روشن"}\n` + limitLines +
      `رله گروه‌ها: ${(await this.groupRoutes()).filter((r) => r.enabled).length} مسیر روشن` +
      `${this.tgBotConfigured() ? "" : " (ربات تلگرام ست نشده)"}\n` +
      ((await this.get("bale-outage", null))
        ? `⚠️ بله در دسترس نیست؛ پست‌ها در صف می‌مانند و بعد از رفع مشکل ارسال می‌شوند.\n` : "") +
      (lastDelivery
        ? `آخرین تحویل تأییدشده بله: ${esc(lastDelivery.method)} (پیام ${lastDelivery.messageIds.join(",")})\n`
        : "هنوز تحویل تأییدشده‌ای ثبت نشده است.\n") +
      (lastJobError
        ? `آخرین خطای ارسال: ${esc(lastJobError.error)} (تلاش ${lastJobError.attempts})\n` : "") +
      (s.error ? `آخرین خطای مانیتورینگ: ${esc(s.error)}\n` : "خطای مانیتورینگ ثبت نشده است.\n");
  }

  async handleBaleUpdate(update) {
    // Claim BEFORE any reply/side effect: webhook + polling copies of
    // the same update race here and exactly one may proceed.
    if (!(await this.claimUpdate("bale", update.update_id))) {
      console.log("bale update duplicate ignored", update.update_id);
      return { ok: true, ignored: "duplicate" };
    }
    const msg = update.message;
    const cb = update.callback_query;
    const fromId = String((cb && cb.from && cb.from.id) || (msg && msg.from && msg.from.id) || "");
    const record = {
      at: Date.now(), kind: cb ? "callback" : msg ? "message" : "other",
      fromAdmin: await this.isBaleAdmin(fromId),
      command: msg && typeof msg.text === "string"
        ? msg.text.trim().split(/\s+/)[0].slice(0, 32) : null,
      msgDate: (msg && msg.date) || null, outcome: "received",
    };
    const finish = async (outcome, error) => {
      record.outcome = outcome;
      if (error) record.error = String(error).slice(0, 160);
      this.lastBaleUpdateMem = record;
      console.log("bale update", record.kind, record.command || "",
        "admin", record.fromAdmin, outcome, record.error || "");
    };
    // Non-admins are silent everywhere except /id (open to everyone)
    // and a routed Bale group, whose ordinary messages relay to
    // Telegram. Route commands in a group need owner/group-admin
    // (checked in the inner handler).
    const groupCandidate = !!(msg && isGroupChat(msg.chat) && !cb);
    const idCandidate = !!(msg && !cb && commandOf(msg) === "/id");
    const recipientStart = !!(msg && !cb && !isGroupChat(msg.chat)
      && commandOf(msg) === "/start"
      && await this.isRecipient(fromId));
    if (!record.fromAdmin && !groupCandidate && !idCandidate
        && !recipientStart) {
      await finish("ignored-non-admin"); return;
    }
    // Drop stale queued message updates (e.g. pending from the previous
    // webhook). Callbacks are exempt: cb.message.date is the date of the
    // menu message the button sits on, which is legitimately old.
    const updateDate = (msg && msg.date) || 0;
    if (updateDate && updateDate < Date.now() / 1000 - 900) {
      await finish("ignored-stale"); return;
    }
    try {
      await this.handleBaleUpdateInner(update, msg, cb);
      await finish("handled");
    } catch (err) {
      await finish("error", (err && err.message) || err);
      throw err;
    }
  }

  // One step of a Bale admin flow. Returns true when finished,
  // false when the flow continues (next step already saved), or
  // null when the input does not belong to the flow.
  async handleAdminFlow(flow, trimmed, { routes, send, flowKey }) {
    const isId = /^-?\d+$/.test(trimmed);
    if (flow.step === "await-tg-id" && isId) {
      await this.put(flowKey,
        { step: "await-bale-id", tgId: trimmed });
      await send(
        "حالا شناسه‌ی گروه بله را بفرست.\n(داخل گروه بله دستور /id را بفرست تا شناسه‌اش را بگیری؛ لغو: /cancel)");
      return false;
    }
    if (flow.step === "await-bale-id" && isId) {
      const { routes: next, route } = pairRoute(routes, flow.tgId, trimmed);
      await this.saveGroupRoutes(next);
      const view = this.routesView(next);
      await send(
        `✅ مسیر ساخته شد و روشن است.\n${esc(routeLabel(route))}\n\n${view.text}`,
        view.markup);
      return true;
    }
    if (flow.step === "await-recipient-id" && isId) {
      if (trimmed === this.adminId()) {
        await send("خودت گیرنده اصلی هستی و همیشه روشن است؛ شناسه دیگری بفرست یا /cancel.");
        return false;
      }
      const recipients = await this.recipients();
      if (recipients.some((r) => String(r.id) === trimmed)) {
        const view = this.recipientsView(recipients);
        await send(`این گیرنده از قبل هست.\n\n${view.text}`, view.markup);
        return true;
      }
      let title = null;
      try {
        const chat = await this.bale("getChat", { chat_id: trimmed });
        title = (chat && (chat.title
          || [chat.first_name, chat.last_name].filter(Boolean).join(" ")
          || chat.username)) || null;
      } catch { /* title is display-only; delivery will surface errors */ }
      recipients.push({ id: trimmed, enabled: true, title });
      await this.saveRecipients(recipients);
      const view = this.recipientsView(recipients);
      await send(`✅ گیرنده اضافه شد: ${esc(title || trimmed)} (${esc(trimmed)})\n\n${view.text}`,
        view.markup);
      return true;
    }
    if (flow.step === "await-add-channel") {
      await send("⏳ در حال افزودن کانال/گروه…");
      const r = await this.addChannelByInput(trimmed);
      await send(r.ok
        ? `✅ «${esc(r.title)}» اضافه و قفل شد.`
        : `⚠️ ${esc(r.error)}`);
      return true;
    }
    if (flow.step === "await-compress-ext") {
      const ext = normalizeCompressExt(trimmed);
      if (!ext) {
        await send("⚠️ پسوند معتبر نیست. فقط پسوند را بفرست، مثل <code>apk</code> یا <code>.ovpn</code> (لغو: /cancel)");
        return false;
      }
      const settings = await this.settings();
      const exts = compressExts(settings);
      if (exts.includes(ext)) {
        const view = this.compressExtView(settings);
        await send(`پسوند <code>.${esc(ext)}</code> از قبل هست.\n\n${view.text}`, view.markup);
        return true;
      }
      if (exts.length >= MAX_COMPRESS_EXTS) {
        await send(`⚠️ حداکثر ${MAX_COMPRESS_EXTS} پسوند می‌شود تنظیم کرد؛ اول یکی را حذف کن.`);
        return false;
      }
      settings.compressExts = [...exts, ext];
      await this.saveSettings(settings, true);
      const view = this.compressExtView(settings);
      await send(`✅ پسوند <code>.${esc(ext)}</code> اضافه شد؛ فایل‌های .${esc(ext)} از این به بعد زیپ رمزدار می‌آیند.\n\n${view.text}`, view.markup);
      return true;
    }
    if (flow.step === "await-template") {
      const tpl = await this.templateSettings();
      const value = trimmed === "-" ? "" : trimmed.slice(0, 300);
      if (flow.field === "header") tpl.header = value || DEFAULT_HEADER_TEMPLATE;
      else if (flow.field === "forward") tpl.forward = value || DEFAULT_FORWARD_TEMPLATE;
      else if (flow.field === "captionPrefix") tpl.captionPrefix = value;
      await this.saveTemplateSettings(tpl);
      const view = this.templateView(tpl);
      await send(`✅ قالب ذخیره شد.\n\n${view.text}`, view.markup);
      return true;
    }
    return null;
  }

  async handleBaleUpdateInner(update, msg, cb) {
    const [settings, channels, routes] = await Promise.all([
      this.settings(), this.channels(), this.groupRoutes()]);
    const fromId = String((cb && cb.from && cb.from.id)
      || (msg && msg.from && msg.from.id) || "");
    const fromAdmin = await this.isBaleAdmin(fromId);
    const isOwner = fromId === this.adminId();
    const replyChat = (cb && cb.message && cb.message.chat.id)
      || (msg && msg.chat && msg.chat.id) || this.adminId();
    const send = (text, markup) => this.baleSend(text, markup, replyChat);

    // Bale group: /id for everyone, route commands for owner/group
    // admins, otherwise relay to Telegram.
    if (msg && isGroupChat(msg.chat)) {
      const command = commandOf(msg);
      if (command === "/id") {
        if (!this.idRateLimited("bale", msg.chat.id, fromId || "anon")) {
          await this.handleBaleGroupCommand(command, msg);
        }
        return;
      }
      if (ROUTE_COMMANDS.includes(command)) {
        // Recipients: only /id and /start work, nothing else.
        if (!isOwner && await this.isRecipient(fromId)) return;
        if (await this.isBaleGroupAdmin(msg.chat.id, fromId)) {
          await this.handleBaleGroupCommand(command, msg);
        }
        return;
      }
      if (command || isBotAuthored(msg)) return;
      const route = findRouteByBale(routes, msg.chat.id);
      if (!route || !route.enabled) return;
      if (!route.baleTitle && msg.chat.title) {
        route.baleTitle = msg.chat.title;
        await this.saveGroupRoutes(routes);
      }
      if (msg.media_group_id) await this.bufferRelayAlbum("bale2tg", route, msg);
      else await this.enqueueRelay("bale2tg", route, [msg]);
      return;
    }
    // Private /id is open to everyone (own ids only).
    if (msg && !cb && commandOf(msg) === "/id") {
      if (!this.idRateLimited("bale", msg.chat.id, fromId || "anon")) {
        await this.bale("sendMessage", {
          chat_id: msg.chat.id,
          text: idReplyText("بله", msg.chat, msg.from),
        }).catch(() => {});
      }
      return;
    }
    // Recipient private /start: one simple message, no menu.
    if (!isOwner && msg && !cb && commandOf(msg) === "/start"
        && await this.isRecipient(fromId)) {
      await this.bale("sendMessage", {
        chat_id: msg.chat.id,
        text: "سلام 👋 پست کانال‌های تلگرام اینجا برات ارسال می‌شود.",
      }).catch(() => {});
      return;
    }
    if (!fromAdmin) return; // owner only beyond this point

    if (msg && typeof msg.text === "string") {
      // Multi-step flows (route/recipient/template), keyed per admin.
      const flowKey = `admin-flow:${fromId}`;
      const flow = await this.get(flowKey, null);
      const trimmed = msg.text.trim();
      const clearFlow = async () => { await this.del(flowKey); };
      if (flow && trimmed === "/cancel") {
        await clearFlow();
        const menu = this.mainMenu(settings, channels, routes);
        await send(`لغو شد.\n\n${menu.text}`, menu.markup);
        return;
      }
      // Navigation commands always win over a half-finished flow, so
      // /help (categorized sections) can never be swallowed as flow input.
      const navCommand = trimmed.split(/\s+/)[0].split("@")[0];
      if (flow && ["/help", "/start", "/menu"].includes(navCommand)) {
        await clearFlow();
      } else if (flow) {
        const done = await this.handleAdminFlow(flow, trimmed, {
          routes, send, flowKey,
        });
        if (done) { await clearFlow(); return; }
        if (done === false) return; // flow continues (next step saved)
      }
      // Accept "/start", "/start@your_bot" and "/start <args>".
      // Commands are case-insensitive ("/Help", "/Start" work too).
      const text = msg.text.trim().split(/\s+/)[0].split("@")[0].toLowerCase();
      const link = parseTelegramPostLink(msg.text);
      if (link && !text.startsWith("/")) {
        // One manual-link job per source message, claimed before the
        // ⏳ reply so a duplicate delivery cannot even echo replies.
        if (msg.message_id !== undefined && !this.claimOnce(
          `linkmsg:bale:${msg.chat.id}:${msg.message_id}`)) return;
        await send("⏳ در حال انتقال پست تلگرام به بله…");
        const result = await this.fetchPostByLink(link);
        await send(result.ok
          ? `✅ پست «${esc(result.title || "")}» در صف انتقال قرار گرفت${result.count > 1 ? ` (${result.count} پیام آلبوم)` : ""}؛ به‌زودی همین‌جا می‌آید.`
          : `⚠️ ${esc(result.error)}`);
      } else if (text === "/start" || text === "/menu") {
        const menu = this.mainMenu(settings, channels, routes);
        await send(menu.text, menu.markup);
      } else if (text === "/routes") {
        const view = this.routesView(routes);
        await send(view.text, view.markup);
      } else if (text === "/recipients") {
        const view = this.recipientsView(await this.recipients());
        await send(view.text, view.markup);
      } else if (text === "/template") {
        const view = this.templateView(await this.templateSettings());
        await send(view.text, view.markup);
      } else if (text === "/extensions" || text === "/zipext") {
        const view = this.compressExtView(settings);
        await send(view.text, view.markup);
      } else if (text === "/channels") {
        const view = this.channelList(channels, 0, false);
        await send(view.text, view.markup);
      } else if (text === "/status") {
        await send(await this.statusText(true),
          { inline_keyboard: [[{ text: "🏠 منوی اصلی", callback_data: "m" }]] });
      } else if (text === "/recoverparked") {
        const r = await this.recoverParked();
        await send(`🔁 ${r.enqueued} پست متوقف‌شده برای ارسال مجدد در صف قرار گرفت.`);
      } else if (text === "/redeliver") {
        const r = await this.redeliverLatest();
        await send(
          `🔁 آخرین پست کانال‌های قفل‌شده بررسی شد؛ ${r.enqueued} پست برای ارسال مجدد در صف قرار گرفت.`);
      } else if (text === "/help") {
        const view = this.helpView();
        const result = await send(view.text, view.markup);
        await this.recordHelpDelivery(result, view, "/help");
      } else if (text === "/refresh") {
        await this.startChannelRefresh(true);
        await send("🔄 در حال به‌روزرسانی لیست کانال‌ها از تلگرام…");
      } else if (text === "/send") {
        const arg = msg.text.trim().replace(/^\/send(@\S+)?\s*/, "");
        await send("⏳ در حال ارسال به Saved Messages…");
        try {
          const r = await this.sendToSaved(arg, msg.reply_to_message);
          await send(r.ok
            ? "✅ به Saved Messages تلگرام ارسال شد."
            : `⚠️ ${esc(r.error)}`);
        } catch (err) {
          await send(`⚠️ ارسال به Saved Messages ناموفق بود: ${esc(String((err && err.message) || err).slice(0, 140))}`);
        }
      } else if (text === "/addchannel" || text === "/add_channel") {
        const arg = msg.text.trim().replace(/^\/\S+\s*/, "");
        if (!arg) {
          await this.put(flowKey, { step: "await-add-channel" });
          await send("یوزرنیم، لینک t.me یا شناسه کانال/گروه را بفرست (لغو: /cancel)");
        } else {
          await send("⏳ در حال افزودن کانال/گروه…");
          const r = await this.addChannelByInput(arg);
          await send(r.ok
            ? `✅ «${esc(r.title)}» اضافه و قفل شد.`
            : `⚠️ ${esc(r.error)}`);
        }
      } else if (!text.startsWith("/")
          && /^(?:-100\d{6,}|@\w{3,}|(?:https?:\/\/)?(?:t\.me|telegram\.me)\/(?:\+|joinchat\/|c\/|s\/)?[\w+\/-]+)(?:\s+\+(?:zip|nozip|\d{1,4}))*$/i
            .test(msg.text.trim())
          && parseAddChannelInput(msg.text.trim())) {
        // Plain channel reference (@name, -100… id, t.me link, with
        // optional +zip/+cap) means add + auto-join, not search.
        await send("⏳ در حال افزودن کانال/گروه و عضویت…");
        const r = await this.addChannelByInput(msg.text.trim());
        await send(r.ok
          ? `✅ «${esc(r.title)}» اضافه و قفل شد.`
          : `⚠️ ${esc(r.error)}`);
      } else if (!text.startsWith("/")
          && /https?:\/\/[^\s]+/i.test(msg.text)
          && !/(^|\.)t\.me\//i.test(msg.text)
          && !/telegram\.me\//i.test(msg.text)) {
        const url = /https?:\/\/[^\s]+/i.exec(msg.text)[0]
          .replace(/[)\]}>.,;]+$/, "");
        if (msg.message_id !== undefined && !this.claimOnce(
          `linkmsg:bale:${msg.chat.id}:${msg.message_id}`)) return;
        await send("⏳ در حال بررسی لینک مستقیم…");
        const r = await this.handleDirectLink(url);
        if (!r.ok) await send(`⚠️ ${esc(r.error)}`);
      } else if (!text.startsWith("/")) {
        const view = this.channelSearch(channels, msg.text);
        await send(view.text, view.markup);
      } else {
        const menu = this.mainMenu(settings, channels, routes);
        await send(menu.text, menu.markup);
      }
      return;
    }
    if (!cb) return;
    const data = String(cb.data || "");
    const parts = data.split(":");
    let view = null;
    let toast = null;
    const findChannel = (id) => channels.find((c) => String(c.id) === String(id));
    if (parts[0] === "del" && parts[1] && parts[2]) {
      // Admin-only (gated above): delete post from chat + database.
      const r = await this.deleteDeliveredPost(parts[1], parts[2]);
      toast = r.total ? "🗑 پست حذف شد" : "🗑 حذف شد (پیامی در چت پیدا نشد)";
    }
    else if (parts[0] === "dlc" && parts[1]) {
      const job = await this.get(`job:${parts[1]}`, null);
      if (!job || job.stage !== "pending") {
        toast = "این پست دیگر در انتظار دانلود نیست.";
      } else {
        // Cancel: discard + tombstone so monitoring never re-forwards.
        for (const m of job.messages || []) {
          if (/^\d+$/.test(String(job.channelId))) {
            this.markSeen(job.channelId, m.id);
          }
        }
        await this.deleteJob(job);
        toast = "❌ لغو شد؛ دانلود نمی‌شود";
        view = {
          text: `${esc(job.summaryText || "پست")}\n\n❌ لغو شد؛ دانلود و ارسال نمی‌شود.`,
          markup: { inline_keyboard: [] },
        };
      }
    }
    else if (parts[0] === "dl" && parts[1]) {
      const job = await this.get(`job:${parts[1]}`, null);
      if (!job || job.stage !== "pending") {
        toast = "این پست دیگر در انتظار دانلود نیست (شاید منقضی شده).";
      } else if (isPendingApprovalExpired(job)) {
        await this.expirePendingApproval(job);
        toast = "مهلت ۲۴ ساعته تأیید این پست تمام شده و حذف شد.";
      } else if (isLegacyPackagingJob(job)) {
        await this.deleteJob(job);
        toast = "این پست قدیمی است و دیگر قابل دانلود نیست.";
        view = {
          text: `${esc(job.summaryText || "پست")}\n\n❌ پست قدیمی حذف شد.`,
          markup: { inline_keyboard: [] },
        };
      } else if (!this.claimOnce(
          `dlclick:${job.id}:${Math.floor(Date.now() / 10_000)}`)) {
        toast = "در حال دانلود است…";
      } else {
        job.pendingClicked = true;
        job.quotaPending = false;
        delete job.pendingApproval;
        delete job.pendingCreatedAt;
        delete job.pendingExpiresAt;
        if (job.mode === "zip" && job.files
            && job.files.every((f) => f.location || f.cached
              || (job.directLink && f.size))) job.zipStream = true;
        const streamable = job.files && job.files.length
          && !isSmallDocAlbumJob(job)
          && (["direct", "sticker"].includes(job.mode)
            || (job.mode === "zip" && job.zipStream))
          && job.files.every((f) => f.location || f.cached
            || (job.directLink && f.size));
        job.stage = !(job.files && job.files.length) ? "upload"
          : streamable ? "stream" : "download";
        job.readyAt = Date.now();
        await this.saveJob(job);
        await this.alarmAt(Date.now() + 100).catch(() => {});
        toast = "⏳ دانلود شروع شد";
        view = {
          text: `${esc(job.summaryText || "پست")}\n\n⏳ در حال دانلود و ارسال…`,
          markup: { inline_keyboard: [] },
        };
      }
    }
    else if (data === "defer") {
      const st = await this.settings();
      st.deferMedia = !st.deferMedia;
      await this.saveSettings(st);
      settings.deferMedia = st.deferMedia;
      toast = st.deferMedia
        ? "ارسال با دکمه روشن شد" : "ارسال با دکمه خاموش شد؛ رسانه فوری می‌آید";
      view = this.mainMenu(settings, channels, routes);
    }
    else if (data === "savedmon") {
      const st = await this.settings();
      st.savedMonitoring = !st.savedMonitoring;
      if (st.savedMonitoring) {
        st.savedBaselineAt = Date.now();
        st.savedCheckAt = 0; // baseline check right away, no backlog
      }
      await this.saveSettings(st);
      settings.savedMonitoring = st.savedMonitoring;
      toast = st.savedMonitoring
        ? "پیام‌های ذخیره‌شده روشن شد" : "پیام‌های ذخیره‌شده خاموش شد";
      view = this.mainMenu(settings, channels, routes);
      await this.alarmAt(Date.now() + 100).catch(() => {});
    }
    else if (data === "addch") {
      await this.put(`admin-flow:${fromId}`,
        { step: "await-add-channel" });
      view = {
        text: "➕ <b>افزودن کانال/گروه</b>\n\n" +
          "یوزرنیم، لینک t.me یا شناسه عددی را بفرست؛ حساب خودکار عضو می‌شود و قفل‌شده به لیست اضافه می‌شود.\n" +
          "نمونه: <code>@channel</code> یا <code>https://t.me/channel +zip +100</code>\n" +
          "(+zip یعنی زیپ روشن، +100 یعنی سقف 100MB؛ لغو: /cancel)",
        markup: { inline_keyboard: [[{ text: "🏠 منوی اصلی", callback_data: "m" }]] },
      };
    }
    else if (data === "gr") view = this.routesView(routes);
    else if (data === "gr:add") {
      await this.put(`admin-flow:${fromId}`, { step: "await-tg-id" });
      view = {
        text: "➕ <b>افزودن مسیر رله</b>\n\nشناسه‌ی گروه تلگرام را بفرست.\n" +
          "(ربات تلگرام را به گروه اضافه کن و داخل گروه /id بفرست تا شناسه‌اش را بگیری؛ لغو: /cancel)",
        markup: { inline_keyboard: [[{ text: "🏠 منوی اصلی", callback_data: "m" }]] },
      };
    } else if (parts[0] === "gr" && parts[1] === "t") {
      const route = routes[Number(parts[2])];
      if (route) {
        route.enabled = !route.enabled;
        await this.saveGroupRoutes(routes);
        toast = route.enabled ? "رله روشن شد" : "رله خاموش شد";
      }
      view = this.routesView(routes);
    } else if (parts[0] === "gr" && parts[1] === "d") {
      const route = routes[Number(parts[2])];
      view = route ? {
        text: `🗑 مسیر حذف شود؟\n\n${esc(routeLabel(route))}`,
        markup: { inline_keyboard: [
          [{ text: "✅ بله، حذف کن", callback_data: `gr:dd:${parts[2]}` }],
          [{ text: "⬅️ برگشت", callback_data: "gr" }],
        ]},
      } : this.routesView(routes);
    } else if (parts[0] === "gr" && parts[1] === "dd") {
      const route = routes[Number(parts[2])];
      const next = route ? routes.filter((r) => r.id !== route.id) : routes;
      await this.saveGroupRoutes(next);
      toast = "مسیر حذف شد";
      view = this.routesView(next);
    }
    else if (data === "rc") view = this.recipientsView(await this.recipients());
    else if (parts[0] === "rcch") {
      view = this.recipientsChannelsView(channels, Number(parts[1]) || 0);
    }
    else if (data === "rc:add") {
      await this.put(`admin-flow:${fromId}`,
        { step: "await-recipient-id" });
      view = {
        text: "➕ <b>افزودن گیرنده</b>\n\nشناسه‌ی چت بله را بفرست (کاربر، گروه یا کانال).\n" +
          "(شناسه هر چت با دستور /id داخل همان چت معلوم می‌شود؛ ربات باید به آن چت دسترسی داشته باشد؛ لغو: /cancel)",
        markup: { inline_keyboard: [[{ text: "🏠 منوی اصلی", callback_data: "m" }]] },
      };
    } else if (parts[0] === "rc" && parts[1] === "t") {
      const recipients = await this.recipients();
      const r = recipients[Number(parts[2])];
      if (r) {
        r.enabled = r.enabled === false;
        await this.saveRecipients(recipients);
        toast = r.enabled ? "گیرنده روشن شد" : "گیرنده خاموش شد";
      }
      view = this.recipientsView(recipients);
    } else if (parts[0] === "rc" && parts[1] === "d") {
      const recipients = await this.recipients();
      const r = recipients[Number(parts[2])];
      view = r ? {
        text: `🗑 گیرنده حذف شود؟\n\n${esc(r.title || "")} (${esc(r.id)})`,
        markup: { inline_keyboard: [
          [{ text: "✅ بله، حذف کن", callback_data: `rc:dd:${parts[2]}` }],
          [{ text: "⬅️ برگشت", callback_data: "rc" }],
        ]},
      } : this.recipientsView(recipients);
    } else if (parts[0] === "rc" && parts[1] === "dd") {
      const recipients = await this.recipients();
      const r = recipients[Number(parts[2])];
      const next = r ? recipients.filter((x) => String(x.id) !== String(r.id))
        : recipients;
      await this.saveRecipients(next);
      toast = "گیرنده حذف شد";
      view = this.recipientsView(next);
    }
    else if (data === "zx") {
      view = this.compressExtView(settings);
    } else if (data === "zx:add") {
      await this.put(`admin-flow:${fromId}`, { step: "await-compress-ext" });
      view = {
        text: "➕ <b>افزودن پسوند فشرده‌سازی</b>\n\n" +
          "پسوند فایل را بفرست، مثل <code>apk</code> یا <code>.ovpn</code>.\n" +
          "فایل‌هایی با این پسوند از این به بعد همیشه زیپ رمزدار می‌آیند.\n(لغو: /cancel)",
        markup: { inline_keyboard: [[{ text: "⬅️ برگشت", callback_data: "zx" }]] },
      };
    } else if (parts[0] === "zx" && parts[1] === "d") {
      const ext = compressExts(settings)[Number(parts[2])];
      view = ext ? {
        text: `🗑 پسوند <code>.${esc(ext)}</code> حذف شود؟\n\nفایل‌های .${esc(ext)} دیگر فقط به‌خاطر پسوندشان زیپ نمی‌شوند.`,
        markup: { inline_keyboard: [
          [{ text: "✅ بله، حذف کن", callback_data: `zx:dd:${parts[2]}` }],
          [{ text: "⬅️ برگشت", callback_data: "zx" }],
        ]},
      } : this.compressExtView(settings);
    } else if (parts[0] === "zx" && parts[1] === "dd") {
      const exts = compressExts(settings);
      const ext = exts[Number(parts[2])];
      if (ext) {
        settings.compressExts = exts.filter((e) => e !== ext);
        await this.saveSettings(settings, true);
        toast = `پسوند .${ext} حذف شد`;
      }
      view = this.compressExtView(settings);
    } else if (data === "zx:reset") {
      view = {
        text: "♻️ پسوندهای فشرده‌سازی به پیش‌فرض برگردد؟\n\nفقط <code>.apk</code> می‌ماند و بقیه حذف می‌شوند.",
        markup: { inline_keyboard: [
          [{ text: "✅ بله، پیش‌فرض شود", callback_data: "zx:reset:yes" }],
          [{ text: "⬅️ برگشت", callback_data: "zx" }],
        ]},
      };
    } else if (data === "zx:reset:yes") {
      settings.compressExts = [...DEFAULT_COMPRESS_EXTS];
      await this.saveSettings(settings, true);
      toast = "پسوندها به پیش‌فرض برگشت";
      view = this.compressExtView(settings);
    }
    else if (data === "tpl") {
      view = this.templateView(await this.templateSettings());
    } else if (parts[0] === "tpl"
        && ["header", "forward", "prefix"].includes(parts[1])) {
      const field = parts[1] === "prefix" ? "captionPrefix" : parts[1];
      await this.put(`admin-flow:${fromId}`,
        { step: "await-template", field });
      const label = field === "header" ? "سربرگ پست کانال"
        : field === "forward" ? "سربرگ فوروارد رله" : "پیشوند کپشن";
      view = {
        text: `✏️ <b>${label}</b>\n\nمتن قالب را بفرست.` +
          (field === "captionPrefix"
            ? "\nبرای خالی‌کردن پیشوند، فقط - بفرست."
            : "\nجای‌نگهدارها: {title} {username} {link} {id}\nبرای برگشت به پیش‌فرض، فقط - بفرست.") +
          "\n(لغو: /cancel)",
        markup: { inline_keyboard: [[{ text: "🏠 منوی اصلی", callback_data: "m" }]] },
      };
    } else if (data === "tpl:sender") {
      const tpl = await this.templateSettings();
      tpl.showSender = !tpl.showSender;
      await this.saveTemplateSettings(tpl);
      toast = tpl.showSender ? "نام فرستنده نمایش داده می‌شود"
        : "نام فرستنده پنهان شد";
      view = this.templateView(tpl);
    } else if (data === "tpl:reset") {
      await this.saveTemplateSettings({
        header: DEFAULT_HEADER_TEMPLATE,
        forward: DEFAULT_FORWARD_TEMPLATE,
        captionPrefix: "", showSender: true,
      });
      toast = "قالب به پیش‌فرض برگشت";
      view = this.templateView(await this.templateSettings());
    }
    else if (data === "refresh") {
      await this.startChannelRefresh(true);
      toast = "🔄 در حال به‌روزرسانی لیست کانال‌ها…";
      view = this.mainMenu(settings, channels, routes);
    }
    else if (data === "m") view = this.mainMenu(settings, channels, routes);
    else if (parts[0] === "ch") view = this.channelList(channels, Number(parts[1]) || 0, false);
    else if (parts[0] === "lk") view = this.channelList(channels, Number(parts[1]) || 0, true);
    else if (parts[0] === "mon") {
      const next = await this.setMonitoring(!settings.monitoring);
      settings.monitoring = next.monitoring;
      settings.monitoringBaselineAt = next.monitoringBaselineAt;
      settings.monitoringResync = next.monitoringResync;
      toast = settings.monitoring
        ? "مانیتورینگ شروع شد؛ پست‌های مدت خاموشی منتقل نمی‌شوند."
        : "مانیتورینگ خاموش شد";
      view = this.mainMenu(settings, channels, routes);
      if (settings.monitoring) await this.alarmAt(Date.now() + 100);
    } else if (parts[0] === "logs") {
      settings.logsEnabled = settings.logsEnabled === false;
      setAppLogsEnabled(settings.logsEnabled);
      await this.saveSettings(settings, true);
      toast = settings.logsEnabled ? "لاگ‌ها روشن شد" : "لاگ‌ها خاموش شد";
      view = this.mainMenu(settings, channels, routes);
    } else if (parts[0] === "st") {
      view = { text: await this.statusText(true),
        markup: { inline_keyboard: [[{ text: "🏠 منوی اصلی", callback_data: "m" }]] } };
    } else if (parts[0] === "help") {
      view = this.helpView(parts[1]);
    } else if (parts[0] === "t") {
      const c = findChannel(parts[1]);
      if (c) {
        c.locked = !c.locked;
        // A never-configured channel locks with zip OFF (the default);
        // an explicit zip choice survives unlock/relock.
        if (c.locked && !c.zipConfigured) c.zip = false;
        await this.saveChannels(channels, true);
        toast = c.locked ? `🔒 «${trunc(c.title, 30)}» قفل شد` : `🔓 «${trunc(c.title, 30)}» باز شد`;
        view = parts[4] === "s"
          ? this.channelSettings(c, Number(parts[2]) || 0, parts[3] === "1")
          : this.channelList(channels, Number(parts[2]) || 0, parts[3] === "1");
        if (c.locked) await this.alarmAt(Date.now() + 1000);
      }
    } else if (parts[0] === "s") {
      const c = findChannel(parts[1]);
      if (c) view = this.channelSettings(c, Number(parts[2]) || 0, parts[3] === "1");
    } else if (parts[0] === "z") {
      const c = findChannel(parts[1]);
      if (c) {
        c.zip = !this.zipEnabled(c);
        c.zipConfigured = true;
        await this.saveChannels(channels, true);
        toast = c.zip ? "زیپ روشن شد" : "زیپ خاموش شد";
        view = this.channelSettings(c, Number(parts[2]) || 0, parts[3] === "1");
      }
    } else if (parts[0] === "sh") {
      const c = findChannel(parts[1]);
      if (c) {
        c.shareToOthers = c.shareToOthers === false;
        await this.saveChannels(channels, true);
        toast = c.shareToOthers
          ? "ارسال به گیرنده‌ها روشن شد" : "ارسال به گیرنده‌ها خاموش شد؛ فقط خودت می‌گیری";
        view = this.recipientsChannelsView(channels, Number(parts[2]) || 0);
      }
    } else if (parts[0] === "c") {
      const c = findChannel(parts[1]);
      if (c) {
        const capMB = Number(parts[2]);
        if (CAP_CHOICES.includes(capMB)) {
          c.capMB = capMB;
          await this.saveChannels(channels, true);
          toast = `سقف حجم ${capLabel(c.capMB)} شد`;
        } else {
          toast = "سقف حجم معتبر نیست";
        }
        view = this.channelSettings(c, Number(parts[3]) || 0, parts[4] === "1");
      }
    }
    // No blanket alarm here: display-only callbacks must not wake
    // the DO again a second later. Actions that need work set
    // their own alarm above (lock/monitoring/refresh/download).
    const answerPromise = this.bale("answerCallbackQuery", {
      callback_query_id: cb.id, ...(toast ? { text: toast } : {}),
    }).catch(() => {});
    if (view && cb.message) {
      let result = null;
      try {
        result = await this.bale("editMessageText", {
          chat_id: cb.message.chat.id, message_id: cb.message.message_id,
          text: view.text, parse_mode: "HTML", reply_markup: view.markup,
        });
      } catch {
        result = await send(view.text, view.markup);
      }
      await answerPromise;
      if (parts[0] === "help") {
        await this.recordHelpDelivery(
          result && result.message_id !== undefined
            ? result : { message_id: cb.message.message_id },
          view, `callback:${data}`);
      }
    }
  }
  // Proof-of-delivery for the categorized help: Bale-confirmed
  // message_id + the exact button labels that were sent.
  async recordHelpDelivery(result, view, via) {
    const buttons = ((view.markup && view.markup.inline_keyboard) || [])
      .flat().map((b) => b.text);
    const record = {
      at: new Date().toISOString(), via,
      messageId: (result && result.message_id) ?? null, buttons,
    };
    const sig = buttons.join("|");
    if (this.helpDeliverySig !== sig) {
      this.helpDeliverySig = sig;
      await this.put("last-help-delivery", record).catch(() => {});
    }
    return record;
  }
  helpView(section) {
    const sections = {
      start: {
        title: "🚀 <b>شروع سریع</b>",
        body:
          "۱. از «📺 لیست کانال‌ها» کانال‌های موردنظرت را قفل کن.\n" +
          "۲. مانیتورینگ را روشن کن.\n" +
          "۳. پست جدید حدود ۱۰ ثانیه بعد از انتشار دیده می‌شود و پس از دانلود و آپلود همین‌جا می‌آید.\n\n" +
          "⏸ اگر مانیتورینگ را خاموش و بعد روشن کنی، پست‌های مدت خاموشی منتقل نمی‌شوند؛ از همان لحظه شروع می‌کند.",
      },
      channels: {
        title: "📺 <b>کانال‌ها</b>",
        body:
          "🔒 <b>قفل‌کردن:</b> از لیست کانال‌ها؛ برای پیداکردن کانال، اسمش را همین‌جا بفرست.\n" +
          "🔄 کانال تازه در لیست نیست؟ «به‌روزرسانی لیست کانال‌ها» را بزن.\n" +
          "➕ <b>افزودن با نام:</b> دکمه «افزودن کانال/گروه» یا دستور:\n" +
          "<code>/addchannel @name +zip +100</code>\n" +
          "حساب خودکار عضو می‌شود و کانال قفل‌شده اضافه می‌شود.\n\n" +
          "⚙️ کنار هر کانال:\n" +
          `• زیپ روشن/خاموش (پیش‌فرض: خاموش)\n` +
          `• سقف حجم هر پست: 20MB تا 2GB (پیش‌فرض: ${DEFAULT_CAP_MB}MB)\n` +
          "• پسوندهای فشرده‌سازی (پیش‌فرض: .apk) همیشه زیپ رمزدار می‌شوند؛ از منوی اصلی تنظیمشان کن.\n" +
          "• همه زیپ‌ها رمزدارند؛ 🔐 رمز زیپ: 1234\n" +
          "• فایل بزرگ‌تر از ۱۵MB در چند بخش می‌آید: بخش‌های .z01 و .z02 و… و در آخر یک فایل زیپ کوچک؛ همه را در یک پوشه بگذار و فایل زیپ کوچک را با ZArchiver یا RAR یا 7-Zip باز کن تا همه به هم بچسبند و استخراج شوند.\n\n" +
          "🗑 زیر هر پست دکمه «حذف» هست؛ پست از چت و دیتابیس حذف می‌شود و دوباره ارسال نمی‌شود.\n" +
          "↩️ پستی که روی پست دیگری ریپلای شده باشد، لینک پست پاسخ‌داده‌شده همراهش می‌آید.",
      },
      links: {
        title: "🔘 <b>ارسال با دکمه و لینک‌ها</b>",
        body:
          "🔘 <b>ارسال با دکمه:</b> اول خلاصه پست رسانه‌ای می‌آید؛ فایل فقط با دکمه «⬇️ دانلود و ارسال» دانلود می‌شود.\n" +
          "📦 فایل چندبخشی (بزرگ‌تر از ۱۵MB) همیشه اول خلاصه و دکمه تأیید/لغو می‌آید و بدون تأیید تو دانلود نمی‌شود.\n" +
          "اگر تا ۲۴ ساعت تأیید نکنی، خلاصه و پست معلق خودکار حذف می‌شوند و دانلود/ارسال نمی‌شود.\n\n" +
          "🔗 <b>لینک پست تلگرام:</b> لینک t.me را همین‌جا بفرست تا همان پست با آلبوم کامل به بله بیاید؛ سقف کانال ناشناخته 2GB است و کانال شناخته‌شده سقف خودش را دارد.\n\n" +
          "⬇️ <b>لینک مستقیم فایل:</b> لینک http/https فایل را بفرست؛ خلاصه و دکمه دانلود می‌آید.\n" +
          "سقف دانلود مستقیم: 500MB.\n\n" +
          "🔒 محتوای لینک دستی و مستقیم فقط برای خودت می‌آید، نه گیرنده‌ها.",
      },
      recipients: {
        title: "👥 <b>گیرنده‌های پست کانال‌ها</b>",
        body:
          "پست کانال‌ها برای گیرنده‌های اضافه هم کپی می‌شود:\n" +
          "کاربر، گروه یا کانال بله.\n\n" +
          "📺 در بخش گیرنده‌ها، «کانال‌های ارسالی به گیرنده‌ها» مشخص می‌کند:\n" +
          "• پست کدام کانال برای گیرنده‌ها برود.\n" +
          "• کدام کانال فقط برای خودت بیاید.\n\n" +
          "🔒 گیرنده به تنظیمات دسترسی ندارد؛ فقط /id و /start ساده برایش کار می‌کند.",
      },
      relay: {
        title: "🔗 <b>رله گروه‌ها</b>",
        body:
          "پیام گروه تلگرام و گروه بله دوطرفه و ریل‌تایم منتقل می‌شود.\n\n" +
          "✅ متن، عکس، ویدیو، فایل، صدا و ویس\n" +
          "✅ ویدیومسیج و استیکر\n" +
          "✅ نظرسنجی، لوکیشن، مخاطب و تاس\n" +
          "✅ آلبوم و ریپلای\n\n" +
          "🆔 شناسه هر گروه با /id داخل همان گروه گرفته می‌شود.\n" +
          "👑 دستورهای مسیر را ادمین‌های همان گروه هم می‌توانند بدهند.",
      },
      saved: {
        title: "💾 <b>پیام‌های ذخیره‌شده</b>",
        body:
          "پیام‌های Saved Messages تلگرام به بله می‌آیند؛\n" +
          "حتی اگر مانیتورینگ کانال‌ها خاموش باشد.\n\n" +
          "داخل Saved Messages:\n" +
          "• <code>/stop</code> ← خاموش‌کردن مانیتورینگ کانال‌ها\n" +
          "• <code>/start</code> ← روشن‌کردن مانیتورینگ کانال‌ها\n\n" +
          "📤 ارسال از بله به Saved Messages:\n" +
          "• <code>/send متن</code>\n" +
          "• یا روی فایل بله ریپلای کن و بنویس <code>/send</code>",
      },
      settings: {
        title: "⚙️ <b>تنظیمات</b>",
        body:
          "✏️ <b>قالب پیام:</b> سربرگ پست و فوروارد و پیشوند کپشن.\n" +
          "جای‌نگهدارها: <code>{title}</code> <code>{username}</code> <code>{link}</code> <code>{id}</code>\n\n" +
          "🔘 <b>ارسال با دکمه:</b> خلاصه اول، دانلود با کلیک.\n" +
          "💾 <b>پیام‌های ذخیره‌شده:</b> روشن/خاموش از منوی اصلی.\n" +
          "👥 <b>گیرنده‌ها:</b> مدیریت گیرنده‌ها و کانال‌های ارسالی به آن‌ها.\n" +
          "🗜 <b>پسوندهای فشرده‌سازی:</b> پسوندهایی که همیشه زیپ رمزدار می‌آیند (پیش‌فرض: .apk)؛ افزودن، حذف و برگشت به پیش‌فرض از منوی اصلی.\n" +
          "🔗 <b>رله گروه‌ها:</b> ساخت، روشن/خاموش و حذف مسیرها.",
      },
      commands: {
        title: "⌨️ <b>دستورها</b>",
        body:
          "<code>/start</code> — منوی اصلی\n" +
          "<code>/channels</code> — لیست کانال‌ها\n" +
          "<code>/addchannel</code> — افزودن کانال/گروه\n" +
          "<code>/routes</code> — رله گروه‌ها\n" +
          "<code>/recipients</code> — گیرنده‌های پست کانال‌ها\n" +
          "<code>/template</code> — قالب پیام\n" +
          "<code>/extensions</code> — پسوندهای فشرده‌سازی\n" +
          "<code>/send</code> — ارسال به Saved Messages\n" +
          "<code>/refresh</code> — به‌روزرسانی لیست کانال‌ها\n" +
          "<code>/status</code> — وضعیت ربات\n" +
          "<code>/redeliver</code> — بررسی ارسال مجدد آخرین پست\n" +
          "<code>/help</code> — همین راهنما\n" +
          "<code>/id</code> — شناسه چت و کاربر (برای همه)\n\n" +
          "🔒 به‌جز /id، این ربات فقط به مالک جواب می‌دهد؛ گیرنده فقط /start و /id دارد.",
      },
    };
    const back = { inline_keyboard: [
      [{ text: "❓ بخش‌های راهنما", callback_data: "help" },
       { text: "🏠 منوی اصلی", callback_data: "m" }],
    ] };
    const sec = sections[section];
    if (sec) return { text: `${sec.title}\n\n${sec.body}`, markup: back };
    return {
      text:
        "❓ <b>راهنما</b>\n\n" +
        "پست کانال‌های تلگرام را به بله می‌آورم و گروه تلگرام و بله را دوطرفه وصل می‌کنم.\n\n" +
        "یک بخش را انتخاب کن 👇",
      // One full-width button per section, as requested.
      markup: { inline_keyboard: [
        [{ text: "🚀 شروع سریع", callback_data: "help:start" }],
        [{ text: "📺 کانال‌ها", callback_data: "help:channels" }],
        [{ text: "🔘 ارسال با دکمه و لینک‌ها", callback_data: "help:links" }],
        [{ text: "👥 گیرنده‌ها", callback_data: "help:recipients" }],
        [{ text: "🔗 رله گروه‌ها", callback_data: "help:relay" }],
        [{ text: "💾 پیام‌های ذخیره‌شده", callback_data: "help:saved" }],
        [{ text: "⚙️ تنظیمات", callback_data: "help:settings" }],
        [{ text: "⌨️ دستورها", callback_data: "help:commands" }],
        [{ text: "🏠 منوی اصلی", callback_data: "m" }],
      ] },
    };
  }

  // Sanitized Bale webhook diagnostics (never token/hash values).
  async baleInfo() {
    const info = await this.bale("getWebhookInfo", {});
    let url = null;
    try {
      const u = new URL(info && info.url);
      url = `${u.protocol}//${u.host}${u.pathname.replace(/\/[0-9a-f]{16,}$/i, "/<hash>")}`;
    } catch { url = info && info.url ? "<unparsable>" : null; }
    return {
      url,
      pendingUpdateCount: (info && info.pending_update_count) ?? null,
      lastErrorDate: (info && info.last_error_date)
        ? new Date(info.last_error_date * 1000).toISOString() : null,
      lastErrorMessage: (info && info.last_error_message) || null,
      maxConnections: (info && info.max_connections) ?? null,
      lastBaleUpdate: await this.get("last-bale-update", null),
      lastHelpDelivery: await this.get("last-help-delivery", null),
    };
  }
  async resetBaleWebhook() {
    // Webhook delivery from Bale is being blocked at the Cloudflare edge
    // (403/1010, updates never reach the Worker; pending count stuck).
    // Switch to outbound getUpdates polling from the DO tick instead:
    // delete the webhook so Bale queues updates for polling.
    await this.bale("deleteWebhook", {});
    await this.pollBaleUpdates(true);
    return this.baleInfo();
  }
  // Poll Bale updates (admin commands/callbacks). Webhook delivery is
  // unreliable here, so the DO pulls updates itself every few seconds.
  async pollBaleUpdates(force = false) {
    const now = Date.now();
    const pollGap = balePollIntervalMs(now, this.balePollFastUntil,
      this.balePollGapMs || 2_000);
    if (!force && this.lastBalePoll && now - this.lastBalePoll < pollGap) return;
    this.lastBalePoll = now;
    let offset = await this.cachedKv("bale-update-offset", 0);
    for (let batch = 0; batch < 10; batch++) {
      let updates;
      try {
        updates = await this.bale("getUpdates",
          { offset, limit: 50, timeout: 0 });
      } catch (err) {
        console.error("bale getUpdates failed",
          String((err && err.message) || err).slice(0, 160));
        return;
      }
      if (!Array.isArray(updates) || !updates.length) {
        // Idle backoff: 2s -> 5s -> 10s; any update resets to 2s.
        this.balePollGapMs = Math.min(10_000, (this.balePollGapMs || 2_000) * 2);
        return;
      }
      this.balePollGapMs = 2_000;
      // Poll found updates: webhook may be missing deliveries, so
      // stay in fast-poll mode for a window. A fresh webhook delivery
      // (see /bale route) clears this back to 5-minute polling.
      this.balePollFastUntil = Date.now() + BALE_POLL_FAST_WINDOW_MS;
      for (const update of updates) {
        if (typeof update.update_id === "number") {
          offset = Math.max(offset, update.update_id + 1);
        }
        const msg = update.message;
        const cb = update.callback_query;
        const fromId = String((cb && cb.from && cb.from.id) ||
          (msg && msg.from && msg.from.id) || "");
        const msgAge = msg && msg.date
          ? Date.now() / 1000 - msg.date : Infinity;
        // Recover recent admin commands (e.g. a queued /start); never
        // replay old callbacks/menu taps from the stuck queue.
        // Admin commands/callbacks plus ordinary messages in a Bale
        // group (group relay; route/enabled/admin checks happen inside).
        const actionable = ((await this.isBaleAdmin(fromId))
          && ((msg && msgAge < 900) || cb))
          || (msg && msgAge < 900
            && (isGroupChat(msg.chat) || commandOf(msg) === "/id"
              || (commandOf(msg) === "/start"
                && await this.isRecipient(fromId))));
        if (actionable) {
          await this.handleBaleUpdate(update).catch((err) =>
            console.error("bale update failed",
              String((err && err.message) || err)));
        } else {
          // Claim skipped updates too, so a webhook copy of an update
          // polling decided not to replay cannot slip through.
          await this.claimUpdate("bale", update.update_id).catch(() => {});
        }
      }
      await this.put("bale-update-offset", offset);
      if (updates.length < 50) return;
    }
  }
  async status() {
    const s = await this.mt();
    const [jobs, lastDelivery, lastJobError, channels, settings,
      baleOutage, readPending, parked, refresh, refreshResult, routes,
      lastRelay, lastTgUpdate] = await Promise.all([
      this.listJobs(), this.get("last-delivery", null),
      this.get("last-job-error", null), this.channels(), this.settings(),
      this.get("bale-outage", null), this.readPending(),
      this.listKv({ prefix: "parked:" }),
      this.cachedKv("channels-refresh", null),
      this.cachedKv("channels-refresh-result", null), this.groupRoutes(),
      this.lastRelayMem || this.get("last-relay-delivery", null),
      this.lastTgUpdateMem || this.get("last-tg-update", null)]);
    const intervalMs = this.monitorIntervalMs(settings, channels);
    if (!s.lastCheck || Date.now() - s.lastCheck > intervalMs + 15_000) {
      const alarm = await this.ctx.storage.getAlarm();
      if (alarm === null) await this.alarmAt(Date.now() + 2000);
    }
    return {
      ok: Boolean(s.lastOk),
      dc: s.dc || null,
      lastCheck: s.lastCheck ? new Date(s.lastCheck).toISOString() : null,
      lastOkAt: s.lastOkAt ? new Date(s.lastOkAt).toISOString() : null,
      rpcMs: typeof s.rpcMs === "number" ? s.rpcMs : null,
      error: s.lastOk ? null : (s.error || null),
      checks: s.checks || 0,
      monitorIntervalMs: intervalMs,
      monitoring: !!settings.monitoring,
      monitoringBaselineAt: settings.monitoringBaselineAt
        ? new Date(settings.monitoringBaselineAt).toISOString() : null,
      monitoringResyncPending: !!(settings.monitoring
        && settings.monitoringResync),
      monitoringResyncRemaining: settings.monitoringResync
        ? settings.monitoringResync.remaining.length : 0,
      monitoringLastResyncMs: settings.monitoringLastResyncMs ?? null,
      jobs: jobs.length,
      fanoutPending: this.fanoutQueue.length,
      jobProgress: jobs.map((j) => ({
        stage: j.stage || null, mode: j.mode || null,
        downloaded: (j.files || []).reduce((a, f) => a + (f.downloaded || 0), 0),
        totalSize: j.totalSize || 0, partIdx: j.partIdx || 0,
        attempts: j.attempts || 0, error: j.error || null,
      })),
      lockedChannels: channels.filter((c) => c.locked).length,
      totalChannels: channels.length,
      channelsRefreshPending: !!refresh,
      channelsRefreshResult: refreshResult,
      groupRoutes: routes.length,
      baleRecipients: (await this.recipients())
        .filter((r) => r.enabled !== false).length,
      baleRecipientsTotal: (await this.recipients()).length,
      groupRoutesEnabled: routes.filter((r) => r.enabled).length,
      tgBotConfigured: this.tgBotConfigured(),
      deferMedia: !!settings.deferMedia,
      compressExts: compressExts(settings),
      logsEnabled: settings.logsEnabled !== false,
      savedMonitoring: !!settings.savedMonitoring,
      savedIntervalMs: settings.savedMonitoring ? 10_000 : MONITOR_SLOW_MS,
      savedLastCheckAt: (this.savedCheckMem || settings.savedCheckAt)
        ? new Date(this.savedCheckMem || settings.savedCheckAt).toISOString() : null,
      ...(await (async () => {
        const q = await this.quotaStatus();
        const { metrics, ...quota } = q;
        return { quota, limits: await this.limitsStatus(null, q) };
      })()),
      quotaRescue: await this.cachedKv("quota-rescue", null)
        .then((r) => r && { level: r.level, percent: r.percent,
          pinned: !!r.pinned, pinError: r.pinError || null }),
      pendingPosts: jobs.filter((j) => j.stage === "pending").length,
      awake: {
        lastTickMs: this.lastTickMs ?? null,
        lastTickLanesMs: this.lastTickLanesMs ?? null,
        lastAlarmDelayMs: this.lastAlarmDelayMs ?? null,
        socketOpen: this.socketOpen, awakeActive: this.awakeActive,
        monitorConnOpen: !!this.monitorConn,
        downloadPoolOpen: !!this.dlPool,
        balePollGapMs: this.balePollGapMs || null,
        balePollFast: Date.now() < (this.balePollFastUntil || 0),
        lastBalePollAt: this.lastBalePoll
          ? new Date(this.lastBalePoll).toISOString() : null,
      },
      lastTgUpdate,
      lastRelayDelivery: lastRelay && {
        at: new Date(lastRelay.at).toISOString(),
        direction: lastRelay.direction, messageIds: lastRelay.messageIds,
        receivedAt: lastRelay.receivedAt
          ? new Date(lastRelay.receivedAt).toISOString() : null,
        latencyMs: typeof lastRelay.latencyMs === "number"
          ? lastRelay.latencyMs : null,
        ageMs: typeof lastRelay.ageMs === "number" ? lastRelay.ageMs : null,
      },
      baleOutageSince: baleOutage ? new Date(baleOutage.since).toISOString() : null,
      readPending: Object.keys(readPending).length,
      parkedJobs: parked.size,
      lastDelivery: (() => { const d = this.lastDeliveryMem || lastDelivery;
        return d && { at: new Date(d.at).toISOString(), method: d.method,
          ok: true, messageIds: d.messageIds }; })(),
      lastJobError: lastJobError && {
        at: new Date(lastJobError.at).toISOString(),
        stage: lastJobError.stage, mode: lastJobError.mode,
        attempts: lastJobError.attempts, error: lastJobError.error,
      },
    };
  }


  async fetch(request) {
    this.bumpMetric("doRequests");
    if (request.headers.get("x-worker-req")) {
      this.bumpMetric("workerRequests");
    }
    this.awakeEnter();
    try { return await this.fetchInner(request); }
    finally { this.awakeExit(); }
  }
  async fetchInner(request) {
    const url = new URL(request.url);
    if (url.pathname === "/status") return Response.json(await this.status());
    if (url.pathname === "/cron") return Response.json(await this.cronTick());
    if (url.pathname === "/bale" && request.method === "POST") {
      this.lastBaleWebhookAt = Date.now();
      this.balePollFastUntil = 0; // webhook proven healthy: slow poll
      const update = await request.json().catch(() => null);
      if (update) {
        try { await this.handleBaleUpdate(update); }
        catch (err) { console.error("bale update failed", String(err && err.message || err)); }
      }
      return Response.json({ ok: true });
    }
    if (url.pathname === "/refreshchannels" && request.method === "POST") {
      return Response.json({ ok: true, ...(await this.startChannelRefresh(false)) });
    }
    if (url.pathname === "/recover" && request.method === "POST") {
      return Response.json({ ok: true, ...(await this.redeliverLatest()) });
    }
    if (url.pathname === "/recovermsg" && request.method === "POST") {
      const body = await request.json().catch(() => ({}));
      return Response.json(await this.recoverMessages(
        body.channelId, body.msgIds));
    }
    if (url.pathname === "/baleinfo" && request.method === "POST") {
      return Response.json({ ok: true, ...(await this.baleInfo()) });
    }
    if (url.pathname === "/balewebhook" && request.method === "POST") {
      return Response.json({ ok: true, ...(await this.resetBaleWebhook()) });
    }
    if (url.pathname === "/tgbot" && request.method === "POST") {
      const update = await request.json().catch(() => null);
      if (!update) return Response.json({ ok: true });
      try {
        return Response.json(await this.handleTgBotUpdate(update));
      } catch (err) {
        console.error("tg bot update failed", String(err && err.message || err));
        return Response.json({ ok: true });
      }
    }
    if (url.pathname === "/tgsetup" && request.method === "POST") {
      return Response.json({ ok: true, ...(await this.tgBotSetup(url.origin)) });
    }
    if (url.pathname === "/tginfo" && request.method === "POST") {
      return Response.json({ ok: true, ...(await this.tgBotInfo()) });
    }
    if (url.pathname === "/parked" && request.method === "POST") {
      const map = await this.listKv({ prefix: "parked:" });
      return Response.json({ ok: true, parked: [...map.values()] });
    }
    if (url.pathname === "/postlink" && request.method === "POST") {
      // Hash-gated operational test of the manual post-link path
      // (same handler the Bale/TG bot admin message uses).
      const body = await request.json().catch(() => ({}));
      const link = parseTelegramPostLink(String(body.url || ""));
      if (!link) return Response.json({ ok: false, error: "bad link" });
      return Response.json(await this.fetchPostByLink(link));
    }
    if (url.pathname === "/routes" && request.method === "POST") {
      const routes = await this.groupRoutes();
      return Response.json({ ok: true, routes,
        tgBotConfigured: this.tgBotConfigured() });
    }
    if (url.pathname === "/restoreroutes" && request.method === "POST") {
      // Operational recovery: if routes/recipients were lost, rebuild
      // the route from surviving relay reply-links and re-add a
      // recipient id supplied by the operator. No posts are resent.
      const body = await request.json().catch(() => ({}));
      let routes = await this.groupRoutes();
      const links = await this.relayLinks();
      const pairs = new Map();
      for (const k of Object.keys(links)) {
        const m = /^tg2bale:(-?\d+):\d+:(-?\d+)$/.exec(k);
        if (m) pairs.set(`${m[1]}:${m[2]}`, { tg: m[1], bale: m[2] });
      }
      if (!routes.length && pairs.size) {
        routes = [...pairs.values()].map((p, i) => ({
          id: `r${Date.now().toString(36)}${i}`,
          tg: p.tg, bale: p.bale, enabled: true,
          tgTitle: null, baleTitle: null,
        }));
        await this.saveGroupRoutes(routes);
      }
      let recipients = await this.recipients();
      const rid = String(body.recipientId || "").trim();
      if (rid && !recipients.some((r) => String(r.id) === rid)) {
        recipients = [...recipients, { id: rid, enabled: true, title: null }];
        await this.saveRecipients(recipients);
      }
      return Response.json({ ok: true, routes, recipients,
        relayPairs: [...pairs.values()] });
    }
    if (url.pathname === "/import-state" && request.method === "POST") {
      // One-time database transfer from another account's DO export.
      // Outer route is hash-gated by MT_SESSION; refuses to overwrite
      // a state that was already imported/seeded with channels.
      if (await this.get("state-imported", false)) {
        const existing = await this.get("channels", []);
        if (Array.isArray(existing) && existing.length) {
          return new Response("already imported", { status: 403 });
        }
        // Previous import raced a monitor tick that overwrote the
        // imported channels with the empty in-memory list; allow retry.
      }
      const body = await request.json().catch(() => null);
      if (!body || typeof body.kv !== "object" || !body.kv) {
        return new Response("bad import", { status: 400 });
      }
      const entries = Object.entries(body.kv).filter(([key]) =>
        key !== "quota-writes" && key !== "dc-auth"
        && !key.startsWith("bench-"));
      // Batch puts: hundreds of individual puts in one invocation
      // exceed the DO output/CPU budget and drop the connection.
      for (let i = 0; i < entries.length; i += 40) {
        await this.ctx.storage.put(
          Object.fromEntries(entries.slice(i, i + 40)));
      }
      const kvCount = entries.length;
      let seenCount = 0;
      if (Array.isArray(body.seen)) {
        this.ctx.storage.transactionSync(() => {
          for (const [k, ts] of body.seen) {
            this.sqlExec("INSERT OR IGNORE INTO seen (k, ts) VALUES (?, ?)",
              String(k), Number(ts) || Date.now());
            seenCount++;
          }
        });
      }
      // Start paused on the new account: no duplicate monitoring with
      // the old Worker and no backlog flood. Owner resumes in Bale;
      // baseline logic then skips the transfer window.
      const settings = await this.get("settings", { monitoring: true });
      settings.monitoring = false;
      settings.savedMonitoring = false;
      settings.monitoringBaselineAt = Date.now();
      settings.savedBaselineAt = Date.now();
      await this.ctx.storage.put("settings", settings);
      this.settingsMem = settings;
      this.channelsMem = null;
      this.jobsMem = null; this.kvMem.clear(); this.readPendingMem = null;
      this.relayAlbumMem = null; this.lastSweepAtMem.clear();
      await this.ctx.storage.put("state-imported", true);
      await this.ctx.storage.put("seeded", true);
      return Response.json({ ok: true, kv: kvCount, seen: seenCount });
    }
    if (url.pathname === "/seed" && request.method === "POST") {
      if (await this.get("seeded", false)) return new Response("already seeded", { status: 403 });
      const body = await request.json().catch(() => null);
      if (!body || !Array.isArray(body.channels)) return new Response("bad seed", { status: 400 });
      const channels = body.channels.map((c) => ({
        id: String(c.id), accessHash: String(c.accessHash),
        title: c.title || String(c.id), username: c.username || null,
        locked: false, zip: false, zipConfigured: false,
        capMB: DEFAULT_CAP_MB, pts: 0,
      }));
      await this.saveChannels(channels);
      await this.put("seeded", true);
      return Response.json({ ok: true, channels: channels.length });
    }
    return new Response("not found", { status: 404 });
  }
}

let balePathCache = null;
let seedPathCache = null;

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const stub = env.MT_STATE.get(env.MT_STATE.idFromName("main"));
    if (url.pathname === "/" || url.pathname === "/status") {
      try { return await stub.fetch("https://mtproto-state/status", { headers: { "x-worker-req": "1" } }); }
      catch (err) {
        return Response.json({ ok:false, quotaExceeded:true,
          error:"Durable Objects free-tier daily rows-written quota exhausted; resets 00:00 UTC",
          detail:String((err&&err.message)||err).slice(0,160) }, { status:503 });
      }
    }
    if (!balePathCache) balePathCache = `/bale/${(await sha256Hex(env.BALE_BOT_TOKEN || "")).slice(0, 32)}`;
    if (url.pathname === balePathCache && request.method === "POST") {
      const body = await request.text();
      ctx.waitUntil(stub.fetch("https://mtproto-state/bale", {
        method: "POST", headers: { "content-type": "application/json", "x-worker-req": "1" }, body,
      }));
      return Response.json({ ok: true });
    }
    // Telegram relay bot webhook: secret-derived path, inert (404)
    // until TG_BOT_TOKEN secret exists.
    if (env.TG_BOT_TOKEN && url.pathname.startsWith("/tg/")
        && request.method === "POST") {
      const tgPath = `/tg/${(await sha256Hex(env.TG_BOT_TOKEN)).slice(0, 32)}`;
      if (url.pathname === tgPath) {
        const body = await request.text();
        ctx.waitUntil(stub.fetch("https://mtproto-state/tgbot", {
          method: "POST", headers: { "content-type": "application/json", "x-worker-req": "1" }, body,
        }));
        return Response.json({ ok: true });
      }
    }
    if (!seedPathCache) seedPathCache = `/seed/${(await sha256Hex(env.MT_SESSION || "")).slice(0, 32)}`;
    if (url.pathname === seedPathCache && request.method === "POST") {
      return stub.fetch("https://mtproto-state/seed", {
        method: "POST", headers: { "content-type": "application/json", "x-worker-req": "1" },
        body: await request.text(),
      });
    }
    const importPath = `/import-state/${(await sha256Hex(env.MT_SESSION || "")).slice(0, 32)}`;
    if (url.pathname === importPath && request.method === "POST") {
      return stub.fetch("https://mtproto-state/import-state", {
        method: "POST", headers: { "content-type": "application/json", "x-worker-req": "1" },
        body: await request.text(),
      });
    }
    const recoverPath = `/recover/${(await sha256Hex(env.MT_SESSION || "")).slice(0, 32)}`;
    if (url.pathname === recoverPath && request.method === "POST") {
      return stub.fetch("https://mtproto-state/recover", { method: "POST", headers: { "x-worker-req": "1" } });
    }
    const recoverMsgPath = `/recovermsg/${(await sha256Hex(env.MT_SESSION || "")).slice(0, 32)}`;
    if (url.pathname === recoverMsgPath && request.method === "POST") {
      return stub.fetch("https://mtproto-state/recovermsg", {
        method: "POST", headers: { "content-type": "application/json", "x-worker-req": "1" },
        body: await request.text(),
      });
    }
    const diagHash = (await sha256Hex(env.MT_SESSION || "")).slice(0, 32);
    for (const name of ["baleinfo", "balewebhook", "refreshchannels",
      "tgsetup", "tginfo", "routes", "parked", "postlink",
      "restoreroutes"]) {
      if (url.pathname === `/${name}/${diagHash}` && request.method === "POST") {
        return stub.fetch(`https://mtproto-state/${name}`, {
          method: "POST", headers: { "content-type": "application/json" },
          body: await request.text(),
        });
      }
    }
    return new Response("not found", { status: 404 });
  },
  async scheduled(_event, env, ctx) {
    const stub = env.MT_STATE.get(env.MT_STATE.idFromName("main"));
    ctx.waitUntil(stub.fetch("https://mtproto-state/cron"));
  },
};
