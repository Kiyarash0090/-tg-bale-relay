// Pure, dependency-free helpers for the tg-bale-relay feature set:
// add-channel input parsing, direct-link URL validation (SSRF guard),
// direct-file metadata, and Persian summary formatting.
//
// Everything here is side-effect free and unit-testable in Node or Workers.
// No secrets, no I/O. Note on the SSRF guard: it inspects the hostname as
// written (after URL normalization); it cannot see DNS answers, so a public
// name that resolves to a private address (DNS rebinding) is not caught
// here — Workers fetch offers no way to pin resolution either.

// ---------------------------------------------------------------------------
// parseAddChannelInput
// ---------------------------------------------------------------------------
//
// Accepts one channel reference plus optional suffix tokens, in any order:
//   "@foo"  "foo"  "t.me/foo"  "https://t.me/foo"  "t.me/foo/123"
//   "t.me/+AbCdEfGh12345678"  "t.me/joinchat/AbCdEfGh12345678"  "+AbCdEfGh12345678"
//   "-1001234567890"  "1234567890" (raw)  "t.me/c/1234567890/55"
//   suffixes: "+zip" / "+nozip" and "+<capMB>" e.g. "@foo +zip +100"
//
// Returns { kind: "username" | "invite" | "id", value, zip, capMB } where
// value is always a string (username lowercased, invite hash without the
// "+", id normalized to the "-100..." form), zip is true/false when a
// +zip/+nozip suffix was given and null otherwise, capMB is a number when
// a +<MB> suffix was given and null otherwise. Returns null on bad input.

const USERNAME_RE = /^[A-Za-z][A-Za-z0-9_]{2,31}$/;
const INVITE_HASH_RE = /^[A-Za-z0-9_-]{4,64}$/;
// t.me paths that are Telegram features, not channel usernames.
const RESERVED_TME = new Set([
  "joinchat", "share", "addstickers", "addemoji", "addtheme", "proxy",
  "socks", "setlanguage", "iv", "login", "confirmphone", "c", "s",
]);
const CAP_MB_MIN = 1;
const CAP_MB_MAX = 2048;

function normalizeChannelId(digits, negative) {
  if (negative) return "-" + digits; // "-100..." or a basic-group "-123..."
  // Raw form: prepend the supergroup/channel prefix, unless the user pasted
  // the full "-100..." digits without the minus sign.
  if (digits.startsWith("100") && digits.length >= 12) return "-" + digits;
  return "-100" + digits;
}

function parseChannelRef(ref) {
  // t.me / telegram.me / telegram.dog link, with or without scheme.
  const link = ref.match(
    /^(?:https?:\/\/)?(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)\/(.+)$/i,
  );
  if (link) {
    const segments = link[1].split(/[/?#]/).filter(Boolean);
    if (!segments.length) return null;
    const [first, second] = segments;
    if (first.startsWith("+")) {
      const hash = first.slice(1);
      return segments.length === 1 && INVITE_HASH_RE.test(hash)
        ? { kind: "invite", value: hash }
        : null;
    }
    if (first.toLowerCase() === "joinchat") {
      return segments.length === 2 && INVITE_HASH_RE.test(second)
        ? { kind: "invite", value: second }
        : null;
    }
    if (first.toLowerCase() === "c") {
      // Private-channel post link: t.me/c/<internal id>/<message id>
      return /^\d{4,}$/.test(second || "") &&
          (segments.length === 2 || (segments.length === 3 && /^\d+$/.test(segments[2])))
        ? { kind: "id", value: normalizeChannelId(second, false) }
        : null;
    }
    const name = first.toLowerCase() === "s" ? second : first; // t.me/s/<name> preview
    const rest = first.toLowerCase() === "s" ? segments.slice(2) : segments.slice(1);
    if (!name || RESERVED_TME.has(name.toLowerCase())) return null;
    // Optional trailing message id (post link) is accepted and ignored.
    if (rest.length > 1 || (rest.length === 1 && !/^\d+$/.test(rest[0]))) return null;
    return USERNAME_RE.test(name)
      ? { kind: "username", value: name.toLowerCase() }
      : null;
  }

  if (ref.startsWith("@")) {
    const name = ref.slice(1);
    return USERNAME_RE.test(name)
      ? { kind: "username", value: name.toLowerCase() }
      : null;
  }
  if (ref.startsWith("+")) {
    // Bare invite hash, e.g. "+AbCdEfGh12345678" (suffixes handled earlier).
    const hash = ref.slice(1);
    return INVITE_HASH_RE.test(hash) && /[A-Za-z]/.test(hash)
      ? { kind: "invite", value: hash }
      : null;
  }
  const numeric = ref.match(/^(-?)(\d{4,})$/);
  if (numeric) {
    return { kind: "id", value: normalizeChannelId(numeric[2], numeric[1] === "-") };
  }
  if (USERNAME_RE.test(ref)) {
    return { kind: "username", value: ref.toLowerCase() };
  }
  return null;
}

export function parseAddChannelInput(text) {
  if (typeof text !== "string") return null;
  const tokens = text.trim().split(/\s+/).filter(Boolean);
  if (!tokens.length) return null;

  let ref = null;
  let zip = null;
  let capMB = null;
  for (const token of tokens) {
    if (/^\+zip$/i.test(token)) {
      zip = true;
    } else if (/^\+nozip$/i.test(token)) {
      zip = false;
    } else if (/^\+\d{1,4}$/.test(token)) {
      capMB = Number(token.slice(1));
      if (capMB < CAP_MB_MIN || capMB > CAP_MB_MAX) return null;
    } else if (token.startsWith("+") && ref !== null) {
      return null; // unknown suffix after the channel reference
    } else if (ref === null) {
      ref = token.replace(/^<|>$/g, "");
    } else {
      return null; // second non-suffix token
    }
  }
  if (ref === null) return null;

  const parsed = parseChannelRef(ref);
  if (!parsed) return null;
  return { ...parsed, zip, capMB };
}

// ---------------------------------------------------------------------------
// SSRF guard: isPrivateOrLocalHost / validateDirectUrl
// ---------------------------------------------------------------------------

// Private, reserved, loopback, link-local, CGNAT, documentation,
// benchmarking, multicast and otherwise non-public IPv4 ranges (CIDR).
const PRIVATE_IPV4_CIDRS = [
  [0x00000000, 8],   // 0.0.0.0/8 "this network" (incl. 0.0.0.0)
  [0x0a000000, 8],   // 10.0.0.0/8 private
  [0x64400000, 10],  // 100.64.0.0/10 CGNAT
  [0x7f000000, 8],   // 127.0.0.0/8 loopback
  [0xa9fe0000, 16],  // 169.254.0.0/16 link-local (incl. cloud metadata)
  [0xac100000, 12],  // 172.16.0.0/12 private
  [0xc0000000, 24],  // 192.0.0.0/24 IETF special registry
  [0xc0000200, 24],  // 192.0.2.0/24 TEST-NET-1
  [0xc0586300, 24],  // 192.88.99.0/24 deprecated 6to4 relay
  [0xc0a80000, 16],  // 192.168.0.0/16 private
  [0xc6120000, 15],  // 198.18.0.0/15 benchmarking
  [0xc6336400, 24],  // 198.51.100.0/24 TEST-NET-2
  [0xcb007100, 24],  // 203.0.113.0/24 TEST-NET-3
  [0xe0000000, 4],   // 224.0.0.0/4 multicast
  [0xf0000000, 4],   // 240.0.0.0/4 reserved (incl. 255.255.255.255)
];

function isPrivateIPv4Int(n) {
  return PRIVATE_IPV4_CIDRS.some(([base, bits]) => {
    const mask = bits === 0 ? 0 : (0xffffffff << (32 - bits)) >>> 0;
    return (n & mask) >>> 0 === (base & mask) >>> 0;
  });
}

// inet_aton-style IPv4 parse: dotted quad, short forms ("127.1"), a single
// number ("2130706433"), and hex/octal parts ("0x7f000001", "0177.0.0.1").
// URL parsers normalize most of these, but a bare hostname passed straight
// to isPrivateOrLocalHost may not be normalized. Returns uint32 or null.
function parseIPv4(host) {
  const parts = host.split(".");
  if (parts.length > 4) return null;
  const values = [];
  for (const part of parts) {
    let v;
    if (/^0x[0-9a-f]+$/i.test(part)) v = parseInt(part, 16);
    else if (/^0[0-7]+$/.test(part)) v = parseInt(part, 8);
    else if (/^(0|[1-9]\d*)$/.test(part)) v = parseInt(part, 10);
    else return null;
    values.push(v);
  }
  for (let i = 0; i < values.length - 1; i++) {
    if (values[i] > 255) return null;
  }
  const last = values[values.length - 1];
  if (last >= 256 ** (5 - values.length)) return null;
  let n = last;
  for (let i = 0; i < values.length - 1; i++) {
    n += values[i] * 256 ** (3 - i);
  }
  return n >>> 0;
}

// Parse an IPv6 literal into 8 hextets, or null when malformed.
function parseIPv6(host) {
  let s = host;
  if (s.includes(".")) {
    // Embedded IPv4 tail, e.g. ::ffff:127.0.0.1
    const cut = s.lastIndexOf(":");
    if (cut < 0) return null;
    const v4 = parseIPv4(s.slice(cut + 1));
    if (v4 === null || s.slice(cut + 1).split(".").length !== 4) return null;
    s = s.slice(0, cut + 1) +
      ((v4 >>> 16) & 0xffff).toString(16) + ":" + (v4 & 0xffff).toString(16);
  }
  const halves = s.split("::");
  if (halves.length > 2) return null;
  const parseSide = (side) => {
    if (side === "") return [];
    const groups = side.split(":");
    if (groups.some((g) => !/^[0-9a-f]{1,4}$/i.test(g))) return null;
    return groups.map((g) => parseInt(g, 16));
  };
  const head = parseSide(halves[0]);
  const tail = halves.length === 2 ? parseSide(halves[1]) : null;
  if (head === null || tail === null) return null;
  if (tail === null) return head.length === 8 ? head : null;
  if (head.length + tail.length > 7) return null; // "::" must compress >= 1 group
  return [...head, ...Array(8 - head.length - tail.length).fill(0), ...tail];
}

function isPrivateIPv6(groups) {
  const [g0, g1] = groups;
  const embeddedV4 = (hi, lo) => isPrivateIPv4Int(((hi << 16) | lo) >>> 0);
  if (groups.every((g) => g === 0)) return true;                    // :: unspecified
  if (groups.slice(0, 7).every((g) => g === 0) && groups[7] === 1) return true; // ::1
  if ((g0 & 0xffc0) === 0xfe80) return true;                         // fe80::/10 link-local
  if ((g0 & 0xffc0) === 0xfec0) return true;                         // fec0::/10 site-local (deprecated)
  if ((g0 & 0xfe00) === 0xfc00) return true;                         // fc00::/7 unique-local
  if ((g0 & 0xff00) === 0xff00) return true;                         // ff00::/8 multicast
  if (g0 === 0x2001 && g1 === 0x0db8) return true;                   // 2001:db8::/32 documentation
  // IPv4-mapped ::ffff:a.b.c.d and IPv4-compatible ::a.b.c.d
  if (groups.slice(0, 5).every((g) => g === 0) &&
      (groups[5] === 0xffff || groups[5] === 0)) {
    return embeddedV4(groups[6], groups[7]);
  }
  // NAT64 well-known prefix 64:ff9b::/96 embeds the IPv4 in the last 32 bits.
  if (g0 === 0x0064 && g1 === 0xff9b && groups.slice(2, 6).every((g) => g === 0)) {
    return embeddedV4(groups[6], groups[7]);
  }
  // 6to4 2002::/16 embeds the IPv4 in hextets 1-2.
  if (g0 === 0x2002) return embeddedV4(groups[1], groups[2]);
  return false;
}

// True when the hostname is loopback/private/reserved/local and must not be
// fetched. Accepts bracketed IPv6 ("[::1]"), a trailing dot, and a zone id.
// Single-label names ("intranet") count as local: they cannot be public.
// Malformed IP-looking input fails closed (returns true).
export function isPrivateOrLocalHost(hostname) {
  if (typeof hostname !== "string") return true;
  let host = hostname.trim().toLowerCase();
  if (host.startsWith("[") && host.endsWith("]")) host = host.slice(1, -1);
  host = host.replace(/\.$/, "").split("%")[0]; // trailing dot, zone id
  if (!host) return true;

  if (host.includes(":")) {
    const groups = parseIPv6(host);
    return groups === null ? true : isPrivateIPv6(groups);
  }
  if (host === "localhost" || host.endsWith(".localhost")) return true;
  if (host.endsWith(".local") || host.endsWith(".internal") ||
      host.endsWith(".home.arpa") || host.endsWith(".lan")) return true;

  const v4 = parseIPv4(host);
  if (v4 !== null) return isPrivateIPv4Int(v4);
  // Numeric-looking but unparseable (e.g. "999.1.1.1", "0xzz"): fail closed.
  if (/^[0-9][0-9a-fx.]*$/i.test(host)) return true;
  if (!host.includes(".")) return true; // single label: local/intranet name
  return false;
}

// Validate a user-supplied direct-download URL.
// Returns { ok: true, url: <normalized href string>, error: null } or
// { ok: false, url: null, error: <code> } with code one of:
// "invalid_url" | "unsupported_scheme" | "userinfo_not_allowed" |
// "private_host" | "port_not_allowed".
// Only http/https, no userinfo, host must not be private/local, and the
// port must be the scheme default or explicitly 80/443.
export function validateDirectUrl(urlString) {
  const fail = (error) => ({ ok: false, url: null, error });
  if (typeof urlString !== "string") return fail("invalid_url");
  const raw = urlString.trim();
  if (!raw || raw.length > 4096 || /\s/.test(raw)) return fail("invalid_url");

  let url;
  try {
    url = new URL(raw);
  } catch {
    return fail("invalid_url");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    return fail("unsupported_scheme");
  }
  if (url.username || url.password) return fail("userinfo_not_allowed");
  if (!url.hostname || isPrivateOrLocalHost(url.hostname)) {
    return fail("private_host");
  }
  if (url.port && url.port !== "80" && url.port !== "443") {
    return fail("port_not_allowed");
  }
  return { ok: true, url: url.href, error: null };
}

// ---------------------------------------------------------------------------
// directFileMeta
// ---------------------------------------------------------------------------

const EXT_MIME = {
  jpg: "image/jpeg", jpeg: "image/jpeg", png: "image/png",
  webp: "image/webp", gif: "image/gif", bmp: "image/bmp",
  avif: "image/avif", heic: "image/heic", svg: "image/svg+xml",
  mp4: "video/mp4", m4v: "video/mp4", mov: "video/quicktime",
  mkv: "video/x-matroska", webm: "video/webm", avi: "video/x-msvideo",
  mp3: "audio/mpeg", m4a: "audio/mp4", ogg: "audio/ogg", oga: "audio/ogg",
  opus: "audio/opus", flac: "audio/flac", wav: "audio/wav",
  pdf: "application/pdf", zip: "application/zip",
  apk: "application/vnd.android.package-archive",
  tgs: "application/x-tgsticker",
};
const MIME_EXT = {
  "image/jpeg": "jpg", "image/png": "png", "image/webp": "webp",
  "image/gif": "gif", "image/bmp": "bmp", "image/avif": "avif",
  "video/mp4": "mp4", "video/quicktime": "mov", "video/x-matroska": "mkv",
  "video/webm": "webm", "video/x-msvideo": "avi",
  "audio/mpeg": "mp3", "audio/mp4": "m4a", "audio/ogg": "ogg",
  "audio/opus": "opus", "audio/flac": "flac", "audio/wav": "wav",
  "application/pdf": "pdf", "application/zip": "zip",
  "application/vnd.android.package-archive": "apk",
  "application/x-tgsticker": "tgs",
};
const GENERIC_MIMES = new Set([
  "", "application/octet-stream", "binary/octet-stream",
  "application/x-download", "application/force-download",
]);
const PHOTO_EXTS = new Set(["jpg", "jpeg", "png", "bmp", "avif", "heic", "heif", "svg"]);
const VIDEO_EXTS = new Set(["mp4", "m4v", "mov", "mkv", "webm", "avi", "3gp", "ts"]);
const AUDIO_EXTS = new Set(["mp3", "m4a", "ogg", "oga", "opus", "flac", "wav", "aac"]);

function headerGet(headers, name) {
  if (!headers) return null;
  if (typeof headers.get === "function") {
    try { return headers.get(name); } catch { return null; }
  }
  if (typeof headers === "object") {
    for (const key of Object.keys(headers)) {
      if (key.toLowerCase() === name) return headers[key];
    }
  }
  return null;
}

function sanitizeFilename(name) {
  if (!name) return "";
  let base = String(name).split(/[\\/]/).pop() || "";
  base = base
    .replace(/[\u0000-\u001f\u007f<>:"|?*]/g, "")
    .replace(/\s+/g, " ")
    .trim()
    .replace(/^\.+|\.+$/g, "")
    .trim();
  if (base.length > 180) {
    const dot = base.lastIndexOf(".");
    const ext = dot > 0 && base.length - dot <= 11 ? base.slice(dot) : "";
    base = base.slice(0, 180 - ext.length).trim() + ext;
  }
  return base;
}

function filenameFromDisposition(disposition) {
  if (!disposition) return "";
  const star = disposition.match(/filename\*\s*=\s*([^;]+)/i);
  if (star) {
    const value = star[1].trim().replace(/^"|"$/g, "");
    const encoded = value.replace(/^[^']*'[^']*'/, ""); // charset'lang'value
    try { return decodeURIComponent(encoded); } catch { return encoded; }
  }
  const plain = disposition.match(/filename\s*=\s*(?:"((?:\\.|[^"\\])*)"|([^;]+))/i);
  if (plain) return (plain[1] ?? plain[2] ?? "").replace(/\\(.)/g, "$1").trim();
  return "";
}

function filenameFromUrl(url) {
  let pathname = "";
  try {
    pathname = (url instanceof URL ? url : new URL(String(url))).pathname;
  } catch {
    pathname = String(url || "").split(/[?#]/)[0];
  }
  const segment = pathname.split("/").filter(Boolean).pop() || "";
  try { return decodeURIComponent(segment); } catch { return segment; }
}

// Metadata for a direct-download response. `url` is a string or URL;
// `headers` is a Headers instance or a plain object (case-insensitive).
// Returns { filename, mime, sizeBytes, kind, ext }:
//   filename  sanitized, from Content-Disposition else the URL path,
//             "file" (+ extension from mime) when neither yields a name
//   mime      effective mime: Content-Type, or inferred from the extension
//             when the server sent a generic/absent type; null if unknown
//   sizeBytes Content-Length as a number, or null
//   kind      "photo" | "video" | "audio" | "gif" | "sticker" | "document"
//             (webp counts as sticker: Bale/Telegram reject it as a photo
//             but accept it via sendSticker; tgs likewise)
//   ext       lowercase extension without the dot, "" when none
export function directFileMeta(url, headers) {
  let filename = sanitizeFilename(
    filenameFromDisposition(headerGet(headers, "content-disposition")),
  ) || sanitizeFilename(filenameFromUrl(url));

  const rawType = String(headerGet(headers, "content-type") || "")
    .split(";")[0].trim().toLowerCase();
  let mime = /^[a-z0-9!#$&^_.+-]+\/[a-z0-9!#$&^_.+-]+$/.test(rawType) ? rawType : null;

  let ext = "";
  const dot = filename.lastIndexOf(".");
  if (dot > 0 && filename.length - dot <= 11) ext = filename.slice(dot + 1).toLowerCase();

  if (!mime || GENERIC_MIMES.has(mime)) {
    mime = EXT_MIME[ext] || null;
  }
  if (!filename) {
    ext = (mime && MIME_EXT[mime]) || "";
    filename = ext ? `file.${ext}` : "file";
  } else if (!ext && mime && MIME_EXT[mime]) {
    ext = MIME_EXT[mime];
    filename = `${filename}.${ext}`;
  }

  const rawLength = String(headerGet(headers, "content-length") || "").trim();
  const sizeBytes = /^\d+$/.test(rawLength) ? Number(rawLength) : null;

  let kind = "document";
  if (ext === "tgs" || mime === "application/x-tgsticker") kind = "sticker";
  else if (mime === "image/gif" || ext === "gif") kind = "gif";
  else if (mime === "image/webp" || ext === "webp") kind = "sticker";
  else if (mime?.startsWith("image/") || PHOTO_EXTS.has(ext)) kind = "photo";
  else if (mime?.startsWith("video/") || VIDEO_EXTS.has(ext)) kind = "video";
  else if (mime?.startsWith("audio/") || AUDIO_EXTS.has(ext)) kind = "audio";

  return { filename, mime, sizeBytes, kind, ext };
}

// ---------------------------------------------------------------------------
// Formatting: fmtSize, replyLinkLine, summaryText
// ---------------------------------------------------------------------------

// "0B", "512B", "1.5KB", "12MB", "1.25GB" (1024-based, trailing zeros
// trimmed, matching the existing fmtMB style). Unknown size -> "نامشخص".
export function fmtSize(bytes) {
  if (typeof bytes !== "number" || !Number.isFinite(bytes) || bytes < 0) {
    return "نامشخص";
  }
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit++;
  }
  const text = unit === 0
    ? String(Math.round(value))
    : value.toFixed(value >= 100 ? 0 : 2).replace(/\.?0+$/, "");
  return `${text}${units[unit]}`;
}

export function replyLinkLine(link) {
  const clean = typeof link === "string" ? link.trim() : "";
  return clean ? `↩️ در پاسخ به: ${clean}` : "";
}

const KIND_LABELS = {
  photo: ["🖼", "عکس"], image: ["🖼", "عکس"],
  video: ["🎬", "ویدیو"],
  audio: ["🎵", "صدا"], voice: ["🎤", "پیام صوتی"],
  gif: ["🎞", "گیف"], animation: ["🎞", "گیف"],
  sticker: ["🏷", "استیکر"],
  document: ["📄", "فایل"], file: ["📄", "فایل"],
  text: ["📝", "متن"],
};
const CAPTION_SUMMARY_LIMIT = 700;

// Persian summary block for a forwarded post / direct file. Every field is
// optional; empty parts are skipped and an all-empty input returns "".
// Caption is truncated to 700 chars (code points) with an ellipsis so the
// whole block stays usable as a Bale caption.
export function summaryText({
  title, mediaKind, sizeBytes, filename, caption, postLink, replyLink,
} = {}) {
  const lines = [];
  const cleanTitle = typeof title === "string" ? title.trim() : "";
  if (cleanTitle) lines.push(`📢 ${cleanTitle}`);

  const meta = [];
  if (mediaKind) {
    const [emoji, label] = KIND_LABELS[String(mediaKind).toLowerCase()] ||
      ["📄", String(mediaKind)];
    meta.push(`${emoji} ${label}`);
  }
  if (typeof sizeBytes === "number" && Number.isFinite(sizeBytes) && sizeBytes >= 0) {
    meta.push(fmtSize(sizeBytes));
  }
  const cleanFilename = typeof filename === "string" ? filename.trim() : "";
  if (cleanFilename) meta.push(cleanFilename);
  if (meta.length) lines.push(meta.join(" • "));

  const cleanCaption = typeof caption === "string" ? caption.trim() : "";
  if (cleanCaption) {
    const chars = [...cleanCaption];
    lines.push(chars.length > CAPTION_SUMMARY_LIMIT
      ? chars.slice(0, CAPTION_SUMMARY_LIMIT).join("").trimEnd() + "…"
      : cleanCaption);
  }

  const reply = replyLinkLine(replyLink);
  if (reply) lines.push(reply);
  const cleanPostLink = typeof postLink === "string" ? postLink.trim() : "";
  // Last line, Bale-Markdown hyperlink (Bale renders [text](url) with no
  // parse_mode). Parens in the URL would break the link, encode them.
  if (cleanPostLink) {
    const safeUrl = cleanPostLink.replace(/\(/g, "%28").replace(/\)/g, "%29");
    lines.push(`🔗 [مشاهده پست در تلگرام](${safeUrl})`);
  }

  return lines.join("\n");
}
