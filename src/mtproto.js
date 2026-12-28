// Lightweight MTProto 2.0 client core for Cloudflare Workers (Phase 2).
//
// One RPC per outbound WebSocket to the Telegram web DC, using an auth key
// created once outside the Worker (GramJS/teleproto StringSession). No
// dependencies: AES-IGE and the obfuscated abridged transport are
// implemented here; SHA and AES-CTR come from WebCrypto.
//
// Transport framing and session format follow the public MTProto
// documentation; the bunizao/mtproto-workers project (MIT) was used only
// as a reference that this shape fits the Workers free tier.

export const DC_HOSTS = {
  1: "pluto.web.telegram.org",
  2: "venus.web.telegram.org",
  3: "aurora.web.telegram.org",
  4: "vesta.web.telegram.org",
  5: "flora.web.telegram.org",
};

const RPC_RESULT = 0xf35c6d01;
const MSG_CONTAINER = 0x73f1f8dc;
const GZIP_PACKED = 0x3072cfa1;
const BAD_MSG = 0xa7eff811;
const BAD_SALT = 0xedab447b;
const NEW_SESSION = 0x9ec20908;
const MSGS_ACK = 0x62d6b459;
const RPC_ERROR = 0x2144ca19;
const VECTOR = 0x1cb5c415;
const INVOKE_WITH_LAYER = 0xda9b0d0d;
const INIT_CONNECTION = 0xc1cd5ea9;
const UPDATES_STATE = 0xa56c2a3e;
export const TL_LAYER = 237;

// Shared codecs: constructing TextEncoder/TextDecoder per string field
// was pure allocation churn on every RPC body built or error decoded.
const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder();
const EMPTY = new Uint8Array(0);
const PAD = new Uint8Array(3); // zero padding for TL bytes fields (<=3)

function concat(...parts) {
  let len = 0;
  for (const p of parts) len += p.length;
  const out = new Uint8Array(len);
  let off = 0;
  for (const p of parts) { out.set(p, off); off += p.length; }
  return out;
}
const random = (n) => crypto.getRandomValues(new Uint8Array(n));
async function digest(algo, data) {
  return new Uint8Array(await crypto.subtle.digest(algo, data));
}
function equal(a, b) {
  if (a.length !== b.length) return false;
  let d = 0;
  for (let i = 0; i < a.length; i++) d |= a[i] ^ b[i];
  return d === 0;
}
function longBytes(v) {
  const b = new Uint8Array(8);
  new DataView(b.buffer).setBigInt64(0, v, true);
  return b;
}
function intBytes(v) {
  const b = new Uint8Array(4);
  new DataView(b.buffer).setInt32(0, v, true);
  return b;
}

// ---------- AES block cipher (encrypt/decrypt, 256-bit key) ----------
// S-boxes are generated from the GF(2^8) inverse + affine transform so no
// large tables are shipped.
const SBOX = new Uint8Array(256);
const INV_SBOX = new Uint8Array(256);
{
  const p = new Uint8Array(256), q = new Uint8Array(256);
  let x = 1, y = 1;
  do {
    x = x ^ ((x << 1) & 0xff) ^ (x & 0x80 ? 0x1b : 0);
    y ^= (y << 1) & 0xff; y ^= (y << 2) & 0xff; y ^= (y << 4) & 0xff;
    y &= 0xff;
    if (y & 0x80) y ^= 0x09;
    p[x] = y; q[y] = x;
  } while (x !== 1);
  const rotl = (v, n) => ((v << n) | (v >> (8 - n))) & 0xff;
  for (let i = 0; i < 256; i++) {
    const inv = q[i];
    const s = (inv ^ rotl(inv, 1) ^ rotl(inv, 2) ^ rotl(inv, 3) ^ rotl(inv, 4) ^ 0x63) & 0xff;
    SBOX[i] = s; INV_SBOX[s] = i;
  }
}
const RCON = [1, 2, 4, 8, 16, 32, 64];
function expandKey(key) {
  const w = new Uint8Array(240); // 15 round keys * 16
  w.set(key);
  for (let i = 8; i < 60; i++) {
    let t0 = w[(i - 1) * 4], t1 = w[(i - 1) * 4 + 1], t2 = w[(i - 1) * 4 + 2], t3 = w[(i - 1) * 4 + 3];
    if (i % 8 === 0) {
      const r = t0;
      t0 = SBOX[t1] ^ RCON[i / 8 - 1]; t1 = SBOX[t2]; t2 = SBOX[t3]; t3 = SBOX[r];
    } else if (i % 8 === 4) {
      t0 = SBOX[t0]; t1 = SBOX[t1]; t2 = SBOX[t2]; t3 = SBOX[t3];
    }
    w[i * 4] = w[(i - 8) * 4] ^ t0;
    w[i * 4 + 1] = w[(i - 8) * 4 + 1] ^ t1;
    w[i * 4 + 2] = w[(i - 8) * 4 + 2] ^ t2;
    w[i * 4 + 3] = w[(i - 8) * 4 + 3] ^ t3;
  }
  const words = new Uint32Array(60);
  for (let i = 0; i < 60; i++) {
    words[i] = (w[i * 4] << 24) | (w[i * 4 + 1] << 16) | (w[i * 4 + 2] << 8) | w[i * 4 + 3];
  }
  return words;
}
const xtime = (a) => ((a << 1) ^ (a & 0x80 ? 0x1b : 0)) & 0xff;
function mul(a, b) {
  let r = 0;
  while (b) { if (b & 1) r ^= a; a = xtime(a); b >>= 1; }
  return r;
}
// T-tables: one lookup per byte per round (the byte-wise cipher was ~50x
// too slow for decrypting 256KB download chunks inside the CPU budget).
const TE = [new Uint32Array(256), new Uint32Array(256), new Uint32Array(256), new Uint32Array(256)];
const TD = [new Uint32Array(256), new Uint32Array(256), new Uint32Array(256), new Uint32Array(256)];
for (let x = 0; x < 256; x++) {
  const s = SBOX[x], s2 = mul(s, 2), s3 = mul(s, 3);
  TE[0][x] = (s2 << 24) | (s << 16) | (s << 8) | s3;
  TE[1][x] = (s3 << 24) | (s2 << 16) | (s << 8) | s;
  TE[2][x] = (s << 24) | (s3 << 16) | (s2 << 8) | s;
  TE[3][x] = (s << 24) | (s << 16) | (s3 << 8) | s2;
  const v = INV_SBOX[x];
  const m9 = mul(v, 9), m11 = mul(v, 11), m13 = mul(v, 13), m14 = mul(v, 14);
  TD[0][x] = (m14 << 24) | (m9 << 16) | (m13 << 8) | m11;
  TD[1][x] = (m11 << 24) | (m14 << 16) | (m9 << 8) | m13;
  TD[2][x] = (m13 << 24) | (m11 << 16) | (m14 << 8) | m9;
  TD[3][x] = (m9 << 24) | (m13 << 16) | (m11 << 8) | m14;
}
function decryptRoundKeys(words) {
  // Equivalent inverse cipher: middle round keys get InvMixColumns.
  const dw = new Uint32Array(60);
  for (let c = 0; c < 4; c++) { dw[c] = words[56 + c]; dw[56 + c] = words[c]; }
  for (let round = 1; round < 14; round++) {
    for (let c = 0; c < 4; c++) {
      const w = words[(14 - round) * 4 + c];
      const a0 = w >>> 24, a1 = (w >>> 16) & 255, a2 = (w >>> 8) & 255, a3 = w & 255;
      dw[round * 4 + c] =
        ((mul(a0, 14) ^ mul(a1, 11) ^ mul(a2, 13) ^ mul(a3, 9)) << 24) |
        ((mul(a0, 9) ^ mul(a1, 14) ^ mul(a2, 11) ^ mul(a3, 13)) << 16) |
        ((mul(a0, 13) ^ mul(a1, 9) ^ mul(a2, 14) ^ mul(a3, 11)) << 8) |
        (mul(a0, 11) ^ mul(a1, 13) ^ mul(a2, 9) ^ mul(a3, 14));
    }
  }
  return dw;
}
function aesWords(s0, s1, s2, s3, rk, decrypt, out) {
  const T = decrypt ? TD : TE;
  let a0 = s0 ^ rk[0], a1 = s1 ^ rk[1], a2 = s2 ^ rk[2], a3 = s3 ^ rk[3];
  for (let round = 1; round < 14; round++) {
    const o = round * 4;
    let b0, b1, b2, b3;
    if (!decrypt) {
      b0 = T[0][a0 >>> 24] ^ T[1][(a1 >>> 16) & 255] ^ T[2][(a2 >>> 8) & 255] ^ T[3][a3 & 255] ^ rk[o];
      b1 = T[0][a1 >>> 24] ^ T[1][(a2 >>> 16) & 255] ^ T[2][(a3 >>> 8) & 255] ^ T[3][a0 & 255] ^ rk[o + 1];
      b2 = T[0][a2 >>> 24] ^ T[1][(a3 >>> 16) & 255] ^ T[2][(a0 >>> 8) & 255] ^ T[3][a1 & 255] ^ rk[o + 2];
      b3 = T[0][a3 >>> 24] ^ T[1][(a0 >>> 16) & 255] ^ T[2][(a1 >>> 8) & 255] ^ T[3][a2 & 255] ^ rk[o + 3];
    } else {
      b0 = T[0][a0 >>> 24] ^ T[1][(a3 >>> 16) & 255] ^ T[2][(a2 >>> 8) & 255] ^ T[3][a1 & 255] ^ rk[o];
      b1 = T[0][a1 >>> 24] ^ T[1][(a0 >>> 16) & 255] ^ T[2][(a3 >>> 8) & 255] ^ T[3][a2 & 255] ^ rk[o + 1];
      b2 = T[0][a2 >>> 24] ^ T[1][(a1 >>> 16) & 255] ^ T[2][(a0 >>> 8) & 255] ^ T[3][a3 & 255] ^ rk[o + 2];
      b3 = T[0][a3 >>> 24] ^ T[1][(a2 >>> 16) & 255] ^ T[2][(a1 >>> 8) & 255] ^ T[3][a0 & 255] ^ rk[o + 3];
    }
    a0 = b0; a1 = b1; a2 = b2; a3 = b3;
  }
  const S = decrypt ? INV_SBOX : SBOX;
  if (!decrypt) {
    out[0] = ((S[a0 >>> 24] << 24) | (S[(a1 >>> 16) & 255] << 16) | (S[(a2 >>> 8) & 255] << 8) | S[a3 & 255]) ^ rk[56];
    out[1] = ((S[a1 >>> 24] << 24) | (S[(a2 >>> 16) & 255] << 16) | (S[(a3 >>> 8) & 255] << 8) | S[a0 & 255]) ^ rk[57];
    out[2] = ((S[a2 >>> 24] << 24) | (S[(a3 >>> 16) & 255] << 16) | (S[(a0 >>> 8) & 255] << 8) | S[a1 & 255]) ^ rk[58];
    out[3] = ((S[a3 >>> 24] << 24) | (S[(a0 >>> 16) & 255] << 16) | (S[(a1 >>> 8) & 255] << 8) | S[a2 & 255]) ^ rk[59];
  } else {
    out[0] = ((S[a0 >>> 24] << 24) | (S[(a3 >>> 16) & 255] << 16) | (S[(a2 >>> 8) & 255] << 8) | S[a1 & 255]) ^ rk[56];
    out[1] = ((S[a1 >>> 24] << 24) | (S[(a0 >>> 16) & 255] << 16) | (S[(a3 >>> 8) & 255] << 8) | S[a2 & 255]) ^ rk[57];
    out[2] = ((S[a2 >>> 24] << 24) | (S[(a1 >>> 16) & 255] << 16) | (S[(a0 >>> 8) & 255] << 8) | S[a3 & 255]) ^ rk[58];
    out[3] = ((S[a3 >>> 24] << 24) | (S[(a2 >>> 16) & 255] << 16) | (S[(a1 >>> 8) & 255] << 8) | S[a0 & 255]) ^ rk[59];
  }
}
const wordAt = (d, o) => (d[o] << 24) | (d[o + 1] << 16) | (d[o + 2] << 8) | d[o + 3];
function putWord(d, o, w) {
  d[o] = w >>> 24; d[o + 1] = w >>> 16; d[o + 2] = w >>> 8; d[o + 3] = w;
}
// Single-entry AES round-key cache. Per-message MTProto keys are
// derived fresh (random padding -> fresh msg_key), so this only hits
// when the same key is reused (auth-key handshake retries, tests);
// the 32-byte compare that misses is far cheaper than a key expansion.
// Bounded to one key so no key material accumulates in the isolate.
let aesCache = null;
function roundKeys(key, decrypt) {
  if (!aesCache || !equal(aesCache.key, key)) {
    aesCache = { key: key.slice(), enc: expandKey(key), dec: null };
  }
  if (decrypt && !aesCache.dec) aesCache.dec = decryptRoundKeys(aesCache.enc);
  return decrypt ? aesCache.dec : aesCache.enc;
}
// `out` (optional, exactly data.length) lets callers encrypt straight
// into the final packet buffer instead of copying ciphertext after.
export function igeCrypt(data, key, iv, decrypt, out) {
  const rk = roundKeys(key, decrypt);
  if (!out) out = new Uint8Array(data.length);
  const block = new Uint32Array(4);
  let pc0 = wordAt(iv, 0), pc1 = wordAt(iv, 4), pc2 = wordAt(iv, 8), pc3 = wordAt(iv, 12);
  let pp0 = wordAt(iv, 16), pp1 = wordAt(iv, 20), pp2 = wordAt(iv, 24), pp3 = wordAt(iv, 28);
  for (let off = 0; off < data.length; off += 16) {
    const i0 = wordAt(data, off), i1 = wordAt(data, off + 4),
      i2 = wordAt(data, off + 8), i3 = wordAt(data, off + 12);
    if (!decrypt) {
      aesWords(i0 ^ pc0, i1 ^ pc1, i2 ^ pc2, i3 ^ pc3, rk, false, block);
      const o0 = block[0] ^ pp0, o1 = block[1] ^ pp1, o2 = block[2] ^ pp2, o3 = block[3] ^ pp3;
      putWord(out, off, o0); putWord(out, off + 4, o1);
      putWord(out, off + 8, o2); putWord(out, off + 12, o3);
      pp0 = i0; pp1 = i1; pp2 = i2; pp3 = i3;
      pc0 = o0; pc1 = o1; pc2 = o2; pc3 = o3;
    } else {
      aesWords(i0 ^ pp0, i1 ^ pp1, i2 ^ pp2, i3 ^ pp3, rk, true, block);
      const o0 = block[0] ^ pc0, o1 = block[1] ^ pc1, o2 = block[2] ^ pc2, o3 = block[3] ^ pc3;
      putWord(out, off, o0); putWord(out, off + 4, o1);
      putWord(out, off + 8, o2); putWord(out, off + 12, o3);
      pc0 = i0; pc1 = i1; pc2 = i2; pc3 = i3;
      pp0 = o0; pp1 = o1; pp2 = o2; pp3 = o3;
    }
  }
  return out;
}

// ---------- AES-CTR stream for the obfuscated transport ----------
class CtrStream {
  constructor(key, counter) { this.key = key; this.counter = counter; this.used = 0; }
  static async create(key, counter) {
    const k = await crypto.subtle.importKey("raw", new Uint8Array(key), { name: "AES-CTR" }, false, ["encrypt"]);
    return new CtrStream(k, new Uint8Array(counter));
  }
  async apply(data) { return this.applyPrefixed(null, data); }
  // prefix+data as one stream chunk (transport length prefix + packet)
  // without first concatenating them into a throwaway copy. When the
  // stream is block-aligned and there is no prefix, `data` goes to
  // WebCrypto as-is: no padded copy of (potentially 1MB) frames at all.
  async applyPrefixed(prefix, data) {
    const used = this.used;
    const total = (prefix ? prefix.length : 0) + data.length;
    let input;
    if (used === 0 && !prefix) {
      input = data;
    } else {
      input = new Uint8Array(used + total);
      if (prefix) input.set(prefix, used);
      input.set(data, used + (prefix ? prefix.length : 0));
    }
    const counter = this.counter.slice();
    let carry = input.length >>> 4;
    for (let i = 15; i >= 0 && carry > 0; i--) {
      carry += this.counter[i];
      this.counter[i] = carry & 0xff;
      carry = Math.floor(carry / 256);
    }
    this.used = input.length & 15;
    const result = new Uint8Array(await crypto.subtle.encrypt(
      { name: "AES-CTR", counter, length: 128 }, this.key, input));
    return used ? result.subarray(used) : result;
  }
}

// ---------- Session ----------
// Single-entry cache: the same session string is parsed on every
// monitor tick / connection open (base64 decode + 256-byte copy each
// time). The returned object is shared and must be treated as
// immutable; nothing in the relay mutates dcId/authKey.
let sessionCache = null;
export function parseSession(value) {
  if (sessionCache && sessionCache.value === value) return sessionCache.parsed;
  if (!value || value[0] !== "1") throw new Error("unsupported session format");
  const binary = atob(value.slice(1).trim());
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  const view = new DataView(bytes.buffer);
  const dcId = view.getUint8(0);
  const addrLen = view.getInt16(1, false);
  const authKey = bytes.slice(1 + 2 + addrLen + 2);
  if (!DC_HOSTS[dcId] || authKey.length !== 256) throw new Error("invalid session payload");
  const parsed = { dcId, authKey };
  sessionCache = { value, parsed };
  return parsed;
}

// auth_key_id = last 8 bytes of SHA-1(authKey), recomputed on every
// connection open before. Cached against a private copy of the key
// (byte compare, so a caller mutating its array cannot poison it);
// one entry only, matching the session cache above. Cross-DC keys
// simply replace the entry and recompute.
let authKeyIdCache = null;
async function authKeyIdFor(authKey) {
  if (authKeyIdCache && equal(authKeyIdCache.key, authKey)) return authKeyIdCache.id;
  const id = (await digest("SHA-1", authKey)).slice(-8);
  authKeyIdCache = { key: authKey.slice(), id };
  return id;
}

// ---------- Obfuscated abridged transport over outbound WebSocket ----------
class Transport {
  constructor() {
    this.buffer = EMPTY;
    this.bufferOff = 0; // consumed prefix of buffer (avoids re-slicing)
    this.packets = [];
    this.waiters = [];
    this.chain = Promise.resolve();
    this.sendChain = Promise.resolve();
    this.closed = true;
  }
  async connect(host, timeoutMs) {
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), Math.max(timeoutMs, 0));
    let response;
    try {
      response = await fetch(`https://${host}/apiws`, {
        signal: ctl.signal,
        headers: { Upgrade: "websocket", "Sec-WebSocket-Protocol": "binary" },
      });
    } finally { clearTimeout(timer); }
    const socket = response.webSocket;
    if (!socket) throw new Error(`websocket upgrade failed: ${response.status}`);

    let header = random(64);
    const forbidden = (h) => {
      const first = new DataView(h.buffer, h.byteOffset).getUint32(0, false);
      return h[0] === 0xef || first === 0x44414548 || first === 0x54534f50 ||
        first === 0x20544547 || first === 0xeeeeeeee ||
        h.subarray(4, 8).every((b) => b === 0);
    };
    while (forbidden(header)) header = random(64);
    const reversed = header.slice(8, 56).reverse();
    this.enc = await CtrStream.create(header.slice(8, 40), header.slice(40, 56));
    this.dec = await CtrStream.create(reversed.slice(0, 32), reversed.slice(32, 48));
    header.set([0xef, 0xef, 0xef, 0xef], 56);
    const encrypted = await this.enc.apply(header);
    header.set(encrypted.subarray(56, 64), 56);

    this.socket = socket;
    this.closed = false;
    socket.binaryType = "arraybuffer";
    socket.addEventListener("message", (event) => {
      if (typeof event.data === "string") { this.fail(new Error("text frame from telegram")); return; }
      const data = new Uint8Array(event.data);
      this.chain = this.chain.then(() => this.receive(data))
        .catch((e) => this.fail(e instanceof Error ? e : new Error(String(e))));
    });
    socket.addEventListener("close", () => { this.chain = this.chain.then(() => this.fail()); });
    socket.addEventListener("error", () => this.fail(new Error("websocket error")));
    socket.accept();
    socket.send(header);
  }
  send(packet) {
    const run = async () => {
      if (this.closed) throw new Error("transport closed");
      const words = packet.length / 4;
      const prefix = words < 127
        ? new Uint8Array([words])
        : new Uint8Array([0x7f, words & 0xff, (words >>> 8) & 0xff, (words >>> 16) & 0xff]);
      this.socket.send(await this.enc.applyPrefixed(prefix, packet));
    };
    this.sendChain = this.sendChain.then(run, run);
    return this.sendChain;
  }
  receivePacket(timeoutMs) {
    const ready = this.packets.shift();
    if (ready) return Promise.resolve(ready);
    if (this.closed) return Promise.reject(new Error("transport closed"));
    return new Promise((resolve, reject) => {
      const waiter = { resolve, reject, timer: null };
      waiter.timer = setTimeout(() => {
        this.waiters = this.waiters.filter((w) => w !== waiter);
        reject(new Error("telegram response timeout"));
      }, Math.max(timeoutMs, 0));
      this.waiters.push(waiter);
    });
  }
  async receive(encrypted) {
    const plain = await this.dec.apply(encrypted);
    if (this.bufferOff === this.buffer.length) {
      // Nothing buffered: adopt the decrypted chunk as-is.
      this.buffer = plain;
      this.bufferOff = 0;
    } else {
      // Partial frame buffered: join it with the new chunk (the only
      // copy on this path; complete frames below are handed out as
      // views into the buffer, which is never mutated in place).
      this.buffer = concat(this.buffer.subarray(this.bufferOff), plain);
      this.bufferOff = 0;
    }
    for (;;) {
      const off = this.bufferOff;
      const avail = this.buffer.length - off;
      if (avail < 1) break;
      const first = this.buffer[off];
      const prefixLen = first === 0x7f ? 4 : 1;
      if (avail < prefixLen) break;
      const words = first === 0x7f
        ? this.buffer[off + 1] | (this.buffer[off + 2] << 8) | (this.buffer[off + 3] << 16)
        : first;
      if (words === 0 || first > 0x7f) throw new Error("invalid abridged frame");
      const total = prefixLen + words * 4;
      if (avail < total) break;
      const packet = this.buffer.subarray(off + prefixLen, off + total);
      this.bufferOff = off + total;
      const waiter = this.waiters.shift();
      if (waiter) { clearTimeout(waiter.timer); waiter.resolve(packet); }
      else this.packets.push(packet);
    }
    if (this.bufferOff === this.buffer.length) {
      // Fully consumed: drop the reference so a 1MB chunk buffer is
      // not retained by the transport between frames.
      this.buffer = EMPTY;
      this.bufferOff = 0;
    }
  }
  fail(error) {
    const wasClosed = this.closed;
    this.closed = true;
    this.buffer = EMPTY;
    this.bufferOff = 0;
    this.packets.length = 0;
    if (!wasClosed && this.onClose) { try { this.onClose(); } catch {} }
    for (const w of this.waiters.splice(0)) {
      clearTimeout(w.timer);
      w.reject(error || new Error("transport closed"));
    }
  }
  close() {
    if (this.closed) return;
    try { this.socket.close(1000, "done"); } catch { /* already gone */ }
    this.fail();
  }
}

// ---------- Minimal TL writer / readers for the methods we use ----------
class Writer {
  constructor() { this.parts = []; }
  uint(v) { const b = new Uint8Array(4); new DataView(b.buffer).setUint32(0, v >>> 0, true); this.parts.push(b); return this; }
  int(v) { this.parts.push(intBytes(v)); return this; }
  long(v) { this.parts.push(longBytes(v)); return this; }
  string(s) { return this.bytes(TEXT_ENCODER.encode(s)); }
  bytes(data) {
    const head = data.length <= 253 ? new Uint8Array([data.length])
      : new Uint8Array([254, data.length & 0xff, (data.length >>> 8) & 0xff, (data.length >>> 16) & 0xff]);
    const pad = (4 - ((head.length + data.length) % 4)) % 4;
    if (pad) this.parts.push(head, data, PAD.subarray(0, pad));
    else this.parts.push(head, data);
    return this;
  }
  raw(data) { this.parts.push(data); return this; }
  result() { return concat(...this.parts); }
}
function readTlBytes(data, offset) {
  const first = data[offset];
  const head = first === 254 ? 4 : 1;
  const len = first === 254 ? data[offset + 1] | (data[offset + 2] << 8) | (data[offset + 3] << 16) : first;
  return data.subarray(offset + head, offset + head + len);
}
async function gunzip(data) {
  const stream = new Blob([data]).stream().pipeThrough(new DecompressionStream("gzip"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

export function wrapInitConnection(body, apiId) {
  return new Writer()
    .uint(INVOKE_WITH_LAYER).int(TL_LAYER)
    .uint(INIT_CONNECTION).uint(0).int(apiId)
    .string("Cloudflare Worker").string("workerd").string("tg-bale-relay")
    .string("en").string("").string("en")
    .raw(body).result();
}
function encodeMsgsAck(ids) {
  const w = new Writer().uint(MSGS_ACK).uint(VECTOR).uint(ids.length);
  for (const id of ids) w.long(id);
  return w.result();
}

export class RpcError extends Error {
  constructor(code, text) {
    super(`rpc ${code}: ${text}`);
    this.name = "RpcError";
    this.code = code;
    this.text = text;
  }
}

async function decodeResult(data, decode) {
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  const ctor = view.getUint32(0, true);
  if (ctor === GZIP_PACKED) return decodeResult(await gunzip(readTlBytes(data, 4)), decode);
  if (ctor === RPC_ERROR) {
    throw new RpcError(view.getInt32(4, true), TEXT_DECODER.decode(readTlBytes(data, 8)));
  }
  if (decode) return decode(data);
  if (ctor === UPDATES_STATE) {
    return {
      _: "updates.state",
      pts: view.getInt32(4, true),
      qts: view.getInt32(8, true),
      date: view.getInt32(12, true),
      seq: view.getInt32(16, true),
      unreadCount: view.getInt32(20, true),
    };
  }
  return { _: "unknown", constructor: ctor.toString(16) };
}

// ---------- MTProto 2.0 message layer ----------
async function deriveKeyIv(authKey, msgKey, outgoing) {
  const x = outgoing ? 0 : 8;
  const aIn = new Uint8Array(52);
  aIn.set(msgKey);
  aIn.set(authKey.subarray(x, x + 36), 16);
  const bIn = new Uint8Array(52);
  bIn.set(authKey.subarray(x + 40, x + 76));
  bIn.set(msgKey, 36);
  const [a, b] = await Promise.all([
    digest("SHA-256", aIn),
    digest("SHA-256", bIn),
  ]);
  const key = new Uint8Array(32);
  key.set(a.subarray(0, 8));
  key.set(b.subarray(8, 24), 8);
  key.set(a.subarray(24, 32), 24);
  const iv = new Uint8Array(32);
  iv.set(b.subarray(0, 8));
  iv.set(a.subarray(8, 24), 8);
  iv.set(b.subarray(24, 32), 24);
  return { key, iv };
}
async function encryptMessage(authKey, authKeyId, salt, sessionId, msgId, seq, body) {
  const base = 32 + body.length;
  const pad = 12 + ((16 - ((base + 12) % 16)) % 16);
  const innerLen = base + pad;
  // The msg_key hash input is authKey[88:120] || inner, so build the
  // inner plaintext inside that buffer: body is copied once total
  // (not header-concat + hash-concat + packet-concat as before), and
  // IGE encrypts straight into the final packet buffer.
  const hashInput = new Uint8Array(32 + innerLen);
  hashInput.set(authKey.subarray(88, 120));
  const inner = hashInput.subarray(32);
  const view = new DataView(inner.buffer, inner.byteOffset, innerLen);
  view.setBigInt64(0, salt, true);
  view.setBigInt64(8, sessionId, true);
  view.setBigInt64(16, msgId, true);
  view.setInt32(24, seq, true);
  view.setInt32(28, body.length, true);
  inner.set(body, 32);
  crypto.getRandomValues(inner.subarray(base));
  const msgKey = (await digest("SHA-256", hashInput)).subarray(8, 24);
  const { key, iv } = await deriveKeyIv(authKey, msgKey, true);
  const packet = new Uint8Array(24 + innerLen);
  packet.set(authKeyId);
  packet.set(msgKey, 8);
  igeCrypt(inner, key, iv, false, packet.subarray(24));
  return packet;
}
async function decryptMessage(packet, authKey, authKeyId, sessionId) {
  if (packet.length === 4) {
    const code = Math.abs(new DataView(packet.buffer, packet.byteOffset).getInt32(0, true));
    const err = new Error(`transport error ${code}`);
    err.name = "TransportError";
    throw err;
  }
  if (!equal(packet.subarray(0, 8), authKeyId)) throw new Error("unexpected auth key id");
  const msgKey = packet.subarray(8, 24);
  const { key, iv } = await deriveKeyIv(authKey, msgKey, false);
  const inner = igeCrypt(packet.subarray(24), key, iv, true);
  // WebCrypto has no incremental hash, so verifying msg_key needs
  // authKey[96:128] || inner contiguous: one copy of the plaintext.
  const hashInput = new Uint8Array(32 + inner.length);
  hashInput.set(authKey.subarray(96, 128));
  hashInput.set(inner, 32);
  const expected = (await digest("SHA-256", hashInput)).subarray(8, 24);
  if (!equal(msgKey, expected)) throw new Error("msg_key mismatch");
  const view = new DataView(inner.buffer, inner.byteOffset, inner.byteLength);
  const salt = view.getBigInt64(0, true);
  if (view.getBigInt64(8, true) !== sessionId) throw new Error("session id mismatch");
  const msgId = view.getBigInt64(16, true);
  const seq = view.getInt32(24, true);
  const len = view.getInt32(28, true);
  const pad = inner.length - 32 - len;
  if (len <= 0 || len % 4 !== 0 || pad < 12 || pad > 1024) throw new Error("invalid message length");
  return { salt, msgId, seq, body: inner.subarray(32, 32 + len) };
}

function nextMsgId(previous) {
  let value = ((BigInt(Date.now()) << 32n) / 1000n) & ~3n;
  if (value <= previous) value = previous + 4n;
  return value;
}

// Collect protocol events from a message body. decodeFor(requestId)
// returns the result decoder registered for that request (or null).
async function readEvents(body, ackIds, decodeFor) {
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
  const ctor = view.getUint32(0, true);
  if (ctor === MSG_CONTAINER) {
    const count = view.getInt32(4, true);
    let off = 8;
    const events = [];
    for (let i = 0; i < count; i++) {
      const msgId = view.getBigInt64(off, true);
      const seq = view.getInt32(off + 8, true);
      const len = view.getInt32(off + 12, true);
      const inner = body.subarray(off + 16, off + 16 + len);
      if (seq % 2 === 1) ackIds.push(msgId);
      for (const event of await readEvents(inner, ackIds, decodeFor)) events.push(event);
      off += 16 + len;
    }
    return events;
  }
  if (ctor === RPC_RESULT) {
    const requestId = view.getBigInt64(4, true);
    const decode = decodeFor(requestId);
    if (decode === undefined) return [];
    return [{ requestId, result: await decodeResult(body.subarray(12), decode) }];
  }
  if (ctor === BAD_SALT) {
    return [{ requestId: view.getBigInt64(4, true), retry: true, salt: view.getBigInt64(20, true) }];
  }
  if (ctor === BAD_MSG) {
    const requestId = view.getBigInt64(4, true);
    const code = view.getInt32(16, true);
    if (code === 16 || code === 17) return [{ requestId, retry: true }];
    return [{ requestId, error: new Error(`bad_msg_notification ${code}`) }];
  }
  if (ctor === NEW_SESSION) return [{ salt: view.getBigInt64(20, true) }];
  if (ctor === GZIP_PACKED) return readEvents(await gunzip(readTlBytes(body, 4)), ackIds, decodeFor);
  return []; // acks and unrelated updates are ignored
}

/**
 * A reusable MTProto connection: many sequential or pipelined RPCs over
 * one outbound WebSocket. Reconnecting per 1MB download chunk cost
 * ~0.55s of TLS/WebSocket/init overhead per chunk (~0.9MB/s ceiling);
 * reusing connections (and running several in parallel) removes that.
 */
export class MtConnection {
  constructor(auth, serverSalt, apiId) {
    this.dcId = auth.dcId;
    this.authKey = auth.authKey;
    this.salt = serverSalt ? BigInt(serverSalt) : 0n;
    this.apiId = apiId || 0;
    this.sessionId = new DataView(random(8).buffer).getBigInt64(0, true);
    this.transport = new Transport();
    this.pending = new Map();
    this.ackIds = [];
    this.lastMsgId = 0n;
    this.contentCount = 0;
    this.requestMessages = 0;
    this.responseBytes = 0;
    this.firstCall = true;
    this.failed = null;
  }
  get closed() { return this.transport.closed || !!this.failed; }
  get serverSalt() { return this.salt.toString(); }
  static async open(sessionValue, options = {}) {
    const auth = options.auth || parseSession(sessionValue);
    const conn = new MtConnection(auth, options.serverSalt, options.apiId);
    conn.authKeyId = await authKeyIdFor(conn.authKey);
    await conn.transport.connect(DC_HOSTS[conn.dcId], options.timeoutMs || 15000);
    if (options.onSocketOpen) options.onSocketOpen();
    if (options.onSocketClose) conn.transport.onClose = options.onSocketClose;
    conn.reader = conn.readLoop();
    return conn;
  }
  async readLoop() {
    try {
      for (;;) {
        const packet = await this.transport.receivePacket(120_000);
        this.responseBytes += packet.length;
        const env = await decryptMessage(packet, this.authKey, this.authKeyId, this.sessionId);
        this.salt = env.salt;
        if (env.seq % 2 === 1) this.ackIds.push(env.msgId);
        const events = await readEvents(env.body, this.ackIds,
          (id) => (this.pending.has(id) ? this.pending.get(id).decode : undefined));
        for (const event of events) {
          if (event.salt !== undefined) this.salt = event.salt;
          if (event.requestId === undefined) continue;
          const entry = this.pending.get(event.requestId);
          if (!entry) continue;
          this.pending.delete(event.requestId);
          if (event.result !== undefined) {
            clearTimeout(entry.timer);
            entry.resolve(event.result);
          } else if (event.retry) {
            if (++entry.attempt >= 3) {
              clearTimeout(entry.timer);
              entry.reject(new Error("telegram rejected the request repeatedly"));
            } else {
              this.sendEntry(entry).catch((e) => { clearTimeout(entry.timer); entry.reject(e); });
            }
          } else if (event.error) {
            clearTimeout(entry.timer);
            entry.reject(event.error);
          }
        }
        if (this.ackIds.length >= 8) await this.sendAck().catch(() => {});
      }
    } catch (err) {
      this.failed = err instanceof Error ? err : new Error(String(err));
      for (const entry of this.pending.values()) {
        clearTimeout(entry.timer);
        entry.reject(this.failed);
      }
      this.pending.clear();
    }
  }
  async sendAck() {
    if (!this.ackIds.length || this.transport.closed) return;
    const ids = [...new Set(this.ackIds.splice(0))];
    const ackId = nextMsgId(this.lastMsgId);
    this.lastMsgId = ackId;
    const packet = await encryptMessage(this.authKey, this.authKeyId, this.salt,
      this.sessionId, ackId, this.contentCount * 2, encodeMsgsAck(ids));
    await this.transport.send(packet);
  }
  async sendEntry(entry) {
    const requestId = nextMsgId(this.lastMsgId);
    this.lastMsgId = requestId;
    const seq = this.contentCount * 2 + 1;
    this.contentCount++;
    this.pending.set(requestId, entry);
    this.requestMessages++;
    const packet = await encryptMessage(this.authKey, this.authKeyId, this.salt,
      this.sessionId, requestId, seq, entry.body);
    await this.transport.send(packet);
  }
  call(body, options = {}) {
    if (this.closed) return Promise.reject(this.failed || new Error("transport closed"));
    // No initConnection wrap on the first call: with an existing auth
    // key Telegram already knows the layer for this key, so the first
    // real RPC goes out directly (one less wrapped layer to build and
    // parse per fresh connection, ~8640 monitor connections/day).
    // If Telegram does demand initialization (CONNECTION_NOT_INITED),
    // resend the same body wrapped once and remember for this
    // connection. options.initConnection forces the wrap up front.
    const wrap = this.apiId && (options.initConnection || this.needsInit);
    const sendBody = wrap ? wrapInitConnection(body, this.apiId) : body;
    this.firstCall = false;
    return new Promise((resolve, reject) => {
      const entry = { body: sendBody, decode: options.decode || null, resolve, reject, attempt: 0, timer: null };
      entry.timer = setTimeout(() => {
        for (const [id, e] of this.pending) if (e === entry) this.pending.delete(id);
        reject(new Error("telegram response timeout"));
      }, options.timeoutMs || 30000);
      this.sendEntry(entry).catch((e) => { clearTimeout(entry.timer); reject(e); });
    }).catch((err) => {
      if (!wrap && this.apiId && !this.closed
          && /CONNECTION_NOT_INITED/i.test(String((err && err.message) || err))) {
        this.needsInit = true;
        return this.call(body, { ...options, initConnection: true });
      }
      throw err;
    });
  }
  close() {
    // No ack flush on close: it cost a full encrypted round-trip
    // (hash + IGE + CTR + socket write) on every short-lived monitor
    // connection for ids the server no longer needs once the socket
    // is gone. Batched acks during the connection's life (readLoop,
    // >=8 ids) are unchanged.
    this.transport.close();
  }
}

/**
 * One RPC over a fresh socket. `body` is a serialized TL method.
 * Returns { value, serverSalt, dcId, requestMessages, responseBytes }.
 */
export async function invoke(sessionValue, body, options = {}) {
  const conn = await MtConnection.open(sessionValue, options);
  try {
    const value = await conn.call(body, options);
    return {
      value, serverSalt: conn.serverSalt, dcId: conn.dcId,
      requestMessages: conn.requestMessages, responseBytes: conn.responseBytes,
    };
  } finally {
    conn.close();
  }
}


export const sha1 = (data) => digest("SHA-1", data);
export const sha256 = (data) => digest("SHA-256", data);
export const randomBytes = random;

/**
 * One unencrypted RPC (auth key creation handshake) to a DC.
 * Returns the raw TL body of the answer.
 */
// Auth-key creation is a multi-step DH handshake that must run over
// ONE connection: doing each step on a fresh socket to a web-DC
// cluster can register the key on a different server than the one
// later used for getFile, which then answers transport error -404
// (auth key not found) forever.
export class MtUnencryptedConnection {
  static async open(dcId, timeoutMs = 15000) {
    const conn = new MtUnencryptedConnection();
    conn.transport = new Transport();
    conn.lastMsgId = 0n;
    await conn.transport.connect(DC_HOSTS[dcId], timeoutMs);
    return conn;
  }
  async call(body, timeoutMs = 15000) {
    const deadline = Date.now() + timeoutMs;
    const msgId = nextMsgId(this.lastMsgId);
    this.lastMsgId = msgId;
    const packet = new Uint8Array(20 + body.length);
    const packetView = new DataView(packet.buffer);
    packetView.setBigInt64(8, msgId, true);
    packetView.setInt32(16, body.length, true);
    packet.set(body, 20);
    await this.transport.send(packet);
    for (;;) {
      const answer = await this.transport.receivePacket(deadline - Date.now());
      if (answer.length === 4) {
        const code = Math.abs(new DataView(answer.buffer, answer.byteOffset).getInt32(0, true));
        throw new Error(`transport error ${code}`);
      }
      const view = new DataView(answer.buffer, answer.byteOffset, answer.byteLength);
      const len = view.getInt32(16, true);
      return answer.subarray(20, 20 + len);
    }
  }
  close() { this.transport.close(); }
}

