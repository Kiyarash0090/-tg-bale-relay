// Minimal TL reader/writer + parsers for the objects the relay needs
// (updates difference, messages, photo/document media, upload results).
// Everything else is skipped generically via the compact schema layouts.

import { TL_SCHEMA } from "./tl-schema.js";

// Shared codecs: a fresh TextEncoder/TextDecoder per string field was
// pure allocation churn in message parsing/encoding hot paths.
const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder();
const PAD = new Uint8Array(3); // zero padding for TL bytes fields (<=3)

// Precompiled schema layouts. Spec grammar: "#" flag word, optional
// "v"/"V" vector prefix, one field code, optional "?<flagsField>.<bit>"
// condition. Compiling once at module load means skipping an object
// walks a flat descriptor array instead of re-scanning the spec string
// character by character (with string concatenation for the condition)
// on every object of every difference/dialogs page.
function compileSpec(spec) {
  const fields = [];
  let flagSlots = 0;
  let fieldIndex = 0;
  let i = 0;
  while (i < spec.length) {
    const ch = spec[i];
    if (ch === "#") {
      fields.push({ flag: fieldIndex });
      if (fieldIndex + 1 > flagSlots) flagSlots = fieldIndex + 1;
      fieldIndex++; i++; continue;
    }
    let vector = 0; // 0 none, 1 boxed vector, 2 bare vector
    if (ch === "v" || ch === "V") { vector = ch === "v" ? 1 : 2; i++; }
    const code = spec[i]; i++;
    let condFlag = -1;
    let condMask = 0;
    if (spec[i] === "?") {
      i++;
      let ff = 0;
      while (spec[i] !== ".") { ff = ff * 10 + (spec.charCodeAt(i) - 48); i++; }
      i++;
      let bit = 0;
      while (i < spec.length && spec[i] >= "0" && spec[i] <= "9") {
        bit = bit * 10 + (spec.charCodeAt(i) - 48); i++;
      }
      condFlag = ff;
      condMask = 1 << bit;
    }
    fieldIndex++;
    fields.push({ code, vector, condFlag, condMask });
  }
  return { spec, fields, flagSlots };
}
const SCHEMA = new Map();
for (const entry of TL_SCHEMA.split(";")) {
  if (!entry) continue;
  const i = entry.indexOf(":");
  SCHEMA.set(parseInt(entry.slice(0, i), 16), compileSpec(entry.slice(i + 1)));
}
// Cache for skipFields(specString) callers outside the schema map.
const SPEC_CACHE = new Map();
function compiledSpec(spec) {
  let compiled = SPEC_CACHE.get(spec);
  if (!compiled) {
    compiled = compileSpec(spec);
    SPEC_CACHE.set(spec, compiled);
  }
  return compiled;
}

export class Reader {
  constructor(data, offset = 0) {
    this.data = data;
    this.off = offset;
    this.view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  }
  u32() { const v = this.view.getUint32(this.off, true); this.off += 4; return v; }
  i32() { const v = this.view.getInt32(this.off, true); this.off += 4; return v; }
  i64() { const v = this.view.getBigInt64(this.off, true); this.off += 8; return v; }
  f64() { const v = this.view.getFloat64(this.off, true); this.off += 8; return v; }
  raw(n) { const v = this.data.subarray(this.off, this.off + n); this.off += n; return v; }
  bytes() {
    const first = this.data[this.off];
    const head = first === 254 ? 4 : 1;
    const len = first === 254
      ? this.data[this.off + 1] | (this.data[this.off + 2] << 8) | (this.data[this.off + 3] << 16)
      : first;
    const out = this.data.subarray(this.off + head, this.off + head + len);
    this.off += head + len + ((4 - ((head + len) % 4)) % 4);
    return out;
  }
  // Advance past a bytes/string field without materializing it:
  // discarded fields (post author, rank, language, ...) were being
  // UTF-8 decoded just to throw the string away.
  skipBytes() {
    const first = this.data[this.off];
    const head = first === 254 ? 4 : 1;
    const len = first === 254
      ? this.data[this.off + 1] | (this.data[this.off + 2] << 8) | (this.data[this.off + 3] << 16)
      : first;
    this.off += head + len + ((4 - ((head + len) % 4)) % 4);
  }
  string() { return TEXT_DECODER.decode(this.bytes()); }
  bool() { return this.u32() === 0x997275b5; }
  vectorHeader(bare = false) {
    if (!bare) {
      const ctor = this.u32();
      if (ctor !== 0x1cb5c415) throw new Error(`expected vector, got ${ctor.toString(16)}`);
    }
    return this.i32();
  }
  peekCtor() { return this.view.getUint32(this.off, true); }

  skipField(code) {
    switch (code) {
      case "i": this.off += 4; break;
      case "l": case "d": this.off += 8; break;
      case "s": case "b": this.skipBytes(); break;
      case "B": this.off += 4; break;
      case "x": this.off += 16; break;
      case "y": this.off += 32; break;
      case "o": this.skipObject(); break;
      case "t": break;
      default: throw new Error(`bad tl code ${code}`);
    }
  }
  skipObject() {
    const ctor = this.u32();
    this.skipFieldsFromCtor(ctor);
  }
  skipFieldsFromCtor(ctor) {
    const compiled = SCHEMA.get(ctor);
    if (compiled === undefined) throw new Error(`unknown tl constructor ${ctor.toString(16)}`);
    this.skipFields(compiled);
  }
  // Accepts a precompiled layout (schema path) or a raw spec string.
  skipFields(spec) {
    const compiled = typeof spec === "string" ? compiledSpec(spec) : spec;
    const flags = compiled.flagSlots ? new Array(compiled.flagSlots) : null;
    for (const field of compiled.fields) {
      if (field.flag !== undefined) { flags[field.flag] = this.i32(); continue; }
      if (field.condFlag >= 0
          && !((flags[field.condFlag] || 0) & field.condMask)) continue;
      if (field.vector) {
        const n = this.vectorHeader(field.vector === 2);
        for (let k = 0; k < n; k++) this.skipField(field.code);
      } else {
        this.skipField(field.code);
      }
    }
  }
  skipVector() {
    const n = this.vectorHeader();
    for (let k = 0; k < n; k++) this.skipObject();
  }
}

export class Writer {
  constructor() { this.parts = []; }
  uint(v) { const b = new Uint8Array(4); new DataView(b.buffer).setUint32(0, v >>> 0, true); this.parts.push(b); return this; }
  int(v) { const b = new Uint8Array(4); new DataView(b.buffer).setInt32(0, v, true); this.parts.push(b); return this; }
  long(v) { const b = new Uint8Array(8); new DataView(b.buffer).setBigInt64(0, BigInt(v), true); this.parts.push(b); return this; }
  raw(data) { this.parts.push(data); return this; }
  bytes(data) {
    const head = data.length <= 253 ? new Uint8Array([data.length])
      : new Uint8Array([254, data.length & 0xff, (data.length >>> 8) & 0xff, (data.length >>> 16) & 0xff]);
    const pad = (4 - ((head.length + data.length) % 4)) % 4;
    if (pad) this.parts.push(head, data, PAD.subarray(0, pad));
    else this.parts.push(head, data);
    return this;
  }
  string(s) { return this.bytes(TEXT_ENCODER.encode(s)); }
  result() {
    let len = 0;
    for (const p of this.parts) len += p.length;
    const out = new Uint8Array(len);
    let off = 0;
    for (const p of this.parts) { out.set(p, off); off += p.length; }
    return out;
  }
}

export const b64 = (bytes) => {
  let s = "";
  for (let i = 0; i < bytes.length; i += 8192) s += String.fromCharCode(...bytes.subarray(i, i + 8192));
  return btoa(s);
};
export const unb64 = (s) => {
  const bin = atob(s || "");
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
};

// ---------- method encoders ----------
export const encodeGetState = () => new Writer().uint(0xedd4882a).result();
export function encodeGetDifference({ pts, date, qts }) {
  // flags: ptsLimit present (bit1)
  return new Writer().uint(0x19c2f763).int(2).int(pts).int(100).int(date).int(qts).result();
}
export function encodeGetChannelDifference(channelId, accessHash, pts, limit = 100) {
  return new Writer().uint(0x03173d78).int(0)
    .uint(0xf35aec28).long(channelId).long(accessHash) // inputChannel
    .uint(0x94d42ee7) // channelMessagesFilterEmpty
    .int(pts).int(limit).result();
}
// channels.readHistory#cc104937 channel:InputChannel max_id:int = Bool
export function encodeReadHistory(channelId, accessHash, maxId) {
  return new Writer().uint(0xcc104937)
    .uint(0xf35aec28).long(channelId).long(accessHash) // inputChannel
    .int(maxId).result();
}
export function parseBool(data) {
  return new Reader(data).bool();
}
export function encodeExportAuthorization(dcId) {
  return new Writer().uint(0xe5bfffcd).int(dcId).result();
}
export function encodeImportAuthorization(id, bytes) {
  return new Writer().uint(0xa57a7dad).long(id).bytes(bytes).result();
}
export function encodeGetFile(location, offset, limit, flags = 1) {
  const w = new Writer().uint(0xbe5335be).int(flags); // precise only, no CDN
  if (location.type === "document") {
    w.uint(0xbad07584).long(location.id).long(location.accessHash)
      .bytes(unb64(location.fileReference)).string(location.thumbSize || "");
  } else {
    w.uint(0x40181ffe).long(location.id).long(location.accessHash)
      .bytes(unb64(location.fileReference)).string(location.thumbSize || "");
  }
  return w.long(offset).int(limit).result();
}

// ---------- object parsers ----------
function parsePeer(r) {
  const ctor = r.u32();
  const id = r.i64();
  const kind = ctor === 0xa2a5371e ? "channel" : ctor === 0x36c6019a ? "chat" : "user";
  return { kind, id: id.toString() };
}

export function parsePhotoSize(r) {
  const ctor = r.u32();
  if (ctor === 0x75c78e60) { // photoSize
    return { type: r.string(), w: r.i32(), h: r.i32(), size: r.i32() };
  }
  if (ctor === 0x021e1ad6) { // photoCachedSize
    const type = r.string(), w = r.i32(), h = r.i32(), bytes = r.bytes();
    return { type, w, h, size: bytes.length, cached: b64(bytes) };
  }
  if (ctor === 0xe0b0bc2e) { // photoStrippedSize
    const type = r.string(), bytes = r.bytes();
    return { type, w: 0, h: 0, size: bytes.length, stripped: true };
  }
  if (ctor === 0xfa3efb95) { // photoSizeProgressive
    const type = r.string(), w = r.i32(), h = r.i32();
    const n = r.vectorHeader();
    let size = 0;
    for (let i = 0; i < n; i++) size = Math.max(size, r.i32());
    return { type, w, h, size, progressive: true };
  }
  if (ctor === 0xd8214d41) { // photoPathSize: type:string bytes:bytes
    // Vector-outline thumbnail (common on sticker/document thumbs).
    // Not a downloadable raster size: consume and mark unusable.
    const type = r.string(), bytes = r.bytes();
    return { type, w: 0, h: 0, size: bytes.length, stripped: true, path: true };
  }
  if (ctor === 0x0e17e23c) return { type: r.string(), w: 0, h: 0, size: 0 };
  // Unknown/future photoSize constructor: skip it generically via the
  // schema when we know its layout, and report an unusable size instead
  // of crashing the whole monitoring round (this exact failure stalled
  // monitoring on 2026-12-27: unknown photoSize d8214d41).
  if (SCHEMA.has(ctor)) {
    r.skipFieldsFromCtor(ctor);
    return { type: "", w: 0, h: 0, size: 0, stripped: true, unknown: ctor.toString(16) };
  }
  throw new Error(`unknown photoSize ${ctor.toString(16)}`);
}

function parsePhoto(r) {
  const ctor = r.u32();
  if (ctor === 0x2331b22d) { r.i64(); return null; } // photoEmpty
  if (ctor !== 0xfb197a65) {
    // Future photo constructor: skip generically, treat as no media
    // rather than crashing the monitoring round.
    if (SCHEMA.has(ctor)) { r.skipFieldsFromCtor(ctor); return null; }
    throw new Error(`unknown photo ${ctor.toString(16)}`);
  }
  const flags = r.i32();
  const id = r.i64(), accessHash = r.i64(), fileReference = r.bytes();
  r.i32(); // date
  const n = r.vectorHeader();
  const sizes = [];
  for (let i = 0; i < n; i++) sizes.push(parsePhotoSize(r));
  if (flags & 2) { const m = r.vectorHeader(); for (let i = 0; i < m; i++) r.skipObject(); }
  const dcId = r.i32();
  // Largest usable size (earliest wins ties, as the stable sort did)
  // without filter/sort allocations per photo.
  let usable = null;
  for (const s of sizes) {
    if (!s.stripped && s.size > 0 && (!usable || s.size > usable.size)) usable = s;
  }
  if (!usable) return null;
  return {
    kind: "photo", dcId, size: usable.size, w: usable.w, h: usable.h,
    mime: "image/jpeg", fileName: `photo_${id}.jpg`,
    location: {
      type: "photo", id: id.toString(), accessHash: accessHash.toString(),
      fileReference: b64(fileReference), thumbSize: usable.type,
    },
    cached: usable.cached || null,
  };
}

export function parseDocument(r) {
  const ctor = r.u32();
  if (ctor === 0x36f8c871) { r.i64(); return null; } // documentEmpty
  if (ctor !== 0x8fd4c4d8) {
    if (SCHEMA.has(ctor)) { r.skipFieldsFromCtor(ctor); return null; }
    throw new Error(`unknown document ${ctor.toString(16)}`);
  }
  const flags = r.i32();
  const id = r.i64(), accessHash = r.i64(), fileReference = r.bytes();
  r.i32(); // date
  const mime = r.string();
  const size = Number(r.i64());
  if (flags & 1) { const n = r.vectorHeader(); for (let i = 0; i < n; i++) parsePhotoSize(r); }
  if (flags & 2) { const n = r.vectorHeader(); for (let i = 0; i < n; i++) r.skipObject(); }
  const dcId = r.i32();
  const doc = {
    kind: "document", dcId, size, mime, fileName: null,
    duration: null, w: null, h: null, voice: false, round: false, streaming: false,
    sticker: false, stickerKind: null, stickerAlt: null, animated: false,
    location: {
      type: "document", id: id.toString(), accessHash: accessHash.toString(),
      fileReference: b64(fileReference), thumbSize: "",
    },
  };
  const n = r.vectorHeader();
  for (let i = 0; i < n; i++) {
    const a = r.peekCtor();
    if (a === 0x15590068) { r.u32(); doc.fileName = r.string(); }
    else if (a === 0x43c57c48) {
      r.u32(); const af = r.i32();
      doc.round = Boolean(af & 1); doc.streaming = Boolean(af & 2);
      doc.duration = r.f64(); doc.w = r.i32(); doc.h = r.i32();
      if (af & 4) r.i32();
      if (af & 16) r.f64();
      if (af & 32) r.skipBytes(); // video_codec, discarded
    } else if (a === 0x9852f9c6) {
      r.u32(); const af = r.i32();
      doc.voice = Boolean(af & 1024);
      doc.duration = r.i32();
      if (af & 1) doc.title = r.string();
      if (af & 2) doc.performer = r.string();
      if (af & 4) r.skipBytes(); // waveform, discarded
    } else if (a === 0x6c37c15c) { r.u32(); doc.w = r.i32(); doc.h = r.i32(); }
    else if (a === 0x6319d612) { // documentAttributeSticker
      r.u32(); const af = r.i32();
      doc.sticker = true;
      doc.stickerAlt = r.string(); // alt emoji
      r.skipObject(); // stickerset: InputStickerSet
      if (af & 1) r.skipObject(); // mask_coords
    } else if (a === 0x11b58939) { // documentAttributeAnimated
      r.u32(); doc.animated = true;
    } else if (a === 0xfd149899) { // documentAttributeCustomEmoji
      r.u32(); const af = r.i32();
      doc.sticker = true;
      doc.stickerAlt = r.string();
      r.skipObject(); // stickerset
      void af;
    }
    else r.skipObject();
  }
  // Sticker classification: attribute is authoritative, mime decides the
  // flavour (static webp / animated tgs / video webm). Mime alone also
  // marks tgs, which only ever occurs as an animated sticker.
  if (doc.sticker || mime === "application/x-tgsticker") {
    doc.sticker = true;
    doc.stickerKind = mime === "application/x-tgsticker" ? "animated"
      : mime === "video/webm" ? "video"
      : "static";
    const ext = doc.stickerKind === "animated" ? "tgs"
      : doc.stickerKind === "video" ? "webm" : "webp";
    if (!doc.fileName || !new RegExp(`\\.${ext}$`, "i").test(doc.fileName)) {
      doc.fileName = `sticker.${ext}`;
    }
    if (doc.stickerKind === "animated") doc.mime = "application/x-tgsticker";
    else if (doc.stickerKind === "video") doc.mime = "video/webm";
    else if (!mime || mime === "application/octet-stream") doc.mime = "image/webp";
  }
  if (!doc.fileName) {
    const ext = (mime.split("/")[1] || "bin").replace(/[^a-z0-9]/gi, "").slice(0, 8) || "bin";
    doc.fileName = `file_${id}.${ext}`;
  }
  return doc;
}

// ---------- special (non-downloadable) media ----------
// GeoPoint: geoPoint#b2a2f663 flags:# long:double lat:double
//   access_hash:long accuracy_radius:flags.0?int ; geoPointEmpty#1117dd5f.
// Note the wire order is longitude first, then latitude.
function parseGeoPoint(r) {
  const ctor = r.u32();
  if (ctor === 0x1117dd5f) return { latitude: null, longitude: null, accuracyRadius: null };
  if (ctor !== 0xb2a2f663) {
    if (SCHEMA.has(ctor)) { r.skipFieldsFromCtor(ctor); return { latitude: null, longitude: null, accuracyRadius: null }; }
    throw new Error(`unknown geoPoint ${ctor.toString(16)}`);
  }
  const flags = r.i32();
  const longitude = r.f64();
  const latitude = r.f64();
  r.i64(); // access_hash
  const accuracyRadius = (flags & 1) ? r.i32() : null;
  return { latitude, longitude, accuracyRadius };
}

// TextWithEntities (textWithEntities#751f3146, layout "svo"):
// text:string entities:Vector<MessageEntity>. Parsed generically by
// layout so any svo constructor in this position is consumed correctly.
function parseTextWithEntities(r) {
  const ctor = r.u32();
  const compiled = SCHEMA.get(ctor);
  if (!compiled || compiled.spec !== "svo") {
    if (compiled) { r.skipFields(compiled); return { text: "", entities: [] }; }
    throw new Error(`unknown textWithEntities ${ctor.toString(16)}`);
  }
  const text = r.string();
  const entities = parseEntities(r);
  return { text, entities };
}

const bytesKey = (b) => Array.from(b).join(",");

// messageMediaPoll#773f4e66 flags:# poll:Poll results:PollResults
//   attached_media:flags.0?MessageMedia
function parsePollMedia(r) {
  r.u32();
  const flags = r.i32();
  // poll#966e2dbf id:long flags:# closed.0 public_voters.1
  //   multiple_choice.2 quiz.3 open_answers.6 revoting_disabled.7
  //   shuffle.8 hide_results.9 creator.10 subscribers_only.11
  //   question:TextWithEntities answers:Vector<PollAnswer>
  //   close_period:flags.4?int close_date:flags.5?int
  //   countries_iso2:flags.12?Vector<string> hash:long
  const pollCtor = r.u32();
  if (pollCtor !== 0x966e2dbf) {
    if (!SCHEMA.has(pollCtor)) throw new Error(`unknown poll ${pollCtor.toString(16)}`);
    r.skipFieldsFromCtor(pollCtor);
    r.skipObject(); // results
    if (flags & 1) parseMedia(r); // attached_media, consume
    return null;
  }
  r.i64(); // poll id
  const pf = r.i32();
  const question = parseTextWithEntities(r).text;
  const options = [];
  const optionKeys = [];
  const nAnswers = r.vectorHeader();
  for (let i = 0; i < nAnswers; i++) {
    // pollAnswer#4b7d786a flags:# text:TextWithEntities option:bytes
    //   media:flags.0?MessageMedia added_by:flags.1?Peer date:flags.1?int
    const aCtor = r.u32();
    if (aCtor !== 0x4b7d786a) {
      if (!SCHEMA.has(aCtor)) throw new Error(`unknown pollAnswer ${aCtor.toString(16)}`);
      r.skipFieldsFromCtor(aCtor);
      options.push("");
      optionKeys.push(null);
      continue;
    }
    const af = r.i32();
    options.push(parseTextWithEntities(r).text);
    optionKeys.push(bytesKey(r.bytes()));
    if (af & 1) r.skipObject(); // answer media, not forwarded
    if (af & 2) { parsePeer(r); r.i32(); } // added_by, date
  }
  if (pf & (1 << 4)) r.i32(); // close_period
  if (pf & (1 << 5)) r.i32(); // close_date
  if (pf & (1 << 12)) { // countries_iso2
    const n = r.vectorHeader();
    for (let i = 0; i < n; i++) r.skipBytes(); // countries_iso2, discarded
  }
  r.i64(); // hash

  // pollResults#ba7bb15e flags:# min.0 has_unread.6 can_view_stats.7
  //   results:flags.1?Vector<PollAnswerVoters> total_voters:flags.2?int
  //   recent_voters:flags.3?Vector<Peer> solution:flags.4?string
  //   solution_entities:flags.4?Vector<MessageEntity>
  //   solution_media:flags.5?MessageMedia
  let correctOptionId = null;
  let totalVoters = null;
  let explanation = null;
  const resCtor = r.u32();
  if (resCtor !== 0xba7bb15e) {
    if (!SCHEMA.has(resCtor)) throw new Error(`unknown pollResults ${resCtor.toString(16)}`);
    r.skipFieldsFromCtor(resCtor);
  } else {
    const rf = r.i32();
    if (rf & 2) {
      const n = r.vectorHeader();
      for (let i = 0; i < n; i++) {
        // pollAnswerVoters#3645230a flags:# chosen.0 correct.1
        //   option:bytes voters:flags.2?int
        //   recent_voters:flags.2?Vector<Peer>
        const vCtor = r.u32();
        if (vCtor !== 0x3645230a) {
          if (!SCHEMA.has(vCtor)) throw new Error(`unknown pollAnswerVoters ${vCtor.toString(16)}`);
          r.skipFieldsFromCtor(vCtor);
          continue;
        }
        const vf = r.i32();
        const key = bytesKey(r.bytes());
        if (vf & 4) {
          r.i32(); // voters
          const m = r.vectorHeader();
          // Peers via parsePeer: peerUser is not in the compact schema,
          // so skipObject would throw on it.
          for (let k = 0; k < m; k++) parsePeer(r); // recent_voters
        }
        if (vf & 2) { // correct: match back to the option index
          const idx = optionKeys.indexOf(key);
          if (idx >= 0) correctOptionId = idx;
        }
      }
    }
    if (rf & 4) totalVoters = r.i32();
    if (rf & 8) { const n = r.vectorHeader(); for (let i = 0; i < n; i++) parsePeer(r); }
    if (rf & 16) { explanation = r.string(); parseEntities(r); }
    if (rf & 32) r.skipObject(); // solution_media
  }

  let attached = null;
  if (flags & 1) {
    const m = parseMedia(r); // attached_media, parsed recursively
    if (m && (m.kind === "photo" || m.kind === "document")) attached = m;
  }
  const media = {
    kind: "poll",
    special: {
      kind: "poll",
      question,
      options,
      isAnonymous: !(pf & 2), // not public_voters
      multiple: Boolean(pf & 4),
      quiz: Boolean(pf & 8),
      // Index into options (Bale correct_option_id), or null when the
      // results carry no correct flag matching an option.
      correctOptionId,
      explanation,
      closed: Boolean(pf & 1),
      totalVoters,
    },
  };
  if (attached) media.attached = attached;
  return media;
}

export function parseMedia(r) {
  const ctor = r.peekCtor();
  if (ctor === 0x56e0d474) { // messageMediaGeo geo:GeoPoint
    r.u32();
    const g = parseGeoPoint(r);
    return {
      kind: "geo",
      special: { kind: "location", latitude: g.latitude, longitude: g.longitude, accuracyRadius: g.accuracyRadius },
    };
  }
  if (ctor === 0xb940c666) { // messageMediaGeoLive
    // flags:# geo:GeoPoint heading:flags.0?int period:int
    //   proximity_notification_radius:flags.1?int
    r.u32();
    const flags = r.i32();
    const g = parseGeoPoint(r);
    const heading = (flags & 1) ? r.i32() : null;
    const livePeriod = r.i32();
    const proximity = (flags & 2) ? r.i32() : null;
    return {
      kind: "geo",
      special: {
        kind: "location", latitude: g.latitude, longitude: g.longitude,
        accuracyRadius: g.accuracyRadius,
        live: true, livePeriod, heading, proximity,
      },
    };
  }
  if (ctor === 0x2ec0533f) { // messageMediaVenue
    // geo:GeoPoint title:string address:string provider:string
    //   venue_id:string venue_type:string
    r.u32();
    const g = parseGeoPoint(r);
    const title = r.string(), address = r.string();
    const provider = r.string(), venueId = r.string(), venueType = r.string();
    return {
      kind: "venue",
      special: {
        kind: "venue", latitude: g.latitude, longitude: g.longitude,
        title, address, provider, venueId, venueType,
      },
    };
  }
  if (ctor === 0x70322949) { // messageMediaContact
    // phone_number:string first_name:string last_name:string
    //   vcard:string user_id:long
    r.u32();
    const phone = r.string(), firstName = r.string(), lastName = r.string();
    const vcard = r.string(), userId = r.i64().toString();
    return {
      kind: "contact",
      special: { kind: "contact", phone, firstName, lastName, vcard, userId },
    };
  }
  if (ctor === 0x08cbec07) { // messageMediaDice
    // flags:# value:int emoticon:string game_outcome:flags.0?object
    r.u32();
    const flags = r.i32();
    const value = r.i32();
    const emoji = r.string();
    if (flags & 1) r.skipObject(); // game_outcome
    return { kind: "dice", special: { kind: "dice", emoji, value } };
  }
  if (ctor === 0x773f4e66) return parsePollMedia(r); // messageMediaPoll
  if (ctor === 0xe216eb63) { // messageMediaPhoto
    r.u32(); const flags = r.i32();
    let photo = null;
    if (flags & 1) photo = parsePhoto(r);
    if (flags & 4) r.i32(); // ttl
    if (flags & 16) parseDocument(r); // live photo video, ignore
    return photo;
  }
  if (ctor === 0x52d8ccd9) { // messageMediaDocument
    r.u32(); const flags = r.i32();
    let doc = null;
    if (flags & 1) doc = parseDocument(r);
    if (flags & 32) { const n = r.vectorHeader(); for (let i = 0; i < n; i++) parseDocument(r); }
    if (flags & 512) parsePhoto(r); // video cover
    if (flags & 1024) r.i32(); // video timestamp
    if (flags & 4) r.i32(); // ttl
    if (doc) {
      doc.voice = doc.voice || Boolean(flags & 256);
      doc.round = doc.round || Boolean(flags & 128);
      // A video sticker is a sticker, not a video post.
      doc.isVideo = !doc.sticker &&
        (Boolean(flags & 64) || (doc.mime || "").startsWith("video/"));
    }
    return doc;
  }
  r.skipObject();
  return null;
}

// Message entities. Telegram offset/length are UTF-16 code units, which
// match JS string indexes exactly (emoji included). Only link-bearing
// entities are normalized; everything else is consumed and dropped.
const ENTITY_KINDS = new Map([
  [0xbb92ba95, "unknown"], [0xfa04579d, "mention"], [0x6f635b0d, "hashtag"],
  [0x6cef8ac7, "botCommand"], [0x6ed02538, "url"], [0x64e475c2, "email"],
  [0xbd610bc9, "bold"], [0x826f8b60, "italic"], [0x28a20571, "code"],
  [0x9b69e34b, "phone"], [0x4c4e743f, "cashtag"], [0x9c4e7e8b, "underline"],
  [0xbf0693d4, "strike"], [0x761e6af4, "bankCard"], [0x32ca960f, "spoiler"],
]);
function parseEntity(r) {
  const ctor = r.u32();
  if (ctor === 0x76a6d327) { // messageEntityTextUrl
    const offset = r.i32(), length = r.i32(), url = r.string();
    return { kind: "textUrl", offset, length, url };
  }
  if (ctor === 0x73924be0) { // messageEntityPre
    const offset = r.i32(), length = r.i32(); r.skipBytes(); // language
    return { kind: "pre", offset, length };
  }
  if (ctor === 0xdc7b1140) { // messageEntityMentionName
    const offset = r.i32(), length = r.i32(); r.i64(); // user_id
    return { kind: "mentionName", offset, length };
  }
  if (ctor === 0xc8cf05f8) { // messageEntityCustomEmoji
    const offset = r.i32(), length = r.i32(); r.i64(); // document_id
    return { kind: "customEmoji", offset, length };
  }
  if (ctor === 0x020df5d0) { // messageEntityBlockquote
    r.i32(); // flags
    const offset = r.i32(), length = r.i32();
    return { kind: "blockquote", offset, length };
  }
  const kind = ENTITY_KINDS.get(ctor);
  if (kind) {
    const offset = r.i32(), length = r.i32();
    return { kind, offset, length };
  }
  r.skipFieldsFromCtor(ctor); // future entity type: consume generically
  return null;
}
function parseEntities(r) {
  const n = r.vectorHeader();
  const out = [];
  for (let i = 0; i < n; i++) {
    const e = parseEntity(r);
    if (e) out.push(e);
  }
  return out;
}

// MessageReplyHeader, layer 237 (layout in tl-schema.js as ddb5ab75):
// messageReplyHeader#ddb5ab75 flags:# reply_to_scheduled:flags.2?true
//   forum_topic:flags.3?true quote:flags.9?true
//   reply_to_ephemeral:flags.13?true reply_to_msg_id:flags.4?int
//   reply_to_peer_id:flags.0?Peer reply_from:flags.5?MessageFwdHeader
//   reply_media:flags.8?MessageMedia reply_to_top_id:flags.1?int
//   quote_text:flags.6?string quote_entities:flags.7?Vector<MessageEntity>
//   quote_offset:flags.10?int todo_item_id:flags.11?int
//   poll_option:flags.12?bytes quote_rich:flags.14?Vector<RichText>
// messageReplyStoryHeader#0e5af939 peer:Peer story_id:int
// reply_from / reply_media / quote_rich are consumed, not exposed.
export function parseMessageReplyHeader(r) {
  const ctor = r.u32();
  if (ctor === 0x0e5af939) { // messageReplyStoryHeader
    const peer = parsePeer(r);
    const storyId = r.i32();
    return {
      kind: "story", replyToMsgId: null, replyToPeer: peer, replyToTopId: null,
      forumTopic: false, replyToScheduled: false, quote: false,
      quoteText: null, quoteEntities: [], quoteOffset: null,
      todoItemId: null, storyId,
    };
  }
  if (ctor !== 0xddb5ab75) {
    // Future reply-header constructor: skip generically when its layout
    // is known instead of crashing the whole message parse.
    if (SCHEMA.has(ctor)) {
      r.skipFieldsFromCtor(ctor);
      return {
        kind: "unknown", ctor: ctor.toString(16), replyToMsgId: null,
        replyToPeer: null, replyToTopId: null, forumTopic: false,
        replyToScheduled: false, quote: false, quoteText: null,
        quoteEntities: [], quoteOffset: null, todoItemId: null, storyId: null,
      };
    }
    throw new Error(`unknown messageReplyHeader ${ctor.toString(16)}`);
  }
  const flags = r.i32();
  const replyToMsgId = (flags & (1 << 4)) ? r.i32() : null;
  const replyToPeer = (flags & 1) ? parsePeer(r) : null;
  if (flags & (1 << 5)) r.skipObject(); // reply_from
  if (flags & (1 << 8)) r.skipObject(); // reply_media
  const replyToTopId = (flags & 2) ? r.i32() : null;
  const quoteText = (flags & (1 << 6)) ? r.string() : null;
  const quoteEntities = (flags & (1 << 7)) ? parseEntities(r) : [];
  const quoteOffset = (flags & (1 << 10)) ? r.i32() : null;
  const todoItemId = (flags & (1 << 11)) ? r.i32() : null;
  if (flags & (1 << 12)) r.skipBytes(); // poll_option
  if (flags & (1 << 14)) r.skipVector(); // quote_rich
  return {
    kind: "message",
    replyToMsgId,
    replyToPeer,
    replyToTopId,
    forumTopic: Boolean(flags & (1 << 3)),
    replyToScheduled: Boolean(flags & (1 << 2)),
    quote: Boolean(flags & (1 << 9)),
    replyToEphemeral: Boolean(flags & (1 << 13)),
    quoteText,
    quoteEntities,
    quoteOffset,
    todoItemId,
    storyId: null,
  };
}

// Returns normalized message or null (service/empty).
// peerId/peerKind are the pre-existing fields; peer/fromPeer/savedPeer
// carry the same data as {kind,id} objects (id is a decimal string),
// fromId/savedPeerId mirror peerId as plain strings (null when absent).
// replyTo is the full parsed header (or null); replyToMsgId /
// replyToPeer / replyToTopId / forumTopic are shortcuts into it.
export function parseMessage(r) {
  const ctor = r.peekCtor();
  if (ctor !== 0x7600b9d3) { r.skipObject(); return null; }
  r.u32();
  const flags = r.i32();
  const flags2 = r.i32();
  const id = r.i32();
  const fromPeer = (flags & (1 << 8)) ? parsePeer(r) : null;
  if (flags & (1 << 29)) r.i32(); // fromBoostsApplied
  if (flags2 & (1 << 12)) r.skipBytes(); // fromRank
  const peer = parsePeer(r);
  const savedPeer = (flags & (1 << 28)) ? parsePeer(r) : null;
  if (flags & (1 << 2)) r.skipObject(); // fwdFrom
  if (flags & (1 << 11)) r.i64(); // viaBotId
  if (flags2 & 1) r.i64(); // viaBusinessBotId
  if (flags2 & (1 << 19)) parsePeer(r); // guestchatViaFrom
  const replyTo = (flags & (1 << 3)) ? parseMessageReplyHeader(r) : null;
  const date = r.i32();
  const text = r.string();
  let media = null;
  if (flags & (1 << 9)) media = parseMedia(r);
  if (flags & (1 << 6)) r.skipObject(); // replyMarkup
  let entities = [];
  if (flags & (1 << 7)) entities = parseEntities(r);
  if (flags & (1 << 10)) { r.i32(); r.i32(); } // views, forwards
  if (flags & (1 << 23)) r.skipObject(); // replies
  if (flags & (1 << 15)) r.i32(); // editDate
  if (flags & (1 << 16)) r.skipBytes(); // postAuthor
  let groupedId = null;
  if (flags & (1 << 17)) groupedId = r.i64().toString();
  if (flags & (1 << 20)) r.skipObject(); // reactions
  if (flags & (1 << 22)) r.skipVector(); // restrictionReason
  if (flags & (1 << 25)) r.i32(); // ttlPeriod
  if (flags & (1 << 30)) r.i32(); // quickReplyShortcutId
  if (flags2 & 4) r.i64(); // effect
  if (flags2 & 8) r.skipObject(); // factcheck
  if (flags2 & 32) r.i32(); // reportDeliveryUntilDate
  if (flags2 & 64) r.i64(); // paidMessageStars
  if (flags2 & 128) r.skipObject(); // suggestedPost
  if (flags2 & 1024) r.i32(); // scheduleRepeatPeriod
  if (flags2 & 2048) r.skipBytes(); // summaryFromLanguage
  if (flags2 & 8192) r.skipObject(); // richMessage
  return {
    id, date, text, entities, peerKind: peer.kind, peerId: peer.id, peer,
    fromKind: fromPeer ? fromPeer.kind : null,
    fromId: fromPeer ? fromPeer.id : null,
    fromPeer,
    savedPeerKind: savedPeer ? savedPeer.kind : null,
    savedPeerId: savedPeer ? savedPeer.id : null,
    savedPeer,
    replyTo,
    replyToMsgId: replyTo ? replyTo.replyToMsgId : null,
    replyToPeer: replyTo ? replyTo.replyToPeer : null,
    replyToTopId: replyTo ? replyTo.replyToTopId : null,
    forumTopic: replyTo ? replyTo.forumTopic : false,
    groupedId, media,
  };
}

function parseState(r) {
  const ctor = r.u32();
  if (ctor !== 0xa56c2a3e) throw new Error(`unknown state ${ctor.toString(16)}`);
  return { pts: r.i32(), qts: r.i32(), date: r.i32(), seq: r.i32(), unread: r.i32() };
}

function parseUpdatesVector(r, out) {
  const n = r.vectorHeader();
  for (let i = 0; i < n; i++) {
    const ctor = r.peekCtor();
    if (ctor === 0x62ba04d9 || ctor === 0x1f2b0afd) { // new channel / new message
      r.u32();
      const msg = parseMessage(r);
      const pts = r.i32(); const ptsCount = r.i32();
      // msg is freshly built by parseMessage; stamp pts in place
      // instead of spread-copying the whole message object.
      if (msg) { msg.pts = pts; msg.ptsCount = ptsCount; out.push(msg); }
    } else {
      r.skipObject(); // edits/deletes/reads/etc: not forwarded
    }
  }
}

export function parseDialog(r) {
  const ctor = r.u32();
  if (ctor !== 0xfc89f7f3) { r.skipFieldsFromCtor(ctor); return null; }
  const flags = r.i32();
  const peer = parsePeer(r);
  const topMessage = r.i32();
  r.i32(); r.i32(); r.i32(); r.i32(); r.i32(); r.i32();
  r.skipObject(); // notify_settings
  const pts = (flags & 1) ? r.i32() : null;
  if (flags & 2) r.skipObject(); // draft
  if (flags & 16) r.i32();
  if (flags & 32) r.i32();
  return { peerKind: peer.kind, peerId: peer.id, topMessage, pts };
}

// messages.getDialogs: refresh channel registry from Telegram dialogs.
// offsetPeer: {kind:"empty"|"user"|"chat"|"channel", id, accessHash}
export function encodeGetDialogs({ offsetDate = 0, offsetId = 0, offsetPeer = null, limit = 100 } = {}) {
  const w = new Writer().uint(0xa0f4cb4f).int(0).int(offsetDate).int(offsetId);
  if (!offsetPeer || offsetPeer.kind === "empty") w.uint(0x7f3b18ea); // inputPeerEmpty
  else if (offsetPeer.kind === "channel") w.uint(0x27bcbbfc).long(offsetPeer.id).long(offsetPeer.accessHash || 0);
  else if (offsetPeer.kind === "chat") w.uint(0x35a95cb9).long(offsetPeer.id);
  else w.uint(0xdde8a54c).long(offsetPeer.id).long(offsetPeer.accessHash || 0); // inputPeerUser
  return w.int(limit).long(0).result();
}

// out.channels is the registry list: broadcast channels and megagroups
// (kind:"channel", isGroup = megagroup flag bit 8) that carry an access
// hash and were not left, plus basic groups (kind:"chat", isGroup:true,
// accessHash:null — basic groups have none and are monitored via
// updates.getDifference, not getChannelDifference). When the caller
// also provides out.chats, every chat object (including forbidden and
// left ones) is summarized there as well.
function parseChatObject(r, out) {
  const start = r.off;
  const ctor = r.peekCtor();
  if (ctor === 0x7ad15240) { // channel (broadcast or megagroup), layer 237
    r.u32();
    const flags = r.i32();
    r.i32(); // flags2
    const id = r.i64().toString();
    const accessHash = (flags & (1 << 13)) ? r.i64().toString() : null;
    const title = r.string();
    const username = (flags & (1 << 6)) ? r.string() : null;
    r.off = start; r.skipObject();
    const entry = {
      id, accessHash, title, username, kind: "channel",
      isGroup: Boolean(flags & (1 << 8)), // megagroup
      broadcast: Boolean(flags & (1 << 5)),
      forum: Boolean(flags & (1 << 30)),
      left: Boolean(flags & (1 << 2)),
      min: Boolean(flags & (1 << 12)),
      flags,
    };
    if (accessHash !== null && !entry.left) out.channels.push(entry);
    if (out.chats) out.chats.push(entry);
    out.peerAccess.set(`channel:${id}`, accessHash);
    return;
  }
  if (ctor === 0x41cbf256) { // basic chat (group), layer 237
    // chat#41cbf256 flags:# creator:flags.0?true left:flags.2?true ...
    //   id:long title:string photo:ChatPhoto ...
    r.u32();
    const flags = r.i32();
    const id = r.i64().toString();
    const title = r.string();
    r.off = start; r.skipObject();
    const entry = {
      id, accessHash: null, title, username: null, kind: "chat",
      isGroup: true, broadcast: false, forum: false,
      left: Boolean(flags & (1 << 2)),
      min: Boolean(flags & (1 << 12)),
      flags,
    };
    if (!entry.left) out.channels.push(entry);
    if (out.chats) out.chats.push(entry);
    out.peerAccess.set(`chat:${id}`, null);
    return;
  }
  if (ctor === 0x6592a1a7) { // chatForbidden id:long title:string
    r.u32();
    const id = r.i64().toString();
    const title = r.string();
    if (out.chats) {
      out.chats.push({
        id, accessHash: null, title, username: null, kind: "chat",
        isGroup: true, broadcast: false, forum: false, left: true, forbidden: true,
      });
    }
    out.peerAccess.set(`chat:${id}`, null);
    return;
  }
  if (ctor === 0x17d493d5) { // channelForbidden, layer 237
    // flags:# broadcast:flags.5?true megagroup:flags.8?true
    //   monoforum:flags.10?true id:long access_hash:long title:string
    //   until_date:flags.16?int
    r.u32();
    const flags = r.i32();
    const id = r.i64().toString();
    const accessHash = r.i64().toString();
    const title = r.string();
    r.off = start; r.skipObject();
    if (out.chats) {
      out.chats.push({
        id, accessHash, title, username: null, kind: "channel",
        isGroup: Boolean(flags & (1 << 8)),
        broadcast: Boolean(flags & (1 << 5)),
        forum: false, left: true, forbidden: true,
      });
    }
    out.peerAccess.set(`channel:${id}`, accessHash);
    return;
  }
  r.skipObject(); // other chat constructors
}

function parseUserObject(r, out) {
  const start = r.off;
  const ctor = r.peekCtor();
  if (ctor === 0xb1b8cc83) { // user, layer 237
    r.u32();
    const flags = r.i32();
    r.i32(); // flags2
    const id = r.i64().toString();
    const accessHash = (flags & 1) ? r.i64().toString() : null;
    const firstName = (flags & 2) ? r.string() : null;
    const lastName = (flags & 4) ? r.string() : null;
    const username = (flags & 8) ? r.string() : null;
    r.off = start; r.skipObject();
    if (out.users) {
      out.users.push({
        id, accessHash, firstName, lastName, username,
        self: Boolean(flags & (1 << 10)),
        bot: Boolean(flags & (1 << 14)),
      });
    }
    out.peerAccess.set(`user:${id}`, accessHash);
    return;
  }
  if (ctor === 0xd3bc4b7a) { // userEmpty id:long
    r.u32();
    const id = r.i64().toString();
    if (out.users) {
      out.users.push({
        id, accessHash: null, firstName: null, lastName: null,
        username: null, self: false, bot: false, empty: true,
      });
    }
    out.peerAccess.set(`user:${id}`, null);
    return;
  }
  r.skipObject();
}

// Minimal head of a message: id + peer + date only, body skipped via
// the generic schema. Used by the 10s fast-detection getDialogs page,
// where only each dialog's top-message date matters (baseline check);
// the actual posts are fetched via getChannelDifference afterwards.
function parseMessageHead(r) {
  const start = r.off;
  const ctor = r.peekCtor();
  if (ctor !== 0x7600b9d3) { r.skipObject(); return null; }
  r.u32();
  const flags = r.i32();
  const flags2 = r.i32();
  const id = r.i32();
  if (flags & (1 << 8)) parsePeer(r); // fromPeer
  if (flags & (1 << 29)) r.i32(); // fromBoostsApplied
  if (flags2 & (1 << 12)) r.skipBytes(); // fromRank
  const peer = parsePeer(r);
  if (flags & (1 << 28)) parsePeer(r); // savedPeer
  if (flags & (1 << 2)) r.skipObject(); // fwdFrom
  if (flags & (1 << 11)) r.i64(); // viaBotId
  if (flags2 & 1) r.i64(); // viaBusinessBotId
  if (flags2 & (1 << 19)) parsePeer(r); // guestchatViaFrom
  if (flags & (1 << 3)) r.skipObject(); // replyTo header
  const date = r.i32();
  r.off = start;
  r.skipObject(); // text/media/entities/etc: schema walk, no building
  return { id, date, peerKind: peer.kind, peerId: peer.id };
}

// Light getDialogs page for fast detection: dialogs (peer + topMessage)
// and message heads only; chats/users vectors are skipped whole.
// A channel with new posts jumps to the top of the dialog list, so a
// limit-10 page still surfaces it in the same check; burst posts are
// then fetched in full via getChannelDifference pagination, and the
// rotating sweep remains the safety net for anything off-page.
export function parseDialogsHeads(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor === 0xf0e3e596) return { count: r.i32(), dialogs: [], messages: [] };
  if (ctor !== 0x2dfdd993 && ctor !== 0xd1747044) {
    throw new Error(`unknown dialogs ${ctor.toString(16)}`);
  }
  const flags = r.i32();
  const count = ctor === 0xd1747044 ? r.i32() : null;
  const dialogs = [];
  let n = r.vectorHeader();
  for (let i = 0; i < n; i++) { const d = parseDialog(r); if (d) dialogs.push(d); }
  if (flags & 1) r.skipVector(); // topics
  const messages = [];
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) { const m = parseMessageHead(r); if (m) messages.push(m); }
  r.skipVector(); // chats
  r.skipVector(); // users
  return { count: count ?? dialogs.length, dialogs, messages };
}

export function parseDialogsPage(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor === 0xf0e3e596) return { count: r.i32(), dialogs: [], messages: [], channels: [], peerAccess: new Map() };
  if (ctor !== 0x2dfdd993 && ctor !== 0xd1747044) {
    throw new Error(`unknown dialogs ${ctor.toString(16)}`);
  }
  const flags = r.i32();
  const count = ctor === 0xd1747044 ? r.i32() : null;
  const dialogs = [];
  let n = r.vectorHeader();
  for (let i = 0; i < n; i++) { const d = parseDialog(r); if (d) dialogs.push(d); }
  if (flags & 1) r.skipVector(); // topics
  const messages = [];
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) { const m = parseMessage(r); if (m) messages.push(m); }
  const out = { channels: [], peerAccess: new Map() };
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseChatObject(r, out);
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseUserObject(r, out);
  return { count: count ?? dialogs.length, dialogs, messages, ...out };
}

// contacts.resolveUsername#725afbbc flags:# username:string
//   = contacts.ResolvedPeer
export function encodeResolveUsername(username) {
  return new Writer().uint(0x725afbbc).int(0)
    .string(String(username || "").replace(/^@/, "")).result();
}

// contacts.resolvedPeer#7f077ad9 peer:Peer chats:Vector<Chat>
//   users:Vector<User>
// Returns { peerKind, peerId, channels: [{id, accessHash, title,
// username}] } where channels holds every broadcast/megagroup chat in
// the result that carries an access hash (same rule as parseDialogsPage).
export function parseResolvedPeer(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor !== 0x7f077ad9) throw new Error(`unknown resolvedPeer ${ctor.toString(16)}`);
  const peer = parsePeer(r);
  const out = { channels: [], chats: [], peerAccess: new Map() };
  let n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseChatObject(r, out);
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseUserObject(r, out);
  return { peerKind: peer.kind, peerId: peer.id,
    channels: out.channels, chats: out.chats };
}

// contacts.search#11f812d8 q:string limit:int = contacts.Found
export function encodeContactsSearch(q, limit = 5) {
  return new Writer().uint(0x11f812d8).string(String(q || ""))
    .int(limit).result();
}
// contacts.found#b3134d9d my_results:Vector<Peer> results:Vector<Peer>
//   chats:Vector<Chat> users:Vector<User>
export function parseContactsFound(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor !== 0xb3134d9d) throw new Error(`unknown contacts.found ${ctor.toString(16)}`);
  let n = r.vectorHeader();
  for (let i = 0; i < n; i++) parsePeer(r);
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parsePeer(r);
  const out = { channels: [], chats: [], peerAccess: new Map() };
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseChatObject(r, out);
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseUserObject(r, out);
  return { channels: out.channels, chats: out.chats };
}

// Parse updates.difference* result.
export function parseDifference(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor === 0x5d75a138) return { kind: "empty", date: r.i32(), seq: r.i32(), messages: [] };
  if (ctor === 0x4afe8f6d) return { kind: "tooLong", pts: r.i32(), messages: [] };
  if (ctor !== 0xb78fca40 && ctor !== 0x07c52f53) {
    throw new Error(`unknown difference ${ctor.toString(16)}`);
  }
  const flags = r.i32();
  if (flags & 1) r.skipVector(); // topics
  const messages = [];
  const n = r.vectorHeader();
  for (let i = 0; i < n; i++) {
    const msg = parseMessage(r);
    if (msg) messages.push(msg);
  }
  r.skipVector(); // newEncryptedMessages
  parseUpdatesVector(r, messages);
  r.skipVector(); // chats
  r.skipVector(); // users
  const state = parseState(r);
  return { kind: ctor === 0x07c52f53 ? "slice" : "difference", messages, state };
}

// Parse updates.channelDifference* result.
export function parseChannelDifference(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor === 0x3e11affb) { // empty
    const flags = r.i32(); const pts = r.i32();
    if (flags & 2) r.i32();
    return { kind: "empty", pts, messages: [] };
  }
  if (ctor === 0x15b37781) { // tooLong: dialog + recent messages (skip flood)
    const flags = r.i32();
    if (flags & 2) r.i32();
    if (flags & 4) r.skipVector();
    const dialog = parseDialog(r);
    const dialogPts = dialog ? dialog.pts : null;
    const topMessage = dialog ? dialog.topMessage : null;
    const messages = [];
    const n = r.vectorHeader();
    for (let i = 0; i < n; i++) { const m = parseMessage(r); if (m) messages.push(m); }
    r.skipVector(); r.skipVector();
    return { kind: "tooLong", messages, pts: dialogPts, topMessage };
  }
  if (ctor !== 0xd29de13d) throw new Error(`unknown channelDifference ${ctor.toString(16)}`);
  const flags = r.i32();
  const pts = r.i32();
  if (flags & 2) r.i32();
  if (flags & 4) r.skipVector();
  const messages = [];
  const n = r.vectorHeader();
  for (let i = 0; i < n; i++) { const m = parseMessage(r); if (m) messages.push(m); }
  parseUpdatesVector(r, messages);
  r.skipVector(); r.skipVector();
  return { kind: "difference", pts, final: Boolean(flags & 1), messages };
}

export function parseGetState(data) {
  return parseState(new Reader(data));
}

export function parseExportedAuthorization(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor !== 0xb434e2b8) throw new Error(`unknown exportedAuthorization ${ctor.toString(16)}`);
  return { id: r.i64().toString(), bytes: b64(r.bytes()) };
}

// upload.file -> bytes; throws on CDN redirect (we request without CDN).
export function parseUploadFile(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  if (ctor === 0xf18cda44) {
    const err = new Error("cdn redirect");
    err.name = "CdnRedirect";
    err.dcId = r.i32();
    throw err;
  }
  if (ctor !== 0x096a18d5) throw new Error(`unknown upload.file ${ctor.toString(16)}`);
  r.skipObject(); // storage.FileType
  r.i32(); // mtime
  return r.bytes();
}

// channels.getMessages for refreshing an expired file_reference.
export function encodeGetChannelMessages(channelId, accessHash, messageIds) {
  const w = new Writer().uint(0xad8c9a23)
    .uint(0xf35aec28).long(channelId).long(accessHash)
    .uint(0x1cb5c415).int(messageIds.length);
  for (const id of messageIds) w.uint(0xa676a322).int(id);
  return w.result();
}
// messages.Messages result (getHistory / getMessages /
// channels.getMessages), layer 237:
//   messages.messages#1d73e7ea messages topics chats users (no flags)
//   messages.messagesSlice#5f206716 flags:# inexact:flags.1?true
//     count:int next_rate:flags.0?int offset_id_offset:flags.2?int
//     search_flood:flags.3?object messages topics chats users
//   messages.channelMessages#c776ba4e flags:# inexact:flags.1?true
//     pts:int count:int offset_id_offset:flags.2?int
//     messages topics chats users
//   messages.messagesNotModified#74535f21 count:int
// The pre-237 messages/messagesSlice constructors (8c718e87 / 1c35b28d,
// flags + optional topics vector) are still accepted defensively.
// Returns {kind, count, pts, messages, channels, chats, users,
// peerAccess}; channels/chats entries follow parseChatObject.
export function parseMessagesResult(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  const out = { channels: [], chats: [], users: [], peerAccess: new Map() };
  const done = (kind, count, pts, messages) => ({
    kind, count, pts: pts ?? null, messages, ...out,
  });
  if (ctor === 0x74535f21) return done("notModified", r.i32(), null, []);
  let kind, count = null, pts = null;
  if (ctor === 0xc776ba4e) { // channelMessages
    kind = "channelMessages";
    const flags = r.i32();
    pts = r.i32(); count = r.i32();
    if (flags & 4) r.i32(); // offset_id_offset
  } else if (ctor === 0x1d73e7ea) { // messages
    kind = "messages";
  } else if (ctor === 0x5f206716) { // messagesSlice
    kind = "messagesSlice";
    const flags = r.i32();
    count = r.i32();
    if (flags & 1) r.i32(); // next_rate
    if (flags & 4) r.i32(); // offset_id_offset
    if (flags & 8) r.skipObject(); // search_flood
  } else if (ctor === 0x8c718e87 || ctor === 0x1c35b28d) { // legacy
    kind = ctor === 0x8c718e87 ? "messages" : "messagesSlice";
    const flags = r.i32();
    if (ctor === 0x1c35b28d) {
      count = r.i32();
      if (flags & 4) r.i32(); // next_rate
      if (flags & 8) r.i32(); // offset_id_offset
    }
    if (flags & 1) r.skipVector(); // topics (legacy position)
    const messages = [];
    let n = r.vectorHeader();
    for (let i = 0; i < n; i++) { const m = parseMessage(r); if (m) messages.push(m); }
    n = r.vectorHeader();
    for (let i = 0; i < n; i++) parseChatObject(r, out);
    n = r.vectorHeader();
    for (let i = 0; i < n; i++) parseUserObject(r, out);
    return done(kind, count ?? messages.length, null, messages);
  } else {
    throw new Error(`unknown messages result ${ctor.toString(16)}`);
  }
  const messages = [];
  let n = r.vectorHeader();
  for (let i = 0; i < n; i++) { const m = parseMessage(r); if (m) messages.push(m); }
  r.skipVector(); // topics
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseChatObject(r, out);
  n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseUserObject(r, out);
  return done(kind, count ?? messages.length, pts, messages);
}

// Back-compat array form; now accepts every messages.Messages
// constructor (channel, basic group and Saved Messages results alike),
// so it also parses messages.getMessages / messages.getHistory output.
export function parseChannelMessages(data) {
  return parseMessagesResult(data).messages;
}

// messages.getHistory for redelivering the latest post of a locked channel.
export function encodeGetChannelHistory(channelId, accessHash, limit = 5, offsetId = 0) {
  return new Writer().uint(0x4423e6c5)
    .uint(0x27bcbbfc).long(channelId).long(accessHash) // inputPeerChannel
    .int(offsetId).int(0).int(0).int(limit).int(0).int(0).long(0).result();
}
// Back-compat array form of parseMessagesResult for getHistory output
// (channel, basic group, user and Saved Messages peers alike).
export function parseChannelHistory(data) {
  return parseMessagesResult(data).messages;
}

// ---------- peers, join/import, history, send, upload ----------
// Method constructors are not in tl-schema.js (it only carries object
// layouts for skipping); the ids below are the layer-237 definitions,
// cross-checked against the object layouts that are in the schema
// (inputPeerSelf 7da07ec9, inputFile f52ff27f, inputFileBig fa4f0bb5,
// inputMediaUploadedPhoto 7d8375da, inputMediaUploadedDocument
// 037c9330, chatInviteJoinResultOk 445663a7, ...).

// peer: "self" | "empty" | {kind:"self"|"empty"} |
//   {kind:"channel"|"user", id, accessHash} | {kind:"chat", id}
// id/accessHash may be number, decimal string or bigint.
function writeInputPeer(w, peer) {
  if (peer == null || peer === "self" || peer.kind === "self") {
    return w.uint(0x7da07ec9); // inputPeerSelf
  }
  if (peer === "empty" || peer.kind === "empty") {
    return w.uint(0x7f3b18ea); // inputPeerEmpty
  }
  const id = peer.id ?? peer.peerId;
  const accessHash = peer.accessHash ?? peer.access_hash ?? 0;
  if (peer.kind === "channel") return w.uint(0x27bcbbfc).long(id).long(accessHash);
  if (peer.kind === "chat") return w.uint(0x35a95cb9).long(id);
  if (peer.kind === "user") return w.uint(0xdde8a54c).long(id).long(accessHash);
  throw new Error(`unknown peer kind ${peer && peer.kind}`);
}
// channels.joinChannel#416cb50c flags:# for_news:flags.0?true
//   channel:InputChannel = messages.ChatInviteJoinResult
// (layer 237: flags word present, result is ChatInviteJoinResult,
// not Updates — parse it with parseUpdates.)
export function encodeJoinChannel(channelId, accessHash) {
  const id = channelId && typeof channelId === "object" ? channelId.id : channelId;
  const hash = channelId && typeof channelId === "object"
    ? (channelId.accessHash ?? channelId.access_hash) : accessHash;
  return new Writer().uint(0x416cb50c).int(0)
    .uint(0xf35aec28).long(id).long(hash) // inputChannel
    .result();
}

// messages.importChatInvite#de91436e hash:string
//   = messages.ChatInviteJoinResult
// Accepts the bare hash or a t.me/+<hash> / t.me/joinchat/<hash> link.
export function encodeImportChatInvite(hash) {
  let h = String(hash || "").trim();
  const m = h.match(/(?:joinchat\/|\+)([\w-]+)\/?$/);
  if (h.includes("/") && m) h = m[1];
  return new Writer().uint(0xde91436e).string(h).result();
}

// channels.getChannels#0a7f6bbb id:Vector<InputChannel> = messages.Chats
// encodeGetChannels(channelId, accessHash) for one channel, or
// encodeGetChannels([{id, accessHash}, ...]). Parse with parseChats.
export function encodeGetChannels(channelId, accessHash) {
  const list = Array.isArray(channelId)
    ? channelId
    : [{ id: channelId, accessHash }];
  const w = new Writer().uint(0x0a7f6bbb).uint(0x1cb5c415).int(list.length);
  for (const ch of list) {
    w.uint(0xf35aec28).long(ch.id).long(ch.accessHash ?? ch.access_hash ?? 0);
  }
  return w.result();
}

// messages.chats#64ff9fd5 chats:Vector<Chat> /
// messages.chatsSlice#9cd81144 count:int chats:Vector<Chat>
// Returns {kind, count, channels, chats, peerAccess} (channels/chats
// entries follow parseChatObject, incl. kind/isGroup).
export function parseChats(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  const out = { channels: [], chats: [], peerAccess: new Map() };
  let count = null;
  if (ctor === 0x9cd81144) count = r.i32();
  else if (ctor !== 0x64ff9fd5) throw new Error(`unknown chats ${ctor.toString(16)}`);
  const n = r.vectorHeader();
  for (let i = 0; i < n; i++) parseChatObject(r, out);
  return {
    kind: ctor === 0x9cd81144 ? "chatsSlice" : "chats",
    count: count ?? out.chats.length,
    ...out,
  };
}

// messages.getMessages#63c66506 id:Vector<InputMessage>
//   = messages.Messages (basic groups / Saved Messages / private;
//   channels use encodeGetChannelMessages). ids: int[] (or {id}[]).
// Parse with parseMessagesResult / parseChannelMessages.
export function encodeGetMessages(ids) {
  const list = Array.isArray(ids) ? ids : [ids];
  const w = new Writer().uint(0x63c66506).uint(0x1cb5c415).int(list.length);
  for (const id of list) w.uint(0xa676a322).int(id && typeof id === "object" ? id.id : id);
  return w.result();
}

// messages.getHistory#4423e6c5 peer:InputPeer offset_id:int
//   offset_date:int add_offset:int limit:int max_id:int min_id:int
//   hash:long = messages.Messages
// encodeGetHistory(peer, limit, offsetId) or
// encodeGetHistory({peer, limit, offsetId, offsetDate, addOffset,
//   maxId, minId, hash}). peer follows writeInputPeer ("self" =
// Saved Messages). Parse with parseMessagesResult.
export function encodeGetHistory(peer, limit = 20, offsetId = 0) {
  let opts = { peer, limit, offsetId };
  if (peer && typeof peer === "object" && "peer" in peer) opts = peer;
  const w = new Writer().uint(0x4423e6c5);
  writeInputPeer(w, opts.peer);
  return w.int(opts.offsetId || 0).int(opts.offsetDate || 0)
    .int(opts.addOffset || 0).int(opts.limit ?? 20)
    .int(opts.maxId || 0).int(opts.minId || 0).long(opts.hash || 0)
    .result();
}

// messages.sendMessage#fef48f62 flags:# ... peer:InputPeer
//   reply_to:flags.0?InputReplyTo message:string random_id:long ...
// flags=0 form only. randomId: number|string|bigint (use string/bigint
// for full 64-bit range). Result is Updates: parse with parseUpdates.
export function encodeSendMessage(peer, text, randomId) {
  const w = new Writer().uint(0xfef48f62).int(0);
  writeInputPeer(w, peer);
  return w.string(String(text ?? "")).long(randomId).result();
}
export function encodeSendMessageSelf(text, randomId) {
  return encodeSendMessage("self", text, randomId);
}

// messages.sendMedia#0330e77f flags:# ... peer:InputPeer
//   reply_to:flags.0?InputReplyTo media:InputMedia message:string
//   random_id:long ...  flags=0 form only; inputMedia is the byte
//   buffer from buildInputMediaUploadedDocument/Photo.
export function encodeSendMedia(peer, inputMedia, caption, randomId) {
  const w = new Writer().uint(0x0330e77f).int(0);
  writeInputPeer(w, peer);
  return w.raw(toBytes(inputMedia)).string(String(caption ?? ""))
    .long(randomId).result();
}
export function encodeSendMediaSelf(inputMedia, caption, randomId) {
  return encodeSendMedia("self", inputMedia, caption, randomId);
}

function toBytes(data) {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  throw new Error("expected Uint8Array/ArrayBuffer bytes");
}

// upload.saveFilePart#b304a621 file_id:long file_part:int bytes:bytes
//   = Bool (files up to 10MB; pair with inputFile)
export function encodeUploadSaveFilePart(fileId, part, bytes) {
  return new Writer().uint(0xb304a621).long(fileId).int(part)
    .bytes(toBytes(bytes)).result();
}
// upload.saveBigFilePart#de7b673d file_id:long file_part:int
//   file_total_parts:int bytes:bytes = Bool (pair with inputFileBig)
export function encodeUploadSaveBigFilePart(fileId, part, totalParts, bytes) {
  return new Writer().uint(0xde7b673d).long(fileId).int(part)
    .int(totalParts).bytes(toBytes(bytes)).result();
}

// inputFile#f52ff27f id:long parts:int name:string md5_checksum:string
export function encodeInputFile(id, parts, name, md5Checksum = "") {
  return new Writer().uint(0xf52ff27f).long(id).int(parts)
    .string(String(name || "")).string(String(md5Checksum || "")).result();
}
// inputFileBig#fa4f0bb5 id:long parts:int name:string
export function encodeInputFileBig(id, parts, name) {
  return new Writer().uint(0xfa4f0bb5).long(id).int(parts)
    .string(String(name || "")).result();
}
// buildInputFile({id|fileId, parts, name|fileName, md5|md5Checksum, big})
export function buildInputFile(opts = {}) {
  const id = opts.id ?? opts.fileId;
  const name = opts.name ?? opts.fileName ?? "";
  return opts.big
    ? encodeInputFileBig(id, opts.parts, name)
    : encodeInputFile(id, opts.parts, name, opts.md5 ?? opts.md5Checksum ?? "");
}

// DocumentAttribute builders (raw buffers for the attributes vector).
export function buildDocumentAttributeFilename(fileName) {
  // documentAttributeFilename#15590068 file_name:string
  return new Writer().uint(0x15590068).string(String(fileName || "")).result();
}
export function buildDocumentAttributeImageSize(w, h) {
  // documentAttributeImageSize#6c37c15c w:int h:int
  return new Writer().uint(0x6c37c15c).int(w || 0).int(h || 0).result();
}
export function buildDocumentAttributeVideo(opts = {}) {
  // documentAttributeVideo#43c57c48 flags:# round_message:flags.0?true
  //   supports_streaming:flags.1?true nosound:flags.3?true
  //   duration:double w:int h:int preload_prefix_size:flags.2?int
  //   video_start_ts:flags.4?double video_codec:flags.5?string
  let flags = 0;
  if (opts.roundMessage) flags |= 1;
  if (opts.supportsStreaming) flags |= 2;
  if (opts.nosound) flags |= 8;
  const w = new Writer().uint(0x43c57c48).int(flags);
  const dur = new Uint8Array(8);
  new DataView(dur.buffer).setFloat64(0, Number(opts.duration) || 0, true);
  return w.raw(dur).int(opts.w || 0).int(opts.h || 0).result();
}
export function buildDocumentAttributeAudio(opts = {}) {
  // documentAttributeAudio#9852f9c6 flags:# voice:flags.10?true
  //   duration:int title:flags.0?string performer:flags.1?string
  //   waveform:flags.2?bytes
  let flags = 0;
  if (opts.voice) flags |= 1 << 10;
  if (opts.title != null) flags |= 1;
  if (opts.performer != null) flags |= 2;
  const w = new Writer().uint(0x9852f9c6).int(flags).int(opts.duration || 0);
  if (opts.title != null) w.string(String(opts.title));
  if (opts.performer != null) w.string(String(opts.performer));
  return w.result();
}

function inputFileBytes(file) {
  return file instanceof Uint8Array || file instanceof ArrayBuffer ||
    ArrayBuffer.isView(file) ? toBytes(file) : buildInputFile(file);
}

// inputMediaUploadedDocument#037c9330 flags:# nosound_video:flags.3?true
//   force_file:flags.4?true spoiler:flags.5?true file:InputFile
//   thumb:flags.2?InputFile mime_type:string
//   attributes:Vector<DocumentAttribute> stickers:flags.0?... 
//   video_cover:flags.6?... video_timestamp:flags.7?int
//   ttl_seconds:flags.1?int
// buildInputMediaUploadedDocument({file, mime|mimeType, fileName,
//   attributes, forceFile, spoiler, nosoundVideo})
// file: inputFile/inputFileBig buffer, or a buildInputFile descriptor.
// attributes: raw buffers from the buildDocumentAttribute* helpers;
// fileName appends a documentAttributeFilename automatically.
export function buildInputMediaUploadedDocument(opts = {}) {
  let flags = 0;
  if (opts.nosoundVideo) flags |= 1 << 3;
  if (opts.forceFile) flags |= 1 << 4;
  if (opts.spoiler) flags |= 1 << 5;
  const attributes = [...(opts.attributes || [])];
  const fileName = opts.fileName ?? opts.name;
  if (fileName) attributes.push(buildDocumentAttributeFilename(fileName));
  const w = new Writer().uint(0x037c9330).int(flags)
    .raw(inputFileBytes(opts.file))
    .string(String(opts.mime ?? opts.mimeType ?? "application/octet-stream"))
    .uint(0x1cb5c415).int(attributes.length);
  for (const a of attributes) w.raw(toBytes(a));
  return w.result();
}

// inputMediaUploadedPhoto#7d8375da flags:# spoiler:flags.2?true
//   live_photo:flags.3?true file:InputFile stickers:flags.0?...
//   ttl_seconds:flags.1?int video:flags.3?InputDocument
// buildInputMediaUploadedPhoto({file, spoiler}) or (fileBuffer).
export function buildInputMediaUploadedPhoto(opts = {}) {
  const o = opts instanceof Uint8Array || ArrayBuffer.isView(opts) ||
    opts instanceof ArrayBuffer ? { file: opts } : opts;
  const flags = o.spoiler ? 1 << 2 : 0;
  return new Writer().uint(0x7d8375da).int(flags)
    .raw(inputFileBytes(o.file)).result();
}

// ---------- generic Updates parsing ----------
// Covers every Updates constructor (layer 237) plus the
// messages.ChatInviteJoinResult wrappers returned by joinChannel /
// importChatInvite. Never throws on an unknown top-level constructor
// (returns kind:"unknown"); unknown constructors inside an updates
// vector still throw, since the stream cannot be resynchronized.
// Result: {kind, ctor, messages, messageId, randomId, channels, chats,
// users, peerAccess, date, seq, pts, ptsCount, media, updateCtors}
// messageId is the sent/new message id when one is present
// (updateShortSentMessage, updateMessageID, updateNew*Message).
function newUpdatesAcc(kind, ctor) {
  return {
    kind, ctor: ctor.toString(16), messages: [], messageId: null,
    randomId: null, channels: [], chats: [], users: [],
    peerAccess: new Map(), date: null, seq: null, pts: null,
    ptsCount: null, media: null, updateCtors: [],
  };
}

function parseUpdateObject(r, acc) {
  const ctor = r.peekCtor();
  acc.updateCtors.push(ctor.toString(16));
  if (ctor === 0x1f2b0afd || ctor === 0x62ba04d9 ||
      ctor === 0xe40370a3 || ctor === 0x1b3f4df7) {
    // updateNewMessage / updateNewChannelMessage / updateEditMessage /
    // updateEditChannelMessage: message:Message pts:int pts_count:int
    r.u32();
    const msg = parseMessage(r);
    const pts = r.i32(); const ptsCount = r.i32();
    if (msg) {
      msg.pts = pts; msg.ptsCount = ptsCount;
      acc.messages.push(msg);
      if ((ctor === 0x1f2b0afd || ctor === 0x62ba04d9) &&
          acc.messageId == null) acc.messageId = msg.id;
    }
    acc.pts = pts; acc.ptsCount = ptsCount;
    return;
  }
  if (ctor === 0x4e90bfd6) { // updateMessageID id:int random_id:long
    r.u32();
    acc.messageId = r.i32();
    acc.randomId = r.i64().toString();
    return;
  }
  if (ctor === 0x39a51dfb) { // updateNewScheduledMessage message:Message
    r.u32();
    const msg = parseMessage(r);
    if (msg) acc.messages.push(msg);
    return;
  }
  r.skipObject(); // everything else: consumed, not interpreted
}

function parseShortMessage(r, acc, isChat) {
  // updateShortMessage#313bc7f8 / updateShortChatMessage#4d6deea5:
  // flags:# out:flags.1?true ... id:int user_id:long
  //   [from_id:long chat_id:long] message:string pts:int pts_count:int
  //   date:int fwd_from:flags.2?object via_bot_id:flags.11?long
  //   reply_to:flags.3?MessageReplyHeader
  //   entities:flags.7?Vector<MessageEntity> ttl_period:flags.25?int
  const flags = r.i32();
  const id = r.i32();
  let peer, fromPeer = null;
  if (isChat) {
    fromPeer = { kind: "user", id: r.i64().toString() };
    peer = { kind: "chat", id: r.i64().toString() };
  } else {
    peer = { kind: "user", id: r.i64().toString() };
  }
  const text = r.string();
  const pts = r.i32(), ptsCount = r.i32(), date = r.i32();
  if (flags & 4) r.skipObject(); // fwd_from
  if (flags & (1 << 11)) r.i64(); // via_bot_id
  const replyTo = (flags & 8) ? parseMessageReplyHeader(r) : null;
  const entities = (flags & (1 << 7)) ? parseEntities(r) : [];
  if (flags & (1 << 25)) r.i32(); // ttl_period
  acc.messages.push({
    id, date, text, entities, peerKind: peer.kind, peerId: peer.id, peer,
    fromKind: fromPeer ? fromPeer.kind : null,
    fromId: fromPeer ? fromPeer.id : null,
    fromPeer, savedPeerKind: null, savedPeerId: null, savedPeer: null,
    replyTo,
    replyToMsgId: replyTo ? replyTo.replyToMsgId : null,
    replyToPeer: replyTo ? replyTo.replyToPeer : null,
    replyToTopId: replyTo ? replyTo.replyToTopId : null,
    forumTopic: replyTo ? replyTo.forumTopic : false,
    groupedId: null, media: null, pts, ptsCount,
  });
  acc.messageId = id;
  acc.pts = pts; acc.ptsCount = ptsCount; acc.date = date;
}

export function parseUpdates(data) {
  const r = new Reader(data);
  const ctor = r.u32();
  const acc = newUpdatesAcc("unknown", ctor);
  switch (ctor) {
    case 0x445663a7: { // messages.chatInviteJoinResultOk updates:Updates
      const inner = parseUpdates(data.subarray(r.off));
      return { ...inner, kind: "chatInviteJoinResultOk", ctor: ctor.toString(16), joinResult: "ok", updates: inner };
    }
    case 0x61ca29d3: { // messages.chatInviteJoinResultWebView
      acc.kind = "chatInviteJoinResultWebView";
      acc.joinResult = "webView";
      acc.botId = r.i64().toString();
      acc.queryId = r.i64().toString();
      const n = r.vectorHeader();
      for (let i = 0; i < n; i++) parseUserObject(r, acc);
      return acc;
    }
    case 0xe317af7e: // updatesTooLong
      acc.kind = "tooLong";
      return acc;
    case 0x313bc7f8: // updateShortMessage
      acc.kind = "shortMessage";
      parseShortMessage(r, acc, false);
      return acc;
    case 0x4d6deea5: // updateShortChatMessage
      acc.kind = "shortChatMessage";
      parseShortMessage(r, acc, true);
      return acc;
    case 0x9015e101: { // updateShortSentMessage
      // flags:# out:flags.1?true id:int pts:int pts_count:int date:int
      //   media:flags.9?MessageMedia entities:flags.7?Vector<...>
      //   ttl_period:flags.25?int
      acc.kind = "shortSentMessage";
      const flags = r.i32();
      acc.messageId = r.i32();
      acc.pts = r.i32(); acc.ptsCount = r.i32(); acc.date = r.i32();
      if (flags & (1 << 9)) acc.media = parseMedia(r);
      acc.entities = (flags & (1 << 7)) ? parseEntities(r) : [];
      if (flags & (1 << 25)) r.i32(); // ttl_period
      return acc;
    }
    case 0x78d4dec1: // updateShort update:Update date:int
      acc.kind = "short";
      parseUpdateObject(r, acc);
      acc.date = r.i32();
      return acc;
    case 0x74ae4240: // updates
    case 0x725b04c3: { // updatesCombined
      // updates:Vector<Update> users:Vector<User> chats:Vector<Chat>
      // date:int [seq_start:int] seq:int  (users before chats!)
      acc.kind = ctor === 0x74ae4240 ? "updates" : "updatesCombined";
      let n = r.vectorHeader();
      for (let i = 0; i < n; i++) parseUpdateObject(r, acc);
      n = r.vectorHeader();
      for (let i = 0; i < n; i++) parseUserObject(r, acc);
      n = r.vectorHeader();
      for (let i = 0; i < n; i++) parseChatObject(r, acc);
      acc.date = r.i32();
      if (ctor === 0x725b04c3) acc.seqStart = r.i32();
      acc.seq = r.i32();
      return acc;
    }
    default:
      return acc; // unknown top-level constructor: report, don't crash
  }
}
