// Two-way group relay helpers (Bale group <-> Telegram group), ported
// from the original Bot-API relay and adapted to the new
// Worker: routes live in DO storage, relay jobs ride the existing
// persistent queue, settings are managed from the Bale bot, and the
// Telegram side is a separate BOT (never the MTProto user session).
//
// Pure functions only — no env, no fetch — so they are unit-testable.

// Bale bot upload cap is 20MB; stay under decimal 20,000,000 with
// multipart overhead margin for any single file/request.
export const BALE_UPLOAD_SAFE_BYTES = 19_000_000;
export const TG_BOT_SEND_LIMIT = 50 * 1024 * 1024; // Bot API upload cap
export const RELAY_ALBUM_DELAY_MS = 1_200; // album grouping window

// User-editable text templates (settings UI). Placeholders: {title},
// {username} (rendered as @name, empty when unknown), {link}, {id}.
export const DEFAULT_HEADER_TEMPLATE = "📢 {title}";
export const DEFAULT_FORWARD_TEMPLATE = "📌 از کانال {title} ⸾ {username}:";

const esc = (s) => String(s ?? "").replace(/[<>&]/g, (c) => ({ "<": "&lt;", ">": "&gt;", "&": "&amp;" }[c]));

export function sameId(a, b) {
  return a !== undefined && a !== null && b !== undefined && b !== null
    && String(a) === String(b);
}

export function isValidRoute(route) {
  return !!(route && route.tg !== undefined && route.tg !== null
    && route.bale !== undefined && route.bale !== null);
}

// Pair one TG chat with one Bale chat. A chat on either side can be in
// only one route (original behavior): pairing replaces any route that
// already mentions either side. Titles are display-only and preserved
// across re-pairing when known.
export function pairRoute(routes, tgId, baleId, titles = {}) {
  const list = (routes || []).filter(isValidRoute);
  const existing = list.find((r) => sameId(r.tg, tgId) || sameId(r.bale, baleId));
  const kept = list.filter((r) => !sameId(r.tg, tgId) && !sameId(r.bale, baleId));
  const route = {
    id: (existing && existing.id) || `${tgId}:${baleId}`,
    tg: String(tgId),
    bale: String(baleId),
    tgTitle: titles.tgTitle || (existing && existing.tgTitle) || null,
    baleTitle: titles.baleTitle || (existing && existing.baleTitle) || null,
    enabled: true,
    createdAt: (existing && existing.createdAt) || Date.now(),
  };
  kept.push(route);
  return { routes: kept, route, existed: !!existing };
}

export function findRouteByTg(routes, tgId) {
  return (routes || []).find((r) => isValidRoute(r) && sameId(r.tg, tgId)) || null;
}
export function findRouteByBale(routes, baleId) {
  return (routes || []).find((r) => isValidRoute(r) && sameId(r.bale, baleId)) || null;
}

export function routeLabel(route) {
  const tg = route.tgTitle ? `${route.tgTitle} (${route.tg})` : route.tg;
  const bale = route.baleTitle ? `${route.baleTitle} (${route.bale})` : route.bale;
  return `تلگرام ${tg} ←→ بله ${bale} — ${route.enabled ? "🟢 روشن" : "🔴 خاموش"}`;
}

// A message authored by any bot is never relayed. Neither Telegram nor
// Bale echoes a bot's own posts back through the webhook/polling, so a
// two-way route cannot loop; this guard is the belt to that suspenders.
// sender_chat posts (channel posts, anonymous admins) are not bots.
export function isBotAuthored(message) {
  return !!(message && message.from && message.from.is_bot);
}

export function commandOf(message) {
  const text = String((message && message.text) || "").trim();
  if (!text.startsWith("/")) return null;
  return text.split(/[\s@]/)[0].toLowerCase();
}

export function isGroupChat(chat) {
  return !!chat && (chat.type === "group" || chat.type === "supergroup"
    || chat.type === "channel");
}

// Bot API entities (type text_link) -> internal shape expandEntities
// understands ({kind:"textUrl", offset, length, url}). Offsets are
// UTF-16 code units on both platforms, matching JS string indexes.
export function botEntities(entities) {
  return (entities || [])
    .filter((e) => e && e.type === "text_link" && e.url)
    .map((e) => ({ kind: "textUrl", offset: e.offset, length: e.length, url: e.url }));
}

export function contentOf(message) {
  if (!message) return null;
  if (message.text) return { text: message.text, entities: botEntities(message.entities) };
  if (message.caption) {
    return { text: message.caption, entities: botEntities(message.caption_entities) };
  }
  return null;
}

// 👤 sender line, linked to the profile where the platform allows it.
// Channel posts / anonymous admins have sender_chat instead of from.
export function senderLine(message, platform) {
  const from = message && message.from;
  if (from && !from.is_bot) {
    const name = [from.first_name, from.last_name].filter(Boolean).join(" ")
      || from.title || "";
    if (!name) return null;
    const label = esc(name);
    if (from.username) {
      const base = platform === "bale" ? "https://ble.ir/" : "https://t.me/";
      return `👤 <a href="${base}${encodeURIComponent(from.username)}">${label}</a>`;
    }
    if (platform !== "bale" && from.id !== undefined) {
      return `👤 <a href="tg://user?id=${encodeURIComponent(from.id)}">${label}</a>`;
    }
    return `👤 ${label}`;
  }
  const chat = message && message.sender_chat;
  if (chat && chat.title) return `👤 ${esc(chat.title)}`;
  return null;
}

// Render a {title}/{username}/{link}/{id} template ({{title}} and
// { title } spellings also accepted; unknown placeholders are left
// as-is so a typo stays visible). {username} renders as @name or
// empty. Values are substituted verbatim — no HTML escaping here;
// callers rendering into HTML escape the values first (the template
// literal itself may then carry intentional HTML). Leftover
// separators from empty values are cleaned up: whitespace collapses,
// a dangling ⸾/|/- (etc.) at a line start/end, before punctuation
// like ':', after an opening bracket, or doubled up is removed, as
// are empty ()/[]/«» pairs and spaces before punctuation. A '-'
// only counts as a separator when standalone, so negative ids and
// hyphenated words survive.
const TEMPLATE_SEPS = "⸾|·•–—-";
export function renderTemplate(tpl, vars = {}) {
  if (tpl === undefined || tpl === null) return "";
  const v = vars || {};
  const username = String(v.username ?? "").trim().replace(/^@+/, "").trim();
  const values = {
    title: v.title === undefined || v.title === null ? "" : String(v.title),
    username: username ? `@${username}` : "",
    link: v.link === undefined || v.link === null ? "" : String(v.link),
    id: v.id === undefined || v.id === null ? "" : String(v.id),
  };
  let out = String(tpl).replace(
    /\{\{\s*(title|username|link|id)\s*\}\}|\{\s*(title|username|link|id)\s*\}/g,
    (_, a, b) => values[a || b]);
  const sepBeforePunct = new RegExp(`\\s*[${TEMPLATE_SEPS}]\\s*(?=[:،.!؟;\\])»])`, "g");
  const sepDup = new RegExp(`([${TEMPLATE_SEPS}])(?:\\s*[${TEMPLATE_SEPS}])+(?=\\s|$|[:،.!؟;\\])»])`, "g");
  const sepAtStart = /(^|\n)\s*(?:[⸾|·•–—]\s*|-\s+)/g;
  const sepAtEnd = new RegExp(`\\s*[${TEMPLATE_SEPS}]\\s*($|\\n)`, "g");
  const sepAfterOpen = /([[(«])\s*(?:[⸾|·•–—]\s*|-\s+)/g;
  for (let i = 0; i < 4; i++) {
    const prev = out;
    out = out.replace(/[ \t]+/g, " ");
    out = out.replace(/\(\s*\)|\[\s*\]|«\s*»/g, "");
    out = out.replace(sepDup, "$1");
    out = out.replace(sepBeforePunct, "");
    out = out.replace(sepAfterOpen, "$1");
    out = out.replace(sepAtStart, "$1");
    out = out.replace(sepAtEnd, "$1");
    out = out.replace(/(^|\n)\s*[:،;]\s*/g, "$1");
    out = out.replace(/\s+([:،.!؟;)\]»])/g, "$1");
    out = out.replace(/([[(«])\s+/g, "$1");
    out = out.replace(/[ \t]+\n/g, "\n").replace(/\n[ \t]+/g, "\n");
    if (out === prev) break;
  }
  out = out.replace(/\n{3,}/g, "\n\n").trim();
  // Nothing but punctuation/separators left: no header at all.
  if (!/[^\s⸾|·•–—\-:،.!؟;()[\]«»]/.test(out)) return "";
  return out;
}

export function forwardedHeader(message, template) {
  const origin = message && message.forward_origin;
  const chat = origin && origin.type === "channel" && origin.chat
    ? origin.chat
    : message && message.forward_from_chat && message.forward_from_chat.type === "channel"
      ? message.forward_from_chat : null;
  if (!chat) return null;
  const tpl = template === undefined || template === null
    ? DEFAULT_FORWARD_TEMPLATE : template;
  // HTML context: escape the values, keep the template literal as-is.
  const rendered = renderTemplate(tpl, {
    title: esc(chat.title || ""),
    username: chat.username ? esc(chat.username) : "",
    link: chat.username ? `https://t.me/${encodeURIComponent(chat.username)}` : "",
    id: chat.id === undefined || chat.id === null ? "" : esc(chat.id),
  });
  return rendered || null;
}

// Full relay text/caption in HTML: sender line, forward credit,
// optional caption prefix, then the expanded body escaped. expandFn
// is worker.js expandEntities. opts: showSender (default true),
// forwardTemplate (default DEFAULT_FORWARD_TEMPLATE; "" = no header),
// captionPrefix (plain text, escaped here, inserted after the
// sender/header and before the body).
export function composeRelayBody(message, platform, expandFn, opts = {}) {
  const o = opts || {};
  const content = contentOf(message);
  const parts = [];
  if (o.showSender !== false) {
    const sender = senderLine(message, platform);
    if (sender) parts.push(sender);
  }
  const header = forwardedHeader(message, o.forwardTemplate);
  if (header) parts.push(header);
  const prefix = o.captionPrefix === undefined || o.captionPrefix === null
    ? "" : String(o.captionPrefix).trim();
  if (prefix) parts.push(esc(prefix));
  if (content) {
    const expand = typeof expandFn === "function"
      ? expandFn : (text) => text;
    parts.push(esc(expand(content.text, content.entities)));
  }
  return parts.filter(Boolean).join("\n\n") || null;
}

// --- Non-media "special" Bot API content: poll / location / venue /
// contact / dice. pickBotSpecial normalizes a message into
// {kind, ...} (missing fields null, flags boolean) or null;
// specialPayload turns that into a send* call for the destination;
// specialFallbackText is the readable Persian summary to post when
// the destination API rejects the native form.

const numOrNull = (x) => (typeof x === "number" && Number.isFinite(x) ? x : null);
const strOrNull = (x) => {
  if (x === undefined || x === null) return null;
  const s = String(x).trim();
  return s ? s : null;
};

export function pickBotSpecial(message) {
  if (!message) return null;
  // Venue first: a venue message also carries a location field.
  if (message.venue && typeof message.venue === "object") {
    const v = message.venue;
    const loc = (v.location && typeof v.location === "object") ? v.location : v;
    const latitude = numOrNull(loc.latitude);
    const longitude = numOrNull(loc.longitude);
    if (latitude !== null && longitude !== null) {
      return {
        kind: "venue", latitude, longitude,
        title: strOrNull(v.title), address: strOrNull(v.address),
        foursquareId: strOrNull(v.foursquare_id),
        foursquareType: strOrNull(v.foursquare_type),
      };
    }
  }
  if (message.poll && typeof message.poll === "object") {
    const p = message.poll;
    const question = strOrNull(p.question);
    const options = (Array.isArray(p.options) ? p.options : [])
      .map((o) => strOrNull(o && typeof o === "object" ? o.text : o))
      .filter(Boolean);
    if (question && options.length) {
      const correct = Number.isInteger(p.correct_option_id) && p.correct_option_id >= 0
        ? p.correct_option_id : null;
      return {
        kind: "poll", question, options,
        isAnonymous: p.is_anonymous !== false,
        multiple: !!p.allows_multiple_answers,
        quiz: p.type === "quiz",
        correctOptionId: correct,
        explanation: strOrNull(p.explanation),
        openPeriod: numOrNull(p.open_period),
        closeDate: numOrNull(p.close_date),
      };
    }
  }
  if (message.location && typeof message.location === "object") {
    const l = message.location;
    const latitude = numOrNull(l.latitude);
    const longitude = numOrNull(l.longitude);
    if (latitude !== null && longitude !== null) {
      return {
        kind: "location", latitude, longitude,
        livePeriod: numOrNull(l.live_period),
        heading: numOrNull(l.heading),
        proximity: numOrNull(l.proximity_alert_radius),
        horizontalAccuracy: numOrNull(l.horizontal_accuracy),
      };
    }
  }
  if (message.contact && typeof message.contact === "object") {
    const c = message.contact;
    const phone = strOrNull(c.phone_number);
    const firstName = strOrNull(c.first_name);
    if (phone || firstName) {
      return {
        kind: "contact", phone, firstName,
        lastName: strOrNull(c.last_name),
        vcard: strOrNull(c.vcard),
      };
    }
  }
  if (message.dice && typeof message.dice === "object") {
    const d = message.dice;
    const emoji = strOrNull(d.emoji);
    const value = numOrNull(d.value);
    if (emoji || value !== null) {
      return { kind: "dice", emoji: emoji || "🎲", value };
    }
  }
  return null;
}

// {method, payload} for the destination, or null when the special is
// unusable (no coordinates etc.). Undefined/null fields are omitted.
// Poll options are plain strings for Bale, [{text}] for Telegram. A
// quiz is only sent as a quiz when the correct option is known
// (otherwise it degrades to a regular poll); explanation rides along
// only with a real quiz. live_period passes through only when valid
// (60..86400 or 0x7FFFFFFF); heading/proximity only with a live
// location. The caller adds chat_id (and reply fields) itself.
export function specialPayload(special, destIsBale) {
  if (!special || !special.kind) return null;
  const put = (payload, key, value) => {
    if (value !== undefined && value !== null && value !== "") payload[key] = value;
  };
  switch (special.kind) {
    case "poll": {
      // Bale has no sendPoll yet (live: "Not Implemented (Coming
      // soon...)"), so a Bale-bound poll goes straight to the
      // readable text fallback instead of a doomed native attempt.
      if (destIsBale) return null;
      const options = (Array.isArray(special.options) ? special.options : [])
        .map((o) => strOrNull(o && typeof o === "object" ? o.text : o))
        .filter(Boolean);
      if (!special.question || !options.length) return null;
      const payload = {
        question: special.question,
        options: destIsBale ? options : options.map((text) => ({ text })),
      };
      if (typeof special.isAnonymous === "boolean") {
        payload.is_anonymous = special.isAnonymous;
      }
      const quiz = !!special.quiz
        && Number.isInteger(special.correctOptionId)
        && special.correctOptionId >= 0
        && special.correctOptionId < options.length;
      if (quiz) {
        payload.type = "quiz";
        payload.correct_option_id = special.correctOptionId;
        put(payload, "explanation", special.explanation);
      } else if (special.multiple) {
        payload.allows_multiple_answers = true;
      }
      // open_period and close_date are mutually exclusive; prefer the
      // relative one so a queued relay does not arrive already closed.
      if (special.openPeriod > 0) payload.open_period = special.openPeriod;
      else if (special.closeDate > 0) payload.close_date = special.closeDate;
      return { method: "sendPoll", payload };
    }
    case "location": {
      if (numOrNull(special.latitude) === null
        || numOrNull(special.longitude) === null) return null;
      const payload = { latitude: special.latitude, longitude: special.longitude };
      const live = special.livePeriod;
      const liveValid = Number.isInteger(live)
        && ((live >= 60 && live <= 86400) || live === 0x7fffffff);
      if (liveValid) {
        payload.live_period = live;
        if (Number.isInteger(special.heading)
          && special.heading >= 1 && special.heading <= 360) {
          payload.heading = special.heading;
        }
        if (numOrNull(special.proximity) !== null
          && special.proximity >= 0 && special.proximity <= 100000) {
          payload.proximity_alert_radius = special.proximity;
        }
      }
      // MTProto geo carries accuracyRadius; Bot API horizontal_accuracy.
      const accuracy = numOrNull(special.horizontalAccuracy)
        ?? numOrNull(special.accuracyRadius);
      if (accuracy !== null && accuracy > 0 && accuracy <= 1500) {
        payload.horizontal_accuracy = accuracy;
      }
      return { method: "sendLocation", payload };
    }
    case "venue": {
      if (numOrNull(special.latitude) === null
        || numOrNull(special.longitude) === null) return null;
      const payload = { latitude: special.latitude, longitude: special.longitude };
      put(payload, "title", special.title);
      put(payload, "address", special.address);
      put(payload, "foursquare_id", special.foursquareId);
      put(payload, "foursquare_type", special.foursquareType);
      return { method: "sendVenue", payload };
    }
    case "contact": {
      const payload = {};
      put(payload, "phone_number", special.phone);
      put(payload, "first_name", special.firstName);
      put(payload, "last_name", special.lastName);
      put(payload, "vcard", special.vcard);
      if (!Object.keys(payload).length) return null;
      return { method: "sendContact", payload };
    }
    case "dice":
      // The rolled value cannot be forced; only the emoji is sent.
      return { method: "sendDice", payload: { emoji: special.emoji || "🎲" } };
    default:
      return null;
  }
}

// Plain-text Persian summary (caller escapes if sending as HTML).
export function specialFallbackText(special) {
  if (!special || !special.kind) return null;
  const maps = (lat, lon) => `https://www.google.com/maps?q=${lat},${lon}`;
  switch (special.kind) {
    case "poll": {
      const options = (Array.isArray(special.options) ? special.options : [])
        .map((o) => strOrNull(o && typeof o === "object" ? o.text : o))
        .filter(Boolean);
      const lines = [`📊 نظرسنجی: ${special.question || ""}`.trim()];
      for (const o of options) lines.push(`• ${o}`);
      if (special.quiz && Number.isInteger(special.correctOptionId)
        && options[special.correctOptionId]) {
        lines.push(`✅ پاسخ درست: ${options[special.correctOptionId]}`);
        if (special.explanation) lines.push(special.explanation);
      }
      return lines.join("\n");
    }
    case "location":
      return `📍 موقعیت: ${special.latitude}, ${special.longitude}\n`
        + maps(special.latitude, special.longitude);
    case "venue": {
      const lines = [`📍 ${special.title || "مکان"}`];
      if (special.address) lines.push(special.address);
      if (numOrNull(special.latitude) !== null
        && numOrNull(special.longitude) !== null) {
        lines.push(`${special.latitude}, ${special.longitude}`);
        lines.push(maps(special.latitude, special.longitude));
      }
      return lines.join("\n");
    }
    case "contact": {
      const name = [special.firstName, special.lastName].filter(Boolean).join(" ");
      const lines = [`👤 ${name || "مخاطب"}`];
      if (special.phone) lines.push(`📞 ${special.phone}`);
      return lines.join("\n");
    }
    case "dice":
      return special.value === undefined || special.value === null
        ? `${special.emoji || "🎲"}`
        : `${special.emoji || "🎲"} عدد ${special.value}`;
    default:
      return null;
  }
}

// First Telegram post link in a text: t.me/<username>/<msgId>,
// t.me/c/<channelId>/<msgId>, optional /s/ preview prefix, trailing
// slash and query (?single, ?comment=N, ...) ignored. Invite links
// (+hash, joinchat) and reserved first segments are skipped, as are
// non-post links; scanning continues to later candidates. Returns
// {username|null, channelId|null (digit string, no -100 prefix),
// msgId (number)} or null.
const TG_RESERVED_SEGMENTS = new Set([
  "c", "s", "joinchat", "addstickers", "share", "proxy", "socks",
  "iv", "setlanguage",
]);
export function parseTelegramPostLink(text) {
  if (!text) return null;
  const re = /(?<![\w.-])(?:https?:\/\/)?(?:www\.)?(?:t\.me|telegram\.me)(?![\w.-])(\/[^\s<>"'`()[\]{}|]*)?/gi;
  let m;
  while ((m = re.exec(String(text))) !== null) {
    let path = (m[1] || "").replace(/[.,;:!?]+$/, "");
    path = path.split(/[?#]/)[0].replace(/\/+$/, "");
    const seg = path.split("/").filter(Boolean);
    let i = 0;
    if (seg[i] && seg[i].toLowerCase() === "s") i++;
    const msgIdOf = (s) => {
      if (!/^\d+$/.test(s || "")) return null;
      const n = Number(s);
      return Number.isSafeInteger(n) && n > 0 ? n : null;
    };
    if (seg[i] && seg[i].toLowerCase() === "c") {
      if (seg.length !== i + 3) continue;
      const channelId = seg[i + 1];
      const msgId = msgIdOf(seg[i + 2]);
      if (!/^\d+$/.test(channelId) || /^0+$/.test(channelId) || msgId === null) continue;
      return {
        username: null,
        channelId: channelId.replace(/^0+(?=\d)/, ""),
        msgId,
      };
    }
    if (seg.length !== i + 2) continue;
    const username = seg[i];
    const msgId = msgIdOf(seg[i + 1]);
    if (msgId === null || username.startsWith("+")) continue;
    if (TG_RESERVED_SEGMENTS.has(username.toLowerCase())) continue;
    if (!/^[A-Za-z][A-Za-z0-9_]{2,31}$/.test(username)) continue;
    return { username, channelId: null, msgId };
  }
  return null;
}

// Persian /id reply: chat id (+ title when known), user id
// (+ @username when known). chat/from may be Bot API objects or raw
// ids; missing pieces are omitted. Returns "" when nothing is known.
export function idReplyText(platformLabel, chat, from) {
  const lines = [];
  const chatId = chat && typeof chat === "object" ? chat.id : chat;
  if (chatId !== undefined && chatId !== null && chatId !== "") {
    lines.push(platformLabel
      ? `🆔 شناسه‌ی این چت در ${platformLabel}: ${chatId}`
      : `🆔 شناسه‌ی این چت: ${chatId}`);
  }
  const title = chat && typeof chat === "object" ? strOrNull(chat.title) : null;
  if (title) lines.push(`📌 عنوان چت: ${title}`);
  const userId = from && typeof from === "object" ? from.id : from;
  if (userId !== undefined && userId !== null && userId !== "") {
    lines.push(`👤 شناسه‌ی کاربر: ${userId}`);
  }
  const username = from && typeof from === "object"
    ? strOrNull(from.username) : null;
  if (username) lines.push(`نام کاربری: @${username.replace(/^@+/, "")}`);
  return lines.join("\n");
}

// Pick the downloadable media of a Bot API message (either platform;
// Bale mirrors the Telegram shape). Returns send method/field for the
// destination plus fallbacks, mirroring the original pickMedia.
export function pickBotMedia(message) {
  if (!message) return null;
  if (message.sticker && message.sticker.file_id) {
    const s = message.sticker;
    const base = {
      fileId: s.file_id, size: s.file_size || 0, sticker: true,
      emoji: s.emoji || null, mime: null,
    };
    // Bale rejects video stickers (.webm) from sendSticker with HTTP
    // 500 but accepts the identical file via sendAnimation (verified
    // live in the original relay and again in the new Worker).
    if (s.is_video) {
      return { ...base, kind: "animation", stickerKind: "video",
        method: "sendAnimation", field: "animation", filename: "sticker.webm",
        mime: "video/webm", fallbacks: [["sendDocument", "document"]] };
    }
    if (s.is_animated) {
      return { ...base, kind: "sticker", stickerKind: "animated",
        method: "sendSticker", field: "sticker", filename: "sticker.tgs",
        mime: "application/x-tgsticker",
        fallbacks: [["sendAnimation", "animation"], ["sendDocument", "document"]] };
    }
    return { ...base, kind: "sticker", stickerKind: "static",
      method: "sendSticker", field: "sticker", filename: "sticker.webp",
      mime: "image/webp", fallbacks: [["sendDocument", "document"]] };
  }
  if (Array.isArray(message.photo) && message.photo.length) {
    const best = message.photo[message.photo.length - 1];
    return { kind: "photo", method: "sendPhoto", field: "photo",
      fileId: best.file_id, size: best.file_size || 0,
      filename: "photo.jpg", mime: "image/jpeg", fallbacks: [] };
  }
  const kinds = [
    ["video", "sendVideo", "video", "video.mp4", "video"],
    ["animation", "sendAnimation", "animation", "animation.mp4", "animation"],
    ["audio", "sendAudio", "audio", "audio.mp3", "audio"],
    ["voice", "sendVoice", "voice", "voice.ogg", "voice"],
    ["video_note", "sendVideoNote", "video_note", "video_note.mp4", "video_note"],
    ["document", "sendDocument", "document", "file.bin", "document"],
  ];
  for (const [key, method, field, fallbackName, kind] of kinds) {
    const v = message[key];
    if (v && v.file_id) {
      const picked = {
        kind, method, field, fileId: v.file_id, size: v.file_size || 0,
        filename: v.file_name || fallbackName, mime: v.mime_type || null,
        duration: v.duration || null, width: v.width || null,
        height: v.height || null, title: v.title || null,
        performer: v.performer || null, fallbacks: [],
      };
      if (kind === "voice") {
        // Voice notes are OGG/Opus; Bale/TG sendVoice wants that mime
        // even when the source message omitted mime_type/file_name.
        if (!v.file_name) picked.filename = "voice.ogg";
        if (!picked.mime) picked.mime = "audio/ogg";
      }
      if (kind === "video_note") {
        // Bot API carries the diameter as `length`, no width/height.
        picked.length = v.length || null;
        if (!picked.width) picked.width = v.length || null;
        if (!picked.height) picked.height = v.length || null;
      }
      // kind "audio" stays distinct from "voice" (title/performer
      // above); relaySendAttempts decides the actual send methods.
      return picked;
    }
  }
  return null;
}

// Ordered [method, field] send attempts for a picked media file
// (pickBotMedia shape; kind alone also works) at the destination.
// video_note: Bale has no sendVideoNote, so sendVideo then
// sendDocument; Telegram tries sendVideoNote, then sendVideo, then
// sendDocument. voice: sendVoice, then sendAudio, then sendDocument
// on both. A video sticker bound for Bale goes sendAnimation first
// (Bale sendSticker rejects webm), as the Worker does today.
// Everything else: the file's own method/field plus its fallbacks.
// Duplicates are collapsed, first occurrence wins.
const KIND_SEND = {
  photo: ["sendPhoto", "photo"],
  video: ["sendVideo", "video"],
  animation: ["sendAnimation", "animation"],
  audio: ["sendAudio", "audio"],
  voice: ["sendVoice", "voice"],
  video_note: ["sendVideoNote", "video_note"],
  document: ["sendDocument", "document"],
  sticker: ["sendSticker", "sticker"],
};
export function relaySendAttempts(file, destIsBale) {
  if (!file) return [];
  let attempts;
  if (file.kind === "video_note") {
    attempts = destIsBale
      ? [["sendVideo", "video"], ["sendDocument", "document"]]
      : [["sendVideoNote", "video_note"], ["sendVideo", "video"],
        ["sendDocument", "document"]];
  } else if (file.kind === "voice") {
    attempts = [["sendVoice", "voice"], ["sendAudio", "audio"],
      ["sendDocument", "document"]];
  } else {
    attempts = [];
    const own = file.method && file.field
      ? [file.method, file.field] : KIND_SEND[file.kind];
    if (own) attempts.push(own);
    for (const fb of file.fallbacks || []) {
      if (Array.isArray(fb) && fb[0] && fb[1]) attempts.push([fb[0], fb[1]]);
    }
    if (destIsBale && file.stickerKind === "video") {
      attempts.unshift(["sendAnimation", "animation"]);
    }
  }
  const seen = new Set();
  return attempts.filter(([method, field]) => {
    const key = `${method}:${field}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

// Telegram Bot API error classification, mirroring classifyBaleError:
// transient stays queued indefinitely, permanent parks after attempts.
export function classifyTgError(err) {
  if (!err || !err.tgMethod) return null;
  const status = err.tgStatus;
  const desc = String(err.message || "").toLowerCase();
  // Unsupported method is permanent, never an outage (mirrors Bale).
  if (status === 501
      || /not implemented|coming soon|handler not found|method not (found|supported)|unsupported method|unknown method/.test(desc)) {
    return "permanent";
  }
  if (status === 429 || status === 408 || (status >= 500 && status <= 599)) return "transient";
  if (/too many requests|retry after|timeout|timed out|temporarily|bad gateway|gateway timeout|internal server error|no message_id/.test(desc)) return "transient";
  if (status >= 400 && status < 500) return "permanent";
  return "transient"; // fetch itself failed
}

export function isTooBigForBotApi(size, direction) {
  // tg2bale downloads through the TG bot (20MB getFile cap);
  // bale2tg uploads through the TG bot (50MB send cap).
  if (!size) return false;
  return direction === "tg2bale" ? size > BALE_UPLOAD_SAFE_BYTES : size > TG_BOT_SEND_LIMIT;
}
