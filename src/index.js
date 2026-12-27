const TG_API = "https://api.telegram.org";
const BALE_API = "https://tapi.bale.ai";

const TEXT_LIMIT = 4096;
const CAPTION_LIMIT = 1024;
const CALLBACK_LIMIT = 200;
const ALLOWED_UPDATES = ["message", "channel_post", "my_chat_member", "callback_query"];
const ROUTE_COMMANDS = ["/link", "/on", "/off", "/unlink"];
const PRIVATE_COMMANDS = ["/start", "/help", "/status"];
const ZIP_COMMANDS = ["/zip", "/zipadd", "/zipremove", "/zipclear", "/ziplist"];
const RECIPIENTS_KEY = "recipients";
const ROUTES_KEY = "routes";
// Channels whose forwarded posts arrive as a ZIP archive. Configured from the
// chat with /zip, stored in KV; the ZIP_CHANNELS var is the fallback when KV has
// never been written.
const ZIP_CHANNELS_KEY = "zip_channels";
// Telegram will not hand a bot a file larger than 20MB, and the archive has to
// exist in memory whole (local headers, then the central directory), so a post
// bigger than this is relayed normally instead of being dropped.
const ZIP_MAX_BYTES = 20 * 1024 * 1024;
// Private-chat updates from admins are parked here for the Railway runner to
// pull. Telegram allows only one receiver per bot and this worker owns the
// webhook, so the runner must never call getUpdates — it polls this instead.
//
// This is a Durable Object, not KV, and deliberately so. KV cannot back a
// queue: it is eventually consistent, and `list()` in particular is served from
// a cache that was measured 60s+ stale — updates written a second ago were
// invisible, and deleted ones stayed visible. A queue needs a write to be
// readable by the very next poll, so it lives in a single strongly-consistent
// Durable Object (see the RunnerQueue class at the bottom of this file).
const RUNNER_QUEUE_MAX = 50;
const RUNNER_QUEUE_NAME = "runner";

const ALBUM_DELAY_MS = 2500;
const ALBUM_TTL_SECONDS = 120;
const BALE_SEEN_TTL_SECONDS = 3600;
const LINK_TTL_SECONDS = 604800;
const MEDIA_GROUP_MAX = 10;

// Default credit line for posts that were themselves forwarded from a channel.
// Placeholders: {title} {username} {link} {id}. Override with the FORWARD_HEADER var.
const DEFAULT_FORWARD_HEADER = "📌 از کانال {title} ⸾ {username}:";

// Phase 0: MTProto user-session path is not implemented yet. This flag stays
// off by default and nothing reads it for behavior yet, so the current
// Bot API relay is completely unchanged until a later phase wires it up.
function mtprotoEnabled(env) {
  return String((env && env.MTPROTO_ENABLED) || "").trim().toLowerCase() === "true";
}

// The source channel is kept in the Telegram webhook URL and the recipient
// list in KV. Album items are buffered in KV briefly so a multi-photo post can
// be rebuilt into a single Bale media group instead of separate messages.
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const [, route, secret, extra] = url.pathname.split("/");

    if (!secret || secret !== env.WEBHOOK_SECRET) {
      return new Response("not found", { status: 404 });
    }

    const base = `${url.protocol}//${url.host}`;

    if (route === "tg" && request.method === "POST") {
      return handleTelegram(request, env, ctx, base, extra);
    }
    if (route === "bale" && request.method === "POST") return handleBale(request, env, ctx);
    if (route === "setup" && request.method === "GET") return handleSetup(env, base);
    if (route === "status" && request.method === "GET") return handleStatus(env, base);
    if (route === "runner" && request.method === "GET") {
      return handleRunnerPoll(env, url.searchParams.get("peek") === "1");
    }
    if (route === "runner" && request.method === "POST" && extra === "ack") {
      return handleRunnerAck(env, request);
    }
    if (route === "help" && request.method === "GET") {
      return Response.json({ ok: true, text: await helpText(env, sourceChannelOf(extra)) });
    }

    return new Response("not found", { status: 404 });
  },
};

function parseIds(value) {
  return String(value || "")
    .split(/[,\s]+/)
    .map((part) => part.trim())
    .filter(Boolean);
}

function telegramAdmins(env) {
  const ids = parseIds(env.TG_ADMIN_IDS);
  return ids.length ? ids : parseIds(env.ADMIN_TELEGRAM_ID);
}

function baleAdmins(env) {
  const ids = parseIds(env.BALE_ADMIN_IDS);
  return ids.length ? ids : parseIds(env.BALE_CHAT_ID);
}

function isTelegramAdmin(env, id) {
  return id !== undefined && id !== null && telegramAdmins(env).includes(String(id));
}

function isBaleAdmin(env, id) {
  return id !== undefined && id !== null && baleAdmins(env).includes(String(id));
}

// Route changes from a Bale group are allowed for the configured Bale admins
// and for that group's own administrators, whom Bale reports through the
// Telegram-compatible getChatMember. Any failure — network, or the 403 Bale
// returns when the bot itself is not a group admin — denies: a route decides
// where a group's posts are sent, so an unverifiable caller must not be able to
// re-point it (BALE_CHAT_ID is already an implicit admin, so the owner still
// passes without the extra lookup).
async function isBaleGroupAdmin(env, chatId, userId) {
  if (userId === undefined || userId === null) return false;
  if (isBaleAdmin(env, userId)) return true;

  const url = `${BALE_API}/bot${env.BALE_BOT_TOKEN}/getChatMember?chat_id=${encodeURIComponent(
    chatId,
  )}&user_id=${encodeURIComponent(userId)}`;

  try {
    const response = await fetch(url);
    const data = await response.json().catch(() => null);
    if (!data || !data.ok) return false;
    const status = data.result && data.result.status;
    return status === "creator" || status === "administrator" || status === "owner" || status === "admin";
  } catch (error) {
    console.error("bale getChatMember failed:", errText(error));
    return false;
  }
}

async function getRecipients(env) {
  try {
    const stored = await env.RECIPIENTS.get(RECIPIENTS_KEY, "json");
    if (Array.isArray(stored) && stored.length) return stored.map(String);
  } catch (error) {
    console.error("kv read failed:", errText(error));
  }
  return parseIds(env.BALE_CHAT_ID);
}

async function saveRecipients(env, ids) {
  await env.RECIPIENTS.put(RECIPIENTS_KEY, JSON.stringify(ids.map(String)));
}

// ---------------------------------------------------------------------------
// Routes: one Telegram chat paired with one Bale chat, each independently
// enabled. Stored as a list in KV; the KV namespace holds no other state.
// ---------------------------------------------------------------------------

async function getRoutes(env) {
  try {
    const stored = await env.RECIPIENTS.get(ROUTES_KEY, "json");
    if (Array.isArray(stored)) return stored.filter(isValidRoute);
  } catch (error) {
    console.error("routes read failed:", errText(error));
  }
  return [];
}

function isValidRoute(route) {
  return route && route.tg !== undefined && route.tg !== null && route.bale !== undefined && route.bale !== null;
}

async function saveRoutes(env, routes) {
  await env.RECIPIENTS.put(ROUTES_KEY, JSON.stringify(routes));
}

function sameId(a, b) {
  return a !== undefined && a !== null && b !== undefined && b !== null && String(a) === String(b);
}

async function findRouteByTg(env, tgId) {
  const routes = await getRoutes(env);
  return routes.find((route) => sameId(route.tg, tgId)) || null;
}

async function findRouteByBale(env, baleId) {
  const routes = await getRoutes(env);
  // A Bale chat can be paired with only one Telegram chat; pair() enforces it.
  return routes.find((route) => sameId(route.bale, baleId)) || null;
}

async function pair(env, tgId, baleId) {
  const routes = await getRoutes(env);
  const filtered = routes.filter((route) => !sameId(route.tg, tgId) && !sameId(route.bale, baleId));
  const created = { tg: String(tgId), bale: String(baleId), enabled: true };
  filtered.push(created);
  await saveRoutes(env, filtered);
  return created;
}

async function dropRoute(env, match) {
  const routes = await getRoutes(env);
  const kept = routes.filter((route) => !match(route));
  await saveRoutes(env, kept);
  return routes.length !== kept.length;
}

function routeLabel(route) {
  return `تلگرام ${route.tg} ←→ بله ${route.bale} — ${route.enabled ? "روشن" : "خاموش"}`;
}

async function routesText(env) {
  const routes = await getRoutes(env);
  if (!routes.length) {
    return [
      "هیچ مسیری ساخته نشده.",
      "",
      "برای ساخت مسیر، در گروه یا کانال تلگرام دستور /link را با شناسه‌ی گروه بله بفرست،",
      "یا در گروه بله دستور /link را با شناسه‌ی چت تلگرام.",
    ].join("\n");
  }
  return ["مسیرهای فعال:", "", ...routes.map(routeLabel)].join("\n");
}

// A message authored by any bot is never relayed. Verified live that neither
// Telegram nor Bale echoes a bot's own posts back through the webhook, so a
// two-way route cannot loop — this guard is the belt to that suspenders.
function isBotAuthored(message) {
  return !!(message.from && message.from.is_bot);
}

async function handleTelegram(request, env, ctx, base, extra) {
  const expected = env.TELEGRAM_WEBHOOK_SECRET;
  if (expected && request.headers.get("X-Telegram-Bot-Api-Secret-Token") !== expected) {
    return new Response("forbidden", { status: 403 });
  }

  let update;
  try {
    update = await request.json();
  } catch {
    return new Response("ok");
  }

  const urlSource = sourceChannelOf(extra);

  try {
    if (update.callback_query) {
      const actor = update.callback_query.from && update.callback_query.from.id;
      if (isTelegramAdmin(env, actor)) {
        await handleCallback(update.callback_query, env, base, urlSource);
      }
    } else if (update.my_chat_member) {
      await handleChatMember(update.my_chat_member, env, urlSource);
    } else {
      const message = update.channel_post || update.message;
      if (message) {
        const consumed = await handleCommands(message, env, urlSource, update.update_id);
        if (!consumed && message.chat && message.chat.type !== "private" && !isBotAuthored(message)) {
          const targets = await targetsForTelegramChat(env, message.chat.id, urlSource);
          if (targets.length) await relay(message, env, ctx, targets);
        }
      }
    }
  } catch (error) {
    console.error("telegram update failed:", errText(error));
  }

  return new Response("ok");
}

// The one Durable Object holding the runner queue. A Durable Object is
// single-threaded per instance, so enqueue and drain cannot interleave — which
// is exactly what the queue needs and what KV could not provide.
function runnerQueue(env) {
  return env.RUNNER_QUEUE.get(env.RUNNER_QUEUE.idFromName(RUNNER_QUEUE_NAME));
}

// Parks an admin's private update for the Railway runner. Returns true when the
// runner took responsibility for it; false means the queue is unreachable, in
// which case the caller answers here rather than let the message vanish.
async function queueForRunner(env, message, updateId) {
  try {
    const response = await runnerQueue(env).fetch("https://queue/enqueue", {
      method: "POST",
      body: JSON.stringify({ update_id: updateId, message }),
    });
    return response.ok;
  } catch (error) {
    console.error("runner queue failed:", errText(error));
    return false;
  }
}

// Hands the runner everything queued so far and clears it in one shot, so the
// next poll never sees the same update twice. `peek=1` inspects the queue
// without consuming it — reading it destructively to "check if the runner is
// alive" swallows the very messages being diagnosed.
async function handleRunnerPoll(env, peek) {
  try {
    const url = peek ? "https://queue/list?peek=1" : "https://queue/drain";
    const response = await runnerQueue(env).fetch(url);
    return new Response(response.body, {
      status: response.status,
      headers: { "content-type": "application/json" },
    });
  } catch (error) {
    return Response.json({ ok: false, error: errText(error) }, { status: 500 });
  }
}

// The runner confirms which updates it actually handled; only those leave the
// queue. The runner polls with peek and acks afterwards precisely so that a
// crash between the two loses nothing — the update is still there next poll.
async function handleRunnerAck(env, request) {
  try {
    const body = await request.json().catch(() => null);
    const updateIds = (body && body.update_ids) || [];
    const response = await runnerQueue(env).fetch("https://queue/ack", {
      method: "POST",
      body: JSON.stringify({ update_ids: updateIds }),
    });
    return new Response(response.body, {
      status: response.status,
      headers: { "content-type": "application/json" },
    });
  } catch (error) {
    return Response.json({ ok: false, error: errText(error) }, { status: 500 });
  }
}

async function handleCommands(message, env, urlSource, updateId) {
  const chat = message.chat;
  if (!chat) return false;

  const command = commandOf(message);

  // /id echoes only the caller's own chat and user ids, so it is safe anywhere.
  if (command === "/id") {
    await sendTelegram(env, {
      chat_id: chat.id,
      text: idText(message),
      disable_web_page_preview: true,
    });
    return true;
  }

  if (chat.type === "private") {
    // Private chat is the only place a user is identifiable, so that is where
    // the admin gate applies. Anyone else is ignored without a reply.
    if (!isTelegramAdmin(env, message.from && message.from.id)) return true;

    const forwarded = forwardedChannel(message);
    if (forwarded) {
      await sendTelegram(env, {
        chat_id: chat.id,
        text: forwardedChannelText(forwarded),
        disable_web_page_preview: true,
      });
      return true;
    }

    // Commands this worker owns are answered here and never reach the runner.
    // The runner is only for /login and its multi-step flow, so a command the
    // worker can answer should not cost a round trip through KV.
    if (PRIVATE_COMMANDS.includes(command)) {
      await sendTelegram(env, {
        chat_id: chat.id,
        text: await helpText(env, urlSource),
        disable_web_page_preview: true,
      });
      return true;
    }

    if (ZIP_COMMANDS.includes(command)) {
      await handleZipCommand(command, message, env);
      return true;
    }

    // Everything else the admin says privately belongs to the Railway runner
    // (/login and its multi-step flow). Queue it there rather than answering
    // here, so the sole bot gets exactly one reply.
    if (await queueForRunner(env, message, updateId)) return true;

    // Queue unreachable — answer here so the bot never goes silent.
    await sendTelegram(env, {
      chat_id: chat.id,
      text: await helpText(env, urlSource),
      disable_web_page_preview: true,
    });
    return true;
  }

  // Inside a channel or group only its admins can post, so these are safe there.
  if (command === "/panel") {
    await sendTelegram(env, panelPayload(chat.id, env, urlSource));
    return true;
  }

  // The help text only describes the bot; it exposes no secret, so it is
  // answerable anywhere rather than only in the admin's private chat. The live
  // config is withheld because the reply is readable by every member here.
  if (PRIVATE_COMMANDS.includes(command)) {
    await sendTelegram(env, {
      chat_id: chat.id,
      text: await helpText(env, urlSource, false),
      disable_web_page_preview: true,
    });
    return true;
  }

  if (ROUTE_COMMANDS.includes(command)) {
    await handleRouteCommand(command, message, env);
    return true;
  }

  if (ZIP_COMMANDS.includes(command)) {
    await handleZipCommand(command, message, env);
    return true;
  }

  return false;
}

// Resolves where a Telegram chat's posts should go. Routes (set with /link)
// win when any exist for this chat; otherwise the legacy single-target config
// is used, so an existing setup keeps working untouched.
async function targetsForTelegramChat(env, tgChatId, urlSource) {
  const route = await findRouteByTg(env, tgChatId);
  if (route) return route.enabled ? [String(route.bale)] : [];

  const legacy = env.TG_SOURCE_CHAT_ID || urlSource || null;
  if (legacy && !sameId(legacy, tgChatId)) return [];
  return getRecipients(env);
}

async function handleRouteCommand(command, message, env) {
  const chatId = message.chat.id;
  const parts = (message.text || "").trim().split(/\s+/);
  const reply = (text) => sendTelegram(env, { chat_id: chatId, text, disable_web_page_preview: true });

  if (command === "/link") {
    const target = parts[1];
    if (!target || !/^-?\d+$/.test(target)) {
      await reply(
        [
          "شناسه‌ی گروه بله را بفرست:",
          "/link -1001234567890",
          "",
          "شناسه را از خود گروه بله با دستور /id بگیر.",
        ].join("\n"),
      );
      return;
    }

    const existing = await findRouteByTg(env, chatId);
    const route = await pair(env, chatId, target);
    await reply(
      existing
        ? `مسیر این چت به‌روزرسانی شد و روشن است.\n\n${routeLabel(route)}`
        : `مسیر ساخته شد و روشن است.\n\n${routeLabel(route)}`,
    );
    return;
  }

  const routes = await getRoutes(env);
  const mine = routes.filter((route) => sameId(route.tg, chatId));

  if (!mine.length) {
    await reply("این چت هنوز مسیری ندارد. با /link و شناسه‌ی گروه بله بساز.");
    return;
  }

  if (command === "/on" || command === "/off") {
    const enabled = command === "/on";
    const updated = routes.map((route) => (sameId(route.tg, chatId) ? { ...route, enabled } : route));
    await saveRoutes(env, updated);
    await reply(
      [
        enabled ? "فوروارد روشن شد." : "فوروارد خاموش شد.",
        "",
        ...updated.filter((route) => sameId(route.tg, chatId)).map(routeLabel),
      ].join("\n"),
    );
    return;
  }

  if (command === "/unlink") {
    await dropRoute(env, (route) => sameId(route.tg, chatId));
    await reply("مسیر این چت حذف شد.");
  }
}

// The same four commands, run from the Bale side of a route. Telegram's
// /link names the Bale group; here the group is the chat itself and the
// argument is the Telegram chat id, so a route can be built from either end.
async function handleBaleRouteCommand(command, message, env) {
  const chatId = message.chat.id;
  const from = message.from && message.from.id;
  const reply = (text) => sendBale(env, { chat_id: chatId, text });

  if (!(await isBaleGroupAdmin(env, chatId, from))) return;

  const parts = (message.text || "").trim().split(/\s+/);

  if (command === "/link") {
    const target = parts[1];
    if (!target || !/^-?\d+$/.test(target)) {
      await reply(
        [
          "شناسه‌ی چت تلگرام را بفرست:",
          "/link -1001234567890",
          "",
          "شناسه را از همان چت تلگرام با دستور /id بگیر.",
        ].join("\n"),
      );
      return;
    }

    const existing = await findRouteByBale(env, chatId);
    const route = await pair(env, target, chatId);
    await reply(
      existing
        ? `مسیر این گروه به‌روزرسانی شد و روشن است.\n\n${routeLabel(route)}`
        : `مسیر ساخته شد و روشن است.\n\n${routeLabel(route)}`,
    );
    return;
  }

  const routes = await getRoutes(env);
  const mine = routes.filter((route) => sameId(route.bale, chatId));

  if (!mine.length) {
    await reply("این گروه هنوز مسیری ندارد. با /link و شناسه‌ی چت تلگرام بساز.");
    return;
  }

  if (command === "/on" || command === "/off") {
    const enabled = command === "/on";
    const updated = routes.map((route) => (sameId(route.bale, chatId) ? { ...route, enabled } : route));
    await saveRoutes(env, updated);
    await reply(
      [
        enabled ? "فوروارد روشن شد." : "فوروارد خاموش شد.",
        "",
        ...updated.filter((route) => sameId(route.bale, chatId)).map(routeLabel),
      ].join("\n"),
    );
    return;
  }

  if (command === "/unlink") {
    await dropRoute(env, (route) => sameId(route.bale, chatId));
    await reply("مسیر این گروه حذف شد.");
  }
}

// The zip channel list is shared with Telegram: both surfaces read and write
// the same KV key, so a channel added from Bale governs what Telegram archives
// and vice versa.
async function handleBaleZipCommand(command, message, env) {
  const chatId = message.chat.id;
  const reply = (text) => sendBale(env, { chat_id: chatId, text });

  if (command === "/zip" || command === "/ziplist") {
    await reply(await zipChannelsText(env));
    return;
  }

  const parts = (message.text || "").trim().split(/\s+/);
  const target = parts[1];

  if (command === "/zipclear") {
    await saveZipChannels(env, []);
    await reply("لیست کانال‌های زیپ خالی شد.");
    return;
  }

  if (!target) {
    await reply(
      command === "/zipadd"
        ? "شناسه یا یوزرنیم کانال را بفرست:\n/zipadd -1001234567890\n/zipadd @channelname"
        : `شناسه یا یوزرنیم را بفرست:\n/zipremove @channelname\n\n${await zipChannelsText(env)}`,
    );
    return;
  }

  const current = await zipChannels(env);

  if (command === "/zipadd") {
    if (current.some((entry) => sameZipEntry(entry, target))) {
      await reply(`این کانال از قبل در لیست بود:\n${target}\n\n${await zipChannelsText(env)}`);
      return;
    }
    await saveZipChannels(env, [...current, target]);
    await reply(`کانال اضافه شد: ${target}\n\n${await zipChannelsText(env)}`);
    return;
  }

  const kept = current.filter((entry) => !sameZipEntry(entry, target));
  if (kept.length === current.length) {
    await reply(`این کانال در لیست نبود:\n${target}\n\n${await zipChannelsText(env)}`);
    return;
  }
  await saveZipChannels(env, kept);
  await reply(`کانال حذف شد: ${target}\n\n${await zipChannelsText(env)}`);
}

async function handleZipCommand(command, message, env) {
  const chatId = message.chat.id;
  const reply = (text) => sendTelegram(env, { chat_id: chatId, text, disable_web_page_preview: true });

  if (command === "/zip" || command === "/ziplist") {
    await reply(await zipChannelsText(env));
    return;
  }

  if (command === "/zipadd") {
    const parts = (message.text || "").trim().split(/\s+/);
    const target = parts[1];
    if (!target) {
      await reply(
        [
          "شناسه یا یوزرنیم کانال مبدأ را بفرست:",
          "/zipadd -1001234567890",
          "/zipadd @channelname",
          "",
          "پست‌هایی که در کانال سورس از این کانال فوروارد شده باشند، زیپ می‌شوند.",
        ].join("\n"),
      );
      return;
    }

    const current = await zipChannels(env);
    if (current.some((entry) => sameZipEntry(entry, target))) {
      await reply(`این کانال از قبل در لیست بود:\n${target}\n\n${await zipChannelsText(env)}`);
      return;
    }

    await saveZipChannels(env, [...current, target]);
    await reply(`کانال اضافه شد: ${target}\n\n${await zipChannelsText(env)}`);
    return;
  }

  if (command === "/zipremove") {
    const parts = (message.text || "").trim().split(/\s+/);
    const target = parts[1];
    if (!target) {
      await reply(`شناسه یا یوزرنیم را بفرست:\n/zipremove @channelname\n\n${await zipChannelsText(env)}`);
      return;
    }

    const current = await zipChannels(env);
    const kept = current.filter((entry) => !sameZipEntry(entry, target));
    if (kept.length === current.length) {
      await reply(`این کانال در لیست نبود:\n${target}\n\n${await zipChannelsText(env)}`);
      return;
    }

    await saveZipChannels(env, kept);
    await reply(`کانال حذف شد: ${target}\n\n${await zipChannelsText(env)}`);
    return;
  }

  if (command === "/zipclear") {
    await saveZipChannels(env, []);
    await reply("لیست کانال‌های زیپ خالی شد.");
  }
}

async function zipChannelsText(env) {
  const channels = await zipChannels(env);
  return [
    "کانال‌هایی که پست فورواردشده‌شان زیپ می‌شود:",
    ...(channels.length ? channels.map((entry) => `• ${entry}`) : ["• هیچ‌کدام"]),
    "",
    "افزودن: /zipadd و بعد شناسه یا @یوزرنیم",
    "حذف: /zipremove و بعد همان مقدار",
    "خالی کردن: /zipclear",
  ].join("\n");
}

async function handleCallback(query, env, base, urlSource) {
  const data = query.data || "";
  let text;

  if (data.startsWith("set:")) {
    const channelId = data.slice(4);
    const result = await setTelegramWebhook(env, base, channelId);
    text = result.ok
      ? `مبدأ روی این کانال تنظیم شد:\n${channelId}`
      : `تنظیم نشد: ${result.description || "خطای نامشخص"}`;
  } else if (data === "clear") {
    const result = await setTelegramWebhook(env, base, null);
    text = result.ok
      ? "مبدأ حذف شد. از همه‌ی کانال‌هایی که در آن‌ها ادمینم پیام منتقل می‌شود."
      : `حذف نشد: ${result.description || "خطای نامشخص"}`;
  } else {
    text = statusText(env, urlSource);
  }

  await postJson(`${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/answerCallbackQuery`, {
    callback_query_id: query.id,
    text: clamp(text, CALLBACK_LIMIT),
    show_alert: true,
  });
}

async function handleChatMember(update, env, urlSource) {
  const chat = update.chat;
  const status = update.new_chat_member && update.new_chat_member.status;
  if (!chat || chat.type !== "channel") return;
  if (status !== "administrator" && status !== "creator") return;

  // Telegram puts the acting user inside the my_chat_member object, not beside
  // it. Only block when we actually have an actor and it is not an admin.
  const actor = update.from && update.from.id;
  if (actor !== undefined && !isTelegramAdmin(env, actor)) return;

  await sendTelegram(env, panelPayload(chat.id, env, urlSource));
}

function panelPayload(chatId, env, urlSource) {
  return {
    chat_id: chatId,
    text: [
      "پنل انتقال تلگرام به بله",
      "",
      statusText(env, urlSource),
      "",
      "برای تعریف مبدأ از دکمه‌ی زیر استفاده کن.",
    ].join("\n"),
    reply_markup: {
      inline_keyboard: [
        [{ text: "تعریف همین کانال به‌عنوان مبدأ", callback_data: `set:${chatId}` }],
        [
          { text: "وضعیت", callback_data: "status" },
          { text: "حذف مبدأ", callback_data: "clear" },
        ],
      ],
    },
  };
}

async function handleBale(request, env, ctx) {
  let update;
  try {
    update = await request.json();
  } catch {
    return new Response("ok");
  }

  try {
    if (update.callback_query) {
      await handleBaleCallback(update.callback_query, env);
      return new Response("ok");
    }

    const chat = baleChatOf(update);
    if (chat && chat.type === "channel" && env.ADMIN_TELEGRAM_ID) {
      await sendTelegram(env, {
        chat_id: env.ADMIN_TELEGRAM_ID,
        text: [
          "کانال بله شناسایی شد.",
          `نام: ${chat.title || "بی‌نام"}`,
          `شناسه: ${chat.id}`,
          "",
          "این شناسه را در wrangler.toml در کلید BALE_CHAT_ID بگذار و دوباره منتشر کن.",
        ].join("\n"),
        disable_web_page_preview: true,
      });
    }

    const message = update.message || update.channel_post;
    if (message && message.chat && message.chat.type === "private") {
      const command = commandOf(message);

      // /id is answered for everyone: it only echoes the caller's own ids, so
      // it leaks nothing. Every other command stays admin-only.
      if (command === "/id") {
        await sendBale(env, { chat_id: message.chat.id, text: idText(message) });
        return new Response("ok");
      }

      const from = message.from && message.from.id;
      // Only the Bale administrators get a reply; everyone else is ignored.
      if (!isBaleAdmin(env, from)) return new Response("ok");

      if (command === "/add" || command === "/remove") {
        await changeRecipient(command, message, env);
      } else if (command === "/clear") {
        await resetRecipients(env, message.chat.id);
      } else if (command === "/routes") {
        await sendBale(env, { chat_id: message.chat.id, text: await routesText(env) });
      } else if (command === "/help" || command === "/start") {
        await sendBale(env, {
          chat_id: message.chat.id,
          text: await helpText(env, null),
        });
      } else if (ZIP_COMMANDS.includes(command)) {
        await handleBaleZipCommand(command, message, env);
      } else {
        await sendBale(env, await recipientsPayload(env, message.chat.id));
      }
    }

    // In a group the chat id differs from the sender's id, so /id has to be
    // answered where it was asked. Group membership alone is the only gate
    // Bale gives us here, and the reply exposes no secret.
    const groupMessage = update.message;
    if (groupMessage && groupMessage.chat && groupMessage.chat.type === "group") {
      if (commandOf(groupMessage) === "/id") {
        await sendBale(env, { chat_id: groupMessage.chat.id, text: idText(groupMessage) });
        return new Response("ok");
      }

      // Route commands are answered in the group itself and never relayed.
      const groupCommand = commandOf(groupMessage);
      if (ROUTE_COMMANDS.includes(groupCommand)) {
        await handleBaleRouteCommand(groupCommand, groupMessage, env);
        return new Response("ok");
      }

      // Everything else posted in a paired group travels back to its Telegram
      // counterpart. Bot-authored messages never get here: Bale does not deliver
      // them at all (verified live), and isBotAuthored guards the rest.
      //
      // The relay is handed to waitUntil rather than awaited: downloading from
      // Bale and uploading to Telegram takes 3-6s, longer than Bale's webhook
      // patience, and a slow response makes Bale treat the update as undelivered
      // and queue it again.
      // A single message has to be relayed exactly once even though several
      // updates can describe it (Bale redelivers, and an edited caption or a
      // reply arrives as its own update). Keyed by chat + message, with a
      // short TTL so the marker cannot outlive the message itself.
      if (!isBotAuthored(groupMessage) && !commandOf(groupMessage)) {
        const fresh = await claimBaleMessage(env, groupMessage);
        if (fresh) {
          // Album items arrive with media_group_id; buffer them so the whole
          // group can be sent as one media group to Telegram.
          if (groupMessage.media_group_id) {
            const link = {
              fromChatId: groupMessage.chat.id,
              fromMessageId: groupMessage.message_id,
            };
            if (ctx && ctx.waitUntil) ctx.waitUntil(bufferBaleAlbumItem(groupMessage, env, ctx, link));
            else await bufferBaleAlbumItem(groupMessage, env, ctx, link);
          } else {
            if (ctx && ctx.waitUntil) ctx.waitUntil(relayBaleToTelegram(groupMessage, env, ctx));
            else await relayBaleToTelegram(groupMessage, env, ctx);
          }
        }
      }
    }
  } catch (error) {
    console.error("bale update failed:", errText(error));
  }

  return new Response("ok");
}

// Sends a Bale group message into its paired Telegram chat. Telegram's
// sendMediaGroup is capped at 10 items, and a single send needs at least one,
// so leftover items go as individual posts rather than being dropped.
async function relayBaleToTelegram(message, env, ctx) {
  const route = await findRouteByBale(env, message.chat.id);
  if (!route || !route.enabled) return;

  const sender = senderName(message, "bale");
  const content = contentOf(message);
  const body = content ? expandLinks(content.text, content.entities) : null;
  const prefix = env.BALE_TO_TG_PREFIX || "";
  const composed = [sender, prefix, body].filter(Boolean).join("\n\n");
  const replyTo = await replyTargetInTelegram(env, message, route.tg);
  const link = { fromChatId: message.chat.id, fromMessageId: message.message_id };
  const media = pickMedia(message);

  if (!media) {
    if (!composed) return;
    const payload = {
      chat_id: route.tg,
      text: clamp(composed, TEXT_LIMIT),
      disable_web_page_preview: true,
      parse_mode: "HTML",
      ...(replyTo ? { reply_to_message_id: replyTo } : {}),
    };
    const sent = await sendTelegram(env, payload);
    await rememberLink(env, "bale2tg", message.chat.id, message.message_id, route.tg, messageIdOf(sent));
    return;
  }

  const blob = await downloadBaleFile(media.fileId, env);
  const sent = await sendTelegramMedia(env, route.tg, media, blob, composed, replyTo);
  await rememberLink(env, "bale2tg", message.chat.id, message.message_id, route.tg, messageIdOf(sent));
}

async function replyTargetInTelegram(env, message, tgChatId) {
  const replied = message.reply_to_message;
  if (!replied || replied.message_id === undefined) {
    return null;
  }
  const anchor = await replyAnchor(env, "bale2tg", message.chat.id, replied.message_id, [tgChatId]);
  return anchor ? anchor.messageId : null;
}

// Bale album handling: buffer items in KV, flush as media group to Telegram with reply.
//
// Two concurrent Bale updates for the same media_group_id used to each schedule
// their own flush, and neither claimed the key before sending — so a two-photo
// album could be sent twice: once alone (first flush saw only item 1) and once
// whole (second flush saw both), producing a duplicate photo in Telegram. The
// fix is two-fold:
//   1. Only the first item schedules the flush (a "scheduled" marker in the
//      buffered record), so N items never mean N flushes.
//   2. The flush claims the key by deleting it before doing any I/O, so a
//      straggler flush finds nothing and returns without re-sending.
// KV has no compare-and-set, so claim is best effort; combined with (1) the
// window in which two flushes could both read before either deletes is gone in
// practice.
const BALE_ALBUM_KEY = (msg) => `bale_album:${msg.chat.id}:${msg.media_group_id}`;

async function bufferBaleAlbumItem(message, env, ctx, telegramLink) {
  const key = BALE_ALBUM_KEY(message);
  const media = pickMedia(message);
  if (!media) return;

  const stored = await env.RECIPIENTS.get(key, "json");
  const items = stored && Array.isArray(stored.items) ? stored.items : [];
  if (!items.some((entry) => entry.file_id === media.fileId)) {
    items.push({
      file_id: media.fileId,
      method: media.method,
      field: media.field,
      filename: media.filename,
      kind: albumKind(media.method),
      caption: contentOf(message)?.text || null,
      entities: contentOf(message)?.entities || null,
    });
  }

  // Capture reply source once from the first item.
  const replySource =
    stored && stored.replySource
      ? stored.replySource
      : message.reply_to_message && message.reply_to_message.message_id !== undefined
        ? { chatId: String(message.chat.id), messageId: message.reply_to_message.message_id }
        : null;

  // Sources for reply mapping in both directions.
  // Telegram source: for tg2bale (reply in Telegram -> Bale).
  // Bale source: for bale2tg (reply in Bale -> Telegram).
  const tgSource =
    stored && stored.tgSource
      ? stored.tgSource
      : telegramLink || (message.message_id !== undefined
          ? { fromChatId: String(message.chat.id), fromMessageId: String(message.message_id) }
          : null);
  // Capture baleSource once from the first item.
  const baleSource =
    stored && stored.baleSource
      ? stored.baleSource
      : {
          fromChatId: String(message.chat.id),
          fromMessageId: message.message_id !== undefined ? String(message.message_id) : null,
        };

  // Store forward origin for caption header (like Telegram's album handling does)
  const forward = (stored && stored.forward) || forwardOriginOf(message);

  // Only the first item to arrive schedules the flush. Later items just update
  // the buffer; the already-scheduled flush will pick them up when it fires.
  const alreadyScheduled = !!(stored && stored.scheduled);

  await env.RECIPIENTS.put(
    key,
    JSON.stringify({
      items,
      chatId: String(message.chat.id),
      replySource,
      tgSource,
      baleSource,
      forward,
      scheduled: true,
    }),
    { expirationTtl: ALBUM_TTL_SECONDS },
  );

  if (!alreadyScheduled) {
    if (ctx && ctx.waitUntil) ctx.waitUntil(flushBaleAlbum(env, key));
    else await flushBaleAlbum(env, key);
  }
}

async function flushBaleAlbum(env, key) {
  await new Promise((resolve) => setTimeout(resolve, albumDelay(env)));

  const stored = await env.RECIPIENTS.get(key, "json");
  const items = stored && Array.isArray(stored.items) ? stored.items : [];
  if (!items.length) return;

  // Claim the album before doing any I/O. If a straggler flush already took it,
  // there is nothing left to send — without this, two flushes that both read
  // before either deleted would send the same album twice.
  await env.RECIPIENTS.delete(key);

  const route = await findRouteByBale(env, stored.chatId);
  if (!route) {
    console.error("flushBaleAlbum: no route found for chat", stored.chatId);
    return;
  }

  const files = [];
  for (const item of items) {
    try {
      files.push({ ...item, blob: await downloadBaleFile(item.file_id, env) });
    } catch (error) {
      console.error("download Bale album item failed:", errText(error));
    }
  }
  if (!files.length) return;

  // Check if we should duplicate one photo from a 2-photo album
  const shouldDuplicate = env.BALE_ALBUM_DUPLICATE_PHOTO === "true" &&
    files.length === 2 &&
    files.every((file) => file.kind === "photo");

  if (shouldDuplicate) {
    // Pick the first photo and send it twice as separate messages
    const photo = files[0];
    const caption = captionOf(photo);
    const replyId = stored.replySource
      ? await resolveTelegramReplyFor(env, stored.replySource, route.tg)
      : null;

    for (let i = 0; i < 2; i++) {
      const media = { method: photo.method, field: photo.field, filename: photo.filename };
      const sent = await sendTelegramMedia(env, route.tg, media, photo.blob, caption, i === 0 ? replyId : null);
      const mid = messageIdOf(sent);

      // Remember links for reply chain
      if (stored.tgSource && mid) {
        await rememberLink(env, "tg2bale", stored.tgSource.fromChatId, stored.tgSource.fromMessageId, route.tg, mid);
      }
      if (stored.baleSource && mid) {
        await rememberLink(env, "bale2tg", stored.baleSource.fromChatId, stored.baleSource.fromMessageId, route.tg, mid);
      }
    }
    return;
  }

  const captionOf = (file) => {
    // Same reasoning as captionFor: items without a caption still need a header.
    let txt = file.caption;
    // For Bale, expandLinks handles Telegram-style text links
    if (txt) txt = escapeHtml(expandLinks(txt, file.entities));
    const header = stored.forward
      ? renderTemplate(env.FORWARD_HEADER || DEFAULT_FORWARD_HEADER, stored.forward)
      : null;
    return [header, txt].filter(Boolean).join("\n\n") || null;
  };

  // Send as media group to Telegram with reply support.
  await relayBaleAlbumToTelegram(env, route.tg, files, stored.replySource, {
    tgSource: stored.tgSource,
    baleSource: stored.baleSource,
  });
}

async function relayBaleAlbumToTelegram(env, tgChatId, files, replySource, sources) {
  if (!files.length) return;

  const { tgSource, baleSource } = sources;

  // Resolve reply anchor for this destination.
  const replyId = replySource
    ? await resolveTelegramReplyFor(env, replySource, tgChatId)
    : null;

  const groupable = files.every((file) => file.kind === "photo" || file.kind === "video");
  if (!groupable) {
    // Mixed media degrades to individual messages.
    for (const file of files) {
      const media = { method: file.method, field: file.field, filename: file.filename };
      const caption = captionOf(file);
      const sent = await sendTelegramMedia(env, tgChatId, media, file.blob, caption, replyId);
      const mid = messageIdOf(sent);
      // Remember links for reply chain in both directions.
      // tg2bale: Telegram original -> Telegram copy (reply in Telegram)
      if (tgSource && mid) {
        await rememberLink(env, "tg2bale", tgSource.fromChatId, tgSource.fromMessageId, tgChatId, mid);
      }
      // bale2tg: Bale copy -> Telegram copy (reply in Bale)
      if (baleSource && mid) {
        await rememberLink(env, "bale2tg", baleSource.fromChatId, baleSource.fromMessageId, tgChatId, mid);
      }
    }
    return;
  }

  // Build media group payload for Telegram.
  const messageIds = [];
  for (let start = 0; start < files.length; start += MEDIA_GROUP_MAX) {
    const slice = files.slice(start, start + MEDIA_GROUP_MAX);
    const media = slice.map((file, idx) => {
      const entry = { type: file.kind, media: `attach://f${idx}` };
      const caption = captionOf(file);
      if (caption) entry.caption = caption;
      return entry;
    });

    const body = new FormData();
    body.append("chat_id", tgChatId);
    body.append("media", JSON.stringify(media));
    if (start === 0 && replyId) {
      body.append("reply_to_message_id", String(replyId));
    }
    slice.forEach((file, idx) => body.append(`f${idx}`, file.blob, file.filename));

    const sent = await sendTelegramMediaRaw(env, tgChatId, body);
    // Fail loudly instead of silently producing an empty messageIds list, so a
    // rejected album shows up in the log rather than looking like success.
    if (!sent.ok) {
      console.error(
        `telegram sendMediaGroup failed for ${tgChatId}: ${sent.description || "unknown"}`,
      );
      continue;
    }
    const messages = Array.isArray(sent.result) ? sent.result : [];
    for (const msg of messages) {
      if (msg?.message_id !== undefined) messageIds.push(msg.message_id);
    }
  }

  // Remember links for reply chain in both directions.
  // For album relayed from Bale to Telegram, we establish a 1:1 mapping between
  // the sent messages and the original Bale message. When a reply comes in either
  // direction, we can trace it back to the correct counterpart.
  if (messageIds.length) {
    // bale2tg: Bale album copy -> Telegram album copies (for reply in Bale)
    if (baleSource && baleSource.fromChatId && baleSource.fromMessageId) {
      for (const mid of messageIds) {
        await rememberLink(
          env,
          "bale2tg",
          baleSource.fromChatId,
          baleSource.fromMessageId,
          tgChatId,
          mid,
        );
      }
    }
    // tg2bale: Telegram album copies -> Bale album copy (for reply in Telegram)
    // We use the first Telegram message ID as the aggregate key for the whole album.
    const firstTgId = messageIds[0];
    if (tgSource && firstTgId && baleSource && baleSource.fromChatId) {
      for (const mid of messageIds) {
        await rememberLink(
          env,
          "tg2bale",
          tgChatId,
          mid,
          baleSource.fromChatId,
          baleSource.fromMessageId,
        );
      }
    }
  }
}

function captionOf(file) {
  let txt = file.caption;
  if (txt) txt = escapeHtml(expandLinks(txt, file.entities));
  return txt || null;
}

async function resolveTelegramReplyFor(env, replySource, tgChatId) {
  if (!replySource) return null;
  const anchor = await replyAnchor(env, "bale2tg", replySource.chatId, replySource.messageId, [tgChatId]);
  return anchor?.messageId || null;
}

async function sendTelegramMediaRaw(env, chatId, body) {
  const response = await fetch(`${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/sendMediaGroup`, {
    method: "POST",
    body,
  });
  return response.json().catch(() => ({}));
}

// Message ids are per-chat, so a relayed message needs its own id remembered to
// be able to reply to it later from the other side. Keyed by direction and both
// chat ids so the two directions and several routes cannot collide.
// Stored in MessageQueue (Durable Object) for atomicity and strong consistency.
async function rememberLink(env, direction, fromChatId, fromMessageId, toChatId, toMessageId) {
  if (toMessageId === undefined || toMessageId === null) return;
  try {
    // Forward direction: from original -> relayed copy
    await messageQueue(env).fetch("https://queue/push", {
      method: "POST",
      body: JSON.stringify({
        direction,
        fromChatId: String(fromChatId),
        fromMessageId: String(fromMessageId),
        toChatId: String(toChatId),
        toMessageId: String(toMessageId),
      }),
    });

    // Reverse direction: from relayed copy -> original (for replies on the copy)
    const reverseDirection = direction === "tg2bale" ? "bale2tg" : "tg2bale";
    await messageQueue(env).fetch("https://queue/push", {
      method: "POST",
      body: JSON.stringify({
        direction: reverseDirection,
        fromChatId: String(toChatId),
        fromMessageId: String(toMessageId),
        toChatId: String(fromChatId),
        toMessageId: String(fromMessageId),
      }),
    });
  } catch (error) {
    console.error("rememberLink failed:", errText(error));
  }
}

// Where a reply should attach. The replied-to message is either an original
// post the bot relayed out (forward map, present in every recipient) or a copy
// the bot posted (reverse map, present only in the chat the copy lives in).
// Returns {chatId, messageId} or null.
async function replyAnchor(env, direction, sourceChatId, repliedMessageId, destinationChatIds) {
  if (!repliedMessageId) return null;

  // Forward: source -> copy, for each destination.
  for (const chatId of destinationChatIds) {
    const forward = await lookupLink(env, direction, sourceChatId, repliedMessageId, chatId);
    if (forward) return { chatId, messageId: forward };
  }

  // Reverse: the replied-to message is a copy the bot posted in one of the
  // destinations. Look it up as (reverse direction, from=copy chat, to=source).
  const reverseDirection = direction === "tg2bale" ? "bale2tg" : "tg2bale";
  for (const chatId of destinationChatIds) {
    const origin = await lookupLink(env, reverseDirection, chatId, repliedMessageId, sourceChatId);
    if (origin) return { chatId: sourceChatId, messageId: origin };
  }

  return null;
}

async function lookupLink(env, direction, fromChatId, fromMessageId, toChatId) {
  try {
    const params = new URLSearchParams({
      direction,
      fromChatId: String(fromChatId),
      fromMessageId: String(fromMessageId),
      toChatId: String(toChatId),
    });
    const res = await messageQueue(env).fetch(`https://queue/lookup?${params}`);
    const data = await res.json();
    if (!data.ok || !data.found) return null;
    return String(data.toMessageId);
  } catch (error) {
    console.error("lookupLink failed:", errText(error));
    return null;
  }
}

function messageIdOf(result) {
  return result && result.result && result.result.message_id !== undefined
    ? result.result.message_id
    : null;
}

// Returns true only for the first sighting of a Bale message. The marker is
// written before the response so a redelivered update finds it already there.
// KV has no compare-and-set, so this is best effort: the window is tiny (both
// requests would have to read before either writes) and the TTL keeps it clean.
async function claimBaleMessage(env, message) {
  const key = `bale_seen:${message.chat.id}:${message.message_id}`;
  try {
    if (await env.RECIPIENTS.get(key)) return false;
    await env.RECIPIENTS.put(key, "1", { expirationTtl: BALE_SEEN_TTL_SECONDS });
    return true;
  } catch (error) {
    console.error("dedupe check failed, relaying:", errText(error));
    return true;
  }
}


async function downloadBaleFile(fileId, env) {
  const info = await postJson(
    `${BALE_API}/bot${env.BALE_BOT_TOKEN}/getFile?file_id=${encodeURIComponent(fileId)}`,
    undefined,
    "GET",
  );
  if (!info.ok) throw new Error(`bale getFile failed: ${info.description || "unknown"}`);

  const path = info.result && info.result.file_path;
  if (!path) throw new Error("bale getFile returned no file_path");

  const response = await fetch(`${BALE_API}/file/bot${env.BALE_BOT_TOKEN}/${path}`);
  if (!response.ok) throw new Error(`bale download failed: ${response.status}`);
  return response.blob();
}

// Telegram reuses the same method names Bale does, so only the multipart field
// name differs per method. Anything unrecognised degrades to a document, which
// guarantees the content still arrives.
const TELEGRAM_MEDIA_FIELDS = {
  sendPhoto: "photo",
  sendVideo: "video",
  sendAnimation: "animation",
  sendAudio: "audio",
  sendVoice: "voice",
  sendSticker: "sticker",
  sendDocument: "document",
};

async function sendTelegramMedia(env, chatId, media, blob, caption, replyTo) {
  const method = TELEGRAM_MEDIA_FIELDS[media.method] ? media.method : "sendDocument";
  const field = TELEGRAM_MEDIA_FIELDS[method];

  const body = new FormData();
  body.append("chat_id", chatId);
  if (caption) {
    body.append("caption", clamp(caption, CAPTION_LIMIT));
    body.append("parse_mode", "HTML");
  }
  if (replyTo) body.append("reply_to_message_id", String(replyTo));
  body.append(field, blob, media.filename);

  const response = await fetch(`${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/${method}`, {
    method: "POST",
    body,
  });
  const data = await response.json().catch(() => ({}));
  if (!data.ok) throw new Error(`telegram ${method} failed: ${data.description || response.status}`);
  return data.result;
}

async function handleBaleCallback(query, env) {
  const actor = query.from && query.from.id;
  if (!isBaleAdmin(env, actor)) return;

  const messageId = query.message && query.message.message_id;
  const chatId = query.message && query.message.chat && query.message.chat.id;
  const data = query.data || "";

  let alert = null;

  if (data === "add") {
    alert = "شناسه‌ی عددی را با دستور زیر بفرست:\n/add 123456789";
  } else if (data === "list") {
    alert = await recipientsText(env);
  } else if (data === "clear") {
    await saveRecipients(env, parseIds(env.BALE_CHAT_ID));
    alert = "لیست بازنشانی شد.";
  }

  await postJson(`${BALE_API}/bot${env.BALE_BOT_TOKEN}/answerCallbackQuery`, {
    callback_query_id: query.id,
    text: alert ? clamp(alert, CALLBACK_LIMIT) : undefined,
    show_alert: true,
  });

  if (messageId && chatId) {
    await editBaleMessage(env, chatId, messageId, await recipientsText(env));
  }
}

async function changeRecipient(command, message, env) {
  const parts = (message.text || "").trim().split(/\s+/);
  const id = parts[1];

  if (!id || !/^-?\d+$/.test(id)) {
    await sendBale(env, {
      chat_id: message.chat.id,
      text: "شناسه باید عددی باشد. مثال:\n/add 123456789",
    });
    return;
  }

  const current = await getRecipients(env);

  if (command === "/add") {
    if (current.includes(id)) {
      await sendBale(env, { chat_id: message.chat.id, text: `این شناسه از قبل در لیست بود:\n${id}` });
      return;
    }
    await saveRecipients(env, [...current, id]);
    await sendBale(env, {
      chat_id: message.chat.id,
      text: `گیرنده اضافه شد: ${id}\n\n${await recipientsText(env)}`,
    });
    return;
  }

  const remaining = current.filter((entry) => entry !== id);
  if (remaining.length === current.length) {
    await sendBale(env, { chat_id: message.chat.id, text: `این شناسه در لیست نبود:\n${id}` });
    return;
  }
  await saveRecipients(env, remaining);
  await sendBale(env, {
    chat_id: message.chat.id,
    text: `گیرنده حذف شد: ${id}\n\n${await recipientsText(env)}`,
  });
}

async function resetRecipients(env, chatId) {
  await saveRecipients(env, parseIds(env.BALE_CHAT_ID));
  await sendBale(env, {
    chat_id: chatId,
    text: `لیست به مقدار پیش‌فرض برگشت.\n\n${await recipientsText(env)}`,
  });
}

async function recipientsText(env) {
  const recipients = await getRecipients(env);
  return [
    "گیرندگان فعلی بله:",
    ...(recipients.length ? recipients.map((id) => `• ${id}`) : ["• هیچ‌کس"]),
    "",
    "افزودن: /add و بعد شناسه",
    "حذف: /remove و بعد شناسه",
  ].join("\n");
}

async function recipientsPayload(env, chatId) {
  return {
    chat_id: chatId,
    text: await recipientsText(env),
    reply_markup: recipientsMarkup(),
  };
}

function recipientsMarkup() {
  return {
    inline_keyboard: [
      [{ text: "افزودن گیرنده", callback_data: "add" }],
      [
        { text: "لیست گیرندگان", callback_data: "list" },
        { text: "بازنشانی لیست", callback_data: "clear" },
      ],
    ],
  };
}

async function editBaleMessage(env, chatId, messageId, text) {
  const form = new FormData();
  form.append("chat_id", String(chatId));
  form.append("message_id", String(messageId));
  form.append("text", clamp(text, TEXT_LIMIT));
  form.append("reply_markup", JSON.stringify(recipientsMarkup()));
  await fetch(`${BALE_API}/bot${env.BALE_BOT_TOKEN}/editMessageText`, { method: "POST", body: form });
}

function baleChatOf(update) {
  const source =
    update.channel_post ||
    update.edited_channel_post ||
    update.my_chat_member ||
    update.message;
  return source && source.chat ? source.chat : null;
}

async function sendBale(env, payload) {
  const form = new FormData();
  for (const [key, value] of Object.entries(payload)) {
    if (value === undefined || value === null) continue;
    form.append(key, typeof value === "object" ? JSON.stringify(value) : String(value));
  }
  const response = await fetch(`${BALE_API}/bot${env.BALE_BOT_TOKEN}/sendMessage`, {
    method: "POST",
    body: form,
  });
  const data = await response.json().catch(() => ({}));
  if (!data.ok) throw new Error(`bale sendMessage failed: ${data.description || response.status}`);
  return data;
}

function commandOf(message) {
  const text = (message.text || "").trim();
  if (!text.startsWith("/")) return null;
  return text.split(/[\s@]/)[0].toLowerCase();
}

function idText(message) {
  const chat = message.chat || {};
  const from = message.from || {};
  const lines = ["شناسه‌ها:", ""];

  if (chat.id !== undefined) {
    const kind =
      chat.type === "private"
        ? "چت خصوصی"
        : chat.type === "group"
          ? "گروه"
          : chat.type === "channel"
            ? "کانال"
            : chat.type;
    lines.push(`شناسه‌ی این چت (${kind}):`, String(chat.id), "");
  }

  if (chat.type === "group" && from.id !== undefined) {
    lines.push("شناسه‌ی عددی خودت:", String(from.id), "");
  }

  if (from.username) {
    lines.push(`یوزرنیم: @${from.username}`, "");
  }

  lines.push("برای افزودن به گیرندگان، دستور /add را با این شناسه بفرست.");

  return lines.join("\n");
}

function forwardedChannel(message) {
  const origin = message.forward_origin;
  if (origin && origin.type === "channel" && origin.chat) return origin.chat;
  const legacy = message.forward_from_chat;
  if (legacy && legacy.type === "channel") return legacy;
  return null;
}

function forwardedChannelText(chat) {
  return [
    "شناسه‌ی این کانال تلگرام:",
    String(chat.id),
    "",
    `نام: ${chat.title || "بی‌نام"}`,
    "",
    "برای تعریف مبدأ، در خود کانال دستور /panel را بفرست و دکمه‌ی تعریف را بزن.",
  ].join("\n");
}

// Telegram marks inline links with a text_link entity that only carries the
// anchor text plus a url, so the url is lost the moment the text is copied.
// Re-inflating each one as "{anchor | url}" keeps the destination readable.
function expandLinks(text, entities) {
  if (!text || !Array.isArray(entities) || !entities.length) return text;

  const links = entities
    .filter((entity) => entity.url && (entity.type === "text_link" || entity.type === "text_mention"))
    .sort((a, b) => b.offset - a.offset);

  let out = text;
  for (const entity of links) {
    const start = entity.offset;
    const end = entity.offset + entity.length;
    const anchor = out.slice(start, end);
    if (!anchor || anchor === entity.url) continue;
    out = `${out.slice(0, start)}{${anchor} | ${entity.url}}${out.slice(end)}`;
  }
  return out;
}

function forwardHeader(message, env) {
  const chat = forwardedChannel(message);
  if (!chat) return null;
  return renderTemplate(env.FORWARD_HEADER || DEFAULT_FORWARD_HEADER, chat);
}

function renderTemplate(template, chat) {
  const username = chat.username || "";
  let out = template
    .replace(/\{title\}/g, chat.title || chat.first_name || "")
    .replace(/\{username\}/g, username ? `@${username}` : "")
    .replace(/\{link\}/g, username ? `https://t.me/${username}` : "")
    .replace(/\{id\}/g, String(chat.id));

  if (!username) out = out.replace(/\s*⸾\s*(?=:|$)/g, "");
  return out.trim();
}

function contentOf(message) {
  if (message.text) return { text: message.text, entities: message.entities };
  if (message.caption) return { text: message.caption, entities: message.caption_entities };
  return null;
}

function composeBody(message, env, sender) {
  const content = contentOf(message);

  const parts = [];
  if (env.SHOW_SENDER !== "false" && sender) parts.push(sender);
  // The credit line does not depend on the message having text: a captionless
  // photo or video forwarded from another channel still has to say where it came
  // from, so the header is emitted even when there is nothing to quote.
  const header = forwardHeader(message, env);
  if (header) parts.push(header);
  if (content) {
    // Messages go out with parse_mode HTML so the sender line can carry a link,
    // which means any "<" the author typed must be escaped or the send fails.
    parts.push(escapeHtml(expandLinks(content.text, content.entities)));
  }

  return parts.filter(Boolean).join("\n\n") || null;
}

// Names are attacker-controlled, so anything interpolated into HTML must be
// escaped or a stray "<" breaks the whole message.
function escapeHtml(value) {
  return String(value).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

// Human-readable name for whoever wrote the message, linked to their profile.
// Channel posts have no `from`, so they get no sender line: the channel is the
// sender by definition. Needs parse_mode HTML on the send.
function senderName(message, platform) {
  const from = message.from;
  if (!from || from.is_bot) return null;

  const name = [from.first_name, from.last_name].filter(Boolean).join(" ") || from.title || "";
  if (!name) return null;

  return `👤 ${senderLink(from, name, platform)}`;
}

function senderLink(from, name, platform) {
  const label = escapeHtml(name);
  const isBale = platform === "bale";

  if (from.username) {
    // ble.ir is the profile host Bale actually serves; ble.ir/<numeric id> 404s.
    const base = isBale ? "https://ble.ir/" : "https://t.me/";
    return `<a href="${base}${encodeURIComponent(from.username)}">${label}</a>`;
  }

  if (isBale) return label;
  // Telegram resolves an id link for users without a public username.
  return from.id === undefined ? label : `<a href="tg://user?id=${encodeURIComponent(from.id)}">${label}</a>`;
}

function composeCaption(message, env, sender) {
  const body = composeBody(message, env, sender);
  if (!body) return env.CAPTION_PREFIX || null;
  return [env.CAPTION_PREFIX, body].filter(Boolean).join("\n\n");
}

function statusText(env, urlSource) {
  const source = env.TG_SOURCE_CHAT_ID || urlSource || null;
  return [
    `مبدأ تلگرام: ${source || "همه‌ی کانال‌ها"}`,
    `مقصد بله: ${env.BALE_CHAT_ID || "تنظیم نشده"}`,
  ].join("\n");
}

// `includeConfig` must stay false for anything answered in a channel or group:
// a bot's reply there is a chat post every member can read, so the live values
// (Bale recipient ids, routes) must not travel into it. The command reference
// itself is safe anywhere.
async function helpText(env, urlSource, includeConfig = true) {
  const zipList = await zipChannels(env);
  const routes = await getRoutes(env);

  return [
    "سلام. من پست‌های کانال و گروه تلگرام را به بله منتقل می‌کنم.",
    "",
    ...(includeConfig
      ? [
          "— وضعیت —",
          statusText(env, urlSource),
          `مسیرهای تعریف‌شده: ${routes.length ? routes.length : "هیچ"}`,
          `گیرندگان بله: ${(await getRecipients(env)).join(", ") || "هیچ"}`,
          "",
        ]
      : []),
    "— راه‌اندازی —",
    "۱. من را در کانال تلگرام ادمین کن.",
    "۲. در همان کانال دستور /panel را بفرست.",
    "۳. دکمه‌ی «تعریف همین کانال به‌عنوان مبدأ» را بزن.",
    "نکته: تا وقتی در کانال ادمین نباشم، تلگرام هیچ پیامی به من نمی‌دهد.",
    "",
    "— دستورهای مسیر (در کانال یا گروه تلگرام) —",
    "/panel — پنل تعریف کانال مبدأ",
    "/link <شناسه بله> — اتصال این چت به یک گروه بله و روشن کردنش",
    "/on — روشن کردن انتقال این مسیر",
    "/off — خاموش کردن انتقال بدون حذف مسیر",
    "/unlink — حذف کامل مسیر",
    "/id — شناسه‌ی همین چت تلگرام",
    "",
    "— همان دستورهای مسیر، از داخل گروه بله —",
    "/link <شناسه تلگرام> — اتصال همین گروه به آن چت تلگرام",
    "/on و /off و /unlink — همان کار، از این سمت",
    "",
    "— دستورهای زیپ (کانال یا چت خصوصی) —",
    "پست‌هایی که از کانال‌های زیر فوروارد شده باشند، به‌جای پیام، در یک فایل ZIP می‌آیند:",
    ...(zipList.length ? zipList.map((entry) => `• ${entry}`) : ["• هنوز کانالی اضافه نشده"]),
    "",
    "/zipadd <شناسه یا @یوزرنیم> — افزودن کانال به فهرست زیپ",
    "/zipremove <شناسه یا @یوزرنیم> — حذف از فهرست",
    "/ziplist یا /zip — نمایش همین فهرست",
    "/zipclear — خالی کردن فهرست",
    "",
    "— دستورهای ربات بله —",
    "/id — شناسه‌ی این چت یا گروه",
    "/list — گیرندگان فعلی",
    "/add <شناسه> — افزودن گیرنده",
    "/remove <شناسه> — حذف گیرنده",
    "/clear — بازنشانی گیرندگان به مقدار پیش‌فرض",
    "/routes — فهرست مسیرها",
    "/zip — فهرست کانال‌های زیپ",
    "/zipadd و /zipremove و /zipclear — مدیریت همان فهرست",
    "/help — همین راهنما",
    "",
    "— چه چیزی منتقل می‌شود —",
    "متن، عکس، ویدیو، گیف، صدا، ویس، فایل، استیکر و آلبوم.",
    "ویرایش و حذف پیام منتقل نمی‌شود؛ فقط پست‌های تازه.",
  ].join("\n");
}

async function relay(message, env, ctx, targets) {
  const recipients = targets && targets.length ? targets : await getRecipients(env);
  if (!recipients.length) throw new Error("no Bale recipients configured");

  // Album items arrive as separate updates sharing a media_group_id. Stash the
  // item in KV before answering, then let the flush run past the response.
  if (message.media_group_id) {
    // Pass the album's own source link so the flush can remember the
    // album->copies mapping even when the album was not itself a reply.
    await bufferAlbumItem(message, env, ctx, recipients, {
      fromChatId: message.chat.id,
      fromMessageId: message.message_id,
    });
    return;
  }

  const sender = senderName(message, "telegram");
  const sourceChatId = message.chat.id;
  // A reply needs no anchor check here: whichever recipient knows the quoted
  // message gets a reply, and the rest fall back to a plain post.
  const replied = message.reply_to_message;
  const replySource = replied ? { chatId: sourceChatId, messageId: replied.message_id } : null;
  const link = { fromChatId: sourceChatId, fromMessageId: message.message_id };
  const media = pickMedia(message);

  if (media) {
    const blob = await downloadTelegramFile(media.fileId, env);
    const caption = composeCaption(message, env, sender);
    const origin = forwardedChannel(message);

    // A post forwarded from a configured channel is archived instead of sent as
    // itself. Text has no file to archive, so only posts with media take this
    // path; a plain text forward still relays as a normal message.
    if (origin && (await zipChannelMatch(await zipChannels(env), origin))) {
      const bytes = await blobBytes(blob);
      if (bytes.length <= ZIP_MAX_BYTES) {
        const entries = await zipEntriesForPost(message, media, blob, env, sender);
        const archive = buildZip(entries);
        const postCaption = composeCaption(message, env, sender);
        const sent = await relayZip(
          env,
          recipients,
          archive,
          zipDocumentName(message, origin),
          zipCaption(origin, postCaption),
          link,
        );
        if (sent) return;
      } else {
        console.error(`zip skipped: ${bytes.length} bytes exceeds ${ZIP_MAX_BYTES}`);
      }
    }

    await relayMedia(env, recipients, media, blob, caption, { link });
    return;
  }

  const text = composeBody(message, env, sender);
  if (!text) return;
  await relayText(env, recipients, clamp(text, TEXT_LIMIT), { replySource, link });
}

// Same first-then-copy pattern as media, so every post is sent once and copied
// to the remaining recipients instead of being re-sent from scratch.
function relayTextPayload(chatId, text) {
  return { chat_id: chatId, text, disable_web_page_preview: true, parse_mode: "HTML" };
}

function withReply(payload, replyTo) {
  return replyTo ? { ...payload, reply_to_message_id: replyTo } : payload;
}

async function relayText(env, recipients, text, options = {}) {
  const [primary, ...rest] = recipients;
  const { link, replySource } = options;

  // The anchor differs per recipient, because each copy of the original has its
  // own id. So the reply id is resolved for whichever chat is being sent to,
  // and a chat with no known anchor simply gets a normal post.
  const anchorFor = (chatId) =>
    replySource ? replyAnchor(env, "tg2bale", replySource.chatId, replySource.messageId, [chatId]) : null;

  const primaryReply = await anchorFor(primary);
  let messageId = null;
  try {
    const sent = await callBale(
      env,
      "sendMessage",
      withReply(relayTextPayload(primary, text), primaryReply && primaryReply.messageId),
    );
    messageId = messageIdOf(sent);
  } catch (error) {
    console.error(`relay to ${primary} failed:`, errText(error));
  }

  if (messageId === null && primaryReply) {
    // The quoted message may have been deleted. Losing the anchor is acceptable;
    // losing the post is not.
    console.error("reply anchor rejected, retrying without it");
    try {
      const sent = await callBale(env, "sendMessage", relayTextPayload(primary, text));
      messageId = messageIdOf(sent);
    } catch (error) {
      console.error(`relay to ${primary} failed again:`, errText(error));
    }
  }

  if (link && messageId !== null) {
    await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, primary, messageId);
  }

  for (const chatId of rest) {
    const replyTo = await anchorFor(chatId);
    const replyId = replyTo && replyTo.messageId;

    // A reply must be sent on its own: copyMessage cannot carry reply_to_message_id,
    // so a copied reply would lose the thread it belongs to.
    if (messageId !== null && messageId !== undefined && !replyId) {
      try {
        const copied = await callBale(env, "copyMessage", {
          chat_id: chatId,
          from_chat_id: primary,
          message_id: messageId,
        });
        if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, chatId, messageIdOf(copied));
        continue;
      } catch (error) {
        console.error(`copy to ${chatId} failed (${errText(error)}), re-sending`);
      }
    }
    try {
      const sent = await callBale(
        env,
        "sendMessage",
        withReply(relayTextPayload(chatId, text), replyId),
      );
      if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, chatId, messageIdOf(sent));
    } catch (error) {
      console.error(`relay to ${chatId} failed:`, errText(error));
      if (replyId) {
        try {
          const sent = await callBale(env, "sendMessage", relayTextPayload(chatId, text));
          if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, chatId, messageIdOf(sent));
        } catch (retryError) {
          console.error(`relay to ${chatId} failed again:`, errText(retryError));
        }
      }
    }
  }
}

async function sendMedia(env, chatId, media, blob, caption, replyTo) {
  const attempts = [[media.method, media.field], ...(media.fallbacks || [])];
  let lastError = null;

  for (let i = 0; i < attempts.length; i++) {
    const [method, field] = attempts[i];
    const body = new FormData();
    body.append("chat_id", chatId);
    if (caption) {
      body.append("caption", clamp(caption, CAPTION_LIMIT));
      body.append("parse_mode", "HTML");
    }
    if (replyTo) body.append("reply_to_message_id", String(replyTo));
    body.append(field, blob, media.filename);
    try {
      return await callBale(env, method, body);
    } catch (error) {
      lastError = error;
      const next = attempts[i + 1];
      if (next) {
        console.error(`${method} rejected (${errText(error)}), falling back to ${next[0]}`);
      }
    }
  }

  throw lastError;
}

// Send to one recipient, then copy that message for the rest. Bale's
// copyMessage takes a file_id internally, so the bytes are uploaded once
// instead of once per recipient.
async function relayMedia(env, recipients, media, blob, caption, options = {}) {
  const [primary, ...rest] = recipients;
  const { link, replySource } = options;

  // Resolve reply anchor for primary recipient
  const primaryReplyId = replySource ? await resolveReplyFor(env, replySource, primary) : null;

  let messageId = null;
  try {
    const sent = await sendMedia(env, primary, media, blob, caption, primaryReplyId);
    messageId = messageIdOf(sent);
    if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, primary, messageId);
  } catch (error) {
    console.error(`relay to ${primary} failed:`, errText(error));
  }

  for (const chatId of rest) {
    if (messageId !== null && messageId !== undefined) {
      try {
        const copied = await callBale(env, "copyMessage", {
          chat_id: chatId,
          from_chat_id: primary,
          message_id: messageId,
        });
        if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, chatId, messageIdOf(copied));
        continue;
      } catch (error) {
        console.error(`copy to ${chatId} failed (${errText(error)}), re-uploading`);
      }
    }
    // Resolve reply anchor for this recipient
    const restReplyId = replySource ? await resolveReplyFor(env, replySource, chatId) : null;
    try {
      const sent = await sendMedia(env, chatId, media, blob, caption, restReplyId);
      if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, chatId, messageIdOf(sent));
    } catch (error) {
      console.error(`relay to ${chatId} failed:`, errText(error));
    }
  }
}

function albumKey(message) {
  return `album:${message.chat.id}:${message.media_group_id}`;
}

function albumItemOf(message) {
  const media = pickMedia(message);
  if (!media) return null;
  const content = contentOf(message);
  return {
    file_id: media.fileId,
    method: media.method,
    field: media.field,
    filename: media.filename,
    kind: albumKind(media.method),
    caption: content ? content.text : null,
    entities: content ? content.entities : null,
  };
}

function albumKind(method) {
  if (method === "sendPhoto") return "photo";
  if (method === "sendVideo") return "video";
  return "other";
}

// Album items are stashed in KV, not in module scope: a worker isolate is not
// reused between requests (verified live — two album items in the same second
// landed on different instances), so anything kept in memory is invisible to
// the sibling updates. Every item schedules its own flush; whichever gets there
// first claims the album by deleting the key, and the rest find nothing to do.
function albumDelay(env) {
  const configured = env.ALBUM_DELAY_MS;
  // Number("") is 0, which would flush an album before its siblings arrive.
  // That silently produced single-item albums, which Bale rejects outright.
  if (configured === undefined || configured === null || String(configured).trim() === "") {
    return ALBUM_DELAY_MS;
  }
  const parsed = Number(configured);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : ALBUM_DELAY_MS;
}

async function bufferAlbumItem(message, env, ctx, recipients, link) {
  const key = albumKey(message);
  const item = albumItemOf(message);
  if (!item) return;

  const stored = await env.RECIPIENTS.get(key, "json");
  const items = stored && Array.isArray(stored.items) ? stored.items : [];
  if (!items.some((entry) => entry.file_id === item.file_id)) items.push(item);

  // Whether this album belongs in a ZIP is decided once, when the first item
  // arrives, and travels with the album. Re-deciding at flush time would let a
  // /zip change split an album across the two paths.
  const zip =
    stored && typeof stored.zip === "boolean" ? stored.zip : await isZipSource(env, forwardedChannel(message));

  // Capture reply source once, from whichever item carries it.
  // Telegram puts reply_to_message only on the first item of a media group,
  // so later items in the album must NOT overwrite this with null.
  const replySource =
    stored && stored.replySource
      ? stored.replySource
      : message.reply_to_message && message.reply_to_message.message_id !== undefined
        ? { chatId: String(message.chat.id), messageId: message.reply_to_message.message_id }
        : null;

  // The album's own source link, captured from the first item and kept for the
  // rest. Telegram gives each item its own message_id, but they all share one
  // media_group_id; the user replies to the first item's message_id, so that is
  // the anchor the reply mapping must use. Every item of the album maps back to
  // the same original album root.
  const albumLink =
    stored && stored.albumLink
      ? stored.albumLink
      : link || (message.message_id !== undefined
          ? { fromChatId: String(message.chat.id), fromMessageId: String(message.message_id) }
          : null);

  // The targets travel with the album so the flush sends to the same places the
  // first item was meant for, even if routes change while it is buffered.
  await env.RECIPIENTS.put(
    key,
    JSON.stringify({
      items,
      forward: forwardOriginOf(message),
      recipients: recipients || null,
      zip,
      replySource,
      albumLink,
    }),
    { expirationTtl: ALBUM_TTL_SECONDS },
  );

  if (ctx && ctx.waitUntil) ctx.waitUntil(flushAlbum(env, key));
}

function forwardOriginOf(message) {
  const chat = forwardedChannel(message);
  return chat ? { title: chat.title, username: chat.username, id: chat.id } : null;
}

async function flushAlbum(env, key) {
  const report = { key, delay: albumDelay(env), items: 0, recipients: 0, mode: null, errors: [] };
  const done = (patch) => recordAlbumRun(env, { ...report, ...patch, at: Date.now() });

  await new Promise((resolve) => setTimeout(resolve, albumDelay(env)));

  const stored = await env.RECIPIENTS.get(key, "json");
  report.items = stored && Array.isArray(stored.items) ? stored.items.length : 0;
  if (!stored || !Array.isArray(stored.items) || !stored.items.length) {
    await done({ mode: "empty" });
    return;
  }

  // Claim it first so a competing flush cannot send the same album twice.
  await env.RECIPIENTS.delete(key);

  const items = stored.items;
  const recipients =
    Array.isArray(stored.recipients) && stored.recipients.length
      ? stored.recipients.map(String)
      : await getRecipients(env);
  report.recipients = recipients.length;
  if (!recipients.length) {
    await done({ mode: "no-recipients" });
    return;
  }

  const files = [];
  for (const item of items) {
    try {
      files.push({ ...item, blob: await downloadTelegramFile(item.file_id, env) });
    } catch (error) {
      report.errors.push(`download: ${errText(error)}`);
    }
  }
  if (!files.length) {
    await done({ mode: "downloads-failed" });
    return;
  }

  if (stored.zip) {
    const zipped = await relayAlbumZip(env, recipients, files, stored, report);
    if (zipped) {
      await done({ mode: "zipped" });
      return;
    }
    // Too large or the upload failed — fall through to the normal path so the
    // post is not lost just because it could not be archived.
    report.errors.push("zip: falling back to individual relay");
  }

  if (files.length === 1) {
    // Bale answers "malformed request" to a media group of one, so a lone item
    // is sent as an ordinary post instead.
    const file = files[0];
    const media = { method: file.method, field: file.field, filename: file.filename, fallbacks: [] };
    const replyId = stored.replySource
      ? await resolveReplyFor(env, stored.replySource, recipients[0])
      : null;
    await relayMedia(env, recipients, media, file.blob, captionFor(env, stored, file), {
      replySource: replyId ? { ...stored.replySource, resolvedFor: recipients[0], resolvedId: replyId } : null,
      link: stored.albumLink || null,
    });
    await done({ mode: "single" });
    return;
  }

  const captionOf = (file) => captionFor(env, stored, file);
  const groupable = files.every((file) => file.kind === "photo" || file.kind === "video");

  if (!groupable) {
    // Bale's sendMediaGroup rejects non-photo/video items, so a mixed album
    // degrades to individual messages in the original order.
    for (const file of files) {
      const media = { method: file.method, field: file.field, filename: file.filename, fallbacks: [] };
      await relayMedia(env, recipients, media, file.blob, captionOf(file), {
        replySource: stored.replySource ? { ...stored.replySource } : null,
        link: stored.albumLink || null,
      });
    }
    await done({ mode: "separate" });
    return;
  }

  try {
    const results = await relayAlbum(env, recipients, files, captionOf, stored.replySource, stored.albumLink);
    const failed = results.filter((r) => !r.ok);
    await done({
      mode: failed.length ? "grouped-partial" : "grouped",
      delivered: results.filter((r) => r.ok).map((r) => r.chat_id),
      failed: failed.map((r) => ({ chat_id: r.chat_id, error: r.error })),
    });
  } catch (error) {
    report.errors.push(`group: ${errText(error)}`);
    await done({ mode: "grouped-failed" });
  }
}

// Console output from deferred work never reached `wrangler tail` on this
// deployment, so the last album run is recorded in KV and read back via /status.
async function recordAlbumRun(env, report) {
  try {
    await env.RECIPIENTS.put("last_album", JSON.stringify(report), { expirationTtl: 3600 });
  } catch (error) {
    console.error("album report failed:", errText(error));
  }
}

function captionFor(env, album, file) {
  // Same reasoning as composeBody: items without a caption still need the credit
  // line, so this cannot bail out early just because the caption is empty.
  const rendered = file.caption ? escapeHtml(expandLinks(file.caption, file.entities)) : null;
  const header = album.forward
    ? renderTemplate(env.FORWARD_HEADER || DEFAULT_FORWARD_HEADER, album.forward)
    : null;
  return [env.CAPTION_PREFIX, header, rendered].filter(Boolean).join("\n\n") || null;
}

// Albums are the one case where copyMessage cannot be used. Copying each
// message of a group individually strips the grouping — verified live: the
// copies come back as loose photos with no shared media_group_id, while the
// original sendMediaGroup result carries one. So every recipient gets its own
// media group send; the bytes are downloaded from Telegram only once and the
// same blobs are reused, so only the upload repeats.
//
// Per-recipient outcomes are returned rather than logged: console output from
// deferred work never reaches `wrangler tail` here, so a swallowed failure used
// to look identical to a success.
// Bale intermittently answers "Internal Error: failed to upload file bytes"
// when the same media group is uploaded twice in quick succession (observed
// live: the second recipient failed while the first succeeded). Retrying with a
// short backoff is what makes an album reliably reach every recipient.
// Packages a whole album into one archive and sends it once. Returns false when
// the archive would exceed the bot file limit or the first upload failed, so the
// caller can fall back to sending the media normally.
async function relayAlbumZip(env, recipients, files, stored, report) {
  let total = 0;
  const prepared = [];

  for (const file of files) {
    const bytes = await blobBytes(file.blob);
    total += bytes.length;
    prepared.push({ ...file, bytes });
  }

  if (total > ZIP_MAX_BYTES) {
    report.errors.push(`zip: ${total} bytes exceeds ${ZIP_MAX_BYTES}`);
    return false;
  }

  const entries = albumZipEntries(prepared, env, stored);
  const blob = buildZip(entries);
  const title = stored.forward && stored.forward.username ? stored.forward.username : "album";
  const filename = `post-${safeZipName(title, "album")}-${Date.now()}.zip`;

  const captions = prepared
    .map((file) => file.caption ? expandLinks(file.caption, file.entities) : null)
    .filter(Boolean);
  const albumCaption = captions.length ? captions.join("\n\n") : null;

  return relayZip(env, recipients, blob, filename, zipCaption(stored.forward, albumCaption), null);
}

async function sendAlbumWithRetry(env, chatId, files, captionOf, replySource, albumLink) {
  const attempts = 3;
  let lastError = null;

  for (let i = 0; i < attempts; i++) {
    try {
      return await sendAlbum(env, chatId, files, captionOf, replySource, albumLink);
    } catch (error) {
      lastError = error;
      if (i < attempts - 1) {
        await new Promise((resolve) => setTimeout(resolve, 600 * (i + 1)));
      }
    }
  }

  throw lastError;
}

async function relayAlbum(env, recipients, files, captionOf, replySource, albumLink) {
  const results = [];

  for (const chatId of recipients) {
    try {
      const messageIds = await sendAlbumWithRetry(env, chatId, files, captionOf, replySource, albumLink);
      results.push({ chat_id: chatId, ok: true, messages: messageIds.length });
    } catch (error) {
      results.push({ chat_id: chatId, ok: false, error: errText(error) });
    }
  }

  return results;
}

async function sendAlbum(env, chatId, files, captionOf, replySource, albumLink) {
  const messageIds = [];
  // Resolve the reply anchor once per recipient (each copy has its own id).
  const replyId = replySource
    ? await resolveReplyFor(env, replySource, chatId)
    : null;

  for (let start = 0; start < files.length; start += MEDIA_GROUP_MAX) {
    const slice = files.slice(start, start + MEDIA_GROUP_MAX);

    const media = slice.map((file, index) => {
      const entry = { type: file.kind, media: `attach://f${index}` };
      const caption = captionOf(file);
      if (caption) entry.caption = clamp(caption, CAPTION_LIMIT);
      return entry;
    });

    const body = new FormData();
    body.append("chat_id", chatId);
    body.append("media", JSON.stringify(media));

    // Only the first sub-group carries the reply anchor.
    // Telegram semantics: a media group is one logical message, so only the
    // first send in the group can be a reply.
    if (start === 0 && replyId) {
      body.append("reply_to_message_id", String(replyId));
    }

    slice.forEach((file, index) => body.append(`f${index}`, file.blob, file.filename));

    let sent;
    try {
      sent = await callBale(env, "sendMediaGroup", body);
    } catch (error) {
      // If Bale rejects reply on a media group, retry without it so the
      // album is not lost just because the reply anchor was rejected.
      if (start === 0 && replyId) {
        console.error(`sendMediaGroup with reply rejected (${errText(error)}), retrying without reply`);
        const fallback = new FormData();
        fallback.append("chat_id", chatId);
        fallback.append("media", JSON.stringify(media));
        slice.forEach((file, index) => fallback.append(`f${index}`, file.blob, file.filename));
        sent = await callBale(env, "sendMediaGroup", fallback);
      } else {
        throw error;
      }
    }

    const messages = Array.isArray(sent.result) ? sent.result : [];
    for (const message of messages) {
      if (message && message.message_id !== undefined) messageIds.push(message.message_id);
    }
  }

  // Remember each returned message id as a reply target back to the original
  // album post, so a reply on any photo in Bale maps to the original Telegram
  // album. This is written unconditionally (not just when the album was itself
  // a reply) so a later reply on the album in Bale can always be traced back.
  if (albumLink && messageIds.length) {
    for (const mid of messageIds) {
      await rememberLink(
        env,
        "tg2bale",
        albumLink.fromChatId,
        albumLink.fromMessageId,
        chatId,
        mid,
      );
    }
  }

  return messageIds;
}

// Resolve a reply anchor for one destination chat.
async function resolveReplyFor(env, replySource, targetChatId) {
  if (!replySource) return null;
  const anchor = await replyAnchor(env, "tg2bale", replySource.chatId, replySource.messageId, [targetChatId]);
  return anchor ? anchor.messageId : null;
}

// ---------------------------------------------------------------------------
// ZIP relay. Posts forwarded from a configured channel are packaged into one
// .zip document instead of being sent message by message.
//
// The archive is built entirely in memory: local file headers, then the central
// directory, then the end-of-central-directory record. Every entry is stored
// (method 0) rather than deflated — the payload is media, which is already
// compressed, so deflating it would cost CPU and save nothing.
// ---------------------------------------------------------------------------

const CRC32_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let value = i;
    for (let bit = 0; bit < 8; bit++) value = value & 1 ? 0xedb88320 ^ (value >>> 1) : value >>> 1;
    table[i] = value >>> 0;
  }
  return table;
})();

function crc32(bytes) {
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.length; i++) {
    crc = CRC32_TABLE[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function dosStamp(date) {
  const stamp = date || new Date();
  const time = (stamp.getHours() << 11) | (stamp.getMinutes() << 5) | (stamp.getSeconds() >> 1);
  const day = ((stamp.getFullYear() - 1980) << 9) | ((stamp.getMonth() + 1) << 5) | stamp.getDate();
  return { time: time & 0xffff, date: day & 0xffff };
}

function buildZip(entries) {
  const parts = [];
  const central = [];
  const encoder = new TextEncoder();
  let offset = 0;

  for (const entry of entries) {
    const nameBytes = encoder.encode(entry.name);
    const data = entry.data instanceof Uint8Array ? entry.data : new Uint8Array(entry.data);
    const crc = crc32(data);
    const size = data.length;
    const stamp = dosStamp(entry.date);

    const local = new Uint8Array(30 + nameBytes.length);
    const localView = new DataView(local.buffer);
    localView.setUint32(0, 0x04034b50, true); // local file header signature
    localView.setUint16(4, 20, true); // version needed
    localView.setUint16(6, 0x0800, true); // UTF-8 names, so Persian filenames survive
    localView.setUint16(8, 0, true); // method: stored
    localView.setUint16(10, stamp.time, true);
    localView.setUint16(12, stamp.date, true);
    localView.setUint32(14, crc, true);
    localView.setUint32(18, size, true); // compressed size
    localView.setUint32(22, size, true); // uncompressed size
    localView.setUint16(26, nameBytes.length, true);
    localView.setUint16(28, 0, true);
    local.set(nameBytes, 30);

    parts.push(local, data);

    const directory = new Uint8Array(46 + nameBytes.length);
    const dirView = new DataView(directory.buffer);
    dirView.setUint32(0, 0x02014b50, true); // central directory signature
    dirView.setUint16(4, 20, true); // version made by
    dirView.setUint16(6, 20, true); // version needed
    dirView.setUint16(8, 0x0800, true);
    dirView.setUint16(10, 0, true);
    dirView.setUint16(12, stamp.time, true);
    dirView.setUint16(14, stamp.date, true);
    dirView.setUint32(16, crc, true);
    dirView.setUint32(20, size, true);
    dirView.setUint32(24, size, true);
    dirView.setUint16(28, nameBytes.length, true);
    dirView.setUint16(30, 0, true); // extra field length
    dirView.setUint16(32, 0, true); // comment length
    dirView.setUint16(34, 0, true); // disk number
    dirView.setUint16(36, 0, true); // internal attributes
    dirView.setUint32(38, 0, true); // external attributes
    dirView.setUint32(42, offset, true); // offset of the local header
    directory.set(nameBytes, 46);
    central.push(directory);

    offset += local.length + size;
  }

  const centralSize = central.reduce((total, chunk) => total + chunk.length, 0);
  const end = new Uint8Array(22);
  const endView = new DataView(end.buffer);
  endView.setUint32(0, 0x06054b50, true); // end of central directory signature
  endView.setUint16(4, 0, true);
  endView.setUint16(6, 0, true);
  endView.setUint16(8, entries.length, true);
  endView.setUint16(10, entries.length, true);
  endView.setUint32(12, centralSize, true);
  endView.setUint32(16, offset, true);
  endView.setUint16(20, 0, true);

  return new Blob([...parts, ...central, end], { type: "application/zip" });
}

async function zipChannels(env) {
  let list = null;
  try {
    const stored = await env.RECIPIENTS.get(ZIP_CHANNELS_KEY, "json");
    if (Array.isArray(stored)) list = stored.map(String);
  } catch (error) {
    console.error("zip channels read failed:", errText(error));
  }
  // Values written by an older version (or from ZIP_CHANNELS) may be URLs or
  // bare usernames, so read them back in one canonical shape. Normalising on
  // read rather than rewriting KV keeps this a pure lookup.
  return tidyZipEntries(list || parseIds(env.ZIP_CHANNELS));
}

async function saveZipChannels(env, entries) {
  await env.RECIPIENTS.put(ZIP_CHANNELS_KEY, JSON.stringify(tidyZipEntries(entries)));
}

// A configured channel may be a numeric id or a username. Ids are stable but
// usernames are easier to type, so both are accepted. Anything that is not a
// plain id is folded to "@name", which means "name", "@name", "t.me/name" and
// "https://t.me/name/42" all end up identical — that is what makes writing the
// same channel four different ways harmless.
function normalizeZipEntry(raw) {
  const value = String(raw || "").trim();
  if (!value) return null;
  if (/^-?\d+$/.test(value)) return value;

  const path = value
    .replace(/^https?:\/\//i, "")
    .replace(/^(www\.)?(t|telegram)\.(me|dog)\//i, "")
    .replace(/^@/, "")
    .replace(/^\/+/, "");
  // A post link ("t.me/name/42") names the channel before the message number.
  const name = path.split(/[/?#]/)[0];
  if (!name) return null;
  if (/^-?\d+$/.test(name)) return name;
  return `@${name}`;
}

function tidyZipEntries(list) {
  const seen = new Set();
  const out = [];
  for (const raw of Array.isArray(list) ? list : []) {
    const value = normalizeZipEntry(raw);
    if (!value) continue;
    const key = value.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(value);
  }
  return out;
}

// Compares two user-supplied channel references without needing a chat object,
// so /zipadd and /zipremove recognise the same channel however it was typed.
function sameZipEntry(a, b) {
  const left = normalizeZipEntry(a);
  const right = normalizeZipEntry(b);
  return left !== null && right !== null && left.toLowerCase() === right.toLowerCase();
}

function zipChannelMatch(list, chat) {
  if (!chat || !Array.isArray(list) || !list.length) return false;
  const username = chat.username ? String(chat.username).replace(/^@/, "").toLowerCase() : null;

  return list.some((raw) => {
    const value = normalizeZipEntry(raw);
    if (!value) return false;
    if (sameId(value, chat.id)) return true;
    return username !== null && value.toLowerCase() === `@${username}`;
  });
}

async function isZipSource(env, chat) {
  return zipChannelMatch(await zipChannels(env), chat);
}

function safeZipName(name, fallback) {
  const base = String(name || fallback || "file")
    .split(/[\\/]/)
    .pop()
    .replace(/[\u0000-\u001f]/g, "")
    .trim();
  return base || fallback || "file";
}

async function blobBytes(blob) {
  return new Uint8Array(await blob.arrayBuffer());
}

function zipDocumentName(message, origin) {
  const source = origin && origin.username ? origin.username : origin && origin.id ? origin.id : "post";
  return `post-${safeZipName(source, "post")}-${message.message_id || Date.now()}.zip`;
}

async function zipEntriesForPost(message, media, blob, env, sender) {
  const entries = [];
  // Plain text, not the HTML-escaped form: an archive is read by a person, so
  // "5 < 10" must stay as typed rather than become "5 &lt; 10".
  const body = composePlainBody(message, env, sender);
  if (body) entries.push({ name: "post.txt", data: new TextEncoder().encode(body) });
  entries.push({ name: safeZipName(media.filename, "file.bin"), data: await blobBytes(blob) });
  return entries;
}

// The same body composeBody() builds, minus the HTML escaping that only exists
// because relayed messages travel with parse_mode HTML.
function composePlainBody(message, env, sender) {
  const content = contentOf(message);
  const parts = [];
  if (env.SHOW_SENDER !== "false" && sender) parts.push(stripHtmlTags(sender));
  const header = forwardHeader(message, env);
  if (header) parts.push(header);
  if (content) parts.push(expandLinks(content.text, content.entities));
  return parts.filter(Boolean).join("\n\n") || null;
}

function stripHtmlTags(value) {
  return String(value).replace(/<[^>]*>/g, "");
}

// Sends one archive per post to every recipient. The first send uploads the
// file; the rest are copies, so the bytes travel once. Returns false when even
// the first recipient could not be served, which lets the caller fall back to
// the normal relay rather than lose the post.
async function relayZip(env, recipients, blob, filename, caption, link) {
  const [primary, ...rest] = recipients;
  let messageId = null;

  try {
    const form = new FormData();
    form.append("chat_id", primary);
    form.append("document", blob, filename);
    if (caption) {
      form.append("caption", clamp(caption, CAPTION_LIMIT));
      form.append("parse_mode", "HTML");
    }
    const sent = await callBale(env, "sendDocument", form);
    messageId = messageIdOf(sent);
    if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, primary, messageId);
  } catch (error) {
    console.error(`zip relay to ${primary} failed:`, errText(error));
    return false;
  }

  for (const chatId of rest) {
    try {
      if (messageId !== null && messageId !== undefined) {
        const copied = await callBale(env, "copyMessage", {
          chat_id: chatId,
          from_chat_id: primary,
          message_id: messageId,
        });
        if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, chatId, messageIdOf(copied));
        continue;
      }
      const form = new FormData();
      form.append("chat_id", chatId);
      form.append("document", blob, filename);
      if (caption) {
        form.append("caption", clamp(caption, CAPTION_LIMIT));
        form.append("parse_mode", "HTML");
      }
      const sent = await callBale(env, "sendDocument", form);
      if (link) await rememberLink(env, "tg2bale", link.fromChatId, link.fromMessageId, chatId, messageIdOf(sent));
    } catch (error) {
      console.error(`zip relay to ${chatId} failed:`, errText(error));
    }
  }

  return true;
}

function zipCaption(origin, postCaption) {
  const title = (origin && origin.title) || "کانال مبدأ";
  const header = `📦 آرشیو پست از ${escapeHtml(title)}`;
  if (!postCaption) return header;
  const room = CAPTION_LIMIT - header.length - 4;
  if (room <= 0) return header;
  const trimmed = postCaption.length > room ? postCaption.slice(0, room - 1) + "…" : postCaption;
  return `${header}\n\n${trimmed}`;
}

// Images and video only, matching what Bale's sendMediaGroup accepts.
function albumZipEntries(files, env, stored) {
  const entries = [];
  const header = stored && stored.forward
    ? renderTemplate(env.FORWARD_HEADER || DEFAULT_FORWARD_HEADER, stored.forward)
    : null;
  if (header) entries.push({ name: "post.txt", data: new TextEncoder().encode(header) });

  files.forEach((file, index) => {
    const prefix = String(index + 1).padStart(2, "0");
    const name = `${prefix}-${safeZipName(file.filename, `file-${index + 1}`)}`;
    entries.push({ name, data: file.bytes });
    if (file.caption) {
      // Raw text, not HTML-escaped: this file is for a human to read.
      const caption = expandLinks(file.caption, file.entities);
      entries.push({ name: `${prefix}-caption.txt`, data: new TextEncoder().encode(caption) });
    }
  });

  return entries;
}

function pickMedia(message) {
  if (message.sticker && message.sticker.file_id) {
    const sticker = message.sticker;

    // Bale rejects video stickers (.webm) from sendSticker with an HTTP 500,
    // but accepts the identical file through sendAnimation, where it plays as
    // an animation. Verified live against the Bale API.
    if (sticker.is_video) {
      return {
        method: "sendAnimation",
        field: "animation",
        fileId: sticker.file_id,
        filename: "sticker.webm",
        fallbacks: [["sendDocument", "document"]],
      };
    }

    if (sticker.is_animated) {
      return {
        method: "sendSticker",
        field: "sticker",
        fileId: sticker.file_id,
        filename: "sticker.tgs",
        fallbacks: [
          ["sendAnimation", "animation"],
          ["sendDocument", "document"],
        ],
      };
    }

    return {
      method: "sendSticker",
      field: "sticker",
      fileId: sticker.file_id,
      filename: "sticker.webp",
      fallbacks: [["sendDocument", "document"]],
    };
  }

  if (message.photo && message.photo.length) {
    return {
      method: "sendPhoto",
      field: "photo",
      fileId: message.photo[message.photo.length - 1].file_id,
      filename: "photo.jpg",
      fallbacks: [],
    };
  }

  const kinds = [
    ["video", "sendVideo", "video", "video.mp4"],
    ["animation", "sendAnimation", "animation", "animation.mp4"],
    ["audio", "sendAudio", "audio", "audio.mp3"],
    ["voice", "sendVoice", "voice", "voice.ogg"],
    ["document", "sendDocument", "document", "file.bin"],
    ["video_note", "sendVideo", "video", "video.mp4"],
  ];

  for (const [key, method, field, fallback] of kinds) {
    const value = message[key];
    if (value && value.file_id) {
      return { method, field, fileId: value.file_id, filename: value.file_name || fallback, fallbacks: [] };
    }
  }

  return null;
}

async function downloadTelegramFile(fileId, env) {
  const response = await fetch(
    `${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/getFile?file_id=${encodeURIComponent(fileId)}`,
  );
  const data = await response.json();
  if (!data.ok) throw new Error(`getFile failed: ${data.description || response.status}`);

  const download = await fetch(`${TG_API}/file/bot${env.TELEGRAM_BOT_TOKEN}/${data.result.file_path}`);
  if (!download.ok) throw new Error(`telegram download failed: ${download.status}`);
  return download.blob();
}

async function sendTelegram(env, payload) {
  const data = await postJson(`${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/sendMessage`, payload);
  if (!data.ok) throw new Error(`telegram sendMessage failed: ${data.description || "unknown"}`);
  return data;
}

async function callBale(env, method, body) {
  const payload = body instanceof FormData ? body : toFormData(body);
  const response = await fetch(`${BALE_API}/bot${env.BALE_BOT_TOKEN}/${method}`, {
    method: "POST",
    body: payload,
  });
  const data = await response.json().catch(() => ({}));
  if (!data.ok) throw new Error(`${method} failed: ${data.description || response.status}`);
  return data;
}

function toFormData(object) {
  const form = new FormData();
  for (const [key, value] of Object.entries(object)) {
    if (value === undefined || value === null) continue;
    form.append(key, typeof value === "object" ? JSON.stringify(value) : String(value));
  }
  return form;
}

function sourceChannelOf(extra) {
  return extra && extra.startsWith("c") ? extra.slice(1) : null;
}

function sourceFromWebhookUrl(hookUrl) {
  if (!hookUrl) return null;
  try {
    return sourceChannelOf(new URL(hookUrl).pathname.split("/")[3]);
  } catch {
    return null;
  }
}

async function setTelegramWebhook(env, base, channelId) {
  const hook = channelId
    ? `${base}/tg/${env.WEBHOOK_SECRET}/c${channelId}`
    : `${base}/tg/${env.WEBHOOK_SECRET}`;

  const payload = { url: hook, allowed_updates: ALLOWED_UPDATES };
  if (env.TELEGRAM_WEBHOOK_SECRET) payload.secret_token = env.TELEGRAM_WEBHOOK_SECRET;

  return postJson(`${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/setWebhook`, payload);
}

async function handleSetup(env, base) {
  const info = await postJson(
    `${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/getWebhookInfo`,
    undefined,
    "GET",
  );
  const kept = sourceFromWebhookUrl(info && info.result && info.result.url);

  await flushBaleUpdates(env);

  const baleHook = `${base}/bale/${env.WEBHOOK_SECRET}`;

  return Response.json({
    telegram: {
      source_channel: env.TG_SOURCE_CHAT_ID || kept || "همه‌ی کانال‌ها",
      result: await setTelegramWebhook(env, base, kept),
    },
    bale: {
      url: baleHook,
      result: await postJson(`${BALE_API}/bot${env.BALE_BOT_TOKEN}/setWebhook`, { url: baleHook }),
    },
  });
}

// Bale's setWebhook has no drop_pending_updates parameter, so old queued
// updates would be delivered in a burst the moment the webhook goes live.
async function flushBaleUpdates(env) {
  try {
    const last = await postJson(
      `${BALE_API}/bot${env.BALE_BOT_TOKEN}/getUpdates?limit=1&offset=-1`,
      undefined,
      "GET",
    );
    const updates = last && last.result;
    if (!Array.isArray(updates) || !updates.length) return;
    const offset = updates[updates.length - 1].update_id + 1;
    await postJson(`${BALE_API}/bot${env.BALE_BOT_TOKEN}/getUpdates?offset=${offset}`, undefined, "GET");
  } catch {
    /* best effort only */
  }
}

async function handleStatus(env, base) {
  const [telegram, bale, telegramHook, baleHook] = await Promise.all([
    getMe(TG_API, env.TELEGRAM_BOT_TOKEN),
    getMe(BALE_API, env.BALE_BOT_TOKEN),
    postJson(`${TG_API}/bot${env.TELEGRAM_BOT_TOKEN}/getWebhookInfo`, undefined, "GET"),
    postJson(`${BALE_API}/bot${env.BALE_BOT_TOKEN}/getWebhookInfo`, undefined, "GET"),
  ]);

  const hookUrl = telegramHook && telegramHook.result && telegramHook.result.url;
  const source = env.TG_SOURCE_CHAT_ID || sourceFromWebhookUrl(hookUrl) || null;

  return Response.json({
    telegram,
    bale,
    telegram_webhook: telegramHook.result,
    bale_webhook: baleHook.result,
    config: {
      source_channel: source || "همه‌ی کانال‌ها",
      recipients: await getRecipients(env),
      telegram_admins: telegramAdmins(env),
      bale_admins: baleAdmins(env),
      forward_header: env.FORWARD_HEADER || DEFAULT_FORWARD_HEADER,
      album_delay_ms: albumDelay(env),
      zip_channels: await zipChannels(env),
      last_album: await lastAlbumRun(env),
    },
  });
}

async function lastAlbumRun(env) {
  try {
    return await env.RECIPIENTS.get("last_album", "json");
  } catch {
    return null;
  }
}

async function getMe(api, token) {
  try {
    const response = await fetch(`${api}/bot${token}/getMe`);
    return (await response.json()).result || null;
  } catch {
    return null;
  }
}

async function postJson(endpoint, payload, method = "POST") {
  try {
    const response = await fetch(endpoint, {
      method,
      headers: payload ? { "content-type": "application/json" } : undefined,
      body: payload ? JSON.stringify(payload) : undefined,
    });
    return await response.json();
  } catch (error) {
    return { ok: false, error: errText(error) };
  }
}

function errText(error) {
  return error && error.message ? error.message : String(error);
}

// The runner queue. One instance holds every parked update, in arrival order.
//
// This must be a Durable Object rather than KV. Cloudflare KV is eventually
// consistent, and list() additionally serves from a cache measured 60s stale —
// so a message the worker had just acknowledged was invisible to the runner's
// very next poll, and drained messages reappeared. A Durable Object is
// single-threaded and strongly consistent: a write is visible to the next read,
// and concurrent webhooks queue behind each other instead of clobbering.
//
// The queue lives in storage, not in a field on `this`. Durable Object memory is
// discarded whenever the instance is evicted, which happens between requests —
// a burst of five concurrent messages was measured losing two of them to
// eviction. Storage writes commit before the response returns, so an update the
// webhook acknowledged is always still there for the runner's next poll.
//
// One storage key per update, rather than one array under a shared key. Even
// inside a Durable Object an await between a read and a write lets a concurrent
// request interleave, so a read-modify-write array would still drop messages.
// A per-update key makes enqueue a single unconditional write with nothing to
// interleave with, and the key's numeric prefix gives arrival order for free.
// Durable Object storage, unlike KV, is strongly consistent, so list() sees a
// write made by the request immediately before it.
const RUNNER_QUEUE_PREFIX = "upd:";

function runnerUpdateKey(updateId) {
  return `${RUNNER_QUEUE_PREFIX}${String(updateId).padStart(16, "0")}`;
}

export class RunnerQueue {
  constructor(state) {
    this.state = state;
  }

  async load() {
    const stored = await this.state.storage.list({ prefix: RUNNER_QUEUE_PREFIX });
    return [...stored.entries()]
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, value]) => value)
      .filter((item) => item && item.message);
  }

  async fetch(request) {
    const url = new URL(request.url);

    try {
      if (url.pathname === "/enqueue") {
        const item = await request.json();
        if (!item || typeof item.update_id === "undefined" || !item.message) {
          return Response.json({ ok: false, error: "bad update" }, { status: 400 });
        }

        // Telegram re-delivers an update the webhook did not ack. Writing the
        // same key twice is naturally idempotent, so a redelivery collapses
        // without needing to read first.
        await this.state.storage.put(runnerUpdateKey(item.update_id), item);

        const stored = await this.state.storage.list({ prefix: RUNNER_QUEUE_PREFIX });
        if (stored.size > RUNNER_QUEUE_MAX) {
          const oldest = [...stored.keys()].sort().slice(0, stored.size - RUNNER_QUEUE_MAX);
          await this.state.storage.delete(oldest);
        }
        return Response.json({ ok: true });
      }

      if (url.pathname === "/list") {
        const updates = await this.load();
        return Response.json({ ok: true, peek: true, count: updates.length, updates });
      }

      if (url.pathname === "/drain") {
        const updates = await this.load();
        const keys = updates.map((item) => runnerUpdateKey(item.update_id));
        if (keys.length) await this.state.storage.delete(keys);
        return Response.json({ ok: true, updates });
      }

      if (url.pathname === "/ack") {
        const body = await request.json().catch(() => null);
        const updateIds = (body && body.update_ids) || [];
        const keys = updateIds.map((id) => runnerUpdateKey(id));
        const removed = keys.length ? await this.state.storage.delete(keys) : 0;
        return Response.json({ ok: true, removed });
      }

      return Response.json({ ok: false, error: "not found" }, { status: 404 });
    } catch (error) {
      return Response.json({ ok: false, error: errText(error) }, { status: 500 });
    }
  }
}

// ---------------------------------------------------------------------------
// MessageQueue: Durable Object for FIFO ring buffer of message links.
// ---------------------------------------------------------------------------
// Replaces the KV-based rememberLink/lookupLink. Holds up to MESSAGE_QUEUE_MAX
// items with atomic enqueue and O(1) lookup via a secondary index.
// ---------------------------------------------------------------------------

const MESSAGE_QUEUE_MAX = 1000;
const MESSAGE_QUEUE_PREFIX = "msg:";
const MESSAGE_QUEUE_INDEX_PREFIX = "idx:";

function messageQueueKey(seq) {
  return `${MESSAGE_QUEUE_PREFIX}${String(seq).padStart(16, "0")}`;
}

function messageIndexKey(direction, fromChatId, fromMessageId, toChatId) {
  return `${MESSAGE_QUEUE_INDEX_PREFIX}${direction}:${fromChatId}:${fromMessageId}:${toChatId}`;
}

export class MessageQueue {
  constructor(state) {
    this.state = state;
  }

  async fetch(request) {
    const url = new URL(request.url);

    try {
      if (url.pathname === "/push") {
        const item = await request.json();
        if (!item || typeof item.direction === "undefined") {
          return Response.json({ ok: false, error: "bad item" }, { status: 400 });
        }

        // Monotonic sequence counter — atomic because DO is single-threaded.
        const seq = (await this.state.storage.get("seq")) || 0;
        const next = seq + 1;
        await this.state.storage.put("seq", next);

        const key = messageQueueKey(next);
        await this.state.storage.put(key, { ...item, seq: next });

        // Secondary index for O(1) lookup of a specific link.
        const idxKey = messageIndexKey(
          item.direction,
          item.fromChatId,
          item.fromMessageId,
          item.toChatId,
        );
        await this.state.storage.put(idxKey, { seq: next, value: item.toMessageId });

        // FIFO eviction: drop oldest when over capacity.
        const stored = await this.state.storage.list({ prefix: MESSAGE_QUEUE_PREFIX });
        if (stored.size > MESSAGE_QUEUE_MAX) {
          const toDelete = [...stored.keys()]
            .sort()
            .slice(0, stored.size - MESSAGE_QUEUE_MAX);
          // Also remove their index entries.
          for (const delKey of toDelete) {
            const val = await this.state.storage.get(delKey);
            if (val && val.direction !== undefined) {
              const delIdx = messageIndexKey(
                val.direction,
                val.fromChatId,
                val.fromMessageId,
                val.toChatId,
              );
              await this.state.storage.delete(delIdx);
            }
          }
          await this.state.storage.delete(toDelete);
        }
        return Response.json({ ok: true });
      }

      if (url.pathname === "/lookup") {
        const { direction, fromChatId, fromMessageId, toChatId } = Object.fromEntries(url.searchParams);
        if (!direction || !fromChatId || !fromMessageId || !toChatId) {
          return Response.json({ ok: false, error: "missing params" }, { status: 400 });
        }
        const idxKey = messageIndexKey(direction, fromChatId, fromMessageId, toChatId);
        const entry = await this.state.storage.get(idxKey);
        if (!entry) return Response.json({ ok: true, found: false });
        return Response.json({ ok: true, found: true, toMessageId: entry.value });
      }

      if (url.pathname === "/list") {
        const stored = await this.state.storage.list({ prefix: MESSAGE_QUEUE_PREFIX });
        const items = [...stored.entries()]
          .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
          .map(([, value]) => value)
          .filter((item) => item && typeof item.direction !== "undefined");
        return Response.json({ ok: true, count: items.length, items });
      }

      if (url.pathname === "/drain") {
        const stored = await this.state.storage.list({ prefix: MESSAGE_QUEUE_PREFIX });
        const items = [...stored.entries()]
          .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
          .map(([, value]) => value)
          .filter((item) => item && typeof item.direction !== "undefined");
        const keys = [...stored.keys()];
        const idxKeys = items.map((item) =>
          messageIndexKey(item.direction, item.fromChatId, item.fromMessageId, item.toChatId),
        );
        if (keys.length) await this.state.storage.delete([...keys, ...idxKeys]);
        return Response.json({ ok: true, items });
      }

      return Response.json({ ok: false, error: "not found" }, { status: 404 });
    } catch (error) {
      return Response.json({ ok: false, error: errText(error) }, { status: 500 });
    }
  }
}

function messageQueue(env) {
  return env.MESSAGE_QUEUE.get(env.MESSAGE_QUEUE.idFromName("messages"));
}

function clamp(value, limit) {
  return value.length > limit ? value.slice(0, limit - 1) + "…" : value;
}