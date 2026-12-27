// One-time local Telegram login for the tg-bale-relay Worker.
//
// Run this on your own computer only. It creates a NEW, separate session
// (it never reads or copies the server bot session), writes it to
// session.txt without printing it, and lists the channels/supergroups the
// account is a member of into channels.json.
//
// The session string is full access to the Telegram account. Never send it
// in chat, never commit it, never share it.

import { existsSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { TelegramClient } from "teleproto";
import { StringSession } from "teleproto/sessions";
import { buildChannelsFile, looksLikeSessionString, mapDialogs } from "./lib/channels.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const sessionPath = path.join(here, "session.txt");
const channelsPath = path.join(here, "channels.json");

// Prompt handling is hand-rolled on purpose: sequential rl.question() calls
// drop lines when input arrives fast (paste/pipe), and toggling raw mode
// around a readline interface closes it. One small input manager instead:
// raw-mode character reading on a real terminal (echo optional, so secrets
// stay hidden), buffered line reading when stdin is piped.
const stdin = process.stdin;
const isTTY = Boolean(stdin.isTTY && typeof stdin.setRawMode === "function");

const lineQueue = [];
const lineWaiters = [];
let stdinEnded = false;
if (!isTTY) {
  let buffer = "";
  stdin.setEncoding("utf8");
  stdin.on("data", (chunk) => {
    buffer += chunk;
    let idx;
    while ((idx = buffer.indexOf("\n")) >= 0) {
      const line = buffer.slice(0, idx).replace(/\r$/, "");
      buffer = buffer.slice(idx + 1);
      const waiter = lineWaiters.shift();
      if (waiter) waiter(line);
      else lineQueue.push(line);
    }
  });
  stdin.on("end", () => {
    stdinEnded = true;
    if (buffer !== "") lineQueue.push(buffer.replace(/\r$/, ""));
    while (lineWaiters.length) lineWaiters.shift()(lineQueue.shift() ?? "");
  });
}

function nextLine() {
  if (lineQueue.length) return Promise.resolve(lineQueue.shift());
  if (stdinEnded) return Promise.resolve("");
  return new Promise((resolve) => lineWaiters.push(resolve));
}

function readRawLine(echo) {
  return new Promise((resolve) => {
    let value = "";
    let escape = 0;
    stdin.setRawMode(true);
    stdin.resume();
    const finish = () => {
      stdin.removeListener("data", onData);
      stdin.setRawMode(false);
      stdin.pause();
      process.stdout.write("\n");
      resolve(value.trim());
    };
    const onData = (chunk) => {
      for (const ch of String(chunk)) {
        if (escape > 0) {
          escape -= 1;
          continue;
        }
        if (ch === "\u001b") {
          escape = 2; // swallow arrow-key style escape sequences
          continue;
        }
        if (ch === "\r" || ch === "\n") {
          finish();
          return;
        }
        if (ch === "\u0003") {
          // Ctrl+C
          stdin.setRawMode(false);
          process.stdout.write("\n");
          process.exit(130);
        }
        if (ch === "\u007f" || ch === "\b") {
          if (value.length) {
            value = value.slice(0, -1);
            if (echo) process.stdout.write("\b \b");
          }
          continue;
        }
        if (ch >= " ") {
          value += ch;
          if (echo) process.stdout.write(ch);
        }
      }
    };
    stdin.on("data", onData);
  });
}

async function ask(question) {
  process.stdout.write(question);
  return isTTY ? readRawLine(true) : (await nextLine()).trim();
}

async function askHidden(question) {
  process.stdout.write(question);
  return isTTY ? readRawLine(false) : (await nextLine()).trim();
}

async function askApiCredentials() {
  let apiId = Number(process.env.TG_API_ID || "");
  if (!Number.isInteger(apiId) || apiId <= 0) {
    apiId = Number(await ask("api_id را وارد کن (از my.telegram.org): "));
  }
  if (!Number.isInteger(apiId) || apiId <= 0) {
    throw new Error("api_id معتبر نیست؛ باید یک عدد صحیح باشد.");
  }

  let apiHash = (process.env.TG_API_HASH || "").trim();
  if (!apiHash) {
    apiHash = await askHidden("api_hash را وارد کن (هنگام تایپ دیده نمی‌شود): ");
  }
  if (!/^[0-9a-fA-F]{32}$/.test(apiHash)) {
    throw new Error("api_hash معتبر نیست؛ باید ۳۲ کاراکتر هگز باشد.");
  }
  return { apiId, apiHash };
}

async function main() {
  console.log("ابزار لاگین محلی tg-bale-relay");
  console.log("این ابزار روی کامپیوتر خودت اجرا می‌شود و یک سشن جدا و تازه می‌سازد.");
  console.log("سشن یعنی دسترسی کامل به اکانت؛ آن را در چت نفرست و جایی آپلود نکن.\n");

  if (existsSync(sessionPath)) {
    const answer = await ask(
      "فایل session.txt از قبل هست. بازنویسی شود و سشن قبلی از بین برود؟ (yes/no): ",
    );
    if (answer.toLowerCase() !== "yes") {
      console.log("لغو شد؛ سشن قبلی دست نخورده ماند.");
      return;
    }
  }

  const { apiId, apiHash } = await askApiCredentials();

  // Empty StringSession on purpose: always a brand-new authorization,
  // never the server bot's session.
  const client = new TelegramClient(new StringSession(""), apiId, apiHash, {
    connectionRetries: 5,
  });

  let errorCount = 0;
  try {
    await client.start({
      phoneNumber: () => ask("شماره موبایل با کد کشور (مثل +98912...): "),
      phoneCode: async (_isCodeViaApp, info) => {
        const via = info && info.type ? ` (روش ارسال: ${info.type})` : "";
        if (info && info.type === "app") {
          console.log("کد داخل خود تلگرام روی دستگاه دیگرت آمده، نه پیامک.");
        }
        return ask(`کد ورود را وارد کن${via}: `);
      },
      password: (hint) =>
        askHidden(
          `رمز دومرحله‌ای را وارد کن${hint ? ` (راهنما: ${hint})` : ""} (دیده نمی‌شود): `,
        ),
      emailAddress: () => ask("ایمیل ورود را وارد کن: "),
      emailVerification: () => ask("کد تأیید ایمیل را وارد کن: "),
      onError: async (err) => {
        errorCount += 1;
        console.error(`خطا: ${(err && err.message) || err}`);
        // Returning true cancels the flow; allow a few retries first.
        return errorCount >= 3;
      },
    });

    const me = await client.getMe();
    console.log(
      `\nلاگین موفق بود. اکانت: ${me.username ? "@" + me.username : me.id.toString()}`,
    );

    const sessionString = client.session.save();
    if (!looksLikeSessionString(sessionString)) {
      console.warn(
        "هشدار: قالب سشن با قالب شناخته‌شده فرق دارد؛ فایل ذخیره می‌شود ولی قبل از استفاده در ورکر باید بررسی شود.",
      );
    }
    // No trailing newline: the file is meant to be piped into
    // `wrangler secret put` later, and a stray newline would join the secret.
    await writeFile(sessionPath, sessionString, { encoding: "utf8", mode: 0o600 });
    console.log(`سشن در ${sessionPath} ذخیره شد و روی صفحه چاپ نشد.`);

    console.log("در حال گرفتن فهرست کانال‌ها و سوپرگروه‌ها...");
    const dialogs = [];
    for await (const dialog of client.iterDialogs({})) dialogs.push(dialog);
    const { channels, skipped } = mapDialogs(dialogs);
    const dcId =
      client.session && typeof client.session.dcId === "number"
        ? client.session.dcId
        : null;
    const file = buildChannelsFile({ account: me, dcId, channels });
    await writeFile(channelsPath, JSON.stringify(file, null, 2) + "\n", "utf8");
    console.log(
      `${channels.length} کانال/سوپرگروه در ${channelsPath} ذخیره شد (${skipped} گفت‌وگوی دیگر رد شد).`,
    );
    if (dcId !== null) console.log(`دیتاسنتر اکانت: DC${dcId}`);

    console.log("\nقدم بعدی را فعلاً انجام نده؛ اول تأیید فاز ۲ لازم است.");
    console.log(
      "وقتی تأیید شد، سشن مستقیم از فایل به Secret ورکر می‌رود، بدون اینکه در چت فرستاده شود. دستور دقیقش در README همین پوشه هست.",
    );
  } finally {
    await client.disconnect().catch(() => {});
  }
}

main().catch((err) => {
  console.error(`\nانجام نشد: ${(err && err.message) || err}`);
  console.error("اگر کد یا رمز اشتباه بود، دوباره اجرا کن؛ سشن ناقصی ذخیره نشده است.");
  process.exitCode = 1;
});
