// Pure helpers for turning teleproto dialogs into the channels.json shape the
// Worker phases will consume. No network, no teleproto import: unit-testable
// with stub data.

function toIdString(value) {
  if (value === null || value === undefined) return null;
  const text = String(value).trim();
  return text === "" ? null : text;
}

// A dialog counts as a channel/supergroup when teleproto flags it as a
// channel or its entity is a TL Channel object. Basic groups (Api.Chat),
// users and bots are skipped.
export function mapDialogs(dialogs) {
  const channels = [];
  const seen = new Set();
  let skipped = 0;

  for (const dialog of dialogs || []) {
    const entity = dialog && dialog.entity;
    const isChannelEntity = Boolean(entity) && entity.className === "Channel";
    if (!dialog || (!dialog.isChannel && !isChannelEntity) || !entity) {
      skipped += 1;
      continue;
    }

    const id = toIdString(entity.id);
    if (!id || seen.has(id)) {
      skipped += 1;
      continue;
    }
    seen.add(id);

    channels.push({
      id,
      // Bot API style marked id, handy when comparing with existing lists.
      markedId: `-100${id}`,
      accessHash: toIdString(entity.accessHash),
      title: entity.title || dialog.title || "",
      username: entity.username || null,
      type: entity.megagroup ? "supergroup" : "channel",
    });
  }

  channels.sort((a, b) => a.title.localeCompare(b.title, "fa"));
  return { channels, skipped };
}

// Light sanity check only. The real format is owned by teleproto/GramJS
// StringSession (version prefix "1" plus base64 payload); if a future
// version changes it, the login tool warns instead of throwing the
// freshly created session away.
export function looksLikeSessionString(value) {
  if (typeof value !== "string") return false;
  const text = value.trim();
  return text.length > 100 && text.startsWith("1") && /^[A-Za-z0-9+/=_-]+$/.test(text);
}

export function buildChannelsFile({ account, dcId, channels, generatedAt }) {
  return {
    generatedAt: generatedAt || new Date().toISOString(),
    account: account
      ? { id: toIdString(account.id), username: account.username || null }
      : null,
    dcId: typeof dcId === "number" ? dcId : null,
    count: channels.length,
    channels,
  };
}
