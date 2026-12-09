/**
 * ============================================================================
 * AUTOMATED TELEGRAM MEDIA FOLDER BOT — CLOUDFLARE WORKERS (ESM + D1)
 * ============================================================================
 *
 * WHY JAVASCRIPT (ESM) + CLOUDFLARE D1?
 * - Zero build step & zero npm dependencies: runs natively on V8 isolates.
 * - Cloudflare D1 (SQLite): atomic writes handle rapid multi-photo albums
 *   without KV race conditions, enables paginated folder listings, accurate
 *   analytics, customizable templates, and reliable Cron-based auto-deletion.
 * - Telegram Batch APIs (`copyMessages` / `deleteMessages`): sends or deletes
 *   up to 100 media items per API call, minimizing Worker subrequests.
 *
 * ============================================================================
 * DEPLOYMENT GUIDE (wrangler.toml & CLI)
 * ============================================================================
 *
 * 1. Create a D1 database:
 *      wrangler d1 create telegram_media_bot_db
 *
 * 2. Create `wrangler.toml` in your project folder:
 *
 *      name = "telegram-media-folder-bot"
 *      main = "worker.js"
 *      compatibility_date = "2026-01-01"
 *
 *      [[d1_databases]]
 *      binding = "DB"
 *      database_name = "telegram_media_bot_db"
 *      database_id = "<PASTE_YOUR_D1_DATABASE_ID_HERE>"
 *
 *      [triggers]
 *      # Runs every minute to delete expired media messages & advance broadcasts
 *      crons = ["* * * * *"]
 *
 *      [vars]
 *      # Comma-separated numeric Telegram user IDs of bot admins
 *      ADMIN_IDS = "123456789"
 *      # Private channel or supergroup ID where the bot is an Admin
 *      # (Must have permission to post & delete messages; starts with -100...)
 *      STORAGE_CHANNEL_ID = "-1001234567890"
 *      # Optional: Bot username without @ (auto-detected via getMe if omitted)
 *      BOT_USERNAME = ""
 *
 * 3. Set secrets securely:
 *      wrangler secret put BOT_TOKEN
 *      wrangler secret put WEBHOOK_SECRET
 *    (WEBHOOK_SECRET can be any random alphanumeric string, e.g. 32 chars)
 *
 * 4. Deploy the Worker:
 *      wrangler deploy
 *
 * 5. Initialize DB tables & register the Telegram webhook once by visiting:
 *      https://<your-worker>.workers.dev/setup?secret=<YOUR_WEBHOOK_SECRET>
 *
 * ============================================================================
 */

// ============================================================================
// CONSTANTS & DEFAULT CONFIGURATIONS
// ============================================================================

const EXPIRE_MINUTES = 30;
const EXPIRE_MS = EXPIRE_MINUTES * 60 * 1000;
const PAGE_SIZE = 6;
const BROADCAST_BATCH_SIZE = 25; // Safe per-run batch size for Workers + Telegram flood limits
const TELEGRAM_BATCH_LIMIT = 100; // Telegram copyMessages / deleteMessages max items per call

// Isolate-level caches to avoid redundant DB/API work on warm invocations
let schemaInitialized = false;
let cachedBotUsername = null;

/**
 * Editable system message definitions.
 * Admins can customize both the HTML text and attach/remove a banner photo.
 */
const DEFAULT_MESSAGES = {
  welcome: {
    label: "Welcome Message (/start)",
    placeholders: "{first_name}, {bot_name}",
    text:
      "👋 Welcome, <b>{first_name}</b>!\n\n" +
      "I help you bundle photos, videos, and files into shareable <b>Media Folders</b> with optional 30-minute auto-delete protection.\n\n" +
      "Choose an option below to get started:",
  },
  expire_warning: {
    label: "30-Min Auto-Delete Warning",
    placeholders: "{count}, {minutes}, {folder_title}",
    text:
      "⏳ <b>Auto-Delete Warning</b>\n\n" +
      "You received <b>{count}</b> file(s) from <b>{folder_title}</b>.\n" +
      "These messages will be automatically deleted in <b>{minutes} minutes</b>.\n\n" +
      "💡 <i>Please save or forward them somewhere safe now! You can still reopen the link later if needed.</i>",
  },
  upload_prompt: {
    label: "Upload Instructions",
    placeholders: "{first_name}",
    text:
      "📤 <b>Create a New Media Folder</b>\n\n" +
      "Send or forward one or more media files here (photos, videos, documents, audio, GIFs, or albums).\n\n" +
      "Configure your folder name & 30-minute auto-delete below, then tap <b>✅ Finish & Generate Link</b>.",
  },
  folder_delivered: {
    label: "Delivery Notice (No Expire)",
    placeholders: "{count}, {folder_title}",
    text: "✅ Delivered <b>{count}</b> file(s) from <b>{folder_title}</b>.",
  },
  folder_not_found: {
    label: "Folder Not Found",
    placeholders: "{first_name}",
    text:
      "❌ <b>Folder Not Found</b>\n\n" +
      "Sorry {first_name}, this link is invalid or the folder has been deleted.",
  },
};

// ============================================================================
// DATABASE INITIALIZATION & SCHEMA (CLOUDFLARE D1)
// ============================================================================

/**
 * Ensures all required SQLite tables and indexes exist.
 * Runs once per Worker isolate or explicitly during `/setup`.
 */
async function ensureSchema(db, force = false) {
  if (schemaInitialized && !force) return;

  const statements = [
    `CREATE TABLE IF NOT EXISTS users (
      user_id INTEGER PRIMARY KEY,
      username TEXT,
      first_name TEXT,
      joined_at INTEGER NOT NULL,
      last_active_at INTEGER NOT NULL,
      is_blocked INTEGER NOT NULL DEFAULT 0
    )`,
    `CREATE TABLE IF NOT EXISTS folders (
      code TEXT PRIMARY KEY,
      owner_id INTEGER NOT NULL,
      title TEXT NOT NULL,
      expire_enabled INTEGER NOT NULL DEFAULT 0,
      is_draft INTEGER NOT NULL DEFAULT 1,
      views INTEGER NOT NULL DEFAULT 0,
      created_at INTEGER NOT NULL
    )`,
    `CREATE TABLE IF NOT EXISTS folder_media (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      folder_code TEXT NOT NULL,
      channel_msg_id INTEGER NOT NULL,
      media_type TEXT NOT NULL,
      created_at INTEGER NOT NULL
    )`,
    `CREATE TABLE IF NOT EXISTS user_states (
      user_id INTEGER PRIMARY KEY,
      mode TEXT NOT NULL,
      target_key TEXT,
      data_json TEXT,
      updated_at INTEGER NOT NULL
    )`,
    `CREATE TABLE IF NOT EXISTS custom_messages (
      msg_key TEXT PRIMARY KEY,
      text TEXT,
      photo_file_id TEXT,
      updated_at INTEGER NOT NULL
    )`,
    `CREATE TABLE IF NOT EXISTS pending_deletions (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      chat_id INTEGER NOT NULL,
      message_ids_json TEXT NOT NULL,
      delete_at INTEGER NOT NULL
    )`,
    `CREATE TABLE IF NOT EXISTS broadcast_jobs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      source_chat_id INTEGER NOT NULL,
      source_msg_id INTEGER NOT NULL,
      admin_chat_id INTEGER NOT NULL,
      total_users INTEGER NOT NULL,
      last_user_id INTEGER NOT NULL DEFAULT 0,
      sent_count INTEGER NOT NULL DEFAULT 0,
      failed_count INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL DEFAULT 'running',
      created_at INTEGER NOT NULL
    )`,
    `CREATE INDEX IF NOT EXISTS idx_folders_owner ON folders(owner_id, is_draft, created_at DESC)`,
    `CREATE INDEX IF NOT EXISTS idx_folder_media_code ON folder_media(folder_code, id ASC)`,
    `CREATE INDEX IF NOT EXISTS idx_pending_deletions_due ON pending_deletions(delete_at ASC)`,
  ];

  await db.batch(statements.map((sql) => db.prepare(sql)));
  schemaInitialized = true;
}

// ============================================================================
// UTILITY HELPERS
// ============================================================================

/**
 * Escapes HTML special characters for safe Telegram HTML parse_mode rendering.
 */
function escapeHtml(str) {
  if (str === null || str === undefined) return "";
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

/**
 * Replaces `{key}` placeholders in a template string with HTML-escaped values.
 */
function renderTemplate(template, vars = {}) {
  return String(template).replace(/\{([a-zA-Z0-9_]+)\}/g, (_, key) => {
    if (Object.prototype.hasOwnProperty.call(vars, key)) {
      return escapeHtml(vars[key]);
    }
    return `{${key}}`;
  });
}

/**
 * Generates a cryptographically strong, URL-safe 10-character folder code.
 */
function generateFolderCode(length = 10) {
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
  const bytes = new Uint8Array(length);
  crypto.getRandomValues(bytes);
  let out = "";
  for (let i = 0; i < length; i++) {
    out += alphabet[bytes[i] % alphabet.length];
  }
  return out;
}

/**
 * Parses comma-separated ADMIN_IDS env variable into a Set of numeric IDs.
 */
function getAdminIds(env) {
  const raw = env.ADMIN_IDS || "";
  const ids = new Set();
  for (const part of String(raw).split(",")) {
    const trimmed = part.trim();
    if (trimmed && /^-?\d+$/.test(trimmed)) {
      ids.add(Number(trimmed));
    }
  }
  return ids;
}

/**
 * Checks whether a Telegram user ID is configured as a bot administrator.
 */
function isAdmin(userId, env) {
  return getAdminIds(env).has(Number(userId));
}

/**
 * Resolves the bot's username from env or Telegram `getMe` (cached per isolate).
 */
async function getBotUsername(env) {
  if (env.BOT_USERNAME && env.BOT_USERNAME.trim()) {
    return env.BOT_USERNAME.trim().replace(/^@/, "");
  }
  if (cachedBotUsername) return cachedBotUsername;
  const res = await tgApi(env.BOT_TOKEN, "getMe", {});
  if (res.ok && res.result?.username) {
    cachedBotUsername = res.result.username;
    return cachedBotUsername;
  }
  return "YourBot";
}

/**
 * Builds the shareable Telegram deep link for a folder.
 */
async function buildFolderLink(env, folderCode) {
  const username = await getBotUsername(env);
  return `https://t.me/${username}?start=f_${folderCode}`;
}

/**
 * Detects whether a Telegram message contains supported media and returns its type.
 */
function detectMediaType(message) {
  if (!message) return null;
  if (message.photo) return "photo";
  if (message.video) return "video";
  if (message.document) return "document";
  if (message.audio) return "audio";
  if (message.voice) return "voice";
  if (message.animation) return "animation";
  if (message.video_note) return "video_note";
  if (message.sticker) return "sticker";
  return null;
}

/**
 * Formats a Unix millisecond timestamp as a short readable UTC date.
 */
function formatDate(ts) {
  try {
    return new Date(ts).toISOString().replace("T", " ").slice(0, 16) + " UTC";
  } catch {
    return "Unknown";
  }
}

/**
 * Splits an array into fixed-size chunks.
 */
function chunkArray(arr, size) {
  const chunks = [];
  for (let i = 0; i < arr.length; i += size) {
    chunks.push(arr.slice(i, i + size));
  }
  return chunks;
}

/**
 * Safely parses JSON with a fallback value.
 */
function safeJsonParse(str, fallback = {}) {
  try {
    return str ? JSON.parse(str) : fallback;
  } catch {
    return fallback;
  }
}

// ============================================================================
// TELEGRAM BOT API CLIENT
// ============================================================================

/**
 * Calls any Telegram Bot API method over HTTPS fetch.
 */
async function tgApi(token, method, payload = {}) {
  const url = `https://api.telegram.org/bot${token}/${method}`;
  try {
    const response = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await response.json();
    if (!data.ok) {
      console.error(`[TG API Error] ${method}:`, data.description || data);
    }
    return data;
  } catch (err) {
    console.error(`[TG Network Error] ${method}:`, err);
    return { ok: false, description: String(err) };
  }
}

/**
 * Sends a text message with automatic fallback to plain text if custom HTML is malformed.
 */
async function sendMessage(token, chatId, text, extra = {}) {
  const payload = {
    chat_id: chatId,
    text,
    parse_mode: "HTML",
    disable_web_page_preview: true,
    ...extra,
  };
  const res = await tgApi(token, "sendMessage", payload);
  if (!res.ok && res.description && res.description.includes("can't parse entities")) {
    const plainPayload = { ...payload };
    delete plainPayload.parse_mode;
    return tgApi(token, "sendMessage", plainPayload);
  }
  return res;
}

/**
 * Sends a photo with caption and automatic fallback if custom HTML is malformed.
 */
async function sendPhoto(token, chatId, photoFileId, caption, extra = {}) {
  const safeCaption = caption && caption.length > 1024 ? caption.slice(0, 1020) + "..." : caption;
  const payload = {
    chat_id: chatId,
    photo: photoFileId,
    caption: safeCaption,
    parse_mode: "HTML",
    ...extra,
  };
  const res = await tgApi(token, "sendPhoto", payload);
  if (!res.ok && res.description && res.description.includes("can't parse entities")) {
    const plainPayload = { ...payload };
    delete plainPayload.parse_mode;
    return tgApi(token, "sendPhoto", plainPayload);
  }
  return res;
}

/**
 * Smart screen renderer for inline navigation.
 * Edits the existing message if it's a text message; if the previous message
 * was a photo (e.g., customized welcome banner) or editing fails, sends a fresh message.
 */
async function renderScreen(token, chatId, message, text, replyMarkup = null, forceNew = false) {
  const extra = replyMarkup ? { reply_markup: replyMarkup } : {};

  if (!forceNew && message && message.message_id && !message.photo) {
    const res = await tgApi(token, "editMessageText", {
      chat_id: chatId,
      message_id: message.message_id,
      text,
      parse_mode: "HTML",
      disable_web_page_preview: true,
      ...extra,
    });
    if (res.ok) return res;
    // Ignore harmless "message is not modified" error
    if (res.description && res.description.includes("message is not modified")) {
      return res;
    }
  }

  // If previous message was a photo screen, delete it cleanly before sending new text menu
  if (!forceNew && message && message.message_id && message.photo) {
    await tgApi(token, "deleteMessage", {
      chat_id: chatId,
      message_id: message.message_id,
    });
  }

  return sendMessage(token, chatId, text, extra);
}

/**
 * Answers a callback query to dismiss Telegram's loading indicator.
 */
async function answerCallback(token, callbackQueryId, text = "", showAlert = false) {
  return tgApi(token, "answerCallbackQuery", {
    callback_query_id: callbackQueryId,
    text,
    show_alert: showAlert,
  });
}

/**
 * Copies a single message between chats.
 */
async function copyMessage(token, toChatId, fromChatId, messageId, extra = {}) {
  return tgApi(token, "copyMessage", {
    chat_id: toChatId,
    from_chat_id: fromChatId,
    message_id: messageId,
    ...extra,
  });
}

/**
 * Deletes a list of messages in a chat using Telegram's batch `deleteMessages` API.
 * Falls back to individual `deleteMessage` calls if batch deletion partially fails.
 */
async function deleteMessagesBatch(token, chatId, messageIds) {
  if (!Array.isArray(messageIds) || messageIds.length === 0) return;
  const chunks = chunkArray(messageIds, TELEGRAM_BATCH_LIMIT);
  for (const chunk of chunks) {
    const res = await tgApi(token, "deleteMessages", {
      chat_id: chatId,
      message_ids: chunk,
    });
    if (!res.ok) {
      // Fallback for older messages or partially deleted batches
      for (const msgId of chunk) {
        await tgApi(token, "deleteMessage", { chat_id: chatId, message_id: msgId });
      }
    }
  }
}

// ============================================================================
// DATABASE ACCESS HELPERS (USERS, STATES, MESSAGES, FOLDERS)
// ============================================================================

/**
 * Registers a new user or updates their last activity timestamp.
 */
async function upsertUser(db, from) {
  if (!from || !from.id) return;
  const now = Date.now();
  await db
    .prepare(
      `INSERT INTO users (user_id, username, first_name, joined_at, last_active_at, is_blocked)
       VALUES (?, ?, ?, ?, ?, 0)
       ON CONFLICT(user_id) DO UPDATE SET
         username = excluded.username,
         first_name = excluded.first_name,
         last_active_at = excluded.last_active_at,
         is_blocked = 0`
    )
    .bind(from.id, from.username || null, from.first_name || "User", now, now)
    .run();
}

async function getUserState(db, userId) {
  const row = await db
    .prepare(`SELECT mode, target_key, data_json FROM user_states WHERE user_id = ?`)
    .bind(userId)
    .first();
  if (!row) return null;
  return {
    mode: row.mode,
    targetKey: row.target_key,
    data: safeJsonParse(row.data_json, {}),
  };
}

async function setUserState(db, userId, mode, targetKey = null, data = {}) {
  await db
    .prepare(
      `INSERT INTO user_states (user_id, mode, target_key, data_json, updated_at)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(user_id) DO UPDATE SET
         mode = excluded.mode,
         target_key = excluded.target_key,
         data_json = excluded.data_json,
         updated_at = excluded.updated_at`
    )
    .bind(userId, mode, targetKey, JSON.stringify(data), Date.now())
    .run();
}

async function clearUserState(db, userId) {
  await db.prepare(`DELETE FROM user_states WHERE user_id = ?`).bind(userId).run();
}

/**
 * Fetches a customizable message template (text + optional photo_file_id).
 */
async function getCustomMessage(db, key) {
  const def = DEFAULT_MESSAGES[key];
  if (!def) return { text: "", photoFileId: null, isCustom: false };

  const row = await db
    .prepare(`SELECT text, photo_file_id FROM custom_messages WHERE msg_key = ?`)
    .bind(key)
    .first();

  return {
    label: def.label,
    placeholders: def.placeholders,
    text: row && row.text ? row.text : def.text,
    photoFileId: row && row.photo_file_id ? row.photo_file_id : null,
    isCustomText: Boolean(row && row.text),
    hasPhoto: Boolean(row && row.photo_file_id),
  };
}

/**
 * Sends a customizable message (as a photo+caption if image is attached, else text).
 */
async function sendCustomMessage(env, chatId, key, vars = {}, replyMarkup = null) {
  const tpl = await getCustomMessage(env.DB, key);
  const renderedText = renderTemplate(tpl.text, vars);
  const extra = replyMarkup ? { reply_markup: replyMarkup } : {};

  if (tpl.photoFileId) {
    return sendPhoto(env.BOT_TOKEN, chatId, tpl.photoFileId, renderedText, extra);
  }
  return sendMessage(env.BOT_TOKEN, chatId, renderedText, extra);
}

/**
 * Retrieves folder metadata along with its media item count.
 */
async function getFolderWithCount(db, code) {
  return db
    .prepare(
      `SELECT f.*,
              (SELECT COUNT(*) FROM folder_media fm WHERE fm.folder_code = f.code) AS media_count
       FROM folders f
       WHERE f.code = ?`
    )
    .bind(code)
    .first();
}

/**
 * Deletes a folder from the database and attempts to clean up its stored channel messages.
 */
async function deleteFolderCompletely(env, folderCode) {
  const mediaRows = await env.DB.prepare(
    `SELECT channel_msg_id FROM folder_media WHERE folder_code = ?`
  )
    .bind(folderCode)
    .all();

  const channelMsgIds = (mediaRows.results || []).map((r) => r.channel_msg_id);

  await env.DB.batch([
    env.DB.prepare(`DELETE FROM folder_media WHERE folder_code = ?`).bind(folderCode),
    env.DB.prepare(`DELETE FROM folders WHERE code = ?`).bind(folderCode),
  ]);

  // Best-effort cleanup of stored files in the storage channel
  if (env.STORAGE_CHANNEL_ID && channelMsgIds.length > 0) {
    await deleteMessagesBatch(env.BOT_TOKEN, env.STORAGE_CHANNEL_ID, channelMsgIds);
  }
}

// ============================================================================
// CORE FEATURE: FOLDER DELIVERY & 30-MINUTE AUTO-DELETE SCHEDULER
// ============================================================================

/**
 * Sends all media items in a folder to a target chat.
 * Uses Telegram's batch `copyMessages` (100/call) with resilient per-item fallback.
 * If `scheduleExpire` is true (ordinary user + expiring folder), sends the
 * customizable 30-min warning and queues all sent message IDs for auto-deletion.
 */
async function deliverFolderMedia(env, chatId, folder, { isPreview = false } = {}) {
  const mediaRes = await env.DB.prepare(
    `SELECT channel_msg_id FROM folder_media WHERE folder_code = ? ORDER BY id ASC`
  )
    .bind(folder.code)
    .all();

  const mediaIds = (mediaRes.results || []).map((r) => r.channel_msg_id);

  if (mediaIds.length === 0) {
    await sendMessage(env.BOT_TOKEN, chatId, "📭 This folder currently has no media files.");
    return;
  }

  const deliveredMsgIds = [];
  const chunks = chunkArray(mediaIds, TELEGRAM_BATCH_LIMIT);

  for (const chunk of chunks) {
    const batchRes = await tgApi(env.BOT_TOKEN, "copyMessages", {
      chat_id: chatId,
      from_chat_id: env.STORAGE_CHANNEL_ID,
      message_ids: chunk,
    });

    if (batchRes.ok && Array.isArray(batchRes.result)) {
      for (const item of batchRes.result) {
        if (item && item.message_id) deliveredMsgIds.push(item.message_id);
      }
    } else {
      // Fallback: copy individually so a single deleted storage message doesn't fail the batch
      for (const msgId of chunk) {
        const singleRes = await copyMessage(
          env.BOT_TOKEN,
          chatId,
          env.STORAGE_CHANNEL_ID,
          msgId
        );
        if (singleRes.ok && singleRes.result?.message_id) {
          deliveredMsgIds.push(singleRes.result.message_id);
        }
      }
    }
  }

  if (deliveredMsgIds.length === 0) {
    await sendMessage(
      env.BOT_TOKEN,
      chatId,
      "⚠️ Unable to retrieve media from storage channel. Please contact the bot admin."
    );
    return;
  }

  // Preview mode (from Owner/Admin control panel) sends a convenience return button
  if (isPreview) {
    await sendMessage(
      env.BOT_TOKEN,
      chatId,
      `👁 <b>Preview Complete</b> — Sent <b>${deliveredMsgIds.length}</b> file(s) from <b>${escapeHtml(folder.title)}</b>.`,
      {
        reply_markup: {
          inline_keyboard: [
            [{ text: "⚙️ Back to Folder Panel", callback_data: `f:v:${folder.code}` }],
          ],
        },
      }
    );
    return;
  }

  // Ordinary recipient delivery: handle 30-minute auto-delete if enabled on folder
  if (folder.expire_enabled === 1) {
    const warnRes = await sendCustomMessage(env, chatId, "expire_warning", {
      count: deliveredMsgIds.length,
      minutes: EXPIRE_MINUTES,
      folder_title: folder.title,
    });
    if (warnRes.ok && warnRes.result?.message_id) {
      deliveredMsgIds.push(warnRes.result.message_id);
    }

    // Queue all delivered media + the warning message for automatic deletion in 30 minutes
    const deleteAt = Date.now() + EXPIRE_MS;
    await env.DB.prepare(
      `INSERT INTO pending_deletions (chat_id, message_ids_json, delete_at) VALUES (?, ?, ?)`
    )
      .bind(chatId, JSON.stringify(deliveredMsgIds), deleteAt)
      .run();
  } else {
    await sendCustomMessage(env, chatId, "folder_delivered", {
      count: deliveredMsgIds.length,
      folder_title: folder.title,
    });
  }
}

/**
 * Cron Job Processor: Deletes delivered messages whose 30-minute timer has expired.
 * Note: The folder itself remains intact in storage so clicking the link again works.
 */
async function processPendingDeletions(env) {
  const now = Date.now();
  const dueRows = await env.DB.prepare(
    `SELECT id, chat_id, message_ids_json
     FROM pending_deletions
     WHERE delete_at <= ?
     ORDER BY delete_at ASC
     LIMIT 20`
  )
    .bind(now)
    .all();

  const rows = dueRows.results || [];
  for (const row of rows) {
    const msgIds = safeJsonParse(row.message_ids_json, []);
    try {
      await deleteMessagesBatch(env.BOT_TOKEN, row.chat_id, msgIds);
    } catch (err) {
      console.error(`[AutoDelete Error] row ${row.id}:`, err);
    }
    // Always remove processed row so it does not loop indefinitely
    await env.DB.prepare(`DELETE FROM pending_deletions WHERE id = ?`).bind(row.id).run();
  }
}

// ============================================================================
// UI SCREENS: HOME MENU, MY FOLDERS, FOLDER CONTROL PANEL
// ============================================================================

/**
 * Builds the main start menu inline keyboard tailored to user role.
 */
function buildHomeKeyboard(userId, env) {
  const rows = [
    [{ text: "➕ Upload New Folder", callback_data: "m:new" }],
    [{ text: "📂 My Folders", callback_data: "m:mine:0" }],
  ];
  if (isAdmin(userId, env)) {
    rows.push([{ text: "🛡 Admin Control Panel", callback_data: "m:admin" }]);
  }
  return { inline_keyboard: rows };
}

/**
 * Shows the customizable Welcome Screen with the main inline menu.
 */
async function showHomeMenu(env, chatId, from, existingMessage = null) {
  const botName = await getBotUsername(env);
  const keyboard = buildHomeKeyboard(from.id, env);

  // If navigated via callback from another screen, delete previous message cleanly
  // so a photo-enabled welcome message renders properly.
  if (existingMessage && existingMessage.message_id) {
    await tgApi(env.BOT_TOKEN, "deleteMessage", {
      chat_id: chatId,
      message_id: existingMessage.message_id,
    });
  }

  await sendCustomMessage(
    env,
    chatId,
    "welcome",
    {
      first_name: from.first_name || "Friend",
      bot_name: `@${botName}`,
    },
    keyboard
  );
}

/**
 * Displays a paginated list of folders uploaded by the current user.
 */
async function showUserFolders(env, chatId, userId, page = 0, existingMessage = null) {
  const safePage = Math.max(0, Number(page) || 0);
  const offset = safePage * PAGE_SIZE;

  const countRow = await env.DB.prepare(
    `SELECT COUNT(*) AS total FROM folders WHERE owner_id = ? AND is_draft = 0`
  )
    .bind(userId)
    .first();
  const total = countRow ? countRow.total : 0;

  const listRes = await env.DB.prepare(
    `SELECT f.code, f.title, f.expire_enabled, f.views,
            (SELECT COUNT(*) FROM folder_media fm WHERE fm.folder_code = f.code) AS media_count
     FROM folders f
     WHERE f.owner_id = ? AND f.is_draft = 0
     ORDER BY f.created_at DESC
     LIMIT ? OFFSET ?`
  )
    .bind(userId, PAGE_SIZE, offset)
    .all();

  const folders = listRes.results || [];
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));

  const keyboard = [];

  for (const f of folders) {
    const badge = f.expire_enabled ? "⏳" : "📁";
    const shortTitle = f.title.length > 26 ? f.title.slice(0, 25) + "…" : f.title;
    keyboard.push([
      {
        text: `${badge} ${shortTitle} (${f.media_count} files · ${f.views}👁)`,
        callback_data: `f:v:${f.code}`,
      },
    ]);
  }

  // Pagination controls
  if (totalPages > 1) {
    const navRow = [];
    if (safePage > 0) {
      navRow.push({ text: "⬅️ Prev", callback_data: `m:mine:${safePage - 1}` });
    }
    navRow.push({ text: `${safePage + 1}/${totalPages}`, callback_data: "noop" });
    if (safePage + 1 < totalPages) {
      navRow.push({ text: "Next ➡️", callback_data: `m:mine:${safePage + 1}` });
    }
    keyboard.push(navRow);
  }

  keyboard.push([
    { text: "➕ Upload New Folder", callback_data: "m:new" },
    { text: "🏠 Home", callback_data: "m:home" },
  ]);

  const text =
    total === 0
      ? "📂 <b>My Folders</b>\n\nYou haven't uploaded any folders yet. Tap <b>➕ Upload New Folder</b> to create your first shareable link!"
      : `📂 <b>My Folders</b> (Total: <b>${total}</b>)\n\nSelect a folder below to open its Control Panel:\n<i>⏳ = 30-min Auto-Delete enabled</i>`;

  await renderScreen(env.BOT_TOKEN, chatId, existingMessage, text, {
    inline_keyboard: keyboard,
  });
}

/**
 * Displays the Folder Control Panel for the uploader or bot admin.
 */
async function showFolderControlPanel(
  env,
  chatId,
  userId,
  folderCode,
  existingMessage = null,
  forceNew = false
) {
  const folder = await getFolderWithCount(env.DB, folderCode);
  if (!folder || folder.is_draft === 1) {
    await renderScreen(
      env.BOT_TOKEN,
      chatId,
      existingMessage,
      "❌ This folder no longer exists.",
      { inline_keyboard: [[{ text: "📂 My Folders", callback_data: "m:mine:0" }]] },
      forceNew
    );
    return;
  }

  const userIsAdmin = isAdmin(userId, env);
  if (!userIsAdmin && folder.owner_id !== userId) {
    await sendMessage(env.BOT_TOKEN, chatId, "⛔ You do not have permission to manage this folder.");
    return;
  }

  const link = await buildFolderLink(env, folder.code);
  const shareUrl = `https://t.me/share/url?url=${encodeURIComponent(link)}&text=${encodeURIComponent(
    `📂 ${folder.title}`
  )}`;

  let ownerLine = "";
  if (userIsAdmin && folder.owner_id !== userId) {
    const owner = await env.DB.prepare(
      `SELECT first_name, username FROM users WHERE user_id = ?`
    )
      .bind(folder.owner_id)
      .first();
    const ownerLabel = owner
      ? `${escapeHtml(owner.first_name)}${owner.username ? ` (@${escapeHtml(owner.username)})` : ""}`
      : `ID ${folder.owner_id}`;
    ownerLine = `👤 <b>Uploader:</b> ${ownerLabel} (<code>${folder.owner_id}</code>)\n`;
  }

  const expireLabel = folder.expire_enabled
    ? `🟢 ON (${EXPIRE_MINUTES} min auto-delete)`
    : "⚪ OFF (Permanent)";

  const text =
    `⚙️ <b>Folder Control Panel</b>\n\n` +
    `📁 <b>Name:</b> ${escapeHtml(folder.title)}\n` +
    ownerLine +
    `🖼 <b>Media Files:</b> ${folder.media_count}\n` +
    `⏳ <b>Auto-Delete:</b> ${expireLabel}\n` +
    `👁 <b>Link Clicks:</b> ${folder.views}\n` +
    `📅 <b>Created:</b> ${formatDate(folder.created_at)}\n\n` +
    `🔗 <b>Shareable Link:</b>\n<code>${link}</code>`;

  const keyboard = [
    [
      { text: "👁 View Media", callback_data: `f:pv:${folder.code}` },
      { text: "🔗 Share Link", url: shareUrl },
    ],
    [
      { text: "➕ Add Media", callback_data: `f:add:${folder.code}` },
      { text: "✏️ Rename", callback_data: `f:ren:${folder.code}` },
    ],
    [
      {
        text: folder.expire_enabled
          ? "⏳ Auto-Delete (30m): ON"
          : "⏳ Auto-Delete (30m): OFF",
        callback_data: `f:exp:${folder.code}`,
      },
    ],
    [
      { text: "↩️ Remove Last File", callback_data: `f:rml:${folder.code}` },
      { text: "🗑 Delete Folder", callback_data: `f:del:${folder.code}` },
    ],
  ];

  const backRow = [{ text: "📂 My Folders", callback_data: "m:mine:0" }];
  if (userIsAdmin) {
    backRow.push({ text: "🗂 All Folders", callback_data: "a:all:0" });
  }
  keyboard.push(backRow);

  await renderScreen(
    env.BOT_TOKEN,
    chatId,
    existingMessage,
    text,
    { inline_keyboard: keyboard },
    forceNew
  );
}

// ============================================================================
// CORE FEATURE: FOLDER UPLOAD DRAFT & EDITING FLOWS
// ============================================================================

/**
 * Builds the live upload draft inline keyboard.
 */
function buildDraftKeyboard(folder, isAddingToExisting = false) {
  if (isAddingToExisting) {
    return {
      inline_keyboard: [
        [{ text: "✅ Done Adding Media", callback_data: `f:v:${folder.code}` }],
      ],
    };
  }
  return {
    inline_keyboard: [
      [
        {
          text: folder.expire_enabled
            ? "⏳ 30-Min Auto-Delete: ON"
            : "⏳ 30-Min Auto-Delete: OFF",
          callback_data: "u:exp",
        },
      ],
      [{ text: `✏️ Folder Name: ${folder.title.slice(0, 22)}`, callback_data: "u:tit" }],
      [
        { text: "✅ Finish & Generate Link", callback_data: "u:done" },
        { text: "❌ Cancel", callback_data: "u:cancel" },
      ],
    ],
  };
}

/**
 * Starts a brand new upload draft folder for a user.
 */
async function startNewFolderDraft(env, chatId, from, existingMessage = null) {
  if (!env.STORAGE_CHANNEL_ID) {
    await sendMessage(
      env.BOT_TOKEN,
      chatId,
      "⚠️ Bot storage channel is not configured yet. Please contact the admin."
    );
    return;
  }

  // Clean up any previous abandoned draft belonging to this user
  const prevState = await getUserState(env.DB, from.id);
  if (prevState && (prevState.mode === "upload_draft" || prevState.mode === "draft_title")) {
    if (prevState.targetKey) {
      const oldDraft = await env.DB.prepare(
        `SELECT is_draft FROM folders WHERE code = ?`
      )
        .bind(prevState.targetKey)
        .first();
      if (oldDraft && oldDraft.is_draft === 1) {
        await deleteFolderCompletely(env, prevState.targetKey);
      }
    }
  }

  const code = generateFolderCode(10);
  const defaultTitle = `Folder #${code.slice(0, 5)}`;

  await env.DB.prepare(
    `INSERT INTO folders (code, owner_id, title, expire_enabled, is_draft, views, created_at)
     VALUES (?, ?, ?, 0, 1, 0, ?)`
  )
    .bind(code, from.id, defaultTitle, Date.now())
    .run();

  if (existingMessage && existingMessage.message_id) {
    await tgApi(env.BOT_TOKEN, "deleteMessage", {
      chat_id: chatId,
      message_id: existingMessage.message_id,
    });
  }

  const draftFolder = { code, title: defaultTitle, expire_enabled: 0 };
  const sent = await sendCustomMessage(
    env,
    chatId,
    "upload_prompt",
    { first_name: from.first_name || "User" },
    buildDraftKeyboard(draftFolder, false)
  );

  await setUserState(env.DB, from.id, "upload_draft", code, {
    statusMsgId: sent.ok && sent.result ? sent.result.message_id : null,
    statusIsPhoto: Boolean(sent.ok && sent.result && sent.result.photo),
    lastMediaGroupId: null,
  });
}

/**
 * Refreshes or sends the live upload status panel showing the latest media count.
 */
async function updateUploadStatusPanel(env, chatId, userId, folder, stateData, isAdding) {
  const expireText = folder.expire_enabled
    ? `🟢 ON (${EXPIRE_MINUTES} min)`
    : "⚪ OFF";

  const statusText = isAdding
    ? `➕ <b>Adding Media to:</b> ${escapeHtml(folder.title)}\n\n` +
      `📦 <b>Total Files in Folder:</b> ${folder.media_count}\n\n` +
      `Send more media files, or tap <b>✅ Done Adding Media</b> below.`
    : `📤 <b>Uploading Folder Draft</b>\n\n` +
      `📁 <b>Name:</b> ${escapeHtml(folder.title)}\n` +
      `📦 <b>Files Uploaded:</b> ${folder.media_count}\n` +
      `⏳ <b>Auto-Delete:</b> ${expireText}\n\n` +
      `Keep sending files, or tap <b>✅ Finish & Generate Link</b> when ready.`;

  const keyboard = buildDraftKeyboard(folder, isAdding);

  // If we already have a text status message, edit it in-place to prevent chat spam during albums
  if (stateData.statusMsgId && !stateData.statusIsPhoto) {
    const editRes = await tgApi(env.BOT_TOKEN, "editMessageText", {
      chat_id: chatId,
      message_id: stateData.statusMsgId,
      text: statusText,
      parse_mode: "HTML",
      reply_markup: keyboard,
    });
    if (editRes.ok || (editRes.description && editRes.description.includes("not modified"))) {
      return stateData;
    }
  }

  // Otherwise send a fresh text status panel so future album uploads edit it smoothly
  const sent = await sendMessage(env.BOT_TOKEN, chatId, statusText, {
    reply_markup: keyboard,
  });
  if (sent.ok && sent.result?.message_id) {
    return {
      ...stateData,
      statusMsgId: sent.result.message_id,
      statusIsPhoto: false,
    };
  }
  return stateData;
}

/**
 * Handles incoming media messages during either `upload_draft` or `add_media` states.
 * Copies the media to the storage channel and records its channel message ID in D1.
 */
async function handleMediaUploadMessage(env, message, state) {
  const chatId = message.chat.id;
  const userId = message.from.id;
  const mediaType = detectMediaType(message);
  const folderCode = state.targetKey;
  const isAdding = state.mode === "add_media";

  const folder = await getFolderWithCount(env.DB, folderCode);
  if (!folder) {
    await clearUserState(env.DB, userId);
    await sendMessage(env.BOT_TOKEN, chatId, "❌ Upload session expired. Please start again.");
    return;
  }

  // Copy media into the private storage channel
  const copied = await copyMessage(
    env.BOT_TOKEN,
    env.STORAGE_CHANNEL_ID,
    chatId,
    message.message_id
  );

  if (!copied.ok || !copied.result?.message_id) {
    await sendMessage(
      env.BOT_TOKEN,
      chatId,
      "⚠️ Failed to store media in the storage channel. Make sure the bot is an admin in the storage channel."
    );
    return;
  }

  // Atomically insert into SQLite (safe for concurrent 10-item Telegram albums!)
  await env.DB.prepare(
    `INSERT INTO folder_media (folder_code, channel_msg_id, media_type, created_at)
     VALUES (?, ?, ?, ?)`
  )
    .bind(folderCode, copied.result.message_id, mediaType, Date.now())
    .run();

  const updatedFolder = await getFolderWithCount(env.DB, folderCode);
  const groupId = message.media_group_id || null;

  // Update the live status card cleanly (even when multiple album photos arrive concurrently)
  const newData = await updateUploadStatusPanel(
    env,
    chatId,
    userId,
    updatedFolder,
    { ...state.data, lastMediaGroupId: groupId },
    isAdding
  );

  await setUserState(env.DB, userId, state.mode, folderCode, newData);
}

/**
 * Finalizes a draft folder, marks it active, and displays its Control Panel & link.
 */
async function finalizeFolderDraft(env, chatId, userId, state, callbackMessage) {
  const folderCode = state.targetKey;
  const folder = await getFolderWithCount(env.DB, folderCode);

  if (!folder) {
    await clearUserState(env.DB, userId);
    await renderScreen(env.BOT_TOKEN, chatId, callbackMessage, "❌ Draft not found.");
    return;
  }

  if (folder.media_count === 0) {
    return { error: "Please send at least 1 media file before finishing!" };
  }

  await env.DB.prepare(`UPDATE folders SET is_draft = 0 WHERE code = ?`)
    .bind(folderCode)
    .run();
  await clearUserState(env.DB, userId);

  await showFolderControlPanel(env, chatId, userId, folderCode, callbackMessage);
  return { ok: true };
}

/**
 * Cancels an active draft folder and cleans up any uploaded media.
 */
async function cancelFolderDraft(env, chatId, userId, state, callbackMessage = null) {
  if (state && state.targetKey) {
    const folder = await env.DB.prepare(`SELECT is_draft FROM folders WHERE code = ?`)
      .bind(state.targetKey)
      .first();
    if (folder && folder.is_draft === 1) {
      await deleteFolderCompletely(env, state.targetKey);
    }
  }
  await clearUserState(env.DB, userId);

  await renderScreen(
    env.BOT_TOKEN,
    chatId,
    callbackMessage,
    "🗑 Upload draft cancelled.",
    {
      inline_keyboard: [
        [
          { text: "➕ Upload New Folder", callback_data: "m:new" },
          { text: "🏠 Home", callback_data: "m:home" },
        ],
      ],
    }
  );
}

// ============================================================================
// ADMIN CONTROL PANEL: STATS, ALL FOLDERS, CUSTOM MESSAGES, BROADCAST
// ============================================================================

/**
 * Renders the main Admin Control Panel.
 */
async function showAdminPanel(env, chatId, existingMessage = null) {
  const text =
    "🛡 <b>Admin Control Panel</b>\n\n" +
    "Manage bot statistics, browse all user folders, customize bot messages & banners, or broadcast announcements to all users.";

  const keyboard = {
    inline_keyboard: [
      [{ text: "📊 Bot Statistics", callback_data: "a:stats" }],
      [{ text: "🗂 Browse All Folders", callback_data: "a:all:0" }],
      [{ text: "✏️ Customize Bot Messages", callback_data: "a:msgs" }],
      [{ text: "📢 Broadcast to All Users", callback_data: "a:bc" }],
      [{ text: "🏠 Back to Home", callback_data: "m:home" }],
    ],
  };

  await renderScreen(env.BOT_TOKEN, chatId, existingMessage, text, keyboard);
}

/**
 * Queries real-time bot metrics from D1 and renders the Statistics screen.
 */
async function showAdminStats(env, chatId, existingMessage = null) {
  const now = Date.now();
  const dayAgo = now - 24 * 60 * 60 * 1000;
  const weekAgo = now - 7 * 24 * 60 * 60 * 1000;

  const [
    totalUsers,
    active24h,
    active7d,
    blockedUsers,
    totalFolders,
    expiringFolders,
    totalMedia,
    totalViews,
    pendingDel,
    activeBc,
  ] = await Promise.all([
    env.DB.prepare(`SELECT COUNT(*) AS c FROM users`).first(),
    env.DB.prepare(`SELECT COUNT(*) AS c FROM users WHERE last_active_at >= ?`).bind(dayAgo).first(),
    env.DB.prepare(`SELECT COUNT(*) AS c FROM users WHERE last_active_at >= ?`).bind(weekAgo).first(),
    env.DB.prepare(`SELECT COUNT(*) AS c FROM users WHERE is_blocked = 1`).first(),
    env.DB.prepare(`SELECT COUNT(*) AS c FROM folders WHERE is_draft = 0`).first(),
    env.DB.prepare(`SELECT COUNT(*) AS c FROM folders WHERE is_draft = 0 AND expire_enabled = 1`).first(),
    env.DB.prepare(
      `SELECT COUNT(*) AS c FROM folder_media fm
       JOIN folders f ON f.code = fm.folder_code WHERE f.is_draft = 0`
    ).first(),
    env.DB.prepare(`SELECT COALESCE(SUM(views), 0) AS c FROM folders WHERE is_draft = 0`).first(),
    env.DB.prepare(`SELECT COUNT(*) AS c FROM pending_deletions`).first(),
    env.DB.prepare(`SELECT COUNT(*) AS c FROM broadcast_jobs WHERE status = 'running'`).first(),
  ]);

  const text =
    "📊 <b>Bot Statistics</b>\n\n" +
    `👥 <b>Total Users:</b> ${totalUsers.c}\n` +
    `⚡ <b>Active (24h):</b> ${active24h.c}\n` +
    `📆 <b>Active (7d):</b> ${active7d.c}\n` +
    `🚫 <b>Blocked Bot:</b> ${blockedUsers.c}\n\n` +
    `📁 <b>Total Folders:</b> ${totalFolders.c}\n` +
    `⏳ <b>Expiring Folders (30m):</b> ${expiringFolders.c}\n` +
    `🖼 <b>Stored Media Files:</b> ${totalMedia.c}\n` +
    `👁 <b>Total Folder Views:</b> ${totalViews.c}\n\n` +
    `🧹 <b>Pending Auto-Deletions:</b> ${pendingDel.c}\n` +
    `📢 <b>Active Broadcast Jobs:</b> ${activeBc.c}`;

  await renderScreen(env.BOT_TOKEN, chatId, existingMessage, text, {
    inline_keyboard: [
      [{ text: "🔄 Refresh Stats", callback_data: "a:stats" }],
      [{ text: "⬅️ Admin Panel", callback_data: "m:admin" }],
    ],
  });
}

/**
 * Displays a paginated list of ALL folders across all users (Admin only).
 */
async function showAllFoldersAdmin(env, chatId, page = 0, existingMessage = null) {
  const safePage = Math.max(0, Number(page) || 0);
  const offset = safePage * PAGE_SIZE;

  const countRow = await env.DB.prepare(
    `SELECT COUNT(*) AS total FROM folders WHERE is_draft = 0`
  ).first();
  const total = countRow ? countRow.total : 0;

  const listRes = await env.DB.prepare(
    `SELECT f.code, f.title, f.expire_enabled, f.views, f.owner_id,
            u.first_name AS owner_name,
            (SELECT COUNT(*) FROM folder_media fm WHERE fm.folder_code = f.code) AS media_count
     FROM folders f
     LEFT JOIN users u ON u.user_id = f.owner_id
     WHERE f.is_draft = 0
     ORDER BY f.created_at DESC
     LIMIT ? OFFSET ?`
  )
    .bind(PAGE_SIZE, offset)
    .all();

  const folders = listRes.results || [];
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));

  const keyboard = [];
  for (const f of folders) {
    const badge = f.expire_enabled ? "⏳" : "📁";
    const ownerShort = (f.owner_name || String(f.owner_id)).slice(0, 10);
    const titleShort = f.title.length > 18 ? f.title.slice(0, 17) + "…" : f.title;
    keyboard.push([
      {
        text: `${badge} ${titleShort} · ${f.media_count}f · by ${ownerShort}`,
        callback_data: `f:v:${f.code}`,
      },
    ]);
  }

  if (totalPages > 1) {
    const nav = [];
    if (safePage > 0) nav.push({ text: "⬅️ Prev", callback_data: `a:all:${safePage - 1}` });
    nav.push({ text: `${safePage + 1}/${totalPages}`, callback_data: "noop" });
    if (safePage + 1 < totalPages) {
      nav.push({ text: "Next ➡️", callback_data: `a:all:${safePage + 1}` });
    }
    keyboard.push(nav);
  }

  keyboard.push([{ text: "⬅️ Admin Panel", callback_data: "m:admin" }]);

  const text =
    total === 0
      ? "🗂 <b>All Folders</b>\n\nNo folders have been uploaded yet."
      : `🗂 <b>All Uploaded Folders</b> (Total: <b>${total}</b>)\n\nTap any folder to inspect, preview, edit, or delete it:`;

  await renderScreen(env.BOT_TOKEN, chatId, existingMessage, text, {
    inline_keyboard: keyboard,
  });
}

/**
 * Lists all customizable bot messages for the admin to edit.
 */
async function showMessageEditorList(env, chatId, existingMessage = null) {
  const keyboard = [];
  for (const [key, def] of Object.entries(DEFAULT_MESSAGES)) {
    const current = await getCustomMessage(env.DB, key);
    const imgIcon = current.hasPhoto ? "🖼 " : "";
    const editedIcon = current.isCustomText ? "✏️ " : "";
    keyboard.push([
      {
        text: `${imgIcon}${editedIcon}${def.label}`,
        callback_data: `a:msg:${key}`,
      },
    ]);
  }
  keyboard.push([{ text: "⬅️ Admin Panel", callback_data: "m:admin" }]);

  const text =
    "✏️ <b>Customize Bot Messages</b>\n\n" +
    "Select a message below to edit its text, attach a small image/banner, preview it, or reset it to default.\n\n" +
    "<i>🖼 = Image attached · ✏️ = Custom text</i>";

  await renderScreen(env.BOT_TOKEN, chatId, existingMessage, text, {
    inline_keyboard: keyboard,
  });
}

/**
 * Displays the editor panel for a single customizable message key.
 */
async function showSingleMessageEditor(env, chatId, msgKey, existingMessage = null, forceNew = false) {
  if (!DEFAULT_MESSAGES[msgKey]) {
    await showMessageEditorList(env, chatId, existingMessage);
    return;
  }

  const msg = await getCustomMessage(env.DB, msgKey);
  const text =
    `⚙️ <b>Edit Message:</b> ${escapeHtml(msg.label)}\n\n` +
    `🖼 <b>Image Attached:</b> ${msg.hasPhoto ? "Yes ✅" : "No"}\n` +
    `🧩 <b>Available Variables:</b> <code>${escapeHtml(msg.placeholders)}</code>\n\n` +
    `<b>Current Raw Text (HTML supported):</b>\n<pre>${escapeHtml(msg.text)}</pre>`;

  const keyboard = [
    [
      { text: "📝 Edit Text", callback_data: `a:mtxt:${msgKey}` },
      { text: "🖼 Set / Change Image", callback_data: `a:mimg:${msgKey}` },
    ],
    [
      { text: "👁 Live Preview", callback_data: `a:mprv:${msgKey}` },
      ...(msg.hasPhoto
        ? [{ text: "🗑 Remove Image", callback_data: `a:mclr:${msgKey}` }]
        : []),
    ],
    [{ text: "♻️ Reset to Default", callback_data: `a:mrst:${msgKey}` }],
    [{ text: "⬅️ Back to Messages", callback_data: "a:msgs" }],
  ];

  await renderScreen(
    env.BOT_TOKEN,
    chatId,
    existingMessage,
    text,
    { inline_keyboard: keyboard },
    forceNew
  );
}

/**
 * Processes one batch of an active broadcast job.
 * Called immediately on confirmation (via ctx.waitUntil) and resumed by Cron
 * every minute if the user base exceeds one batch.
 */
async function processBroadcastBatch(env) {
  const job = await env.DB.prepare(
    `SELECT * FROM broadcast_jobs WHERE status = 'running' ORDER BY id ASC LIMIT 1`
  ).first();

  if (!job) return;

  const usersRes = await env.DB.prepare(
    `SELECT user_id FROM users
     WHERE is_blocked = 0 AND user_id > ?
     ORDER BY user_id ASC
     LIMIT ?`
  )
    .bind(job.last_user_id, BROADCAST_BATCH_SIZE)
    .all();

  const batch = usersRes.results || [];

  if (batch.length === 0) {
    // Mark completed and send final summary to admin
    await env.DB.prepare(`UPDATE broadcast_jobs SET status = 'completed' WHERE id = ?`)
      .bind(job.id)
      .run();

    await sendMessage(
      env.BOT_TOKEN,
      job.admin_chat_id,
      `✅ <b>Broadcast Completed!</b>\n\n` +
        `📨 <b>Delivered:</b> ${job.sent_count}\n` +
        `❌ <b>Failed / Blocked:</b> ${job.failed_count}\n` +
        `👥 <b>Target Audience:</b> ${job.total_users}`
    );
    return;
  }

  let sentDelta = 0;
  let failedDelta = 0;
  let lastProcessedId = job.last_user_id;

  for (const row of batch) {
    lastProcessedId = row.user_id;
    const res = await copyMessage(
      env.BOT_TOKEN,
      row.user_id,
      job.source_chat_id,
      job.source_msg_id
    );

    if (res.ok) {
      sentDelta++;
    } else {
      failedDelta++;
      // If user blocked the bot or deactivated account, mark them to save future calls
      const desc = (res.description || "").toLowerCase();
      if (desc.includes("blocked") || desc.includes("deactivated") || desc.includes("chat not found")) {
        await env.DB.prepare(`UPDATE users SET is_blocked = 1 WHERE user_id = ?`)
          .bind(row.user_id)
          .run();
      }
    }
  }

  const newSent = job.sent_count + sentDelta;
  const newFailed = job.failed_count + failedDelta;

  // Check if there are more users left after this batch
  const remainingRow = await env.DB.prepare(
    `SELECT COUNT(*) AS c FROM users WHERE is_blocked = 0 AND user_id > ?`
  )
    .bind(lastProcessedId)
    .first();

  const isDone = !remainingRow || remainingRow.c === 0;

  await env.DB.prepare(
    `UPDATE broadcast_jobs
     SET last_user_id = ?, sent_count = ?, failed_count = ?, status = ?
     WHERE id = ?`
  )
    .bind(lastProcessedId, newSent, newFailed, isDone ? "completed" : "running", job.id)
    .run();

  if (isDone) {
    await sendMessage(
      env.BOT_TOKEN,
      job.admin_chat_id,
      `✅ <b>Broadcast Completed!</b>\n\n` +
        `📨 <b>Delivered:</b> ${newSent}\n` +
        `❌ <b>Failed / Blocked:</b> ${newFailed}\n` +
        `👥 <b>Target Audience:</b> ${job.total_users}`
    );
  }
}

// ============================================================================
// DEEP LINK HANDLER (/start f_<CODE>)
// ============================================================================

/**
 * Handles folder deep-link clicks:
 * - If Admin or Uploader: opens the Folder Control Panel.
 * - If Ordinary User: delivers the media (and 30-min expire warning if enabled).
 */
async function handleFolderDeepLink(env, message, folderCode) {
  const chatId = message.chat.id;
  const userId = message.from.id;

  const folder = await getFolderWithCount(env.DB, folderCode);
  if (!folder || folder.is_draft === 1) {
    await sendCustomMessage(env, chatId, "folder_not_found", {
      first_name: message.from.first_name || "Friend",
    });
    return;
  }

  // Role check: Uploader or Admin gets the Folder Control Panel
  if (isAdmin(userId, env) || folder.owner_id === userId) {
    await showFolderControlPanel(env, chatId, userId, folder.code, null, true);
    return;
  }

  // Ordinary recipient: increment view count & deliver media immediately
  await env.DB.prepare(`UPDATE folders SET views = views + 1 WHERE code = ?`)
    .bind(folder.code)
    .run();

  await deliverFolderMedia(env, chatId, folder, { isPreview: false });
}

// ============================================================================
// MESSAGE & CALLBACK ROUTERS
// ============================================================================

/**
 * Processes incoming Telegram messages (commands, stateful inputs, and media uploads).
 */
async function handleMessage(env, message, ctx) {
  // Only handle private chats (ignore channel posts or group chatter)
  if (!message.chat || message.chat.type !== "private" || !message.from) return;

  const chatId = message.chat.id;
  const userId = message.from.id;
  const text = (message.text || "").trim();

  await upsertUser(env.DB, message.from);

  // 1. Handle Slash Commands first (always escape current input state cleanly)
  if (text.startsWith("/")) {
    const [rawCmd, ...args] = text.split(/\s+/);
    const cmd = rawCmd.toLowerCase().split("@")[0];
    const payload = args.join(" ").trim();

    if (cmd === "/start") {
      // Clear non-draft editing states so user is never trapped
      const currentState = await getUserState(env.DB, userId);
      if (currentState && currentState.mode !== "upload_draft") {
        await clearUserState(env.DB, userId);
      }

      if (payload.startsWith("f_") && payload.length > 2) {
        const folderCode = payload.slice(2).trim();
        await handleFolderDeepLink(env, message, folderCode);
        return;
      }

      await showHomeMenu(env, chatId, message.from);
      return;
    }

    if (cmd === "/cancel") {
      const state = await getUserState(env.DB, userId);
      if (!state) {
        await sendMessage(env.BOT_TOKEN, chatId, "Nothing to cancel.", {
          reply_markup: buildHomeKeyboard(userId, env),
        });
        return;
      }
      if (state.mode === "upload_draft" || state.mode === "draft_title") {
        await cancelFolderDraft(env, chatId, userId, state);
      } else {
        await clearUserState(env.DB, userId);
        await sendMessage(env.BOT_TOKEN, chatId, "✅ Action cancelled.", {
          reply_markup: buildHomeKeyboard(userId, env),
        });
      }
      return;
    }

    if (cmd === "/new") {
      await startNewFolderDraft(env, chatId, message.from);
      return;
    }

    if (cmd === "/myfolders") {
      await clearUserState(env.DB, userId);
      await showUserFolders(env, chatId, userId, 0);
      return;
    }

    if (cmd === "/admin") {
      if (!isAdmin(userId, env)) {
        await sendMessage(env.BOT_TOKEN, chatId, "⛔ Admin access only.");
        return;
      }
      await clearUserState(env.DB, userId);
      await showAdminPanel(env, chatId);
      return;
    }
  }

  // 2. Check Active Multi-Step User State
  const state = await getUserState(env.DB, userId);

  if (state) {
    // --- A. Uploading Media (New Draft or Adding to Existing Folder) ---
    if (state.mode === "upload_draft" || state.mode === "add_media") {
      const mediaType = detectMediaType(message);
      if (mediaType) {
        await handleMediaUploadMessage(env, message, state);
        return;
      }
      await sendMessage(
        env.BOT_TOKEN,
        chatId,
        "📎 Please send a <b>media file</b> (photo, video, document, audio, GIF, voice, or sticker), or use the inline buttons above to finish or cancel."
      );
      return;
    }

    // --- B. Naming a Draft Folder ---
    if (state.mode === "draft_title") {
      if (!text) {
        await sendMessage(env.BOT_TOKEN, chatId, "✏️ Please send a text name for the folder.");
        return;
      }
      const cleanTitle = text.slice(0, 80);
      await env.DB.prepare(`UPDATE folders SET title = ? WHERE code = ?`)
        .bind(cleanTitle, state.targetKey)
        .run();

      // Resume upload_draft mode seamlessly
      const folder = await getFolderWithCount(env.DB, state.targetKey);
      const updatedData = await updateUploadStatusPanel(
        env,
        chatId,
        userId,
        folder,
        { ...state.data, statusMsgId: null, statusIsPhoto: false },
        false
      );
      await setUserState(env.DB, userId, "upload_draft", state.targetKey, updatedData);
      return;
    }

    // --- C. Renaming an Existing Folder ---
    if (state.mode === "rename_folder") {
      if (!text) {
        await sendMessage(env.BOT_TOKEN, chatId, "✏️ Please send a text name for this folder.");
        return;
      }
      const cleanTitle = text.slice(0, 80);
      await env.DB.prepare(`UPDATE folders SET title = ? WHERE code = ?`)
        .bind(cleanTitle, state.targetKey)
        .run();
      await clearUserState(env.DB, userId);
      await showFolderControlPanel(env, chatId, userId, state.targetKey, null, true);
      return;
    }

    // --- D. Admin: Editing Custom Message Text ---
    if (state.mode === "admin_edit_msg_text" && isAdmin(userId, env)) {
      if (!text) {
        await sendMessage(env.BOT_TOKEN, chatId, "📝 Please send the new text for this message.");
        return;
      }
      const msgKey = state.targetKey;
      await env.DB.prepare(
        `INSERT INTO custom_messages (msg_key, text, photo_file_id, updated_at)
         VALUES (?, ?, NULL, ?)
         ON CONFLICT(msg_key) DO UPDATE SET
           text = excluded.text,
           updated_at = excluded.updated_at`
      )
        .bind(msgKey, text, Date.now())
        .run();

      await clearUserState(env.DB, userId);
      await sendMessage(env.BOT_TOKEN, chatId, "✅ Message text updated!");
      await showSingleMessageEditor(env, chatId, msgKey, null, true);
      return;
    }

    // --- E. Admin: Attaching Image to Custom Message ---
    if (state.mode === "admin_edit_msg_photo" && isAdmin(userId, env)) {
      if (!message.photo || message.photo.length === 0) {
        await sendMessage(
          env.BOT_TOKEN,
          chatId,
          "🖼 Please send a <b>Photo</b> (compressed image) to attach to this message, or send /cancel."
        );
        return;
      }
      // Pick the highest resolution photo size provided by Telegram
      const bestPhoto = message.photo[message.photo.length - 1];
      const msgKey = state.targetKey;

      await env.DB.prepare(
        `INSERT INTO custom_messages (msg_key, text, photo_file_id, updated_at)
         VALUES (?, NULL, ?, ?)
         ON CONFLICT(msg_key) DO UPDATE SET
           photo_file_id = excluded.photo_file_id,
           updated_at = excluded.updated_at`
      )
        .bind(msgKey, bestPhoto.file_id, Date.now())
        .run();

      await clearUserState(env.DB, userId);
      await sendMessage(env.BOT_TOKEN, chatId, "✅ Image attached to message!");
      await showSingleMessageEditor(env, chatId, msgKey, null, true);
      return;
    }

    // --- F. Admin: Composing Broadcast Message ---
    if (state.mode === "admin_broadcast_compose" && isAdmin(userId, env)) {
      const countRow = await env.DB.prepare(
        `SELECT COUNT(*) AS c FROM users WHERE is_blocked = 0`
      ).first();
      const targetCount = countRow ? countRow.c : 0;

      await setUserState(env.DB, userId, "admin_broadcast_confirm", null, {
        sourceChatId: chatId,
        sourceMsgId: message.message_id,
        totalUsers: targetCount,
      });

      await sendMessage(
        env.BOT_TOKEN,
        chatId,
        `📢 <b>Confirm Broadcast</b>\n\n` +
          `Your message above is ready to be broadcast to <b>${targetCount}</b> active user(s).\n\n` +
          `Do you want to send it now?`,
        {
          reply_markup: {
            inline_keyboard: [
              [
                { text: "✅ Send Now", callback_data: "a:bcc" },
                { text: "❌ Cancel", callback_data: "a:bcx" },
              ],
            ],
          },
        }
      );
      return;
    }
  }

  // 3. Fallback when user sends unprompted media or text
  if (detectMediaType(message)) {
    await sendMessage(
      env.BOT_TOKEN,
      chatId,
      "💡 Want to save this into a shareable folder? Tap <b>➕ Upload New Folder</b> first!",
      { reply_markup: buildHomeKeyboard(userId, env) }
    );
  } else {
    await showHomeMenu(env, chatId, message.from);
  }
}

/**
 * Processes all inline button presses (`callback_query`).
 */
async function handleCallbackQuery(env, query, ctx) {
  const data = query.data || "";
  const from = query.from;
  const userId = from.id;
  const message = query.message;
  const chatId = message?.chat?.id || userId;

  await upsertUser(env.DB, from);

  if (data === "noop") {
    await answerCallback(env.BOT_TOKEN, query.id);
    return;
  }

  const parts = data.split(":");
  const ns = parts[0];
  const action = parts[1];
  const param = parts[2] || "";

  // ==========================================================================
  // 1. MAIN NAVIGATION (`m:*`)
  // ==========================================================================
  if (ns === "m") {
    if (action === "home") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await clearUserState(env.DB, userId);
      await showHomeMenu(env, chatId, from, message);
      return;
    }
    if (action === "new") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await startNewFolderDraft(env, chatId, from, message);
      return;
    }
    if (action === "mine") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await clearUserState(env.DB, userId);
      await showUserFolders(env, chatId, userId, Number(param) || 0, message);
      return;
    }
    if (action === "admin") {
      if (!isAdmin(userId, env)) {
        await answerCallback(env.BOT_TOKEN, query.id, "⛔ Admin access only.", true);
        return;
      }
      await answerCallback(env.BOT_TOKEN, query.id);
      await clearUserState(env.DB, userId);
      await showAdminPanel(env, chatId, message);
      return;
    }
  }

  // ==========================================================================
  // 2. UPLOAD DRAFT ACTIONS (`u:*`)
  // ==========================================================================
  if (ns === "u") {
    const state = await getUserState(env.DB, userId);
    if (!state || (state.mode !== "upload_draft" && state.mode !== "draft_title")) {
      await answerCallback(env.BOT_TOKEN, query.id, "Upload session expired.", true);
      return;
    }

    if (action === "exp") {
      const folder = await getFolderWithCount(env.DB, state.targetKey);
      if (!folder) {
        await answerCallback(env.BOT_TOKEN, query.id, "Draft not found.", true);
        return;
      }
      const nextVal = folder.expire_enabled ? 0 : 1;
      await env.DB.prepare(`UPDATE folders SET expire_enabled = ? WHERE code = ?`)
        .bind(nextVal, folder.code)
        .run();
      folder.expire_enabled = nextVal;

      await answerCallback(
        env.BOT_TOKEN,
        query.id,
        nextVal ? `⏳ 30-min Auto-Delete enabled` : `⚪ Auto-Delete disabled`
      );

      const newData = await updateUploadStatusPanel(
        env,
        chatId,
        userId,
        folder,
        {
          ...state.data,
          statusMsgId: message?.message_id || state.data.statusMsgId,
          statusIsPhoto: Boolean(message?.photo),
        },
        false
      );
      await setUserState(env.DB, userId, "upload_draft", folder.code, newData);
      return;
    }

    if (action === "tit") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await setUserState(env.DB, userId, "draft_title", state.targetKey, state.data);
      await sendMessage(
        env.BOT_TOKEN,
        chatId,
        "✏️ Send the new <b>Folder Name</b> (max 80 characters):"
      );
      return;
    }

    if (action === "done") {
      const res = await finalizeFolderDraft(env, chatId, userId, state, message);
      if (res && res.error) {
        await answerCallback(env.BOT_TOKEN, query.id, res.error, true);
      } else {
        await answerCallback(env.BOT_TOKEN, query.id, "✅ Folder created!");
      }
      return;
    }

    if (action === "cancel") {
      await answerCallback(env.BOT_TOKEN, query.id, "Draft cancelled.");
      await cancelFolderDraft(env, chatId, userId, state, message);
      return;
    }
  }

  // ==========================================================================
  // 3. FOLDER CONTROL PANEL ACTIONS (`f:*`)
  // ==========================================================================
  if (ns === "f") {
    const folderCode = param;
    const folder = await getFolderWithCount(env.DB, folderCode);

    if (!folder || folder.is_draft === 1) {
      await answerCallback(env.BOT_TOKEN, query.id, "❌ Folder not found.", true);
      return;
    }

    // Strict ownership or admin authorization check
    if (!isAdmin(userId, env) && folder.owner_id !== userId) {
      await answerCallback(env.BOT_TOKEN, query.id, "⛔ Permission denied.", true);
      return;
    }

    if (action === "v") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await clearUserState(env.DB, userId);
      await showFolderControlPanel(env, chatId, userId, folderCode, message);
      return;
    }

    if (action === "pv") {
      await answerCallback(env.BOT_TOKEN, query.id, "📤 Sending media preview...");
      await deliverFolderMedia(env, chatId, folder, { isPreview: true });
      return;
    }

    if (action === "add") {
      await answerCallback(env.BOT_TOKEN, query.id);
      const sent = await renderScreen(
        env.BOT_TOKEN,
        chatId,
        message,
        `➕ <b>Add Media to:</b> ${escapeHtml(folder.title)}\n\n` +
          `📦 <b>Current Files:</b> ${folder.media_count}\n\n` +
          `Send or forward any media files now. Tap <b>✅ Done Adding Media</b> when finished.`,
        buildDraftKeyboard(folder, true)
      );
      await setUserState(env.DB, userId, "add_media", folderCode, {
        statusMsgId: sent.ok && sent.result ? sent.result.message_id : message?.message_id,
        statusIsPhoto: false,
      });
      return;
    }

    if (action === "ren") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await setUserState(env.DB, userId, "rename_folder", folderCode, {});
      await renderScreen(
        env.BOT_TOKEN,
        chatId,
        message,
        `✏️ <b>Rename Folder</b>\n\nCurrent name: <b>${escapeHtml(folder.title)}</b>\n\nSend the new name below:`,
        {
          inline_keyboard: [[{ text: "❌ Cancel", callback_data: `f:v:${folderCode}` }]],
        }
      );
      return;
    }

    if (action === "exp") {
      const nextVal = folder.expire_enabled ? 0 : 1;
      await env.DB.prepare(`UPDATE folders SET expire_enabled = ? WHERE code = ?`)
        .bind(nextVal, folderCode)
        .run();
      await answerCallback(
        env.BOT_TOKEN,
        query.id,
        nextVal ? `⏳ Auto-Delete (${EXPIRE_MINUTES}m) enabled` : "⚪ Auto-Delete disabled"
      );
      await showFolderControlPanel(env, chatId, userId, folderCode, message);
      return;
    }

    if (action === "rml") {
      const lastItem = await env.DB.prepare(
        `SELECT id, channel_msg_id FROM folder_media WHERE folder_code = ? ORDER BY id DESC LIMIT 1`
      )
        .bind(folderCode)
        .first();

      if (!lastItem) {
        await answerCallback(env.BOT_TOKEN, query.id, "Folder has no files.", true);
        return;
      }

      await env.DB.prepare(`DELETE FROM folder_media WHERE id = ?`).bind(lastItem.id).run();
      if (env.STORAGE_CHANNEL_ID) {
        await deleteMessagesBatch(env.BOT_TOKEN, env.STORAGE_CHANNEL_ID, [
          lastItem.channel_msg_id,
        ]);
      }

      await answerCallback(env.BOT_TOKEN, query.id, "↩️ Removed last media file.");
      await showFolderControlPanel(env, chatId, userId, folderCode, message);
      return;
    }

    if (action === "del") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await renderScreen(
        env.BOT_TOKEN,
        chatId,
        message,
        `⚠️ <b>Confirm Deletion</b>\n\n` +
          `Are you sure you want to permanently delete <b>${escapeHtml(folder.title)}</b> (${folder.media_count} file(s))?\n\n` +
          `Its shareable link will immediately stop working.`,
        {
          inline_keyboard: [
            [
              { text: "🗑 Yes, Delete Permanently", callback_data: `f:delc:${folderCode}` },
              { text: "❌ Cancel", callback_data: `f:v:${folderCode}` },
            ],
          ],
        }
      );
      return;
    }

    if (action === "delc") {
      await deleteFolderCompletely(env, folderCode);
      await answerCallback(env.BOT_TOKEN, query.id, "🗑 Folder deleted.");
      await showUserFolders(env, chatId, userId, 0, message);
      return;
    }
  }

  // ==========================================================================
  // 4. ADMIN ACTIONS (`a:*`)
  // ==========================================================================
  if (ns === "a") {
    if (!isAdmin(userId, env)) {
      await answerCallback(env.BOT_TOKEN, query.id, "⛔ Admin access only.", true);
      return;
    }

    if (action === "stats") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await showAdminStats(env, chatId, message);
      return;
    }

    if (action === "all") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await showAllFoldersAdmin(env, chatId, Number(param) || 0, message);
      return;
    }

    if (action === "msgs") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await clearUserState(env.DB, userId);
      await showMessageEditorList(env, chatId, message);
      return;
    }

    if (action === "msg") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await clearUserState(env.DB, userId);
      await showSingleMessageEditor(env, chatId, param, message);
      return;
    }

    if (action === "mtxt") {
      if (!DEFAULT_MESSAGES[param]) {
        await answerCallback(env.BOT_TOKEN, query.id, "Invalid message key.", true);
        return;
      }
      await answerCallback(env.BOT_TOKEN, query.id);
      await setUserState(env.DB, userId, "admin_edit_msg_text", param, {});
      await renderScreen(
        env.BOT_TOKEN,
        chatId,
        message,
        `📝 <b>Edit Text:</b> ${escapeHtml(DEFAULT_MESSAGES[param].label)}\n\n` +
          `Send the new text below (Telegram HTML tags like <code>&lt;b&gt;</code>, <code>&lt;i&gt;</code>, <code>&lt;a&gt;</code> are supported).\n` +
          `Available placeholders: <code>${escapeHtml(DEFAULT_MESSAGES[param].placeholders)}</code>`,
        {
          inline_keyboard: [[{ text: "❌ Cancel", callback_data: `a:msg:${param}` }]],
        }
      );
      return;
    }

    if (action === "mimg") {
      if (!DEFAULT_MESSAGES[param]) {
        await answerCallback(env.BOT_TOKEN, query.id, "Invalid message key.", true);
        return;
      }
      await answerCallback(env.BOT_TOKEN, query.id);
      await setUserState(env.DB, userId, "admin_edit_msg_photo", param, {});
      await renderScreen(
        env.BOT_TOKEN,
        chatId,
        message,
        `🖼 <b>Attach Image:</b> ${escapeHtml(DEFAULT_MESSAGES[param].label)}\n\n` +
          `Send a <b>Photo</b> now to attach it above this message (note: photo captions have a 1024-character limit).`,
        {
          inline_keyboard: [[{ text: "❌ Cancel", callback_data: `a:msg:${param}` }]],
        }
      );
      return;
    }

    if (action === "mclr") {
      await env.DB.prepare(
        `UPDATE custom_messages SET photo_file_id = NULL, updated_at = ? WHERE msg_key = ?`
      )
        .bind(Date.now(), param)
        .run();
      await answerCallback(env.BOT_TOKEN, query.id, "🗑 Image removed.");
      await showSingleMessageEditor(env, chatId, param, message);
      return;
    }

    if (action === "mrst") {
      await env.DB.prepare(`DELETE FROM custom_messages WHERE msg_key = ?`).bind(param).run();
      await answerCallback(env.BOT_TOKEN, query.id, "♻️ Reset to default.");
      await showSingleMessageEditor(env, chatId, param, message);
      return;
    }

    if (action === "mprv") {
      await answerCallback(env.BOT_TOKEN, query.id, "👁 Sending preview...");
      const botName = await getBotUsername(env);
      await sendCustomMessage(env, chatId, param, {
        first_name: from.first_name || "Admin",
        bot_name: `@${botName}`,
        count: 5,
        minutes: EXPIRE_MINUTES,
        folder_title: "Sample Folder",
      });
      return;
    }

    if (action === "bc") {
      await answerCallback(env.BOT_TOKEN, query.id);
      await setUserState(env.DB, userId, "admin_broadcast_compose", null, {});
      await renderScreen(
        env.BOT_TOKEN,
        chatId,
        message,
        "📢 <b>Broadcast Message</b>\n\n" +
          "Send the message you want to broadcast to <b>all bot users</b>.\n\n" +
          "<i>You can send text, a photo with caption, a video, a document, or any other Telegram media message.</i>",
        {
          inline_keyboard: [[{ text: "❌ Cancel", callback_data: "a:bcx" }]],
        }
      );
      return;
    }

    if (action === "bcc") {
      const state = await getUserState(env.DB, userId);
      if (!state || state.mode !== "admin_broadcast_confirm") {
        await answerCallback(env.BOT_TOKEN, query.id, "No pending broadcast.", true);
        return;
      }

      const { sourceChatId, sourceMsgId, totalUsers } = state.data;
      await clearUserState(env.DB, userId);

      await env.DB.prepare(
        `INSERT INTO broadcast_jobs
         (source_chat_id, source_msg_id, admin_chat_id, total_users, last_user_id, sent_count, failed_count, status, created_at)
         VALUES (?, ?, ?, ?, 0, 0, 0, 'running', ?)`
      )
        .bind(sourceChatId, sourceMsgId, chatId, totalUsers || 0, Date.now())
        .run();

      await answerCallback(env.BOT_TOKEN, query.id, "🚀 Broadcast started!");
      await renderScreen(
        env.BOT_TOKEN,
        chatId,
        message,
        `🚀 <b>Broadcast Started!</b>\n\n` +
          `Delivering to <b>${totalUsers}</b> active user(s) in batches.\n` +
          `You will receive a summary report once all users have been processed.`,
        { inline_keyboard: [[{ text: "⬅️ Admin Panel", callback_data: "m:admin" }]] }
      );

      // Process the first batch immediately in the background; Cron finishes any remainder
      ctx.waitUntil(processBroadcastBatch(env));
      return;
    }

    if (action === "bcx") {
      await clearUserState(env.DB, userId);
      await answerCallback(env.BOT_TOKEN, query.id, "Broadcast cancelled.");
      await showAdminPanel(env, chatId, message);
      return;
    }
  }

  await answerCallback(env.BOT_TOKEN, query.id);
}

/**
 * Top-level Telegram update dispatcher.
 */
async function handleUpdate(env, update, ctx) {
  try {
    await ensureSchema(env.DB);
    if (update.message) {
      await handleMessage(env, update.message, ctx);
    } else if (update.callback_query) {
      await handleCallbackQuery(env, update.callback_query, ctx);
    }
  } catch (err) {
    console.error("[Update Handler Fatal Error]:", err);
  }
}

// ============================================================================
// CLOUDFLARE WORKER ENTRYPOINTS (`fetch` & `scheduled`)
// ============================================================================

export default {
  /**
   * HTTP Fetch Handler:
   * - POST /webhook : Receives Telegram webhook updates (verified via secret token)
   * - GET  /setup   : Initializes D1 schema, registers webhook & bot commands
   * - GET  /        : Simple health check
   */
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // 1. Health Check
    if (request.method === "GET" && url.pathname === "/") {
      return new Response("Telegram Media Folder Bot is running on Cloudflare Workers.", {
        status: 200,
        headers: { "Content-Type": "text/plain; charset=utf-8" },
      });
    }

    // 2. One-Time Setup Route: /setup?secret=<WEBHOOK_SECRET>
    if (request.method === "GET" && url.pathname === "/setup") {
      const providedSecret = url.searchParams.get("secret") || "";
      if (env.WEBHOOK_SECRET && providedSecret !== env.WEBHOOK_SECRET) {
        return new Response("Unauthorized: invalid setup secret.", { status: 401 });
      }

      if (!env.BOT_TOKEN) {
        return new Response("Missing BOT_TOKEN secret.", { status: 500 });
      }

      try {
        await ensureSchema(env.DB, true);

        const webhookUrl = `${url.origin}/webhook`;
        const webhookPayload = {
          url: webhookUrl,
          allowed_updates: ["message", "callback_query"],
          drop_pending_updates: false,
        };
        if (env.WEBHOOK_SECRET) {
          webhookPayload.secret_token = env.WEBHOOK_SECRET;
        }

        const whRes = await tgApi(env.BOT_TOKEN, "setWebhook", webhookPayload);

        // Register slash command hints in Telegram's menu
        await tgApi(env.BOT_TOKEN, "setMyCommands", {
          commands: [
            { command: "start", description: "Open main menu" },
            { command: "new", description: "Upload a new media folder" },
            { command: "myfolders", description: "Manage your uploaded folders" },
            { command: "cancel", description: "Cancel current action" },
          ],
        });

        const botUsername = await getBotUsername(env);

        return new Response(
          JSON.stringify(
            {
              ok: whRes.ok,
              bot: `@${botUsername}`,
              webhook: webhookUrl,
              database: "D1 schema initialized",
              telegramResponse: whRes,
            },
            null,
            2
          ),
          {
            status: whRes.ok ? 200 : 500,
            headers: { "Content-Type": "application/json; charset=utf-8" },
          }
        );
      } catch (err) {
        return new Response(`Setup failed: ${err.message}`, { status: 500 });
      }
    }

    // 3. Telegram Webhook Endpoint
    if (request.method === "POST" && url.pathname === "/webhook") {
      if (env.WEBHOOK_SECRET) {
        const headerSecret = request.headers.get("X-Telegram-Bot-Api-Secret-Token");
        if (headerSecret !== env.WEBHOOK_SECRET) {
          return new Response("Forbidden", { status: 403 });
        }
      }

      let update;
      try {
        update = await request.json();
      } catch {
        return new Response("Invalid JSON", { status: 400 });
      }

      // Process asynchronously so Telegram receives an instant 200 OK
      ctx.waitUntil(handleUpdate(env, update, ctx));
      return new Response("OK", { status: 200 });
    }

    return new Response("Not Found", { status: 404 });
  },

  /**
   * Cron Trigger Handler (`crons = ["* * * * *"]`):
   * - Deletes expired delivered media messages after 30 minutes.
   * - Continues any active large-scale broadcasts reliably in batches.
   */
  async scheduled(event, env, ctx) {
    ctx.waitUntil(
      (async () => {
        try {
          await ensureSchema(env.DB);
          await processPendingDeletions(env);
          await processBroadcastBatch(env);
        } catch (err) {
          console.error("[Cron Job Error]:", err);
        }
      })()
    );
  },
};
