const WebSocket = require("ws");

const PORT = Number(process.env.PORT) || 8080;
const SECRET_KEY = process.env.SECRET_KEY || "YOUR_SECRET_HANDSHAKE_KEY";
const DISCORD_WEBHOOK_URL = process.env.DISCORD_WEBHOOK_URL || "";

const wss = new WebSocket.Server({ port: PORT });

// Connected client state: ws -> { authenticated, channels, userId, username, queuedAnimal, queuedData }
const clients = new Map();

// In-memory recent listings & PvP matchmaking queue
const recentDuels = [];
const recentTrades = [];
const matchmakingQueue = []; // { ws, userId, username, animal, animalData }
const MAX_HISTORY = 24;

function decodeHandshakeToken(token) {
  if (typeof token !== "string") return null;
  const marker = "##HEX##";
  const idx = token.indexOf(marker);
  if (idx === -1) return null;

  // Strip 6-char random prefix and 6-char random suffix
  const hexPart = token.slice(idx + marker.length, token.length - 6);
  if (!hexPart || hexPart.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(hexPart)) {
    return null;
  }

  let decoded = "";
  for (let i = 0; i < hexPart.length; i += 2) {
    const byteVal = parseInt(hexPart.slice(i, i + 2), 16);
    const keyByte = SECRET_KEY.charCodeAt((i / 2) % SECRET_KEY.length);
    decoded += String.fromCharCode(byteVal ^ keyByte);
  }

  // Expected format: "<word>|<timestamp>|<userId>|<username>"
  const parts = decoded.split("|");
  if (parts.length < 4) return null;

  const [word, tsRaw, userIdRaw, ...nameParts] = parts;
  const username = nameParts.join("|");
  const timestamp = Number(tsRaw);
  const userId = Number(userIdRaw);

  if (!word || !Number.isFinite(timestamp) || !Number.isFinite(userId) || !username) {
    return null;
  }

  // Reject stale or far-future tokens (> 5 minutes drift)
  const nowSec = Math.floor(Date.now() / 1000);
  if (Math.abs(nowSec - timestamp) > 300) {
    return null;
  }

  return { word, timestamp, userId, username };
}

function sendJSON(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastChannel(channel, payload, excludeWs = null) {
  for (const [clientWs, meta] of clients.entries()) {
    if (clientWs === excludeWs) continue;
    if (meta.authenticated && meta.channels.has(channel)) {
      sendJSON(clientWs, payload);
    }
  }
}

function broadcastQueueStatus() {
  for (const entry of matchmakingQueue) {
    sendJSON(entry.ws, {
      type: "matchmaking_status",
      status: "searching",
      queueSize: matchmakingQueue.length,
    });
  }
}

function removeFromQueue(targetWs) {
  const idx = matchmakingQueue.findIndex((item) => item.ws === targetWs);
  if (idx !== -1) {
    matchmakingQueue.splice(idx, 1);
  }
  const meta = clients.get(targetWs);
  if (meta) {
    meta.queuedAnimal = null;
    meta.queuedData = null;
  }
}

async function notifyDiscord(content) {
  if (!DISCORD_WEBHOOK_URL) return;
  try {
    await fetch(DISCORD_WEBHOOK_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ content }),
    });
  } catch (err) {
    console.error("Discord webhook error:", err.message);
  }
}

wss.on("connection", (ws) => {
  clients.set(ws, {
    authenticated: false,
    channels: new Set(),
    userId: null,
    username: null,
    queuedAnimal: null,
    queuedData: null,
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(String(raw).trim());
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== "string") return;

    const meta = clients.get(ws);
    if (!meta) return;

    // 1. Handshake
    if (msg.type === "handshake") {
      const parsed = decodeHandshakeToken(msg.key);
      if (!parsed) {
        sendJSON(ws, { type: "handshake_response", success: false, reason: "Invalid token" });
        ws.close();
        return;
      }
      meta.authenticated = true;
      meta.userId = parsed.userId;
      meta.username = parsed.username;
      sendJSON(ws, { type: "handshake_response", success: true });
      return;
    }

    // Require authentication for all subsequent packets
    if (!meta.authenticated) {
      sendJSON(ws, { type: "handshake_response", success: false, reason: "Unauthenticated" });
      return;
    }

    // 2. Channel Subscription
    if (msg.type === "subscribe" && Array.isArray(msg.channels)) {
      for (const ch of msg.channels) {
        if (ch === "duels" || ch === "trades") {
          meta.channels.add(ch);
        }
      }

      if (meta.channels.has("duels")) {
        for (let i = recentDuels.length - 1; i >= 0; i--) {
          sendJSON(ws, { type: "new_duel", data: recentDuels[i] });
        }
      }
      if (meta.channels.has("trades")) {
        for (let i = recentTrades.length - 1; i >= 0; i--) {
          sendJSON(ws, { type: "new_trade", data: recentTrades[i] });
        }
      }
      return;
    }

    // 3. New Duel Listing
    if (msg.type === "new_duel" && msg.data) {
      const listing = {
        ...msg.data,
        userId: meta.userId,
        username: meta.username,
        timestamp: msg.data.timestamp || Math.floor(Date.now() / 1000),
      };
      recentDuels.unshift(listing);
      if (recentDuels.length > MAX_HISTORY) recentDuels.pop();

      broadcastChannel("duels", { type: "new_duel", data: listing }, ws);
      notifyDiscord(
        `⚔️ **New Duel Listing** by **${listing.username}**: ${listing.animalDisplayName || listing.animal} (${listing.genText || "$0/s"}, ${listing.mutation || "None"})`
      );
      return;
    }

    // 4. New Trade Listing
    if (msg.type === "new_trade" && msg.data) {
      const listing = {
        ...msg.data,
        userId: meta.userId,
        username: meta.username,
        timestamp: msg.data.timestamp || Math.floor(Date.now() / 1000),
      };
      recentTrades.unshift(listing);
      if (recentTrades.length > MAX_HISTORY) recentTrades.pop();

      broadcastChannel("trades", { type: "new_trade", data: listing }, ws);
      notifyDiscord(
        `📦 **New Trade Offer** by **${listing.username}**: ${listing.animalDisplayName || listing.animal} (${listing.genText || "$0/s"}, ${listing.mutation || "None"})`
      );
      return;
    }

    // 5. PvP Matchmaking (matches same animal)
    if (msg.type === "join_matchmaking" && msg.animal) {
      removeFromQueue(ws);

      const candidateIdx = matchmakingQueue.findIndex(
        (entry) => entry.ws !== ws && entry.animal === msg.animal
      );

      if (candidateIdx !== -1) {
        const opponent = matchmakingQueue.splice(candidateIdx, 1)[0];
        if (opponent.ws) removeFromQueue(opponent.ws);

        sendJSON(ws, {
          type: "match_found",
          action: "invite",
          opponent: { userId: opponent.userId, username: opponent.username },
        });
        sendJSON(opponent.ws, {
          type: "match_found",
          action: "wait",
          opponent: { userId: meta.userId, username: meta.username },
        });

        broadcastQueueStatus();
      } else {
        matchmakingQueue.push({
          ws,
          userId: meta.userId,
          username: meta.username,
          animal: msg.animal,
          animalData: msg.animalData || null,
        });
        meta.queuedAnimal = msg.animal;
        meta.queuedData = msg.animalData || null;
        broadcastQueueStatus();
      }
      return;
    }

    if (msg.type === "leave_matchmaking") {
      removeFromQueue(ws);
      sendJSON(ws, {
        type: "matchmaking_status",
        status: "idle",
        queueSize: matchmakingQueue.length,
      });
      broadcastQueueStatus();
      return;
    }

    // 6. Private Messages / Quick Offers
    if (msg.type === "private_message" && msg.toUserId) {
      const targetId = Number(msg.toUserId);
      const packet = {
        type: "private_message",
        room: msg.room,
        fromUserId: meta.userId,
        fromUsername: meta.username,
        toUserId: targetId,
        toUsername: msg.toUsername,
        text: msg.text || "",
        isCard: Boolean(msg.isCard),
        animalData: msg.animalData || null,
        timestamp: msg.timestamp || Math.floor(Date.now() / 1000),
      };

      for (const [clientWs, clientMeta] of clients.entries()) {
        if (clientMeta.authenticated && (clientMeta.userId === targetId || clientMeta.userId === meta.userId)) {
          sendJSON(clientWs, packet);
        }
      }
    }
  });

  ws.on("close", () => {
    removeFromQueue(ws);
    clients.delete(ws);
    broadcastQueueStatus();
  });
});

console.log(`WebSocket server listening on ws://localhost:${PORT}`);
