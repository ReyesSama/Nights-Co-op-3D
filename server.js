'use strict';

/**
 * KRONOS-7 High-Performance WebSocket Multiplayer Relay Server v3.0 (4-Player Co-op)
 * - Zero database, zero Firebase, zero daily quota
 * - Up to 4 players per room (Host = Slot 1, Guests = Slots 2, 3, 4)
 * - Ultra-low latency: TCP_NODELAY, TCP KeepAlive, compression OFF, O(1) room routing
 * - Anti-freeze backpressure:
 *     * World (W): per-guest latest-only coalescing when a guest stalls
 *     * Input (I): per-guest-slot latest-only coalescing toward Host
 *     * Voice (V): immediate peer fan-out in room; drop stale frames instead of queueing lag
 * - Debounced cached lobby broadcasts (zero ROOMS storm)
 * - Per-socket rate limiting, per-IP connection guard, fast zombie-socket cleanup
 *
 * Protocol (compatible with CustomRelayTransport.kt):
 *   Client -> Server:
 *     LIST
 *     CREATE|<roomCode>|<hostName>|<night>|<passwordHash>
 *     JOIN|<roomCode>|<guestName>|<passwordHash>
 *     W|<roomCode>|<worldPayload>
 *     I|<roomCode>|<inputPayload>
 *     V|<roomCode>|<seq>|<slot>|<voicePayload>
 *     LV|<roomCode>
 *     PING
 *
 *   Server -> Client:
 *     ROOMS|<code,hostName,night,hasPw,playerCount,maxPlayers;...>
 *     CREATE_OK|<roomCode>
 *     CREATE_ERR|<roomCode>|<reason>
 *     JOIN_OK|<roomCode>|<guestName>|<slotId>
 *     JOIN_ERR|<roomCode>|<reason>
 *     W|<roomCode>|<worldPayload>
 *     I|<roomCode>|<inputPayload>
 *     V|<roomCode>|<seq>|<slot>|<voicePayload>
 *     LV|<roomCode>|<H|G>|<slotId>
 *     PONG
 */

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

// --- Tunable Configuration ---
const PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_ROOMS = parseInt(process.env.MAX_ROOMS || '10000', 10);
const MAX_PLAYERS_PER_ROOM = 4;
const GUEST_SLOTS = [2, 3, 4];
const MAX_CLIENTS_PER_IP = parseInt(process.env.MAX_CLIENTS_PER_IP || '24', 10);
const MAX_PAYLOAD_BYTES = 16 * 1024;           // 16 KB hard frame cap
const ROOM_IDLE_TTL_MS = 10 * 60 * 1000;       // 10 min solo idle timeout
const HEARTBEAT_INTERVAL_MS = 15 * 1000;       // Fast dead-mobile detection
const FLUSH_INTERVAL_MS = 16;                  // Flush coalesced W/I packets (~60 Hz max)
const ROOMS_BROADCAST_DEBOUNCE_MS = 150;       // Avoid lobby broadcast storms

// Backpressure thresholds (bytes) - keep W/I strictly prioritized over V
const REALTIME_IMMEDIATE_LIMIT = 24 * 1024;    // Send W/I instantly if buffer <= 24 KB
const VOICE_IMMEDIATE_LIMIT = 8 * 1024;        // Voice yields first if buffer > 8 KB
const LOBBY_SEND_LIMIT = 16 * 1024;            // Skip ROOMS push for saturated clients
const SLOW_CLIENT_DROP_LIMIT = 256 * 1024;     // Disconnect completely frozen sockets

// Per-socket rate limits (packets per 1-second window)
const RATE_LIMIT_WINDOW_MS = 1000;
const MAX_REALTIME_PER_SEC = 65;               // W or I (~20 Hz stream + bursts)
const MAX_VOICE_PER_SEC = 45;                  // V
const MAX_CTRL_PER_SEC = 12;                   // LIST / CREATE / JOIN / LV / PING

const SEND_OPTS = { binary: false, compress: false, fin: true };

// --- Runtime State ---
/** @type {Map<string, object>} */
const rooms = new Map();
/** @type {Set<WebSocket>} */
const lobbySubscribers = new Set();
/** @type {Map<string, number>} */
const ipConnectionCount = new Map();
/** @type {Set<object>} */
const roomsWithPending = new Set();

let roomsDirty = true;
let cachedRoomsPayload = 'ROOMS|';
let roomsBroadcastTimer = null;

// Lightweight telemetry for /health
const stats = {
  droppedVoice: 0,
  coalescedState: 0,
  rateLimited: 0,
  kickedSlow: 0,
  totalConnections: 0,
};

// --- Helpers ---
function sanitize(raw, maxLen = 24) {
  return String(raw || '')
    .replace(/[|;,\r\n]/g, ' ')
    .trim()
    .slice(0, maxLen);
}

function isValidCode(code) {
  return /^[A-Z0-9]{6}$/.test(code);
}

function getClientIp(req) {
  const fwd = req && req.headers && req.headers['x-forwarded-for'];
  if (typeof fwd === 'string' && fwd.length > 0) {
    return fwd.split(',')[0].trim().slice(0, 64);
  }
  return (req && req.socket && req.socket.remoteAddress) || 'unknown';
}

function countOpenGuests(room) {
  let count = 0;
  for (const [slot, g] of room.guests.entries()) {
    if (g && g.readyState === WebSocket.OPEN) {
      count++;
    } else {
      room.guests.delete(slot);
      room.pendingWorlds.delete(slot);
      room.pendingInputs.delete(slot);
    }
  }
  return count;
}

function safeSend(ws, msg) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  if (ws.bufferedAmount > SLOW_CLIENT_DROP_LIMIT) {
    stats.kickedSlow++;
    forceDisconnect(ws);
    return false;
  }
  try {
    ws.send(msg, SEND_OPTS);
    return true;
  } catch {
    return false;
  }
}

function safeSendVoice(ws, msg) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  if (ws.bufferedAmount > SLOW_CLIENT_DROP_LIMIT) {
    stats.kickedSlow++;
    forceDisconnect(ws);
    return false;
  }
  if (ws.bufferedAmount > VOICE_IMMEDIATE_LIMIT) {
    stats.droppedVoice++;
    return false; // Never queue stale live voice frames
  }
  try {
    ws.send(msg, SEND_OPTS);
    return true;
  } catch {
    return false;
  }
}

function sendOrCoalesceWorldToGuests(room, msg) {
  for (const [slot, target] of room.guests.entries()) {
    if (!target || target.readyState !== WebSocket.OPEN) {
      room.guests.delete(slot);
      room.pendingWorlds.delete(slot);
      continue;
    }
    if (target.bufferedAmount > SLOW_CLIENT_DROP_LIMIT) {
      stats.kickedSlow++;
      forceDisconnect(target);
      continue;
    }
    if (target.bufferedAmount <= REALTIME_IMMEDIATE_LIMIT) {
      room.pendingWorlds.delete(slot);
      try {
        target.send(msg, SEND_OPTS);
      } catch {
        // Ignore closed socket race
      }
    } else {
      if (room.pendingWorlds.has(slot)) stats.coalescedState++;
      room.pendingWorlds.set(slot, msg);
      roomsWithPending.add(room);
    }
  }
}

function sendOrCoalesceInputToHost(room, slot, msg) {
  const target = room.host;
  if (!target || target.readyState !== WebSocket.OPEN) return;

  if (target.bufferedAmount > SLOW_CLIENT_DROP_LIMIT) {
    stats.kickedSlow++;
    forceDisconnect(target);
    return;
  }

  if (target.bufferedAmount <= REALTIME_IMMEDIATE_LIMIT) {
    room.pendingInputs.delete(slot);
    try {
      target.send(msg, SEND_OPTS);
    } catch {
      // Ignore closed socket race
    }
    return;
  }

  if (room.pendingInputs.has(slot)) stats.coalescedState++;
  room.pendingInputs.set(slot, msg);
  roomsWithPending.add(room);
}

function checkRateLimit(ws, bucket) {
  const now = Date.now();
  if (now - ws._rlStart >= RATE_LIMIT_WINDOW_MS) {
    ws._rlStart = now;
    ws._rlRt = 0;
    ws._rlVoice = 0;
    ws._rlCtrl = 0;
  }
  if (bucket === 'rt') {
    if (++ws._rlRt > MAX_REALTIME_PER_SEC) {
      stats.rateLimited++;
      return false;
    }
    return true;
  }
  if (bucket === 'v') {
    if (++ws._rlVoice > MAX_VOICE_PER_SEC) {
      stats.rateLimited++;
      return false;
    }
    return true;
  }
  if (++ws._rlCtrl > MAX_CTRL_PER_SEC) {
    stats.rateLimited++;
    return false;
  }
  return true;
}

// --- Lobby Rooms Cache & Debounced Broadcast ---
function getRoomsPayload() {
  if (!roomsDirty) return cachedRoomsPayload;
  const entries = [];
  for (const room of rooms.values()) {
    if (!room.host || room.host.readyState !== WebSocket.OPEN) continue;
    const playerCount = 1 + countOpenGuests(room);
    entries.push(
      room.code + ',' +
      room.hostName + ',' +
      room.night + ',' +
      (room.passwordHash ? '1' : '0') + ',' +
      playerCount + ',' +
      MAX_PLAYERS_PER_ROOM
    );
  }
  cachedRoomsPayload = entries.length > 0 ? 'ROOMS|' + entries.join(';') : 'ROOMS|';
  roomsDirty = false;
  return cachedRoomsPayload;
}

function scheduleBroadcastRooms() {
  roomsDirty = true;
  if (lobbySubscribers.size === 0 || roomsBroadcastTimer !== null) return;
  roomsBroadcastTimer = setTimeout(() => {
    roomsBroadcastTimer = null;
    if (lobbySubscribers.size === 0) return;
    const payload = getRoomsPayload();
    for (const client of lobbySubscribers) {
      if (client.readyState !== WebSocket.OPEN) {
        lobbySubscribers.delete(client);
        continue;
      }
      if (client.bufferedAmount <= LOBBY_SEND_LIMIT) {
        try {
          client.send(payload, SEND_OPTS);
        } catch {
          lobbySubscribers.delete(client);
        }
      }
    }
  }, ROOMS_BROADCAST_DEBOUNCE_MS);
  if (typeof roomsBroadcastTimer.unref === 'function') roomsBroadcastTimer.unref();
}

// --- Room Lifecycle ---
function destroyRoom(room, notifyGuests) {
  if (!room || room.closed) return;
  room.closed = true;
  room.pendingWorlds.clear();
  room.pendingInputs.clear();
  roomsWithPending.delete(room);
  rooms.delete(room.code);

  if (room.host) {
    room.host._room = null;
    room.host._role = null;
    room.host._slot = 0;
  }
  for (const g of room.guests.values()) {
    if (!g) continue;
    g._room = null;
    g._role = null;
    g._slot = 0;
    if (notifyGuests && g.readyState === WebSocket.OPEN) {
      safeSend(g, 'LV|' + room.code + '|H|1');
      lobbySubscribers.add(g);
    }
  }
  room.guests.clear();
  scheduleBroadcastRooms();
}

function leaveCurrentRoom(ws) {
  const room = ws._room;
  if (!room) return;
  const role = ws._role;
  const slot = ws._slot || 0;
  ws._room = null;
  ws._role = null;
  ws._slot = 0;

  if (room.closed) return;

  if (role === 'H' && room.host === ws) {
    room.host = null;
    destroyRoom(room, true);
  } else if (role === 'G' && slot >= 2 && room.guests.get(slot) === ws) {
    room.guests.delete(slot);
    room.pendingWorlds.delete(slot);
    room.pendingInputs.delete(slot);
    room.lastActivityMs = Date.now();
    if (room.host && room.host.readyState === WebSocket.OPEN) {
      safeSend(room.host, 'LV|' + room.code + '|G|' + slot);
    }
    scheduleBroadcastRooms();
  }
}

function releaseIp(ws) {
  if (!ws._ipTracked) return;
  ws._ipTracked = false;
  const cur = ipConnectionCount.get(ws._ip) || 0;
  if (cur <= 1) ipConnectionCount.delete(ws._ip);
  else ipConnectionCount.set(ws._ip, cur - 1);
}

function cleanupSocket(ws) {
  lobbySubscribers.delete(ws);
  leaveCurrentRoom(ws);
  releaseIp(ws);
}

function forceDisconnect(ws) {
  cleanupSocket(ws);
  try {
    ws.terminate();
  } catch {
    // Ignore
  }
}

// --- HTTP Server (/health) ---
const server = http.createServer((req, res) => {
  const path = (req.url || '').split('?')[0];
  if (path === '/health' || path === '/') {
    if (req.method === 'HEAD') {
      res.writeHead(200);
      res.end();
      return;
    }
    let playingRooms = 0;
    for (const r of rooms.values()) {
      if (countOpenGuests(r) > 0) playingRooms++;
    }
    const mem = process.memoryUsage();
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
    });
    res.end(
      JSON.stringify({
        ok: true,
        version: '3.0.0',
        maxPlayersPerRoom: MAX_PLAYERS_PER_ROOM,
        mode: 'directory-signaling-first',
        rooms: rooms.size,
        playingRooms,
        clients: wss ? wss.clients.size : 0,
        lobbySubscribers: lobbySubscribers.size,
        memoryMb: Math.round((mem.rss / (1024 * 1024)) * 10) / 10,
        uptimeSec: Math.floor(process.uptime()),
        stats,
      })
    );
    return;
  }
  res.writeHead(404);
  res.end('Not Found');
});

server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;

// --- WebSocket Server ---
const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD_BYTES,
  perMessageDeflate: false, // Zero CPU compression overhead
  clientTracking: true,
  backlog: 511,
});

wss.on('connection', (ws, req) => {
  const ip = getClientIp(req);
  const ipCount = ipConnectionCount.get(ip) || 0;
  if (ipCount >= MAX_CLIENTS_PER_IP) {
    try {
      ws.close(1013, 'Too many connections');
    } catch {
      ws.terminate();
    }
    return;
  }

  // Low-latency socket tuning
  if (req && req.socket) {
    if (typeof req.socket.setNoDelay === 'function') req.socket.setNoDelay(true);
    if (typeof req.socket.setKeepAlive === 'function') req.socket.setKeepAlive(true, 10000);
  }

  stats.totalConnections++;
  ws._ip = ip;
  ws._ipTracked = true;
  ipConnectionCount.set(ip, ipCount + 1);

  ws._isAlive = true;
  ws._room = null;
  ws._role = null;
  ws._slot = 0;
  ws._rlStart = Date.now();
  ws._rlRt = 0;
  ws._rlVoice = 0;
  ws._rlCtrl = 0;

  lobbySubscribers.add(ws);
  safeSend(ws, getRoomsPayload());

  ws.on('pong', () => {
    ws._isAlive = true;
  });

  ws.on('message', (data, isBinary) => {
    ws._isAlive = true;
    if (isBinary) return; // Text-only protocol

    const text = typeof data === 'string' ? data : data.toString('utf8');
    if (!text) return;

    const c0 = text.charCodeAt(0);

    // Hot path 1: W (World state: Host -> Guests 2..4)
    if (c0 === 87 /* 'W' */ && text.charCodeAt(1) === 124 /* '|' */) {
      const room = ws._room;
      if (!room || room.closed || ws._role !== 'H') return;
      if (!checkRateLimit(ws, 'rt')) return;
      room.lastActivityMs = Date.now();
      sendOrCoalesceWorldToGuests(room, text);
      return;
    }

    // Hot path 2: I (Guest Input: Guest slot -> Host)
    if (c0 === 73 /* 'I' */ && text.charCodeAt(1) === 124 /* '|' */) {
      const room = ws._room;
      if (!room || room.closed || ws._role !== 'G' || ws._slot < 2) return;
      if (!checkRateLimit(ws, 'rt')) return;
      room.lastActivityMs = Date.now();
      sendOrCoalesceInputToHost(room, ws._slot, text);
      return;
    }

    // Hot path 3: V (Live Voice & EP punch: broadcast to all other peers in room)
    if (c0 === 86 /* 'V' */ && text.charCodeAt(1) === 124 /* '|' */) {
      const room = ws._room;
      if (!room || room.closed) return;
      const isEp = text.indexOf('__EP__:') !== -1;
      if (!checkRateLimit(ws, isEp ? 'ctrl' : 'v')) return;
      room.lastActivityMs = Date.now();
      const senderFn = isEp ? safeSend : safeSendVoice;
      if (ws._role !== 'H' && room.host) {
        senderFn(room.host, text);
      }
      for (const [slot, g] of room.guests.entries()) {
        if (slot !== ws._slot) {
          senderFn(g, text);
        }
      }
      return;
    }

    // Hot path 4: EP (Direct P2P STUN endpoint signaling)
    if (c0 === 69 /* 'E' */ && text.charCodeAt(1) === 80 /* 'P' */ && text.charCodeAt(2) === 124 /* '|' */) {
      const room = ws._room;
      if (!room || room.closed) return;
      if (!checkRateLimit(ws, 'ctrl')) return;
      room.lastActivityMs = Date.now();
      if (ws._role !== 'H' && room.host) {
        safeSend(room.host, text);
      }
      for (const [slot, g] of room.guests.entries()) {
        if (slot !== ws._slot) {
          safeSend(g, text);
        }
      }
      return;
    }

    // Control messages
    if (!checkRateLimit(ws, 'ctrl')) return;

    const firstSep = text.indexOf('|');
    const cmd = firstSep === -1 ? text : text.slice(0, firstSep);

    if (cmd === 'PING') {
      safeSend(ws, 'PONG');
      return;
    }

    if (cmd === 'LIST') {
      lobbySubscribers.add(ws);
      safeSend(ws, getRoomsPayload());
      return;
    }

    if (cmd === 'LV') {
      leaveCurrentRoom(ws);
      lobbySubscribers.add(ws);
      safeSend(ws, getRoomsPayload());
      return;
    }

    if (cmd === 'CREATE') {
      const parts = text.split('|');
      const code = (parts[1] || '').trim().toUpperCase();
      const hostName = sanitize(parts[2] || 'Güvenlik 1', 18) || 'Güvenlik 1';
      const night = Math.min(7, Math.max(1, parseInt(parts[3] || '1', 10) || 1));
      const passwordHash = (parts[4] || '').trim().slice(0, 64);

      if (!isValidCode(code)) {
        safeSend(ws, 'CREATE_ERR|' + code + '|INVALID_CODE');
        return;
      }

      const existing = rooms.get(code);
      if (existing) {
        if (existing.host && existing.host.readyState === WebSocket.OPEN) {
          safeSend(ws, 'CREATE_ERR|' + code + '|CODE_TAKEN');
          return;
        }
        destroyRoom(existing, true);
      }

      if (rooms.size >= MAX_ROOMS) {
        safeSend(ws, 'CREATE_ERR|' + code + '|SERVER_FULL');
        return;
      }

      leaveCurrentRoom(ws);
      lobbySubscribers.delete(ws);

      const room = {
        code,
        host: ws,
        guests: new Map(),
        hostName,
        night,
        passwordHash,
        lastActivityMs: Date.now(),
        pendingWorlds: new Map(),
        pendingInputs: new Map(),
        closed: false,
      };
      rooms.set(code, room);
      ws._room = room;
      ws._role = 'H';
      ws._slot = 1;

      safeSend(ws, 'CREATE_OK|' + code);
      scheduleBroadcastRooms();
      return;
    }

    if (cmd === 'JOIN') {
      const parts = text.split('|');
      const code = (parts[1] || '').trim().toUpperCase();
      const guestName = sanitize(parts[2] || 'Güvenlik', 18) || 'Güvenlik';
      const passwordHash = (parts[3] || '').trim().slice(0, 64);

      const room = rooms.get(code);
      if (!room || room.closed || !room.host || room.host.readyState !== WebSocket.OPEN) {
        safeSend(ws, 'JOIN_ERR|' + code + '|NOT_FOUND');
        return;
      }
      if (room.passwordHash && room.passwordHash !== passwordHash) {
        safeSend(ws, 'JOIN_ERR|' + code + '|WRONG_PW');
        return;
      }

      // Prune dead guest sockets before assigning a slot (2..4)
      countOpenGuests(room);
      let freeSlot = 0;
      for (const s of GUEST_SLOTS) {
        const cur = room.guests.get(s);
        if (!cur || cur === ws || cur.readyState !== WebSocket.OPEN) {
          freeSlot = s;
          break;
        }
      }
      if (freeSlot === 0) {
        safeSend(ws, 'JOIN_ERR|' + code + '|ROOM_FULL');
        return;
      }

      leaveCurrentRoom(ws);
      lobbySubscribers.delete(ws);

      room.guests.set(freeSlot, ws);
      room.lastActivityMs = Date.now();
      room.pendingWorlds.delete(freeSlot);
      room.pendingInputs.delete(freeSlot);
      ws._room = room;
      ws._role = 'G';
      ws._slot = freeSlot;

      safeSend(ws, 'JOIN_OK|' + code + '|' + guestName + '|' + freeSlot);
      safeSend(room.host, 'JOIN_OK|' + code + '|' + guestName + '|' + freeSlot);
      scheduleBroadcastRooms();
    }
  });

  ws.on('close', () => cleanupSocket(ws));
  ws.on('error', () => cleanupSocket(ws));
});

// --- Coalesced State Flush Loop (16ms) ---
const flushTimer = setInterval(() => {
  if (roomsWithPending.size === 0) return;
  for (const room of roomsWithPending) {
    if (room.closed) {
      roomsWithPending.delete(room);
      continue;
    }
    for (const [slot, msg] of room.pendingWorlds.entries()) {
      const g = room.guests.get(slot);
      if (!g || g.readyState !== WebSocket.OPEN) {
        room.pendingWorlds.delete(slot);
      } else if (g.bufferedAmount <= REALTIME_IMMEDIATE_LIMIT) {
        room.pendingWorlds.delete(slot);
        try {
          g.send(msg, SEND_OPTS);
        } catch {
          // Ignore
        }
      }
    }
    const h = room.host;
    if (!h || h.readyState !== WebSocket.OPEN) {
      room.pendingInputs.clear();
    } else if (h.bufferedAmount <= REALTIME_IMMEDIATE_LIMIT) {
      for (const [slot, msg] of room.pendingInputs.entries()) {
        room.pendingInputs.delete(slot);
        try {
          h.send(msg, SEND_OPTS);
        } catch {
          // Ignore
        }
      }
    }
    if (room.pendingWorlds.size === 0 && room.pendingInputs.size === 0) {
      roomsWithPending.delete(room);
    }
  }
}, FLUSH_INTERVAL_MS);
flushTimer.unref();

// --- Heartbeat & Room Hygiene Loop (15s) ---
const heartbeatTimer = setInterval(() => {
  const now = Date.now();
  for (const ws of wss.clients) {
    if (!ws._isAlive) {
      forceDisconnect(ws);
      continue;
    }
    ws._isAlive = false;
    try {
      ws.ping();
    } catch {
      forceDisconnect(ws);
    }
  }
  for (const room of rooms.values()) {
    const hostDead = !room.host || room.host.readyState !== WebSocket.OPEN;
    const guestCount = countOpenGuests(room);
    const idleTooLong = now - room.lastActivityMs > ROOM_IDLE_TTL_MS && guestCount === 0;
    if (hostDead || idleTooLong) {
      destroyRoom(room, true);
    }
  }
}, HEARTBEAT_INTERVAL_MS);
heartbeatTimer.unref();

// --- Safety & Graceful Shutdown ---
function shutdown(signal) {
  console.log(`Received ${signal}, shutting down cleanly...`);
  clearInterval(flushTimer);
  clearInterval(heartbeatTimer);
  if (roomsBroadcastTimer) clearTimeout(roomsBroadcastTimer);
  for (const ws of wss.clients) {
    try {
      ws.close(1001, 'Server restarting');
    } catch {
      ws.terminate();
    }
  }
  wss.close(() => {
    server.close(() => process.exit(0));
  });
  setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('uncaughtException', (err) => {
  console.error('Uncaught exception:', err && err.message ? err.message : err);
});
process.on('unhandledRejection', (err) => {
  console.error('Unhandled rejection:', err);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`KRONOS-7 4-Player Directory & Signaling Server v3.0 listening on port ${PORT}`);
});
