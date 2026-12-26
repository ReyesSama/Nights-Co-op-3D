'use strict';

/**
 * Nightscoop High-Performance WebSocket Multiplayer Relay Server v2.1
 * - Zero database, zero Firebase, zero daily quota
 * - Ultra-low latency: TCP_NODELAY, TCP KeepAlive, compression OFF, O(1) room routing
 * - Anti-freeze backpressure:
 *     * World (W) & Input (I): immediate send when clear; latest-only coalescing when peer stalls
 *     * Voice (V): immediate send when clear; drop stale frames instead of queueing lag
 * - Debounced cached lobby broadcasts (zero ROOMS storm)
 * - Per-socket rate limiting, per-IP connection guard, fast zombie-socket cleanup
 * - Graceful shutdown & live /health metrics
 *
 * Protocol (100% compatible with CustomRelayTransport.kt):
 *   Client -> Server:
 *     LIST
 *     CREATE|<roomCode>|<hostName>|<night>|<passwordHash>
 *     JOIN|<roomCode>|<guestName>|<passwordHash>
 *     W|<roomCode>|<worldPayload>
 *     I|<roomCode>|<inputPayload>
 *     V|<roomCode>|<seq>|<voicePayload>
 *     LV|<roomCode>
 *     PING
 *
 *   Server -> Client:
 *     ROOMS|<code,hostName,night,hasPw,p2Connected;...>
 *     CREATE_OK|<roomCode>
 *     CREATE_ERR|<roomCode>|<reason>
 *     JOIN_OK|<roomCode>|<guestName>
 *     JOIN_ERR|<roomCode>|<reason>
 *     W|<roomCode>|<worldPayload>
 *     I|<roomCode>|<inputPayload>
 *     V|<roomCode>|<seq>|<voicePayload>
 *     LV|<roomCode>|<H|G>
 *     PONG
 */

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

// --- Tunable Configuration ---
const PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_ROOMS = parseInt(process.env.MAX_ROOMS || '2000', 10);
const MAX_CLIENTS_PER_IP = parseInt(process.env.MAX_CLIENTS_PER_IP || '20', 10);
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
const MAX_REALTIME_PER_SEC = 60;               // W or I (~16-20 Hz stream + critical door bursts)
const MAX_VOICE_PER_SEC = 45;                  // V (normal voice sends ~10-20 Hz)
const MAX_CTRL_PER_SEC = 10;                   // LIST / CREATE / JOIN / LV / PING

const SEND_OPTS = { binary: false, compress: false, fin: true };

// --- Runtime State ---
/** @type {Map<string, Room>} */
const rooms = new Map();
/** @type {Set<WebSocket>} */
const lobbySubscribers = new Set();
/** @type {Map<string, number>} */
const ipConnectionCount = new Map();
/** @type {Set<Room>} */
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

function sendOrCoalesceState(room, isHostTarget, msg) {
  const target = isHostTarget ? room.host : room.guest;
  if (!target || target.readyState !== WebSocket.OPEN) return;

  if (target.bufferedAmount > SLOW_CLIENT_DROP_LIMIT) {
    stats.kickedSlow++;
    forceDisconnect(target);
    return;
  }

  if (target.bufferedAmount <= REALTIME_IMMEDIATE_LIMIT) {
    if (isHostTarget) room.pendingInput = null;
    else room.pendingWorld = null;
    try {
      target.send(msg, SEND_OPTS);
    } catch {
      // Ignore closed socket race
    }
    return;
  }

  // Peer socket momentarily busy: keep ONLY the latest packet (zero lag backlog!)
  if (isHostTarget) {
    if (room.pendingInput !== null) stats.coalescedState++;
    room.pendingInput = msg;
  } else {
    if (room.pendingWorld !== null) stats.coalescedState++;
    room.pendingWorld = msg;
  }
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
    entries.push(
      room.code + ',' +
      room.hostName + ',' +
      room.night + ',' +
      (room.passwordHash ? '1' : '0') + ',' +
      (room.guest && room.guest.readyState === WebSocket.OPEN ? '1' : '0')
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
function destroyRoom(room, notifyGuest) {
  if (!room || room.closed) return;
  room.closed = true;
  room.pendingWorld = null;
  room.pendingInput = null;
  roomsWithPending.delete(room);
  rooms.delete(room.code);

  if (room.host) {
    room.host._room = null;
    room.host._role = null;
  }
  if (room.guest) {
    const g = room.guest;
    room.guest = null;
    g._room = null;
    g._role = null;
    if (notifyGuest && g.readyState === WebSocket.OPEN) {
      safeSend(g, 'LV|' + room.code + '|H');
      lobbySubscribers.add(g);
    }
  }
  scheduleBroadcastRooms();
}

function leaveCurrentRoom(ws) {
  const room = ws._room;
  if (!room) return;
  const role = ws._role;
  ws._room = null;
  ws._role = null;

  if (room.closed) return;

  if (role === 'H' && room.host === ws) {
    room.host = null;
    destroyRoom(room, true);
  } else if (role === 'G' && room.guest === ws) {
    room.guest = null;
    room.pendingWorld = null;
    room.lastActivityMs = Date.now();
    if (room.host && room.host.readyState === WebSocket.OPEN) {
      safeSend(room.host, 'LV|' + room.code + '|G');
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
      if (r.guest && r.guest.readyState === WebSocket.OPEN) playingRooms++;
    }
    const mem = process.memoryUsage();
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
    });
    res.end(
      JSON.stringify({
        ok: true,
        version: '2.1.0',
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

    // Hot path 1: W (World state: Host -> Guest) — O(1), zero regex/split/upper
    if (c0 === 87 /* 'W' */ && text.charCodeAt(1) === 124 /* '|' */) {
      const room = ws._room;
      if (!room || room.closed || ws._role !== 'H') return;
      if (!checkRateLimit(ws, 'rt')) return;
      room.lastActivityMs = Date.now();
      sendOrCoalesceState(room, false, text);
      return;
    }

    // Hot path 2: I (Guest Input: Guest -> Host) — O(1), zero regex/split/upper
    if (c0 === 73 /* 'I' */ && text.charCodeAt(1) === 124 /* '|' */) {
      const room = ws._room;
      if (!room || room.closed || ws._role !== 'G') return;
      if (!checkRateLimit(ws, 'rt')) return;
      room.lastActivityMs = Date.now();
      sendOrCoalesceState(room, true, text);
      return;
    }

    // Hot path 3: V (Live Voice: peer <-> peer) — O(1), drop if stale
    if (c0 === 86 /* 'V' */ && text.charCodeAt(1) === 124 /* '|' */) {
      const room = ws._room;
      if (!room || room.closed) return;
      if (!checkRateLimit(ws, 'v')) return;
      room.lastActivityMs = Date.now();
      if (ws._role === 'H') {
        safeSendVoice(room.guest, text);
      } else if (ws._role === 'G') {
        safeSendVoice(room.host, text);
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
        guest: null,
        hostName,
        night,
        passwordHash,
        lastActivityMs: Date.now(),
        pendingWorld: null,
        pendingInput: null,
        closed: false,
      };
      rooms.set(code, room);
      ws._room = room;
      ws._role = 'H';

      safeSend(ws, 'CREATE_OK|' + code);
      scheduleBroadcastRooms();
      return;
    }

    if (cmd === 'JOIN') {
      const parts = text.split('|');
      const code = (parts[1] || '').trim().toUpperCase();
      const guestName = sanitize(parts[2] || 'Güvenlik 2', 18) || 'Güvenlik 2';
      const passwordHash = (parts[3] || '').trim().slice(0, 64);

      const room = rooms.get(code);
      if (!room || room.closed || !room.host || room.host.readyState !== WebSocket.OPEN) {
        safeSend(ws, 'JOIN_ERR|' + code + '|NOT_FOUND');
        return;
      }
      if (room.guest && room.guest !== ws && room.guest.readyState === WebSocket.OPEN) {
        safeSend(ws, 'JOIN_ERR|' + code + '|ROOM_FULL');
        return;
      }
      if (room.passwordHash && room.passwordHash !== passwordHash) {
        safeSend(ws, 'JOIN_ERR|' + code + '|WRONG_PW');
        return;
      }

      leaveCurrentRoom(ws);
      lobbySubscribers.delete(ws);

      room.guest = ws;
      room.lastActivityMs = Date.now();
      room.pendingWorld = null;
      room.pendingInput = null;
      ws._room = room;
      ws._role = 'G';

      safeSend(ws, 'JOIN_OK|' + code + '|' + guestName);
      safeSend(room.host, 'JOIN_OK|' + code + '|' + guestName);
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
    if (room.pendingWorld !== null) {
      const g = room.guest;
      if (!g || g.readyState !== WebSocket.OPEN) {
        room.pendingWorld = null;
      } else if (g.bufferedAmount <= REALTIME_IMMEDIATE_LIMIT) {
        const msg = room.pendingWorld;
        room.pendingWorld = null;
        try {
          g.send(msg, SEND_OPTS);
        } catch {
          // Ignore
        }
      }
    }
    if (room.pendingInput !== null) {
      const h = room.host;
      if (!h || h.readyState !== WebSocket.OPEN) {
        room.pendingInput = null;
      } else if (h.bufferedAmount <= REALTIME_IMMEDIATE_LIMIT) {
        const msg = room.pendingInput;
        room.pendingInput = null;
        try {
          h.send(msg, SEND_OPTS);
        } catch {
          // Ignore
        }
      }
    }
    if (room.pendingWorld === null && room.pendingInput === null) {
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
    const idleTooLong = now - room.lastActivityMs > ROOM_IDLE_TTL_MS && !room.guest;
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
  console.log(`Nightscoop Relay Server v2.1 listening on port ${PORT} (no Firebase, no quota)`);
});
