'use strict';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_PAYLOAD_BYTES = 16 * 1024;
const ROOM_IDLE_TTL_MS = 10 * 60 * 1000;
const HEARTBEAT_INTERVAL_MS = 25 * 1000;

/** @type {Map<string, Room>} */
const rooms = new Map();
/** @type {Set<WebSocket>} */
const lobbySubscribers = new Set();

function sanitize(raw, maxLen = 24) {
  return String(raw || '')
    .replace(/[|;,\r\n]/g, ' ')
    .trim()
    .slice(0, maxLen);
}

function isValidCode(code) {
  return /^[A-Z0-9]{6}$/.test(code);
}

function safeSend(ws, msg) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(msg);
  }
}

function buildRoomsPayload() {
  const entries = [];
  for (const room of rooms.values()) {
    if (!room.host || room.host.readyState !== WebSocket.OPEN) continue;
    entries.push(
      [
        room.code,
        room.hostName,
        String(room.night),
        room.passwordHash ? '1' : '0',
        room.guest && room.guest.readyState === WebSocket.OPEN ? '1' : '0',
      ].join(',')
    );
  }
  return `ROOMS|${entries.join(';')}`;
}

function broadcastRooms() {
  if (lobbySubscribers.size === 0) return;
  const payload = buildRoomsPayload();
  for (const client of lobbySubscribers) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    } else {
      lobbySubscribers.delete(client);
    }
  }
}

function leaveCurrentRoom(ws) {
  const code = ws._roomCode;
  if (!code) return;
  ws._roomCode = null;
  const room = rooms.get(code);
  if (!room) return;

  if (room.host === ws) {
    if (room.guest && room.guest.readyState === WebSocket.OPEN) {
      safeSend(room.guest, `LV|${code}|H`);
      room.guest._roomCode = null;
    }
    rooms.delete(code);
    broadcastRooms();
  } else if (room.guest === ws) {
    room.guest = null;
    room.lastActivityMs = Date.now();
    if (room.host && room.host.readyState === WebSocket.OPEN) {
      safeSend(room.host, `LV|${code}|G`);
    }
    broadcastRooms();
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        ok: true,
        rooms: rooms.size,
        clients: wss ? wss.clients.size : 0,
        uptimeSec: Math.floor(process.uptime()),
      })
    );
    return;
  }
  res.writeHead(404);
  res.end('Not Found');
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD_BYTES,
});

wss.on('connection', (ws) => {
  ws._isAlive = true;
  ws._roomCode = null;
  lobbySubscribers.add(ws);
  safeSend(ws, buildRoomsPayload());

  ws.on('pong', () => {
    ws._isAlive = true;
  });

  ws.on('message', (data) => {
    ws._isAlive = true;
    const text = typeof data === 'string' ? data : data.toString('utf8');
    if (!text) return;

    const firstSep = text.indexOf('|');
    const cmd = firstSep === -1 ? text : text.slice(0, firstSep);

    if (cmd === 'PING') {
      safeSend(ws, 'PONG');
      return;
    }

    if (cmd === 'LIST') {
      lobbySubscribers.add(ws);
      safeSend(ws, buildRoomsPayload());
      return;
    }

    if (cmd === 'CREATE') {
      const parts = text.split('|');
      const code = (parts[1] || '').trim().toUpperCase();
      const hostName = sanitize(parts[2] || 'Güvenlik 1', 18) || 'Güvenlik 1';
      const night = Math.min(7, Math.max(1, parseInt(parts[3] || '1', 10) || 1));
      const passwordHash = (parts[4] || '').trim().slice(0, 64);

      if (!isValidCode(code)) {
        safeSend(ws, `CREATE_ERR|${code}|INVALID_CODE`);
        return;
      }
      if (rooms.has(code)) {
        safeSend(ws, `CREATE_ERR|${code}|CODE_TAKEN`);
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
      };
      rooms.set(code, room);
      ws._roomCode = code;

      safeSend(ws, `CREATE_OK|${code}`);
      broadcastRooms();
      return;
    }

    if (cmd === 'JOIN') {
      const parts = text.split('|');
      const code = (parts[1] || '').trim().toUpperCase();
      const guestName = sanitize(parts[2] || 'Güvenlik 2', 18) || 'Güvenlik 2';
      const passwordHash = (parts[3] || '').trim().slice(0, 64);

      const room = rooms.get(code);
      if (!room || !room.host || room.host.readyState !== WebSocket.OPEN) {
        safeSend(ws, `JOIN_ERR|${code}|NOT_FOUND`);
        return;
      }
      if (room.guest && room.guest !== ws && room.guest.readyState === WebSocket.OPEN) {
        safeSend(ws, `JOIN_ERR|${code}|ROOM_FULL`);
        return;
      }
      if (room.passwordHash && room.passwordHash !== passwordHash) {
        safeSend(ws, `JOIN_ERR|${code}|WRONG_PW`);
        return;
      }

      leaveCurrentRoom(ws);
      lobbySubscribers.delete(ws);

      room.guest = ws;
      room.lastActivityMs = Date.now();
      ws._roomCode = code;

      safeSend(ws, `JOIN_OK|${code}|${guestName}`);
      safeSend(room.host, `JOIN_OK|${code}|${guestName}`);
      broadcastRooms();
      return;
    }

    if (cmd === 'LV') {
      leaveCurrentRoom(ws);
      lobbySubscribers.add(ws);
      safeSend(ws, buildRoomsPayload());
      return;
    }

    if (cmd === 'W') {
      const secondSep = text.indexOf('|', firstSep + 1);
      if (secondSep === -1) return;
      const code = text.slice(firstSep + 1, secondSep).toUpperCase();
      const room = rooms.get(code);
      if (!room || room.host !== ws) return;
      room.lastActivityMs = Date.now();
      if (room.guest && room.guest.readyState === WebSocket.OPEN) {
        room.guest.send(text);
      }
      return;
    }

    if (cmd === 'I') {
      const secondSep = text.indexOf('|', firstSep + 1);
      if (secondSep === -1) return;
      const code = text.slice(firstSep + 1, secondSep).toUpperCase();
      const room = rooms.get(code);
      if (!room || room.guest !== ws) return;
      room.lastActivityMs = Date.now();
      if (room.host && room.host.readyState === WebSocket.OPEN) {
        room.host.send(text);
      }
      return;
    }

    if (cmd === 'V') {
      const secondSep = text.indexOf('|', firstSep + 1);
      if (secondSep === -1) return;
      const code = text.slice(firstSep + 1, secondSep).toUpperCase();
      const room = rooms.get(code);
      if (!room) return;
      room.lastActivityMs = Date.now();
      if (room.host === ws && room.guest && room.guest.readyState === WebSocket.OPEN) {
        room.guest.send(text);
      } else if (room.guest === ws && room.host && room.host.readyState === WebSocket.OPEN) {
        room.host.send(text);
      }
    }
  });

  ws.on('close', () => {
    lobbySubscribers.delete(ws);
    leaveCurrentRoom(ws);
  });

  ws.on('error', () => {
    lobbySubscribers.delete(ws);
    leaveCurrentRoom(ws);
  });
});

setInterval(() => {
  const now = Date.now();
  for (const ws of wss.clients) {
    if (!ws._isAlive) {
      lobbySubscribers.delete(ws);
      leaveCurrentRoom(ws);
      ws.terminate();
      continue;
    }
    ws._isAlive = false;
    ws.ping();
  }
  for (const [code, room] of rooms.entries()) {
    const hostDead = !room.host || room.host.readyState !== WebSocket.OPEN;
    const idleTooLong = now - room.lastActivityMs > ROOM_IDLE_TTL_MS && !room.guest;
    if (hostDead || idleTooLong) {
      if (room.guest && room.guest.readyState === WebSocket.OPEN) {
        safeSend(room.guest, `LV|${code}|H`);
        room.guest._roomCode = null;
      }
      rooms.delete(code);
    }
  }
  broadcastRooms();
}, HEARTBEAT_INTERVAL_MS).unref();

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Nightscoop Relay Server listening on port ${PORT} (no Firebase, no quota)`);
});
