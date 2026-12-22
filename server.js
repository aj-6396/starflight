const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const ROOT = __dirname;
const MAX_PLAYERS = 12;

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.mp3': 'audio/mpeg',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

const FOES_PAY = { Dart: 150, Wasp: 250, Brute: 700, Lancer: 500 };

const server = http.createServer((req, res) => {
  const urlPath = decodeURIComponent((req.url || '/').split('?')[0]);
  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  const rel = urlPath === '/' ? 'Starflight.html' : urlPath.replace(/^\/+/, '');
  const fullPath = path.resolve(ROOT, rel);
  if (!fullPath.startsWith(ROOT + path.sep) && fullPath !== path.join(ROOT, 'Starflight.html')) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  fs.stat(fullPath, (err, stat) => {
    if (err || !stat.isFile()) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }

    const ext = path.extname(fullPath).toLowerCase();
    const contentType = MIME[ext] || 'application/octet-stream';
    const cacheControl = ext === '.html' ? 'public, max-age=0, must-revalidate' : 'public, max-age=31536000, immutable';
    const range = req.headers.range;

    if (range) {
      const match = /^bytes=(\d*)-(\d*)$/.exec(range);
      if (!match) {
        res.writeHead(416);
        res.end();
        return;
      }
      const start = match[1] ? parseInt(match[1], 10) : 0;
      const end = match[2] ? Math.min(parseInt(match[2], 10), stat.size - 1) : stat.size - 1;
      if (start > end || start >= stat.size) {
        res.writeHead(416, { 'Content-Range': `bytes */${stat.size}` });
        res.end();
        return;
      }
      res.writeHead(206, {
        'Content-Type': contentType,
        'Content-Range': `bytes ${start}-${end}/${stat.size}`,
        'Accept-Ranges': 'bytes',
        'Content-Length': end - start + 1,
        'Cache-Control': cacheControl,
      });
      fs.createReadStream(fullPath, { start, end }).pipe(res);
      return;
    }

    res.writeHead(200, {
      'Content-Type': contentType,
      'Content-Length': stat.size,
      'Accept-Ranges': 'bytes',
      'Cache-Control': cacheControl,
    });
    fs.createReadStream(fullPath).pipe(res);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });
const rooms = new Map();
let nextClientId = 1;

function makeCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  do {
    code = '';
    for (let i = 0; i < 4; i++) code += chars[Math.floor(Math.random() * chars.length)];
  } while (rooms.has(code));
  return code;
}

function cleanName(raw, fallback) {
  const s = String(raw || '').trim().replace(/\s+/g, ' ').slice(0, 18);
  return s || fallback;
}

function send(ws, msg) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(msg));
  }
}

function broadcast(room, msg, excludeId = null) {
  const data = JSON.stringify(msg);
  for (const [id, p] of room.players) {
    if (id !== excludeId && p.ws.readyState === WebSocket.OPEN) {
      p.ws.send(data);
    }
  }
}

function publicRoomsList() {
  const list = [];
  for (const room of rooms.values()) {
    if (!room.isPublic) continue;
    const host = room.players.get(room.hostId);
    list.push({
      code: room.code,
      mode: room.mode,
      count: room.players.size,
      max: MAX_PLAYERS,
      hostName: host ? host.name : 'Pilot',
    });
  }
  return list;
}

function serializePlayer(p) {
  return {
    id: p.id,
    name: p.name,
    ship: p.ship,
    pos: p.pos,
    quat: p.quat,
    speed: p.speed,
    shield: p.shield,
    maxShield: p.maxShield,
    alive: p.alive,
    kills: p.kills,
    deaths: p.deaths,
    gates: p.gates,
  };
}

function leaveCurrentRoom(client) {
  if (!client.roomCode) return;
  const room = rooms.get(client.roomCode);
  client.roomCode = null;
  if (!room) return;

  room.players.delete(client.id);
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }

  broadcast(room, { type: 'player_left', id: client.id, name: client.name });

  if (room.hostId === client.id) {
    const nextHost = room.players.values().next().value;
    room.hostId = nextHost.id;
    broadcast(room, { type: 'host_changed', hostId: room.hostId, hostName: nextHost.name });
  }
}

function spawnPosForPlayer(index) {
  const angle = (index * 2.39996) % (Math.PI * 2);
  const dist = 45 + (index % 4) * 20;
  return [Math.cos(angle) * dist, ((index % 3) - 1) * 12, Math.sin(angle) * dist];
}

wss.on('connection', (ws) => {
  const client = {
    id: 'p' + nextClientId++,
    ws,
    roomCode: null,
    name: 'Pilot',
    ship: 0,
    isAlive: true,
    rateWindow: Date.now(),
    rateCount: 0,
  };

  send(ws, { type: 'welcome', id: client.id, rooms: publicRoomsList() });

  ws.on('pong', () => {
    client.isAlive = true;
  });

  ws.on('message', (raw) => {
    const now = Date.now();
    if (now - client.rateWindow >= 1000) {
      client.rateWindow = now;
      client.rateCount = 0;
    }
    if (++client.rateCount > 60) return;

    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'list_rooms') {
      send(ws, { type: 'rooms', rooms: publicRoomsList() });
      return;
    }

    if (msg.type === 'create_room') {
      leaveCurrentRoom(client);
      const mode = msg.mode === 'pvp' ? 'pvp' : 'coop';
      const isPublic = msg.isPublic !== false;
      const code = makeCode();
      client.name = cleanName(msg.name, `Pilot-${client.id.slice(1)}`);
      client.ship = Number.isInteger(msg.ship) ? Math.max(0, Math.min(3, msg.ship)) : 0;

      const worldSeed = Math.floor(Math.random() * 0x7fffffff) || 1337;
      const gatePos = [0, 0, -380];
      const room = {
        code,
        mode,
        isPublic,
        worldSeed,
        hostId: client.id,
        gatePos,
        players: new Map(),
      };

      const player = {
        id: client.id,
        ws,
        name: client.name,
        ship: client.ship,
        pos: [0, 0, 0],
        quat: [0, 0, 0, 1],
        speed: 60,
        shield: 100,
        maxShield: 100,
        alive: true,
        kills: 0,
        deaths: 0,
        gates: 0,
      };
      room.players.set(client.id, player);
      rooms.set(code, room);
      client.roomCode = code;

      send(ws, {
        type: 'room_joined',
        code,
        mode,
        isPublic,
        worldSeed,
        hostId: room.hostId,
        gatePos: room.gatePos,
        selfId: client.id,
        spawnPos: player.pos,
        players: [serializePlayer(player)],
      });
      return;
    }

    if (msg.type === 'join_room') {
      const code = String(msg.code || '').trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        send(ws, { type: 'error', message: `Room "${code}" not found.` });
        return;
      }
      if (room.players.size >= MAX_PLAYERS) {
        send(ws, { type: 'error', message: `Room "${code}" is full.` });
        return;
      }

      leaveCurrentRoom(client);
      client.name = cleanName(msg.name, `Pilot-${client.id.slice(1)}`);
      client.ship = Number.isInteger(msg.ship) ? Math.max(0, Math.min(3, msg.ship)) : 0;

      const spawnPos = spawnPosForPlayer(room.players.size);
      const player = {
        id: client.id,
        ws,
        name: client.name,
        ship: client.ship,
        pos: spawnPos,
        quat: [0, 0, 0, 1],
        speed: 60,
        shield: 100,
        maxShield: 100,
        alive: true,
        kills: 0,
        deaths: 0,
        gates: 0,
      };
      room.players.set(client.id, player);
      client.roomCode = code;

      send(ws, {
        type: 'room_joined',
        code,
        mode: room.mode,
        isPublic: room.isPublic,
        worldSeed: room.worldSeed,
        hostId: room.hostId,
        gatePos: room.gatePos,
        selfId: client.id,
        spawnPos,
        players: [...room.players.values()].map(serializePlayer),
      });

      broadcast(room, { type: 'player_joined', player: serializePlayer(player) }, client.id);
      return;
    }

    if (msg.type === 'leave_room') {
      leaveCurrentRoom(client);
      send(ws, { type: 'rooms', rooms: publicRoomsList() });
      return;
    }

    const room = client.roomCode ? rooms.get(client.roomCode) : null;
    if (!room) return;
    const self = room.players.get(client.id);
    if (!self) return;

    switch (msg.type) {
      case 'update_ship': {
        self.ship = Number.isInteger(msg.ship) ? Math.max(0, Math.min(3, msg.ship)) : self.ship;
        self.name = cleanName(msg.name, self.name);
        client.ship = self.ship;
        client.name = self.name;
        broadcast(room, { type: 'player_meta', id: self.id, ship: self.ship, name: self.name }, self.id);
        break;
      }

      case 'state': {
        if (Array.isArray(msg.pos) && msg.pos.length === 3) self.pos = msg.pos;
        if (Array.isArray(msg.quat) && msg.quat.length === 4) self.quat = msg.quat;
        if (typeof msg.speed === 'number') self.speed = msg.speed;
        if (typeof msg.shield === 'number') self.shield = msg.shield;
        if (typeof msg.maxShield === 'number') self.maxShield = msg.maxShield;
        if (typeof msg.alive === 'boolean') self.alive = msg.alive;
        broadcast(
          room,
          {
            type: 'player_state',
            id: self.id,
            pos: self.pos,
            quat: self.quat,
            speed: self.speed,
            shield: self.shield,
            maxShield: self.maxShield,
            alive: self.alive,
          },
          self.id
        );
        break;
      }

      case 'fire': {
        if (Array.isArray(msg.shots)) {
          broadcast(room, { type: 'player_fire', id: self.id, shots: msg.shots.slice(0, 4) }, self.id);
        }
        break;
      }

      case 'missile': {
        if (Array.isArray(msg.missiles)) {
          broadcast(room, { type: 'player_missile', id: self.id, missiles: msg.missiles.slice(0, 2) }, self.id);
        }
        break;
      }

      case 'player_hit': {
        if (room.mode !== 'pvp') return;
        const target = room.players.get(msg.targetId);
        if (!target || !target.alive || target.id === self.id) return;
        const weapon = msg.weapon === 'missile' ? 'missile' : 'laser';
        const dmg = weapon === 'missile' ? 45 : 12;
        send(target.ws, {
          type: 'you_hit',
          fromId: self.id,
          fromName: self.name,
          dmg,
          weapon,
        });
        break;
      }

      case 'player_died': {
        self.alive = false;
        self.deaths += 1;
        let killer = null;
        if (msg.killerId && room.players.has(msg.killerId) && msg.killerId !== self.id) {
          killer = room.players.get(msg.killerId);
          killer.kills += 1;
        }
        broadcast(room, {
          type: 'player_killed',
          victimId: self.id,
          victimName: self.name,
          killerId: killer ? killer.id : null,
          killerName: killer ? killer.name : null,
          weapon: msg.weapon || 'collision',
          scores: [...room.players.values()].map((p) => ({
            id: p.id,
            kills: p.kills,
            deaths: p.deaths,
            gates: p.gates,
          })),
        });
        break;
      }

      case 'player_respawn': {
        self.alive = true;
        if (Array.isArray(msg.pos)) self.pos = msg.pos;
        if (Array.isArray(msg.quat)) self.quat = msg.quat;
        if (typeof msg.shield === 'number') self.shield = msg.shield;
        broadcast(
          room,
          { type: 'player_respawned', id: self.id, pos: self.pos, quat: self.quat, shield: self.shield },
          self.id
        );
        break;
      }

      case 'rock_destroyed': {
        broadcast(
          room,
          { type: 'rock_sync', idx: msg.idx, pos: msg.pos, r: msg.r, hp: msg.hp, byId: self.id },
          self.id
        );
        break;
      }

      case 'gate_clear': {
        if (Array.isArray(msg.nextPos) && msg.nextPos.length === 3) {
          room.gatePos = msg.nextPos;
          self.gates += 1;
          broadcast(room, {
            type: 'gate_moved',
            byId: self.id,
            byName: self.name,
            nextPos: room.gatePos,
            gates: self.gates,
          });
        }
        break;
      }

      case 'foes_state': {
        if (room.mode === 'coop' && room.hostId === self.id && Array.isArray(msg.foes)) {
          broadcast(room, { type: 'foes_sync', foes: msg.foes }, self.id);
        }
        break;
      }

      case 'foe_shoot': {
        if (room.mode === 'coop' && room.hostId === self.id && Array.isArray(msg.bolts)) {
          broadcast(room, { type: 'foe_bolts', bolts: msg.bolts }, self.id);
        }
        break;
      }

      case 'foe_hit': {
        if (room.mode !== 'coop') return;
        const host = room.players.get(room.hostId);
        if (host && host.id !== self.id) {
          send(host.ws, {
            type: 'foe_damage',
            foeId: msg.foeId,
            dmg: Math.max(1, Math.min(50, Number(msg.dmg) || 1)),
            fromId: self.id,
            fromName: self.name,
            weapon: msg.weapon || 'laser',
          });
        }
        break;
      }

      case 'foe_killed': {
        if (room.mode === 'coop' && room.hostId === self.id) {
          if (msg.killerId && room.players.has(msg.killerId)) {
            room.players.get(msg.killerId).kills += 1;
          }
          broadcast(room, {
            type: 'foe_destroyed',
            foeId: msg.foeId,
            kind: msg.kind,
            pay: FOES_PAY[msg.kind] || 150,
            killerId: msg.killerId,
            killerName: msg.killerName,
            pos: msg.pos,
            size: msg.size,
          });
        }
        break;
      }

      case 'chat': {
        const text = String(msg.text || '').trim().slice(0, 120);
        if (!text) return;
        broadcast(room, { type: 'chat', id: self.id, name: self.name, text });
        break;
      }
    }
  });

  ws.on('close', () => {
    leaveCurrentRoom(client);
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`Starflight multiplayer server listening on http://localhost:${PORT}`);
});
