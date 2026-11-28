// 드래곤 레이드 3D — 방(코드) 단위 멀티플레이 서버
// 서버는 방 상태(보스 체력·진행 상태)와 파티원 상태를 모아 같은 방 사람들에게 나눠 준다.
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3600;
const PUBLIC_DIR = path.join(__dirname, 'public');
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

const DRAGON_HP = { fire: 45000, ice: 70000, abyss: 95000 };
const WEAPON_IDS = ['rusty_sword', 'ignis_greatsword', 'glacies_spear', 'abyss_blade'];
const MIN_PLAYERS = 2;
const MAX_PLAYERS = 6;
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const server = http.createServer((req, res) => {
  const urlPath = decodeURIComponent((req.url || '/').split('?')[0]);
  if (urlPath === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('ok');
  }
  const rel = urlPath === '/' ? 'index.html' : urlPath.replace(/^\/+/, '');
  const file = path.join(PUBLIC_DIR, rel);
  if (!file.startsWith(PUBLIC_DIR + path.sep)) {
    res.writeHead(403);
    return res.end();
  }
  // 전송량 줄이기: 글자 파일은 압축해서, 안 바뀐 파일은 다시 안 보냄(304)
  let f = cache.get(file);
  if (!f) {
    let raw;
    try { raw = fs.readFileSync(file); } catch (e) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end('not found');
    }
    const ext = path.extname(file);
    f = {
      type: MIME[ext] || 'application/octet-stream',
      raw,
      gz: /\.(html|js|css)$/.test(ext) ? zlib.gzipSync(raw, { level: 9 }) : null,
      tag: '"' + crypto.createHash('sha1').update(raw).digest('hex').slice(0, 16) + '"',
    };
    cache.set(file, f);
  }
  const head = { 'Content-Type': f.type, 'Cache-Control': 'no-cache', ETag: f.tag, Vary: 'Accept-Encoding' };
  if (req.headers['if-none-match'] === f.tag) { res.writeHead(304, head); return res.end(); }
  const gz = f.gz && /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  if (gz) head['Content-Encoding'] = 'gzip';
  res.writeHead(200, head);
  res.end(gz ? f.gz : f.raw);
});
const cache = new Map();

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
const rooms = new Map(); // code -> room
let nextId = 1;

const r2 = (v) => Math.round(v * 100) / 100;

function num(v, min, max, fallback) {
  return typeof v === 'number' && Number.isFinite(v) ? Math.min(max, Math.max(min, v)) : fallback;
}

function cleanName(v) {
  const s = String(v == null ? '' : v).replace(/[<>&"'`\\]/g, '').trim().slice(0, 12);
  return s || '모험가';
}

// 클라이언트가 보낸 내 상태에서 허용된 값만 골라 담는다
function applyPlayerData(p, d) {
  if (!d || typeof d !== 'object') return;
  if ('nickname' in d) p.nickname = cleanName(d.nickname);
  if ('level' in d) p.level = Math.round(num(d.level, 1, 999, 1));
  if ('weaponId' in d) p.weaponId = WEAPON_IDS.includes(d.weaponId) ? d.weaponId : 'rusty_sword';
  if ('ready' in d) p.ready = !!d.ready;
  if ('x' in d) p.x = r2(num(d.x, -40, 40, 0));
  if ('z' in d) p.z = r2(num(d.z, -40, 40, 14));
  if ('rotY' in d) p.rotY = r2(num(d.rotY, -1000, 1000, 0));
  if ('maxHp' in d) p.maxHp = Math.round(num(d.maxHp, 1, 1000000, 1400));
  if ('hp' in d) p.hp = Math.round(num(d.hp, 0, 1000000, 1400));
  if ('alive' in d) p.alive = !!d.alive;
}

function newPlayer(id, d) {
  const p = { id, nickname: '모험가', level: 1, weaponId: 'rusty_sword', ready: false, alive: true };
  applyPlayerData(p, d);
  p.ready = false;
  return p;
}

function roomView(room) {
  return {
    code: room.code,
    dragonId: room.dragonId,
    bossHp: room.bossHp,
    maxHp: room.maxHp,
    status: room.status,
    hostId: room.hostId,
    bossX: room.bossX,
    bossZ: room.bossZ,
    bossRotY: room.bossRotY,
    lastPattern: room.lastPattern,
  };
}

function playersView(room) {
  const out = {};
  room.members.forEach((m, id) => { out[id] = m.data; });
  return out;
}

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function broadcast(room, obj) {
  const text = JSON.stringify(obj);
  room.members.forEach((m) => { if (m.ws.readyState === 1) m.ws.send(text); });
}

// 전송량 줄이기: 방·파티 전체 정보는 바뀌었을 때만 보내고,
// 전투 중 계속 바뀌는 위치·체력은 달라진 것만 짧게(u) 보낸다.
const moveKey = (p) => p.x + ',' + p.z + ',' + p.rotY + ',' + p.hp;
const infoKey = (p) => [p.nickname, p.level, p.weaponId, p.ready, p.maxHp, p.alive].join('|');

function flush(room) {
  if (room.roomDirty) {
    room.roomDirty = false;
    room.bossMoved = false;
    broadcast(room, { t: 'room', room: roomView(room) });
  }
  if (room.playersDirty) {
    room.playersDirty = false;
    room.members.forEach((m) => { m.moved = false; });
    broadcast(room, { t: 'players', players: playersView(room) });
  }
  const b = room.bossMoved ? [room.bossX, room.bossZ, room.bossRotY, room.bossHp] : undefined;
  room.bossMoved = false;
  const moved = [];
  room.members.forEach((m) => { if (m.moved) { m.moved = false; moved.push(m); } });
  if (!b && !moved.length) return;
  room.members.forEach((m) => {
    let p;
    for (const o of moved) if (o !== m) (p || (p = {}))[o.data.id] = [o.data.x, o.data.z, o.data.rotY, o.data.hp];
    if (b || p) send(m.ws, { t: 'u', b, p });
  });
}

function makeCode() {
  for (;;) {
    let code = '';
    for (let i = 0; i < 6; i++) code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    if (!rooms.has(code)) return code;
  }
}

function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.members.delete(ws.id);
  if (room.members.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.hostId === ws.id) {
    room.hostId = room.members.keys().next().value; // 방장이 나가면 다음 사람이 방장
    room.roomDirty = true;
  }
  room.playersDirty = true;
  checkDefeat(room);
  flush(room);
}

function checkDefeat(room) {
  if (room.status !== 'playing') return;
  let anyAlive = false;
  room.members.forEach((m) => { if (m.data.alive !== false) anyAlive = true; });
  if (!anyAlive) {
    room.status = 'defeat';
    room.roomDirty = true;
  }
}

function enterRoom(ws, room, me) {
  ws.room = room;
  room.members.set(ws.id, { ws, data: newPlayer(ws.id, me) });
  send(ws, { t: 'joined', code: room.code, room: roomView(room), players: playersView(room) });
  room.playersDirty = true;
  flush(room);
}

const handlers = {
  create(ws, m) {
    leaveRoom(ws);
    const dragonId = DRAGON_HP[m.dragonId] ? m.dragonId : 'fire';
    const room = {
      code: makeCode(),
      dragonId,
      bossHp: DRAGON_HP[dragonId],
      maxHp: DRAGON_HP[dragonId],
      status: 'waiting',
      hostId: ws.id,
      bossX: 0,
      bossZ: -6,
      bossRotY: 0,
      lastPattern: null,
      members: new Map(),
      roomDirty: false,
      playersDirty: false,
    };
    rooms.set(room.code, room);
    enterRoom(ws, room, m.me);
  },

  join(ws, m) {
    const code = String(m.code || '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) return send(ws, { t: 'err', msg: '그런 방 코드가 없어요. 코드를 다시 확인해 주세요!' });
    if (room === ws.room) return;
    if (room.status !== 'waiting') return send(ws, { t: 'err', msg: '이미 레이드가 시작된 방이에요.' });
    if (room.members.size >= MAX_PLAYERS) return send(ws, { t: 'err', msg: '방이 가득 찼어요 (최대 6명).' });
    leaveRoom(ws);
    enterRoom(ws, room, m.me);
  },

  me(ws, m) {
    const room = ws.room;
    if (!room) return;
    const member = room.members.get(ws.id);
    if (!member) return;
    const info = infoKey(member.data), mv = moveKey(member.data);
    applyPlayerData(member.data, m.d);
    if (infoKey(member.data) !== info) room.playersDirty = true;
    else if (moveKey(member.data) !== mv) member.moved = true;
    checkDefeat(room);
  },

  start(ws) {
    const room = ws.room;
    if (!room || room.hostId !== ws.id || room.status !== 'waiting') return;
    const list = [...room.members.values()];
    if (list.length < MIN_PLAYERS || list.length > MAX_PLAYERS || !list.every((x) => x.data.ready)) {
      return send(ws, { t: 'err', msg: '2~6명의 파티원 전원이 준비 완료여야 시작할 수 있어요!' });
    }
    room.status = 'playing';
    room.bossHp = room.maxHp;
    list.forEach((x) => { x.data.alive = true; });
    room.roomDirty = true;
    flush(room);
  },

  dmg(ws, m) {
    const room = ws.room;
    if (!room || room.status !== 'playing') return;
    const n = Math.round(num(m.n, 1, 50000, 0));
    if (n <= 0) return;
    room.bossHp = Math.max(0, room.bossHp - n); // 보스 체력은 줄어들기만 한다
    if (room.bossHp <= 0) room.status = 'victory';
    if (room.status === 'victory') { room.roomDirty = true; flush(room); }
    else room.bossMoved = true;
  },

  boss(ws, m) {
    const room = ws.room;
    if (!room || room.hostId !== ws.id || room.status !== 'playing') return;
    const bx = room.bossX, bz = room.bossZ, br = room.bossRotY;
    room.bossX = r2(num(m.x, -40, 40, room.bossX));
    room.bossZ = r2(num(m.z, -40, 40, room.bossZ));
    room.bossRotY = r2(num(m.rotY, -1000, 1000, room.bossRotY));
    if (room.bossX !== bx || room.bossZ !== bz || room.bossRotY !== br) room.bossMoved = true;
    const p = m.pattern;
    if (p && typeof p === 'object') {
      room.lastPattern = {
        id: num(p.id, 0, Number.MAX_SAFE_INTEGER, Date.now()),
        type: Math.round(num(p.type, 1, 3, 1)),
        x: num(p.x, -40, 40, 0),
        z: num(p.z, -40, 40, 0),
        angle: num(p.angle, -10, 10, 0),
        zones: (Array.isArray(p.zones) ? p.zones : []).slice(0, MAX_PLAYERS).map((zn) => ({
          x: num(zn && zn.x, -40, 40, 0),
          z: num(zn && zn.z, -40, 40, 0),
        })),
      };
      room.roomDirty = true; // 새 패턴은 방 정보 전체로 알림
    }
  },

  leave(ws) {
    leaveRoom(ws);
  },

  ping() {},
};

wss.on('connection', (ws) => {
  ws.id = 'p' + (nextId++) + Math.random().toString(36).slice(2, 8);
  ws.room = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  send(ws, { t: 'hello', id: ws.id });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    const h = Object.prototype.hasOwnProperty.call(handlers, m.t) ? handlers[m.t] : null;
    if (!h) return;
    try { h(ws, m); } catch (e) { console.error('handler error', m.t, e); }
  });

  ws.on('close', () => leaveRoom(ws));
  ws.on('error', () => {});
});

// 0.15초마다 바뀐 것만 한꺼번에 내보낸다
setInterval(() => { rooms.forEach(flush); }, 150);

// 끊긴 연결 정리
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 30000);

server.listen(PORT, () => console.log(`dragon-raid listening on ${PORT}`));
