'use strict';
/**
 * 塔を登る3Dマルチオンラインゲーム — 試作サーバー
 *
 * 依存ゼロ（Node.js標準ライブラリのみ）。
 * 同期方式: SSE（EventSource）でサーバー→クライアント配信、
 *           POST でクライアント→サーバー送信。
 *
 * 部屋コード方式（4文字）、1部屋 最大4人、ソロ可。
 * ステージ状態（クリスタル・扉・クリア）はサーバーが正とする。
 */

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const PORT = Number(process.env.PORT) || 3000;
const PUBLIC_DIR = path.join(__dirname, 'public');

const MAX_PLAYERS = 4;
const PLAYABLE_STAGES = new Set([1]); // 試作では1Fのみ。階層追加時はここへ足す
const CRYSTAL_COUNT = 3;
const ROOM_IDLE_MS = 5 * 60 * 1000; // 接続者ゼロでこの時間放置された部屋を掃除
const DISCONNECT_GRACE_MS = 30 * 1000; // SSE切断後、再接続を待つ猶予

// プレイヤーの色（入室順）。クライアント側パレットと対応
const PLAYER_COLORS = ['#55D6F5', '#FFB35C', '#9BE15D', '#FF8FAB'];

// 出現位置（ロビー / ステージ入口）。人数分のオフセット
const LOBBY_SPAWNS = [
  { x: 0, y: 0, z: 9, ry: Math.PI },
  { x: -2.2, y: 0, z: 10, ry: Math.PI },
  { x: 2.2, y: 0, z: 10, ry: Math.PI },
  { x: 0, y: 0, z: 11.5, ry: Math.PI },
];
const STAGE_SPAWNS = [
  { x: 0, y: 0, z: 13.5, ry: Math.PI },
  { x: -2, y: 0, z: 14, ry: Math.PI },
  { x: 2, y: 0, z: 14, ry: Math.PI },
  { x: 0, y: 0, z: 15, ry: Math.PI },
];

/** @type {Map<string, object>} code -> room */
const rooms = new Map();

function makeRoomCode() {
  const chars = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // 紛らわしい文字を除外
  for (let attempt = 0; attempt < 100; attempt++) {
    let code = '';
    for (let i = 0; i < 4; i++) code += chars[crypto.randomInt(chars.length)];
    if (!rooms.has(code)) return code;
  }
  throw new Error('room code exhausted');
}

function sanitizeName(name) {
  const s = String(name == null ? '' : name).trim().slice(0, 12);
  return s || 'ななし';
}

function createRoom(hostName) {
  const code = makeRoomCode();
  const room = {
    code,
    hostId: null,
    scene: 'lobby', // 'lobby' | 'stage'
    stageId: null,
    crystals: [],
    doorOpen: false,
    clearedStages: [],
    players: new Map(), // playerId -> player
    joinSeq: 0,
    lastActivityAt: Date.now(),
  };
  rooms.set(code, room);
  const host = addPlayer(room, hostName);
  room.hostId = host.id;
  return { room, player: host };
}

function addPlayer(room, name) {
  const index = room.joinSeq++;
  const spawn = room.scene === 'stage'
    ? STAGE_SPAWNS[room.players.size % MAX_PLAYERS]
    : LOBBY_SPAWNS[room.players.size % MAX_PLAYERS];
  const player = {
    id: crypto.randomUUID(),
    name: sanitizeName(name),
    color: PLAYER_COLORS[index % PLAYER_COLORS.length],
    x: spawn.x, y: spawn.y, z: spawn.z, ry: spawn.ry,
    state: 'idle',
    connected: false,
    sseRes: null,
    disconnectTimer: null,
    joinedAt: Date.now(),
  };
  room.players.set(player.id, player);
  return player;
}

function removePlayer(room, playerId) {
  const player = room.players.get(playerId);
  if (!player) return;
  if (player.disconnectTimer) clearTimeout(player.disconnectTimer);
  if (player.sseRes) { try { player.sseRes.end(); } catch { /* ignore */ } }
  room.players.delete(playerId);
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.hostId === playerId) {
    // 最も古い参加者へホストを引き継ぐ
    const next = [...room.players.values()].sort((a, b) => a.joinedAt - b.joinedAt)[0];
    room.hostId = next.id;
  }
  broadcastSnapshot(room);
}

function snapshot(room) {
  return {
    type: 'snapshot',
    code: room.code,
    hostId: room.hostId,
    scene: room.scene,
    stageId: room.stageId,
    crystals: room.crystals,
    doorOpen: room.doorOpen,
    clearedStages: room.clearedStages,
    players: [...room.players.values()].map((p) => ({
      id: p.id, name: p.name, color: p.color,
      x: p.x, y: p.y, z: p.z, ry: p.ry, state: p.state,
      connected: p.connected,
    })),
  };
}

function sendEvent(player, event) {
  if (!player.sseRes) return;
  try {
    player.sseRes.write(`data: ${JSON.stringify(event)}\n\n`);
  } catch { /* 切断済み。closeハンドラ側で処理する */ }
}

function broadcast(room, event, exceptPlayerId = null) {
  room.lastActivityAt = Date.now();
  for (const player of room.players.values()) {
    if (player.id !== exceptPlayerId) sendEvent(player, event);
  }
}

function broadcastSnapshot(room) {
  broadcast(room, snapshot(room));
}

function placePlayersAtSpawns(room, spawns) {
  let i = 0;
  for (const player of room.players.values()) {
    const s = spawns[i++ % MAX_PLAYERS];
    player.x = s.x; player.y = s.y; player.z = s.z; player.ry = s.ry;
    player.state = 'idle';
  }
}

function goToLobby(room) {
  room.scene = 'lobby';
  room.stageId = null;
  room.crystals = [];
  room.doorOpen = false;
  placePlayersAtSpawns(room, LOBBY_SPAWNS);
}

// ---------- HTTP ----------

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > 64 * 1024) { reject(new Error('body too large')); req.destroy(); return; }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))); }
      catch { reject(new Error('invalid json')); }
    });
    req.on('error', reject);
  });
}

function serveStatic(req, res, urlPath) {
  const rel = urlPath === '/' ? 'index.html' : urlPath.replace(/^\/+/, '');
  const filePath = path.join(PUBLIC_DIR, rel);
  if (!filePath.startsWith(PUBLIC_DIR + path.sep) && filePath !== PUBLIC_DIR) {
    res.writeHead(403); res.end('forbidden'); return;
  }
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('not found'); return; }
    res.writeHead(200, {
      'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream',
      'Cache-Control': 'no-cache',
    });
    res.end(data);
  });
}

function clampFinite(value, min, max, fallback) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

async function handleApi(req, res, url) {
  const parts = url.pathname.split('/').filter(Boolean); // ['api','rooms',...]

  // POST /api/rooms — 部屋作成
  if (req.method === 'POST' && parts.length === 2) {
    const body = await readJsonBody(req);
    const { room, player } = createRoom(body.name);
    return sendJson(res, 201, { code: room.code, playerId: player.id, host: true });
  }

  if (parts.length < 3) return sendJson(res, 404, { error: 'not found' });
  const code = decodeURIComponent(parts[2]).toUpperCase();
  const action = parts[3] || '';
  const room = rooms.get(code);

  // POST /api/rooms/:code/join
  if (req.method === 'POST' && action === 'join') {
    if (!room) return sendJson(res, 404, { error: '部屋が見つかりません' });
    if (room.players.size >= MAX_PLAYERS) return sendJson(res, 409, { error: '部屋が満員です（最大4人）' });
    const body = await readJsonBody(req);
    const player = addPlayer(room, body.name);
    room.lastActivityAt = Date.now();
    broadcastSnapshot(room);
    return sendJson(res, 200, { code: room.code, playerId: player.id, host: false });
  }

  if (!room) return sendJson(res, 404, { error: '部屋が見つかりません' });

  // GET /api/rooms/:code/events?playerId=... — SSE
  if (req.method === 'GET' && action === 'events') {
    const player = room.players.get(url.searchParams.get('playerId') || '');
    if (!player) return sendJson(res, 404, { error: 'プレイヤーが見つかりません' });
    if (player.disconnectTimer) { clearTimeout(player.disconnectTimer); player.disconnectTimer = null; }
    if (player.sseRes) { try { player.sseRes.end(); } catch { /* ignore */ } }
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    player.sseRes = res;
    player.connected = true;
    room.lastActivityAt = Date.now();
    sendEvent(player, snapshot(room));
    broadcastSnapshot(room); // 他の人へ接続状態を通知
    const heartbeat = setInterval(() => {
      try { res.write(': ping\n\n'); } catch { /* ignore */ }
    }, 15000);
    req.on('close', () => {
      clearInterval(heartbeat);
      if (player.sseRes === res) player.sseRes = null;
      player.connected = false;
      // 猶予内に再接続しなければ退室扱い（ホスト移行・部屋掃除）
      player.disconnectTimer = setTimeout(() => removePlayer(room, player.id), DISCONNECT_GRACE_MS);
      if (rooms.has(room.code)) broadcastSnapshot(room);
    });
    return;
  }

  if (req.method !== 'POST') return sendJson(res, 405, { error: 'method not allowed' });
  const body = await readJsonBody(req);
  const player = room.players.get(body.playerId || '');
  if (!player) return sendJson(res, 404, { error: 'プレイヤーが見つかりません' });
  room.lastActivityAt = Date.now();

  switch (action) {
    case 'move': {
      player.x = clampFinite(body.x, -60, 60, player.x);
      player.y = clampFinite(body.y, -10, 60, player.y);
      player.z = clampFinite(body.z, -60, 60, player.z);
      player.ry = clampFinite(body.ry, -Math.PI * 4, Math.PI * 4, player.ry);
      player.state = ['idle', 'run', 'jump'].includes(body.state) ? body.state : 'idle';
      broadcast(room, {
        type: 'move', playerId: player.id,
        x: player.x, y: player.y, z: player.z, ry: player.ry, state: player.state,
      }, player.id);
      return sendJson(res, 200, { ok: true });
    }
    case 'start': {
      if (room.hostId !== player.id) return sendJson(res, 403, { error: 'ホストだけがステージを開始できます' });
      const stageId = Number(body.stageId);
      if (!PLAYABLE_STAGES.has(stageId)) return sendJson(res, 400, { error: 'この階はまだ遊べません' });
      room.scene = 'stage';
      room.stageId = stageId;
      room.crystals = Array(CRYSTAL_COUNT).fill(false);
      room.doorOpen = false;
      placePlayersAtSpawns(room, STAGE_SPAWNS);
      broadcast(room, { type: 'scene', scene: 'stage', stageId });
      broadcastSnapshot(room);
      return sendJson(res, 200, { ok: true });
    }
    case 'crystal': {
      if (room.scene !== 'stage') return sendJson(res, 400, { error: 'ステージ中ではありません' });
      const index = Number(body.index);
      if (!Number.isInteger(index) || index < 0 || index >= room.crystals.length) {
        return sendJson(res, 400, { error: 'クリスタル番号が不正です' });
      }
      if (!room.crystals[index]) {
        room.crystals[index] = true;
        if (room.crystals.every(Boolean)) room.doorOpen = true;
        broadcast(room, {
          type: 'crystal', index, byName: player.name,
          crystals: room.crystals, doorOpen: room.doorOpen,
        });
        broadcastSnapshot(room);
      }
      return sendJson(res, 200, { ok: true, crystals: room.crystals, doorOpen: room.doorOpen });
    }
    case 'clear': {
      if (room.scene !== 'stage') return sendJson(res, 400, { error: 'ステージ中ではありません' });
      if (!room.doorOpen) return sendJson(res, 400, { error: '扉がまだ開いていません' });
      const clearedStageId = room.stageId;
      if (!room.clearedStages.includes(clearedStageId)) room.clearedStages.push(clearedStageId);
      goToLobby(room);
      broadcast(room, { type: 'clear', stageId: clearedStageId, byName: player.name });
      broadcastSnapshot(room);
      return sendJson(res, 200, { ok: true, clearedStages: room.clearedStages });
    }
    case 'return': {
      if (room.hostId !== player.id) return sendJson(res, 403, { error: 'ホストだけがロビーへ戻せます' });
      goToLobby(room);
      broadcast(room, { type: 'scene', scene: 'lobby', stageId: null });
      broadcastSnapshot(room);
      return sendJson(res, 200, { ok: true });
    }
    case 'leave': {
      removePlayer(room, player.id);
      return sendJson(res, 200, { ok: true });
    }
    default:
      return sendJson(res, 404, { error: 'not found' });
  }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname.startsWith('/api/')) {
    handleApi(req, res, url).catch((err) => {
      if (!res.headersSent) sendJson(res, 400, { error: String(err && err.message || err) });
    });
  } else if (req.method === 'GET') {
    serveStatic(req, res, decodeURIComponent(url.pathname));
  } else {
    res.writeHead(405); res.end('method not allowed');
  }
});

// 部屋の掃除: 接続者がいないまま放置された部屋を削除
setInterval(() => {
  const now = Date.now();
  for (const room of [...rooms.values()]) {
    const anyConnected = [...room.players.values()].some((p) => p.connected);
    if (!anyConnected && now - room.lastActivityAt > ROOM_IDLE_MS) {
      for (const p of room.players.values()) {
        if (p.disconnectTimer) clearTimeout(p.disconnectTimer);
      }
      rooms.delete(room.code);
    }
  }
}, 60 * 1000).unref();

if (require.main === module) {
  server.listen(PORT, () => {
    console.log(`tower-game server: http://localhost:${PORT}`);
  });
}

module.exports = { server, rooms };
