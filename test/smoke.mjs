/**
 * tower-game スモークテスト
 * サーバーを子プロセスで起動し、2クライアント分の参加・移動・SSE受信・
 * ステージ開始・クリスタル取得・クリア・ロビー復帰を自動確認する。
 * 実行: node test/smoke.mjs （または npm test）
 */
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const PORT = 3217;
const BASE = `http://127.0.0.1:${PORT}`;
const root = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');

let pass = 0;
let fail = 0;
function check(label, cond, extra = '') {
  if (cond) { pass++; console.log(`PASS ${label}`); }
  else { fail++; console.log(`FAIL ${label}${extra ? ` — ${extra}` : ''}`); }
}

async function api(pathname, body) {
  const res = await fetch(BASE + pathname, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body || {}),
  });
  const data = await res.json().catch(() => ({}));
  return { status: res.status, data };
}

/** SSEを購読してイベント配列に貯める */
function subscribe(code, playerId) {
  const events = [];
  const controller = new AbortController();
  const done = (async () => {
    try {
      const res = await fetch(`${BASE}/api/rooms/${code}/events?playerId=${playerId}`, {
        signal: controller.signal,
        headers: { Accept: 'text/event-stream' },
      });
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';
      for (;;) {
        const { value, done: eof } = await reader.read();
        if (eof) break;
        buffer += decoder.decode(value, { stream: true });
        let idx;
        while ((idx = buffer.indexOf('\n\n')) >= 0) {
          const chunk = buffer.slice(0, idx);
          buffer = buffer.slice(idx + 2);
          for (const line of chunk.split('\n')) {
            if (line.startsWith('data:')) {
              try { events.push(JSON.parse(line.slice(5).trim())); } catch { /* ignore */ }
            }
          }
        }
      }
    } catch { /* abort時は無視 */ }
  })();
  return { events, close: () => controller.abort(), done };
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 4000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (fn()) return true;
    await sleep(50);
  }
  return fn();
}
const lastSnapshot = (events) => [...events].reverse().find((e) => e.type === 'snapshot');

async function main() {
  const server = spawn(process.execPath, ['server.js'], {
    cwd: root,
    env: { ...process.env, PORT: String(PORT) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let serverLog = '';
  server.stdout.on('data', (d) => { serverLog += d; });
  server.stderr.on('data', (d) => { serverLog += d; });

  try {
    // 起動待ち＋静的配信
    let html = '';
    const up = await waitFor(async () => false, 1).then(async () => {
      for (let i = 0; i < 60; i++) {
        try {
          const res = await fetch(BASE + '/');
          if (res.ok) { html = await res.text(); return true; }
        } catch { /* まだ起動していない */ }
        await sleep(150);
      }
      return false;
    });
    check('サーバー起動・静的配信 (GET /)', up && html.includes('そら'), serverLog.trim());
    check('index.html に importmap (three@0.160.0)', html.includes('three@0.160.0'));

    // 部屋作成（ホストA）と参加（B）
    const created = await api('/api/rooms', { name: 'ホストA' });
    check('部屋作成 201・コード4文字', created.status === 201 && /^[A-Z0-9]{4}$/.test(created.data.code || ''));
    const code = created.data.code;
    const aId = created.data.playerId;

    const joinedB = await api(`/api/rooms/${code}/join`, { name: 'ゲストB' });
    check('2人目が参加できる', joinedB.status === 200 && !!joinedB.data.playerId);
    const bId = joinedB.data.playerId;

    const badJoin = await api('/api/rooms/ZZZZ/join', { name: 'だれか' });
    check('存在しない部屋への参加は404', badJoin.status === 404);

    // SSE購読（A/B）
    const subA = subscribe(code, aId);
    const subB = subscribe(code, bId);
    check('SSEで初期snapshot受信（A）', await waitFor(() => !!lastSnapshot(subA.events)));
    check('SSEで初期snapshot受信（B）', await waitFor(() => !!lastSnapshot(subB.events)));
    const snap0 = lastSnapshot(subA.events);
    check('snapshot: ロビー・2人・ホスト=A',
      snap0.scene === 'lobby' && snap0.players.length === 2 && snap0.hostId === aId);

    // 移動同期: Bが動く → Aがmoveイベント受信
    const moveRes = await api(`/api/rooms/${code}/move`, { playerId: bId, x: 3.5, y: 0, z: 4.25, ry: 1.2, state: 'run' });
    check('移動POST 200', moveRes.status === 200);
    check('AがBのmoveイベントを受信', await waitFor(() =>
      subA.events.some((e) => e.type === 'move' && e.playerId === bId && e.x === 3.5 && e.z === 4.25 && e.state === 'run')));

    // 非ホストのステージ開始は403
    const startByGuest = await api(`/api/rooms/${code}/start`, { playerId: bId, stageId: 1 });
    check('非ホストのステージ開始は403', startByGuest.status === 403);

    // ロック階（2F）は開始できない
    const startLocked = await api(`/api/rooms/${code}/start`, { playerId: aId, stageId: 2 });
    check('ロック階の開始は400', startLocked.status === 400);

    // ホストが1F開始 → 全員ステージへ
    const startRes = await api(`/api/rooms/${code}/start`, { playerId: aId, stageId: 1 });
    check('ホストが1F開始 200', startRes.status === 200);
    check('A/Bともステージsnapshot受信（クリスタル未取得）', await waitFor(() => {
      const sa = lastSnapshot(subA.events);
      const sb = lastSnapshot(subB.events);
      return sa && sb && sa.scene === 'stage' && sb.scene === 'stage'
        && sa.stageId === 1 && sa.crystals.length === 3 && sa.crystals.every((c) => c === false)
        && sa.doorOpen === false;
    }));

    // 扉が開く前のクリアは400
    const earlyClear = await api(`/api/rooms/${code}/clear`, { playerId: aId });
    check('扉が開く前のクリアは400', earlyClear.status === 400);

    // クリスタル3個取得（A/B分担）→ 扉が開く
    const c0 = await api(`/api/rooms/${code}/crystal`, { playerId: bId, index: 0 });
    check('クリスタル0取得', c0.status === 200 && c0.data.crystals[0] === true && c0.data.doorOpen === false);
    await api(`/api/rooms/${code}/crystal`, { playerId: aId, index: 1 });
    const c2 = await api(`/api/rooms/${code}/crystal`, { playerId: bId, index: 2 });
    check('クリスタル3個で扉が開く', c2.status === 200 && c2.data.doorOpen === true);
    check('Aがcrystalイベント（doorOpen）受信', await waitFor(() =>
      subA.events.some((e) => e.type === 'crystal' && e.doorOpen === true)));

    // クリア → 全員ロビーへ・記録
    const clearRes = await api(`/api/rooms/${code}/clear`, { playerId: bId });
    check('クリア 200・clearedStagesに1', clearRes.status === 200 && clearRes.data.clearedStages.includes(1));
    check('A/Bともロビー復帰snapshot受信', await waitFor(() => {
      const sa = lastSnapshot(subA.events);
      const sb = lastSnapshot(subB.events);
      return sa && sb && sa.scene === 'lobby' && sb.scene === 'lobby' && sa.clearedStages.includes(1);
    }));
    check('clearイベント受信', subA.events.some((e) => e.type === 'clear' && e.stageId === 1));

    // 再挑戦→ホストがロビーへ戻す
    await api(`/api/rooms/${code}/start`, { playerId: aId, stageId: 1 });
    const returnByGuest = await api(`/api/rooms/${code}/return`, { playerId: bId });
    check('非ホストのロビー復帰は403', returnByGuest.status === 403);
    const returnRes = await api(`/api/rooms/${code}/return`, { playerId: aId });
    check('ホストのロビー復帰 200', returnRes.status === 200);
    check('ロビー復帰snapshot受信', await waitFor(() => {
      const sa = lastSnapshot(subA.events);
      return sa && sa.scene === 'lobby';
    }));

    // 満員チェック（C・D参加で4人、5人目は409）
    const joinC = await api(`/api/rooms/${code}/join`, { name: 'C' });
    const joinD = await api(`/api/rooms/${code}/join`, { name: 'D' });
    check('3・4人目が参加できる', joinC.status === 200 && joinD.status === 200);
    const joinE = await api(`/api/rooms/${code}/join`, { name: 'E' });
    check('5人目は409（満員）', joinE.status === 409);

    // B退室 → snapshot人数減少
    await api(`/api/rooms/${code}/leave`, { playerId: bId });
    check('B退室がsnapshotに反映（3人）', await waitFor(() => {
      const sa = lastSnapshot(subA.events);
      return sa && sa.players.length === 3 && !sa.players.some((p) => p.id === bId);
    }));

    // ホスト退室 → ホスト移行
    const subC = subscribe(code, joinC.data.playerId);
    await waitFor(() => !!lastSnapshot(subC.events));
    await api(`/api/rooms/${code}/leave`, { playerId: aId });
    check('ホスト退室でホスト移行', await waitFor(() => {
      const sc = lastSnapshot(subC.events);
      return sc && sc.hostId !== aId && sc.players.some((p) => p.id === sc.hostId);
    }));

    subA.close(); subB.close(); subC.close();
  } finally {
    server.kill('SIGTERM');
  }

  console.log(`\n結果: PASS ${pass} / FAIL ${fail}`);
  process.exit(fail === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error('テスト実行エラー:', err);
  process.exit(1);
});
