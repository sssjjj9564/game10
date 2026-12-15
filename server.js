/* 换乘小屋 · 实时对局服务（长连接版 v2 · 数据仍存数据库）
 *
 * 和 v1 的区别：
 *   v1 把房间存在自己进程的内存里 —— 重启就丢、也看不到数据库里的旧房间。
 *   v2 只当"邮差"：数据仍然读写云开发环境里的 rooms 表（唯一权威），
 *      内存里只记"谁订阅了哪个房间"用于推送，不存房间内容。
 *      这样重启不丢房间、旧房间照样能进、也不存在两套数据。
 *
 * 对外：
 *   wss://<云托管域名>/ws        客户端长连接（主通道）
 *   http  GET/POST ?a=row|create|cas|get|stats|purge   与云函数同形状，排错/兜底用
 *
 * 协议：客户端发 {t:'req', rid, a:'row'|'create'|'cas'|'get', id, expect, body}
 *      服务端回 {t:'res', rid, ...与原接口一致的 JSON}
 *      服务端推 {t:'push', id}      → 客户端收到就重读一次
 *
 * 本地测试：设环境变量 LOCAL_MEM=1 时退回纯内存模式（不碰云端数据库，测试不花钱）。
 */

const http = require('http');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT || 80);
const LOCAL_MEM = process.env.LOCAL_MEM === '1';

/* ===== 数据库（云开发 RDB 网关） =====
   这份是"免费公开部署版"：地址改成从环境变量读，避免把云开发环境入口写进公开代码。
   LOCAL_MEM=1 时根本不会走到这里，留空即可。以后真要连库，设 TCB_BASE 环境变量。 */
const BASE = process.env.TCB_BASE || '';
const TABLE = 'rooms';
const TIMEOUT_MS = 8000;

let tokenCache = null, tokenTime = 0;

async function withTimeout(p, ms) {
  return Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error('timeout')), ms))]);
}

async function signin() {
  const r = await withTimeout(fetch(BASE + '/auth/v1/signin/anonymously', {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-device-id': 'wsrelay' },
    body: '{}'
  }), TIMEOUT_MS);
  const t = await r.text();
  let j; try { j = JSON.parse(t); } catch (e) { throw new Error('signin bad json: ' + t.slice(0, 80)); }
  if (!j.access_token) throw new Error('signin fail: ' + t.slice(0, 120));
  tokenCache = j.access_token; tokenTime = Date.now();
  return tokenCache;
}
async function getToken() {
  if (tokenCache && Date.now() - tokenTime < 2400000) return tokenCache;
  return signin();
}
/* 统一请求：401 时重登一次再试 */
async function call(path, opts) {
  for (let i = 0; i < 2; i++) {
    const t = await getToken();
    const r = await withTimeout(fetch(BASE + path, Object.assign({}, opts, {
      headers: Object.assign({ Authorization: 'Bearer ' + t }, opts.headers || {})
    })), TIMEOUT_MS);
    if (r.status === 401 && i === 0) { tokenCache = null; continue; }
    if (!r.ok) throw new Error('db ' + r.status + ' ' + path.slice(0, 40));
    return r;
  }
  throw new Error('db unauthorized after retry');
}

async function dbRow(id) {
  const r = await call('/v1/rdb/rest/' + TABLE + '?select=*&id=eq.' + encodeURIComponent(id), {});
  const arr = await r.json();
  if (!Array.isArray(arr) || !arr.length) return null;
  return { data: arr[0].data, at: arr[0].updated_at };
}
/* R60: 一次读多个键。客户端以前一轮轮询要发 9 次请求（主行 1 + 座位格 4 + 各人动作键 4），
   这里是账单一小时几千次读的根。改成一条 in.(...) 查询取回来，请求数直接砍到 1/3。
   注意：这不是"云托管请求"，每一次 REST 都是云开发 API 调用 + 数据库 CU，都要钱。 */
async function dbRows(ids) {
  const out = {};
  if (!ids.length) return out;
  if (LOCAL_MEM) { for (const id of ids) { const r = memRow(id); if (r) out[id] = { data: r.data, at: r.at }; } return out; }
  const list = ids.map(function (x) { return '"' + encodeURIComponent(String(x)) + '"'; }).join(',');
  const r = await call('/v1/rdb/rest/' + TABLE + '?select=*&id=in.(' + list + ')', {});
  const arr = await r.json();
  (Array.isArray(arr) ? arr : []).forEach(function (x) { out[x.id] = { data: x.data, at: x.updated_at }; });
  return out;
}

/* 条件写：数据库层单条 UPDATE ... WHERE data->>rev = expect，天然原子 */
async function dbCas(id, expect, next) {
  const path = '/v1/rdb/rest/' + TABLE + '?id=eq.' + encodeURIComponent(id) +
    '&data->>rev=eq.' + encodeURIComponent(String(expect));
  const r = await call(path, {
    method: 'PATCH',
    headers: { 'content-type': 'application/json', Prefer: 'return=representation' },
    body: JSON.stringify({ id: id, data: next })
  });
  const arr = await r.json();
  if (Array.isArray(arr) && arr.length === 1) return { ok: true, data: arr[0].data };
  const cur = await dbRow(id);
  return { ok: false, code: cur ? 'CONFLICT' : 'GONE', data: cur ? cur.data : null };
}

async function dbCreate(id, obj) {
  const r = await call('/v1/rdb/rest/' + TABLE, {
    method: 'POST',
    headers: { 'content-type': 'application/json', Prefer: 'resolution=ignore-duplicates,return=representation' },
    body: JSON.stringify({ id: id, data: obj })
  });
  const arr = await r.json();
  if (Array.isArray(arr) && arr.length === 1) return { ok: true, data: arr[0].data };
  const cur = await dbRow(id);
  return { ok: false, code: 'EXISTS', data: cur ? cur.data : null };
}

/* R57: 删掉指定房间行（房主结束后立刻删，防呆：别人再输房号也进不来） */
async function dbDel(id) {
  if (LOCAL_MEM) { ROWS.delete(id); return; }
  await call('/v1/rdb/rest/' + TABLE + '?id=eq.' + encodeURIComponent(id), { method: 'DELETE' });
}

/* R59: 房间什么时候算"没人了"，两条判据，谁先到算谁：
   ① 一分钟内没有任何一个端来读/写这间屋子 —— 四个人全在后台、或全关了页面（切后台的页面不发请求）。
   ② 三分钟内屋子里没有任何一个人动过手 —— 这条抓的是"页面还在前台、手机扔在桌上没人玩"：
      这种页面照旧每秒来请求，①永远不成立，所以每个请求都带一个"距上次真人操作多少秒"，
      全屋子最活跃的那个端都超过 3 分钟没动手，就把房间收走。
   （用户口径：全后台一分钟；全员不管前台后台、三分钟没人操作。） */
const ROOMACT = new Map();   /* id -> {lastReq, dev: Map(devId -> 该端最后一次真人操作的估计时刻)} */
const REQ_IDLE_MS = Number(process.env.REQ_IDLE_MS || 60000);
const ALL_IDLE_MS = Number(process.env.ALL_IDLE_MS || 180000);
function roomAct(id) {
  let r = ROOMACT.get(id);
  if (!r) { r = { lastReq: 0, dev: new Map() }; ROOMACT.set(id, r); }
  return r;
}
function noteAct(id, dev, idleSec) {
  const now = Date.now();
  const r = roomAct(id);
  r.lastReq = now;
  if (dev) r.dev.set(String(dev), now - Math.max(0, Number(idleSec) || 0) * 1000);
}
function releaseRoom(id, why) {
  ROOMACT.delete(id);
  Promise.resolve(dbDel(id))
    .then(() => console.log('idle released', id, why))
    .catch(e => console.log('idle del fail', id, e && e.message));
}
function idleJanitor() {
  const now = Date.now();
  for (const [id, r] of ROOMACT) {
    if (now - r.lastReq >= REQ_IDLE_MS) { releaseRoom(id, 'all-bg'); continue; }
    let newest = 0;
    for (const at of r.dev.values()) if (at > newest) newest = at;
    if (newest && now - newest >= ALL_IDLE_MS) releaseRoom(id, 'all-idle');
  }
}
setInterval(idleJanitor, 5000);

/* 清理：把 updated_at 超过 N 分钟的行整批删掉（手动 ?a=purge&min=30 触发）
   注意：rooms 表是两款游戏共用的（十人局 w_、四人局 h_），必须只删自己前缀的行，
   否则一次清理会把另一款游戏的房间一起删掉。前缀可用环境变量 PURGE_PREFIX 覆盖。 */
const PURGE_PREFIX = process.env.PURGE_PREFIX || 'w_';
async function dbPurge(minutes) {
  const min = Number(minutes) > 0 ? Number(minutes) : 30;
  const cut = new Date(Date.now() - min * 60000).toISOString();
  const like = '&id=like.' + encodeURIComponent(PURGE_PREFIX + '*');
  let total = 0;
  for (let i = 0; i < 20; i++) {
    const r = await call('/v1/rdb/rest/' + TABLE +
      '?select=id&limit=300&order=updated_at.asc&updated_at=lt.' + encodeURIComponent(cut) + like, {});
    const arr = await r.json();
    if (!Array.isArray(arr) || !arr.length) break;
    const ids = arr.map(x => x.id).filter(Boolean);
    if (!ids.length) break;
    const d = await call('/v1/rdb/rest/' + TABLE + '?id=in.(' + ids.map(encodeURIComponent).join(',') + ')',
      { method: 'DELETE' });
    total += ids.length;
    if (ids.length < 300) break;
  }
  return total;
}

/* ===== 纯内存模式（仅本地测试） ===== */
const ROWS = new Map();
function memRow(id) {
  const r = ROWS.get(id);
  if (!r) return null;
  return { data: r.data, at: r.at };
}
function memCreate(id, obj) {
  if (ROWS.has(id)) return { ok: false, code: 'EXISTS', data: ROWS.get(id).data };
  ROWS.set(id, { data: obj, at: new Date().toISOString() });
  return { ok: true, data: obj };
}
function memCas(id, expect, next) {
  const cur = ROWS.get(id);
  if (!cur) return { ok: false, code: 'GONE', data: null };
  const od = cur.data || {};
  if (od.rev != null && String(od.rev) !== String(expect)) return { ok: false, code: 'CONFLICT', data: od };
  ROWS.set(id, { data: next, at: new Date().toISOString() });
  return { ok: true, data: next };
}

/* ===== 订阅：哪个连接读过哪个 id（只存订阅关系，不存房间内容） ===== */
const SUBS = new Map();
const STAT = { conn: 0, req: 0, row: 0, cas: 0, create: 0, set: 0, conflict: 0, phaseBack: 0, push: 0, gone: 0 };

function rememberRead(ws, id) {
  let m = SUBS.get(ws);
  if (!m) { m = new Map(); SUBS.set(ws, m); }
  m.set(id, Date.now());
  if (m.size > 80) {
    let oldest = null, oldestAt = Infinity;
    m.forEach(function (v, k) { if (v < oldestAt) { oldestAt = v; oldest = k; } });
    if (oldest) m.delete(oldest);
  }
}

/* 【v176 推送带数据 + 合批去抖】原来只推一个 id，客户端收到还得再读一次数据库才知道变了什么 ——
   "推送"就等于"被叫醒去轮询"，读的次数一点没省。
   现在把写成功的整行数据一起发下去，客户端直接采纳，一次变化 0 次读。
   合批：同一间屋 1.2 秒内只推一次，但**后到的数据会覆盖前一条排队的数据**（不丢最新状态）。
   只丢弃、不合并的话，房主连写两次会被吞掉一次，全场要多等一轮才知道。 */
const PUSH_LAST = new Map(), PUSH_PEND = new Map();
function sendPush(id, data) {
  SUBS.forEach(function (ids, ws) {
    if (!ids.has(id)) return;
    if (ws.readyState !== WebSocket.OPEN) return;
    try { ws.send(JSON.stringify({ t: 'push', id: id, data: data || null })); } catch (e) {}
  });
}
function broadcast(id, data) {
  STAT.push++;
  const pending = PUSH_PEND.get(id);
  if (pending) { pending.data = data || pending.data; return; }
  const t = Date.now(), last = PUSH_LAST.get(id) || 0;
  const wait = Math.max(0, 1200 - (t - last));
  const rec = { data: data || null, timer: null };
  rec.timer = setTimeout(function () {
    PUSH_PEND.delete(id);
    PUSH_LAST.set(id, Date.now());
    if (PUSH_LAST.size > 200) {
      let oldest = null, oldestAt = Infinity;
      PUSH_LAST.forEach(function (v, k) { if (v < oldestAt) { oldestAt = v; oldest = k; } });
      if (oldest) PUSH_LAST.delete(oldest);
    }
    sendPush(id, rec.data);
  }, wait);
  PUSH_PEND.set(id, rec);
}

/* ===== 与云函数一致的四个动作 ===== */
async function handle(a, q, body) {
  if (a === 'stats') return { ok: true, data: STAT, conn: STAT.conn, rows: LOCAL_MEM ? ROWS.size : -1, mode: LOCAL_MEM ? 'mem' : 'db' };
  if (a === 'purge') {
    if (LOCAL_MEM) return { ok: true, deleted: 0 };
    return { ok: true, deleted: await dbPurge(q.min) };
  }
  /* R60: 一次拿多个键（座位格 + 各人动作键），把一轮轮询的请求数从 9 降到 2~3 */
  if (a === 'many') {
    const ids = String(q.ids || '').split(',').filter(Boolean).slice(0, 24);
    /* 批量读也要记“这间屋还有人碰”，否则全走 many 之后 60 秒就会被当成全后台收房 */
    if (q.id) noteAct(q.id, q.d, q.idle);
    STAT.row += ids.length;
    return { ok: true, data: await dbRows(ids) };
  }

  const id = String(q.id || '');
  if (!id) return { ok: false, msg: 'no id' };
  /* R59: 每次请求都记两件事：这间屋子还有人碰（①的全后台判据），
     以及这台设备"距上次真人操作多少秒"（②的挂机判据）。
     a=peek 只看一眼房间还在不在，两条都不续——否则首页挂着入口就能永远续命。 */
  if (a !== 'peek') noteAct(id, q.d, q.idle);

  if (a === 'row' || a === 'get' || a === 'peek') {
    STAT.row++;
    const r = LOCAL_MEM ? memRow(id) : await dbRow(id);
    if (a === 'get') return { ok: true, data: r ? JSON.stringify(r.data) : null };
    return { ok: true, data: r ? { data: r.data, at: r.at } : null };
  }

  /* 【十人局】a=set：座位档 / 调试档的整档覆盖写。
     这类行是"一人一行、只有主人自己写"，不存在并发争抢，盲写是安全的。
     注意这里故意不 broadcast：10 个端每 3 秒各写一次座位档，一推就会让全房重读，
     变成"写一次 → 10 个端各读一次 → 又写"的自激循环（4 人版 R64 踩过，一小时几十万请求）。
     座位档的新值靠常规轮询自然带出来就够了。 */
  if (a === 'set') {
    STAT.set++;
    if (LOCAL_MEM) { ROWS.set(id, { data: body || {}, at: new Date().toISOString() }); return { ok: true, data: body || {} }; }
    const r = await call('/v1/rdb/rest/' + TABLE + '?id=eq.' + encodeURIComponent(id), {
      method: 'PATCH',
      headers: { 'content-type': 'application/json', Prefer: 'return=representation' },
      body: JSON.stringify({ id: id, data: body || {} })
    });
    const arr = await r.json();
    if (Array.isArray(arr) && arr.length === 1) return { ok: true, data: arr[0].data };
    /* 行还不存在（第一次占座）→ 建一行 */
    const out = LOCAL_MEM ? memCreate(id, body || {}) : await dbCreate(id, body || {});
    return { ok: out.ok, code: out.code, data: out.data };
  }

  if (a === 'create') {
    STAT.create++;
    const out = LOCAL_MEM ? memCreate(id, body || {}) : await dbCreate(id, body || {});
    if (out.ok) broadcast(id, out.data);
    return { ok: out.ok, code: out.code, data: out.data };
  }

  if (a === 'cas') {
    STAT.cas++;
    const cur = LOCAL_MEM ? memRow(id) : await dbRow(id);
    if (!cur) { STAT.gone++; return { ok: false, code: 'GONE', data: null }; }
    /* 阶段不许往回拖（和云函数同一口径） */
    const od = cur.data || {};
    const nb = body || {};
    const oi = od.phaseIdx, ni = nb.phaseIdx;
    const ornd = od.rnd == null ? 0 : od.rnd, nrnd = nb.rnd == null ? 0 : nb.rnd;
    if (typeof oi === 'number' && typeof ni === 'number' && nrnd <= ornd && ni < oi) {
      STAT.phaseBack++;
      return { ok: false, code: 'PHASE_BACK', data: od };
    }
    const out = LOCAL_MEM ? memCas(id, q.expect, nb) : await dbCas(id, q.expect, nb);
    if (out.ok) {
      broadcast(id, out.data);
      /* R57: 房主点了「结束本局」→ 先把终局广播出去，再把这一行删掉，房间不保留 */
      if (nb && nb.closed) {
        try { await dbDel(id); console.log('closed & deleted', id); }
        catch (e) { console.log('del fail', id, e && e.message); }
      }
    }
    else if (out.code === 'CONFLICT') STAT.conflict++;
    return { ok: out.ok, code: out.code, data: out.data };
  }

  return { ok: false, msg: 'bad request' };
}

/* ===== HTTP 入口 ===== */
function readBody(req) {
  return new Promise(function (resolve) {
    let b = '';
    req.on('data', function (c) { b += c; if (b.length > 500000) req.destroy(); });
    req.on('end', function () { resolve(b); });
  });
}

const server = http.createServer(async function (req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  const u = new URL(req.url, 'http://x');
  const q = {};
  u.searchParams.forEach(function (v, k) { q[k] = v; });
  let out;
  try {
    const raw = req.method === 'POST' ? await readBody(req) : '';
    let body = {};
    if (raw) { try { body = JSON.parse(raw); } catch (e) { body = {}; } }
    out = await handle(q.a, q, body);
  } catch (e) {
    out = { ok: false, msg: String(e && e.message || e).slice(0, 160) };
  }
  res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-cache' });
  res.end(JSON.stringify(out));
});

/* ===== WebSocket 入口 ===== */
const wss = new WebSocket.Server({ server: server, path: '/ws' });

wss.on('connection', function (ws) {
  STAT.conn++;
  ws.isAlive = true;
  ws.on('pong', function () { ws.isAlive = true; });
  ws.on('close', function () { STAT.conn--; SUBS.delete(ws); });
  ws.on('error', function () {});
  ws.on('message', async function (raw) {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || m.t !== 'req') return;
    STAT.req++;
    let out;
    try { out = await handle(m.a, { id: m.id, expect: m.expect, ids: m.ids, d: m.d, idle: m.idle }, m.body || {}); }
    catch (e) { out = { ok: false, msg: String(e && e.message || e).slice(0, 120) }; }
    if (m.id) rememberRead(ws, String(m.id));
    if (ws.readyState === WebSocket.OPEN) {
      try { ws.send(JSON.stringify(Object.assign({ t: 'res', rid: m.rid }, out))); } catch (e) {}
    }
  });
});

/* 心跳保活：30 秒 ping 一次，让中间网关和平台不要断掉空闲连接 */
setInterval(function () {
  wss.clients.forEach(function (ws) {
    if (ws.isAlive === false) { try { ws.terminate(); } catch (e) {} return; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 30000);

/* 仅本地测试模式下做内存清理；线上数据归数据库，由 ?a=purge 或云函数定时清 */
if (LOCAL_MEM) {
  const IDLE_MS = 30 * 60000;
  setInterval(function () {
    const cut = Date.now() - IDLE_MS;
    const dead = [];
    ROWS.forEach(function (r, id) { if (Date.parse(r.at) < cut) dead.push(id); });
    dead.forEach(function (id) { ROWS.delete(id); });
    console.log('[sweep] rows=' + ROWS.size + ' removed=' + dead.length + ' conn=' + STAT.conn);
  }, 60000).unref();
}

server.listen(PORT, function () {
  console.log('realtime-game listening on ' + PORT + ' (http + ws /ws) mode=' + (LOCAL_MEM ? 'mem' : 'db'));
});
