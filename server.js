// Антибухер: сервер без зависимостей (только Node 18+).
// Раздаёт сайт и хранит комнаты в памяти. Реальное время через Server-Sent Events.
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const INDEX = path.join(__dirname, 'public', 'index.html');
const ROOM_TTL_MS = 6 * 60 * 60 * 1000;
const MAX_ROOMS = 2000, MAX_DOCS_PER_ROOM = 400, MAX_BODY = 64 * 1024;

const store = new Map();     // 'rooms/ABCD/p/u1' -> object
const touched = new Map();   // 'rooms/ABCD' -> timestamp
const watchers = new Set();  // {prefix, res}

const SEG = /^[A-Za-z0-9_\-.~:@+]{1,200}$/;
function validPath(p) {
  if (typeof p !== 'string') return null;
  const s = p.split('/');
  if (s.length < 2 || s.length > 4 || s[0] !== 'rooms') return null;
  if (!s.every(x => SEG.test(x)) || !/^[A-Z]{4}$/.test(s[1])) return null;
  return s;
}
const roomOf = p => p.split('/').slice(0, 2).join('/');
function merge(a, b) {
  const out = { ...a };
  for (const k of Object.keys(b)) {
    const v = b[k];
    if (v && typeof v === 'object' && !Array.isArray(v) && out[k] && typeof out[k] === 'object' && !Array.isArray(out[k])) out[k] = merge(out[k], v);
    else out[k] = v;
  }
  return out;
}
function send(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(body);
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let n = 0; const chunks = [];
    req.on('data', c => { n += c.length; if (n > MAX_BODY) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => { try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}')); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}
function broadcast(p, data) {
  const msg = 'data: ' + JSON.stringify({ path: p, data }) + '\n\n';
  for (const w of watchers) if (p === w.prefix || p.startsWith(w.prefix + '/')) w.res.write(msg);
}
function docsUnder(prefix) {
  const out = [];
  for (const [p, d] of store) if (p === prefix || p.startsWith(prefix + '/')) out.push({ path: p, data: d });
  return out;
}
function roomCount() { return touched.size; }
function roomDocCount(room) { let n = 0; for (const p of store.keys()) if (p === room || p.startsWith(room + '/')) n++; return n; }

async function api(req, res, url) {
  if (url.pathname === '/api/ping') return send(res, 200, { ok: true });

  if (url.pathname === '/api/get') {
    const p = url.searchParams.get('path');
    if (!validPath(p)) return send(res, 400, { error: 'bad path' });
    return send(res, 200, { exists: store.has(p), data: store.get(p) || null });
  }
  if (url.pathname === '/api/list') {
    const col = url.searchParams.get('col');
    const s = validPath(col);
    if (!s) return send(res, 400, { error: 'bad path' });
    const docs = [];
    for (const [p, d] of store) {
      if (p.startsWith(col + '/') && p.split('/').length === s.length + 1) docs.push({ id: p.split('/').pop(), data: d });
    }
    return send(res, 200, { docs });
  }
  if (url.pathname === '/api/write' && req.method === 'POST') {
    let b;
    try { b = await readBody(req); } catch (e) { return send(res, 413, { error: 'bad body' }); }
    const s = validPath(b.path);
    if (!s || s.length % 2 !== 0) return send(res, 400, { error: 'bad path' });
    if (!b.data || typeof b.data !== 'object' || Array.isArray(b.data)) return send(res, 400, { error: 'bad data' });
    const room = roomOf(b.path);
    if (!touched.has(room)) {
      if (s.length !== 2 || b.op !== 'set') return send(res, 404, { error: 'no room' });
      if (roomCount() >= MAX_ROOMS) return send(res, 503, { error: 'too many rooms' });
    }
    if (!store.has(b.path) && roomDocCount(room) >= MAX_DOCS_PER_ROOM) return send(res, 429, { error: 'room full' });
    let next;
    if (b.op === 'set') next = b.data;
    else if (b.op === 'update') {
      if (!store.has(b.path)) return send(res, 400, { error: 'not found' });
      next = merge(store.get(b.path), b.data);
    } else return send(res, 400, { error: 'bad op' });
    store.set(b.path, next);
    touched.set(room, Date.now());
    broadcast(b.path, next);
    return send(res, 200, { ok: true });
  }
  if (url.pathname === '/api/watch') {
    const prefix = url.searchParams.get('prefix');
    const s = validPath(prefix);
    if (!s || s.length !== 2) return send(res, 400, { error: 'bad prefix' });
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    res.write('retry: 2000\n\n');
    res.write('data: ' + JSON.stringify({ init: docsUnder(prefix) }) + '\n\n');
    const w = { prefix, res };
    watchers.add(w);
    const ka = setInterval(() => res.write(': ka\n\n'), 25000);
    req.on('close', () => { clearInterval(ka); watchers.delete(w); });
    return;
  }
  send(res, 404, { error: 'not found' });
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname.startsWith('/api/')) return api(req, res, url).catch(() => { try { send(res, 500, { error: 'server' }); } catch (e) {} });
  if (url.pathname === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url.pathname === '/' || url.pathname === '/index.html') {
    return fs.readFile(INDEX, (err, buf) => {
      if (err) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(buf);
    });
  }
  res.writeHead(404); res.end('Not found');
});

setInterval(() => {
  const now = Date.now();
  for (const [room, t] of touched) {
    if (now - t > ROOM_TTL_MS) {
      for (const p of [...store.keys()]) if (p === room || p.startsWith(room + '/')) store.delete(p);
      touched.delete(room);
    }
  }
}, 10 * 60 * 1000).unref();

server.listen(PORT, () => console.log('Антибухер: http://localhost:' + PORT));
