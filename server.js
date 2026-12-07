'use strict';

const path = require('path');
const http = require('http');
const crypto = require('crypto');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT       = process.env.PORT || 3000;
const PANEL_KEY  = process.env.PANEL_KEY  || '';
const DEVICE_KEY = process.env.DEVICE_KEY || '';
const OFFLINE_TTL = 5 * 60 * 1000;

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 * 1024 });

const devices   = new Map();  // id -> { id, info, ws, online, lastSeen }
const admins    = new Set();  // ws
const transfers = new Map();  // tid -> { res, kind, deviceId }

let tidSeq = 0;
const nextTid = () => (++tidSeq) >>> 0;
const rnd = () => crypto.randomBytes(8).toString('hex');

app.use(express.static(path.join(__dirname, 'public'), { maxAge: 0 }));

/* ---------------- helpers ---------------- */

function authOk(req) {
  if (!PANEL_KEY) return true;
  const k = req.query.key || req.headers['x-panel-key'] || '';
  return k === PANEL_KEY;
}

function auth(req, res, next) {
  if (authOk(req)) return next();
  res.status(401).json({ err: 'auth' });
}

function frame(type, tid, payload) {
  const b = Buffer.allocUnsafe(5 + payload.length);
  b[0] = type.charCodeAt(0);
  b.writeUInt32BE(tid >>> 0, 1);
  payload.copy(b, 5);
  return b;
}

function deviceList() {
  return [...devices.values()].map(d => ({
    id: d.id,
    info: d.info,
    online: d.online,
    lastSeen: d.lastSeen
  })).sort((a, b) => b.lastSeen - a.lastSeen);
}

function pushDevices() {
  const msg = JSON.stringify({ type: 'devices', list: deviceList() });
  for (const a of admins) if (a.readyState === 1) a.send(msg);
}

function pushStatus(deviceId, online) {
  const msg = JSON.stringify({ type: 'status', id: deviceId, online });
  for (const a of admins) if (a.readyState === 1) a.send(msg);
}

/* ---------------- REST ---------------- */

app.get('/api/devices', auth, (req, res) => res.json({ list: deviceList() }));

app.post('/api/kick/:id', auth, (req, res) => {
  const d = devices.get(req.params.id);
  if (d && d.ws) { try { d.ws.close(); } catch (_) {} }
  res.json({ ok: true });
});

app.post('/api/forget/:id', auth, (req, res) => {
  const d = devices.get(req.params.id);
  if (d && d.ws) { try { d.ws.close(); } catch (_) {} }
  devices.delete(req.params.id);
  pushDevices();
  res.json({ ok: true });
});

/* download: device -> server -> browser (streamed) */
app.get('/api/dl', auth, (req, res) => {
  const d = devices.get(req.query.id);
  if (!d || !d.online || !d.ws) return res.status(404).json({ err: 'offline' });

  const tid  = nextTid();
  const name = String(req.query.name || 'file.bin').replace(/["\\]/g, '_');

  res.setHeader('Content-Type', 'application/octet-stream');
  res.setHeader('Content-Disposition', `attachment; filename="${name}"`);
  res.setHeader('Cache-Control', 'no-store');
  res.flushHeaders();

  transfers.set(tid, { res, kind: 'dl', deviceId: d.id });
  d.ws.send(JSON.stringify({ type: 'cmd', cmd: 'file_get', tid, path: req.query.path }));

  const kill = () => { if (transfers.has(tid)) { transfers.delete(tid); try { res.end(); } catch (_) {} } };
  req.on('close', kill);
});

/* upload: browser -> server -> device (streamed) */
app.post('/api/up', auth, (req, res) => {
  const d = devices.get(req.query.id);
  if (!d || !d.online || !d.ws) return res.status(404).json({ err: 'offline' });

  const tid = nextTid();
  transfers.set(tid, { res, kind: 'up', deviceId: d.id });

  d.ws.send(JSON.stringify({
    type: 'cmd', cmd: 'file_put', tid,
    path: req.query.path, name: req.query.name,
    size: Number(req.headers['content-length'] || 0)
  }));

  req.on('data', chunk => {
    const dev = devices.get(req.query.id);
    if (dev && dev.ws && dev.ws.readyState === 1) dev.ws.send(frame('U', tid, chunk));
  });

  req.on('end', () => {
    const dev = devices.get(req.query.id);
    if (dev && dev.ws && dev.ws.readyState === 1) {
      dev.ws.send(JSON.stringify({ type: 'cmd', cmd: 'file_put_end', tid }));
    } else {
      const t = transfers.get(tid);
      if (t) { transfers.delete(tid); t.res.status(410).json({ err: 'gone' }); }
    }
  });

  req.on('close', () => { if (!res.writableEnded) transfers.delete(tid); });
});

/* ---------------- websocket ---------------- */

wss.on('connection', (ws, req) => {
  const u = new URL(req.url, 'http://x');
  ws.role = null;
  ws.sub  = null;
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return onBinary(ws, data);

    let m;
    try { m = JSON.parse(data.toString()); } catch (_) { return; }

    switch (m.type) {
      case 'hello':    return onHello(ws, m, u);
      case 'ping':     return ws.readyState === 1 && ws.send('{"type":"pong"}');
      case 'sub':      ws.sub = m.id; return;
      case 'cmd':      return onCmd(ws, m);
      case 'res':      return onRes(ws, m);
      case 'file_meta':
      case 'file_err':
      case 'file_end':
      case 'file_put_done':
        return onFileMsg(m);
      default: return;
    }
  });

  ws.on('close', () => {
    admins.delete(ws);
    if (ws.role === 'device' && ws.deviceId) {
      const d = devices.get(ws.deviceId);
      if (d && d.ws === ws) {
        d.online = false;
        d.ws = null;
        d.lastSeen = Date.now();
        pushDevices();
        pushStatus(d.id, false);
      }
    }
  });

  ws.on('error', () => {});
});

function onHello(ws, m, u) {
  if (m.role === 'device') {
    if (DEVICE_KEY && (u.searchParams.get('key') || '') !== DEVICE_KEY) {
      ws.send('{"type":"denied"}');
      return ws.close();
    }
    const id = String(m.id || '').slice(0, 64) || rnd();
    const old = devices.get(id);
    if (old && old.ws && old.ws !== ws) { try { old.ws.close(); } catch (_) {} }

    ws.role = 'device';
    ws.deviceId = id;
    devices.set(id, {
      id,
      info: m.info || {},
      ws,
      online: true,
      lastSeen: Date.now()
    });
    ws.send(JSON.stringify({ type: 'welcome', id }));
    pushDevices();
    pushStatus(id, true);
    return;
  }

  if (m.role === 'admin') {
    if (!authOk({ query: { key: m.key || u.searchParams.get('key') || '' }, headers: {} })) {
      ws.send('{"type":"denied"}');
      return ws.close();
    }
    ws.role = 'admin';
    admins.add(ws);
    ws.send(JSON.stringify({ type: 'devices', list: deviceList() }));
  }
}

function onCmd(ws, m) {
  if (ws.role !== 'admin') return;
  const d = devices.get(m.device);
  if (!d || !d.online || !d.ws) {
    ws.send(JSON.stringify({ type: 'res', id: m.id, ok: false, err: 'offline' }));
    return;
  }
  ws.sub = m.device;
  d.ws.send(JSON.stringify({ type: 'cmd', id: m.id, cmd: m.cmd, ...m.args }));
}

function onRes(ws, m) {
  if (ws.role !== 'device') return;
  for (const a of admins) {
    if (a.sub === ws.deviceId && a.readyState === 1) a.send(JSON.stringify(m));
  }
}

function onBinary(ws, data) {
  if (ws.role === 'device') {
    const type = String.fromCharCode(data[0]);
    const tid  = data.readUInt32BE(1);

    if (type === 'F') {
      const t = transfers.get(tid);
      if (t && t.kind === 'dl') { try { t.res.write(data.subarray(5)); } catch (_) {} }
      return;
    }
    const head = data.subarray(0, 5);
    const body = data.subarray(5);
    const out  = Buffer.concat([head, body]);
    for (const a of admins) {
      if (a.sub === ws.deviceId && a.readyState === 1) a.send(out);
    }
    return;
  }

  if (ws.role === 'admin') {
    const d = devices.get(ws.sub);
    if (d && d.ws && d.ws.readyState === 1) d.ws.send(data);
  }
}

function onFileMsg(m) {
  const t = transfers.get(m.tid);
  if (!t) return;

  if (m.type === 'file_meta') {
    if (m.size) t.res.setHeader('Content-Length', m.size);
    return;
  }
  if (m.type === 'file_err') {
    transfers.delete(m.tid);
    try { t.res.status(404).end('missing'); } catch (_) {}
    return;
  }
  if (m.type === 'file_end') {
    transfers.delete(m.tid);
    try { t.res.end(); } catch (_) {}
    return;
  }
  if (m.type === 'file_put_done') {
    transfers.delete(m.tid);
    try { t.res.json({ ok: !!m.ok }); } catch (_) {}
  }
}

/* keepalive sweep */
setInterval(() => {
  const now = Date.now();
  for (const [id, d] of devices) {
    if (!d.online && now - d.lastSeen > OFFLINE_TTL) devices.delete(id);
  }
  for (const ws of wss.clients) {
    if (ws.alive === false) { try { ws.terminate(); } catch (_) {} continue; }
    ws.alive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 30000);

server.listen(PORT, () => console.log('listening on ' + PORT));