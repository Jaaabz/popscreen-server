// PopScreen - serveur de relais
// - WebSocket : les clients rejoignent un salon (code) et reçoivent les médias envoyés
// - POST /upload : envoi d'un fichier (image / gif / vidéo) vers un salon
// - GET /media/:id : téléchargement du fichier par les clients (avec support Range pour les vidéos)

const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const MAX_SIZE = (Number(process.env.MAX_SIZE_MB) || 100) * 1024 * 1024;
const MEDIA_TTL_MS = 15 * 60 * 1000; // les fichiers sont supprimés après 15 min
const MEDIA_DIR = path.join(os.tmpdir(), 'popscreen-media');

fs.mkdirSync(MEDIA_DIR, { recursive: true });

/** id -> { file, mime, size, room, created } */
const media = new Map();
/** room -> Set<ws> */
const rooms = new Map();

const ALLOWED = /^(image|video)\//;

function cleanRoom(code) {
  return String(code || '').trim().toUpperCase().replace(/[^A-Z0-9_-]/g, '').slice(0, 32);
}
function cleanName(name) {
  return String(name || 'Anonyme').trim().slice(0, 32) || 'Anonyme';
}

// Texte affiché sous le média (facultatif)
const MAX_CAPTION = 140;
function cleanCaption(text) {
  return Array.from(String(text || '').replace(/\s+/g, ' ').trim()).slice(0, MAX_CAPTION).join('');
}
// Un en-tête mal encodé ne doit pas faire planter le serveur
function decodeHeader(value) {
  try {
    return decodeURIComponent(value || '');
  } catch {
    return '';
  }
}

function broadcast(room, msg, except) {
  const set = rooms.get(room);
  if (!set) return;
  const data = JSON.stringify(msg);
  for (const ws of set) {
    if (ws !== except && ws.readyState === ws.OPEN) ws.send(data);
  }
}

function sendMembers(room) {
  const set = rooms.get(room);
  if (!set) return;
  broadcast(room, { type: 'members', members: [...set].map((ws) => ws.name) });
}

function sendJson(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify(obj));
}

function handleUpload(req, res) {
  const room = cleanRoom(req.headers['x-room']);
  const from = cleanName(decodeHeader(req.headers['x-name']));
  const caption = cleanCaption(decodeHeader(req.headers['x-caption']));
  const mime = String(req.headers['content-type'] || '').split(';')[0].trim();
  const size = Number(req.headers['content-length']);

  if (!room || !rooms.has(room)) return sendJson(res, 400, { error: 'Salon inconnu' });
  if (!ALLOWED.test(mime)) return sendJson(res, 415, { error: 'Seules les images et vidéos sont acceptées' });
  if (!size || size > MAX_SIZE) return sendJson(res, 413, { error: `Fichier trop gros (max ${MAX_SIZE / 1024 / 1024} Mo)` });

  const id = crypto.randomBytes(16).toString('hex');
  const file = path.join(MEDIA_DIR, id);
  const out = fs.createWriteStream(file);
  let received = 0;
  let aborted = false;

  req.on('data', (chunk) => {
    received += chunk.length;
    if (received > MAX_SIZE && !aborted) {
      aborted = true;
      out.destroy();
      fs.rm(file, { force: true }, () => {});
      sendJson(res, 413, { error: 'Fichier trop gros' });
      req.destroy();
    }
  });
  req.pipe(out);
  out.on('finish', () => {
    if (aborted) return;
    media.set(id, { file, mime, size: received, room, created: Date.now() });
    const msg = { type: 'media', id, url: `/media/${id}`, mime, from, caption, at: Date.now() };
    broadcast(room, msg);
    console.log(`[${room}] ${from} a envoyé ${mime} (${(received / 1024 / 1024).toFixed(1)} Mo)`);
    sendJson(res, 200, { ok: true, id });
  });
  out.on('error', () => {
    if (!aborted) sendJson(res, 500, { error: 'Erreur serveur' });
  });
}

function handleMedia(req, res, id) {
  const m = media.get(id);
  if (!m) {
    res.writeHead(404);
    return res.end();
  }
  const range = req.headers.range;
  const headers = {
    'Content-Type': m.mime,
    'Accept-Ranges': 'bytes',
    'Access-Control-Allow-Origin': '*',
    'Cache-Control': 'private, max-age=900',
  };
  if (range) {
    const match = /bytes=(\d*)-(\d*)/.exec(range);
    let start = match && match[1] ? parseInt(match[1], 10) : 0;
    let end = match && match[2] ? parseInt(match[2], 10) : m.size - 1;
    if (isNaN(start) || start >= m.size) {
      res.writeHead(416, { 'Content-Range': `bytes */${m.size}` });
      return res.end();
    }
    end = Math.min(end, m.size - 1);
    res.writeHead(206, { ...headers, 'Content-Range': `bytes ${start}-${end}/${m.size}`, 'Content-Length': end - start + 1 });
    fs.createReadStream(m.file, { start, end }).pipe(res);
  } else {
    res.writeHead(200, { ...headers, 'Content-Length': m.size });
    fs.createReadStream(m.file).pipe(res);
  }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Headers': 'content-type, x-room, x-name, x-caption',
      'Access-Control-Allow-Methods': 'GET, POST',
    });
    return res.end();
  }
  if (req.method === 'POST' && url.pathname === '/upload') return handleUpload(req, res);
  const mm = /^\/media\/([a-f0-9]{32})$/.exec(url.pathname);
  if (req.method === 'GET' && mm) return handleMedia(req, res, mm[1]);
  if (url.pathname === '/') return sendJson(res, 200, { name: 'popscreen', ok: true, rooms: rooms.size });
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 64 * 1024 });

wss.on('connection', (ws) => {
  ws.room = null;
  ws.name = 'Anonyme';
  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }
    if (msg.type === 'join') {
      leave(ws);
      const room = cleanRoom(msg.room);
      if (!room) return ws.send(JSON.stringify({ type: 'error', error: 'Code de salon invalide' }));
      ws.room = room;
      ws.name = cleanName(msg.name);
      if (!rooms.has(room)) rooms.set(room, new Set());
      rooms.get(room).add(ws);
      ws.send(JSON.stringify({ type: 'joined', room, captions: true }));
      sendMembers(room);
      console.log(`[${room}] ${ws.name} a rejoint (${rooms.get(room).size} membres)`);
    } else if (msg.type === 'clear' && ws.room) {
      // "Stop pour tout le monde"
      broadcast(ws.room, { type: 'clear', from: ws.name });
    }
  });

  ws.on('close', () => leave(ws));
});

function leave(ws) {
  if (!ws.room) return;
  const set = rooms.get(ws.room);
  if (set) {
    set.delete(ws);
    if (set.size === 0) rooms.delete(ws.room);
    else sendMembers(ws.room);
  }
  ws.room = null;
}

// Ping régulier pour détecter les clients déconnectés
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

// Nettoyage des vieux fichiers
setInterval(() => {
  const now = Date.now();
  for (const [id, m] of media) {
    if (now - m.created > MEDIA_TTL_MS) {
      media.delete(id);
      fs.rm(m.file, { force: true }, () => {});
    }
  }
}, 60000);

// Au démarrage : on vide le dossier des anciens fichiers
for (const f of fs.readdirSync(MEDIA_DIR)) fs.rm(path.join(MEDIA_DIR, f), { force: true }, () => {});

server.listen(PORT, () => {
  console.log(`PopScreen serveur en écoute sur le port ${PORT}`);
});
