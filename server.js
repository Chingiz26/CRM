import http from 'node:http';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = process.env.DATA_DIR || process.env.RAILWAY_VOLUME_MOUNT_PATH || path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'crm.json');
const MAX_BODY_BYTES = 50 * 1024 * 1024; // 50 MB for photos + JSON

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

const sseClients = new Set();
let writeQueue = Promise.resolve();
let stateCache = null;

await fs.mkdir(DATA_DIR, { recursive: true });

function defaultState() {
  return {
    version: 0,
    updatedAt: null,
    updatedBy: null,
    cellLabels: ['Адрес и ЖК', 'Цена и условия', 'Описание / параметры', 'Контакты и заметки'],
    properties: null, // null signals client to seed or migrate
  };
}

async function readState() {
  if (stateCache) return stateCache;
  try {
    const raw = await fs.readFile(DATA_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    stateCache = {
      version: Number(parsed.version || 1),
      updatedAt: parsed.updatedAt || new Date().toISOString(),
      updatedBy: parsed.updatedBy || null,
      cellLabels: Array.isArray(parsed.cellLabels) && parsed.cellLabels.length === 4
        ? parsed.cellLabels
        : defaultState().cellLabels,
      properties: Array.isArray(parsed.properties) ? parsed.properties : null,
    };
    return stateCache;
  } catch {
    stateCache = defaultState();
    return stateCache;
  }
}

function saveStateAtomic(nextState) {
  stateCache = nextState;
  writeQueue = writeQueue.then(async () => {
    const tmp = `${DATA_FILE}.tmp`;
    await fs.writeFile(tmp, JSON.stringify(nextState), 'utf8');
    await fs.rename(tmp, DATA_FILE);
  }).catch((err) => {
    console.error('Failed to persist CRM state:', err);
  });
  return writeQueue;
}

function broadcast(event, payload, excludeClientId = null) {
  const data = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const client of sseClients) {
    if (excludeClientId && client.clientId === excludeClientId) continue;
    try {
      client.res.write(data);
    } catch {
      sseClients.delete(client);
    }
  }
}

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new Error('Payload too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const pathname = decodeURIComponent(url.pathname);

  // CORS headers for flexible hosting
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  // Healthcheck for Railway
  if (req.method === 'GET' && pathname === '/health') {
    sendJson(res, 200, { ok: true });
    return;
  }

  // API: GET shared state
  if (req.method === 'GET' && pathname === '/api/state') {
    const state = await readState();
    sendJson(res, 200, {
      ...state,
      onlineCount: Math.max(1, sseClients.size),
    });
    return;
  }

  // API: POST shared state
  if (req.method === 'POST' && pathname === '/api/state') {
    try {
      const raw = await readBody(req);
      const body = JSON.parse(raw || '{}');
      const current = await readState();

      if (body.properties !== undefined && !Array.isArray(body.properties)) {
        sendJson(res, 400, { error: 'properties must be an array' });
        return;
      }

      const nextState = {
        version: current.version + 1,
        updatedAt: new Date().toISOString(),
        updatedBy: typeof body.updatedBy === 'string' && body.updatedBy.trim()
          ? body.updatedBy.trim().slice(0, 40)
          : current.updatedBy,
        cellLabels: Array.isArray(body.cellLabels) && body.cellLabels.length === 4
          ? body.cellLabels.map((v) => String(v || '').trim() || 'Поле')
          : current.cellLabels,
        properties: Array.isArray(body.properties) ? body.properties : current.properties,
      };

      await saveStateAtomic(nextState);
      broadcast('state_updated', {
        version: nextState.version,
        updatedAt: nextState.updatedAt,
        updatedBy: nextState.updatedBy,
        onlineCount: Math.max(1, sseClients.size),
      }, body.clientId || null);

      sendJson(res, 200, {
        ok: true,
        version: nextState.version,
        updatedAt: nextState.updatedAt,
        updatedBy: nextState.updatedBy,
        onlineCount: Math.max(1, sseClients.size),
      });
    } catch (err) {
      sendJson(res, 400, { error: err?.message || 'Invalid JSON' });
    }
    return;
  }

  // API: SSE live events
  if (req.method === 'GET' && pathname === '/api/events') {
    const clientId = url.searchParams.get('clientId') || '';
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
    });

    const client = { res, clientId };
    sseClients.add(client);
    res.write(`event: connected\ndata: ${JSON.stringify({ onlineCount: sseClients.size })}\n\n`);
    broadcast('presence', { onlineCount: sseClients.size }, clientId);

    const heartbeat = setInterval(() => {
      try {
        res.write(': ping\n\n');
      } catch {
        clearInterval(heartbeat);
        sseClients.delete(client);
      }
    }, 25000);

    req.on('close', () => {
      clearInterval(heartbeat);
      sseClients.delete(client);
      broadcast('presence', { onlineCount: Math.max(1, sseClients.size) });
    });
    return;
  }

  // Static files
  const relPath = pathname === '/' ? '/index.html' : pathname;
  const safePath = path.normalize(relPath).replace(/^(\.\.[/\\])+/, '');
  const filePath = path.join(__dirname, safePath);

  if (!filePath.startsWith(__dirname) || filePath.startsWith(DATA_DIR)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  try {
    const stat = await fs.stat(filePath);
    if (!stat.isFile()) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    const ext = path.extname(filePath).toLowerCase();
    const content = await fs.readFile(filePath);
    res.writeHead(200, {
      'Content-Type': MIME_TYPES[ext] || 'application/octet-stream',
      'Cache-Control': ext === '.html' ? 'no-store' : 'public, max-age=3600',
    });
    res.end(content);
  } catch {
    res.writeHead(404);
    res.end('Not found');
  }
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`EstateFlow CRM shared server running at http://0.0.0.0:${PORT}`);
});
