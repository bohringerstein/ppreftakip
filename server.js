// Plaka Takip sunucusu — sıfır bağımlılık (node:http + node:sqlite).
// Eklentilerden claim open/heartbeat/close + kuyruk anlık görüntüsü alır;
// canlı paneli (/) statik sunar ve SSE (/api/events) ile besler.
import { createServer } from 'node:http';
import { readFileSync, existsSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as claims from './lib/claims.js';
import { upsertQueueRows, recentClosed, history, dailyReport } from './lib/db.js';
import { addClient, broadcast } from './lib/sse.js';

const ROOT = dirname(fileURLToPath(import.meta.url));
const cfg = JSON.parse(readFileSync(join(ROOT, 'config.json'), 'utf8'));
const PORT = Number(process.env.PORT) || cfg.port || 8787;
// Erişim anahtarı (internete açık kurulumda zorunlu): env PANEL_KEY ya da config.panelKey.
// Boşsa kimlik doğrulama kapalıdır (yerel ağ kullanımı).
const PANEL_KEY = process.env.PANEL_KEY || cfg.panelKey || '';

function currentState() { return claims.getState(recentClosed(20)); }

claims.init(cfg, () => broadcast(currentState()));

function json(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
  });
  res.end(body);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (c) => {
      data += c;
      if (data.length > 2_000_000) { reject(new Error('body too large')); req.destroy(); }
    });
    req.on('end', () => {
      try { resolve(data ? JSON.parse(data) : {}); } catch (e) { reject(e); }
    });
    req.on('error', reject);
  });
}

// Kuyruk snapshot'ı sunucuya en fazla 30 sn'de bir işlenir (eklenti tarafı da kısar; bu ikinci sigorta).
let lastSnapshotMs = 0;

const server = createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host ?? 'localhost'}`);
  const path = url.pathname;

  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, X-Api-Key',
    });
    return res.end();
  }

  // Kimlik doğrulama: /api/ping hariç her şey anahtar ister (başlık veya ?key=).
  if (PANEL_KEY && path !== '/api/ping') {
    const given = req.headers['x-api-key'] || url.searchParams.get('key') || '';
    if (given !== PANEL_KEY) return json(res, 401, { ok: false, error: 'erişim anahtarı geçersiz' });
  }

  try {
    if (req.method === 'GET') {
      if (path === '/' || path === '/index.html') {
        const file = join(ROOT, 'public', 'index.html');
        if (!existsSync(file)) return json(res, 404, { ok: false, error: 'panel yok' });
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        return res.end(readFileSync(file));
      }
      if (path === '/api/ping') return json(res, 200, { ok: true, name: 'plaka-takip' });
      if (path === '/api/state') return json(res, 200, currentState());
      if (path === '/api/events') return addClient(res, currentState());
      if (path === '/api/history') {
        const hours = Math.max(1, Math.min(24 * 30, Number(url.searchParams.get('hours')) || 24));
        const since = new Date(Date.now() - hours * 3600_000).toISOString();
        return json(res, 200, { ok: true, ...history(since) });
      }
      if (path === '/api/report') {
        // ?days=0 (varsayılan) bugün, ?days=7 son 7 gün + bugün.
        // TR günü: UTC+3 sabittir (2016'dan beri DST yok) — gece yarısı buna göre hesaplanır.
        const days = Math.max(0, Math.min(30, Number(url.searchParams.get('days')) || 0));
        const TR_OFFSET = 3 * 3600_000;
        const trDayStart = Math.floor((Date.now() + TR_OFFSET) / 86_400_000) * 86_400_000 - TR_OFFSET;
        const since = new Date(trDayStart - days * 86_400_000).toISOString();
        return json(res, 200, { ok: true, ...dailyReport(since) });
      }
      return json(res, 404, { ok: false, error: 'bulunamadı' });
    }

    if (req.method === 'POST') {
      const body = await readBody(req);

      if (path === '/api/claims/open') {
        if (!body.claimKey || !body.talepId || !body.operatorName || !body.deviceId) {
          return json(res, 400, { ok: false, error: 'eksik alan (claimKey, talepId, operatorName, deviceId)' });
        }
        // Eklenti open ile birlikte kuyruk satırlarını da gönderebilir (plaka hafızası).
        if (Array.isArray(body.queueRows) && body.queueRows.length) {
          upsertQueueRows(body.queueRows, new Date().toISOString());
        }
        return json(res, 200, claims.open(body));
      }

      if (path === '/api/claims/heartbeat') {
        if (!body.claimKey) return json(res, 400, { ok: false, error: 'claimKey gerekli' });
        return json(res, 200, claims.heartbeat(body.claimKey, body.visible));
      }

      if (path === '/api/claims/close') {
        if (!body.claimKey) return json(res, 400, { ok: false, error: 'claimKey gerekli' });
        return json(res, 200, claims.close(body.claimKey, body.reason));
      }

      if (path === '/api/queue/snapshot') {
        if (!Array.isArray(body.rows)) return json(res, 400, { ok: false, error: 'rows dizisi gerekli' });
        const nowMs = Date.now();
        if (nowMs - lastSnapshotMs < 30_000) return json(res, 200, { ok: true, throttled: true });
        lastSnapshotMs = nowMs;
        upsertQueueRows(body.rows, new Date().toISOString());
        claims.setQueueSnapshot(body.rows);
        return json(res, 200, { ok: true });
      }

      return json(res, 404, { ok: false, error: 'bulunamadı' });
    }

    return json(res, 405, { ok: false, error: 'yöntem desteklenmiyor' });
  } catch (e) {
    return json(res, 500, { ok: false, error: String(e?.message ?? e) });
  }
});

server.listen(PORT, () => {
  console.log(`[plaka-takip] sunucu çalışıyor: http://localhost:${PORT}  (panel: / , SSE: /api/events)`);
});
