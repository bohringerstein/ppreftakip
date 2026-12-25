// Plaka Takip sunucusu — sıfır bağımlılık (node:http + node:sqlite).
// Eklentilerden claim open/heartbeat/close + kuyruk anlık görüntüsü alır;
// canlı paneli (/) statik sunar ve SSE (/api/events) ile besler.
import { createServer } from 'node:http';
import { readFileSync, existsSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as claims from './lib/claims.js';
import { upsertQueueRows, recentClosed, history, dailyReport, dailyMaintenance } from './lib/db.js';
import { addClient, broadcast } from './lib/sse.js';

const ROOT = dirname(fileURLToPath(import.meta.url));
const cfg = JSON.parse(readFileSync(join(ROOT, 'config.json'), 'utf8'));
const PORT = Number(process.env.PORT) || cfg.port || 8787;
// Erişim anahtarı (internete açık kurulumda zorunlu): env PANEL_KEY ya da config.panelKey.
const PANEL_KEY = process.env.PANEL_KEY || cfg.panelKey || '';

// Fail-open tuzağına karşı: anahtar yoksa sunucu SESSİZCE herkese açık çalışmasın.
// (systemd'de env kaybolursa/yazım hatası olursa fark edilmeden PII sızardı.)
// Yerel/anahtarsız kullanım bilinçli bir tercihse config.json'a "allowInsecureNoAuth": true ekleyin.
if (!PANEL_KEY && !cfg.allowInsecureNoAuth) {
  console.error('[plaka-takip] HATA: PANEL_KEY tanımlı değil — anahtarsız başlatma reddedildi.');
  console.error('[plaka-takip] Yerel kullanım içinse config.json\'a "allowInsecureNoAuth": true ekleyin.');
  process.exit(1);
}

function currentState() { return claims.getState(recentClosed(20)); }

claims.init(cfg, () => broadcast(currentState()));

// Günlük bakım: saklama temizliği + VACUUM INTO yedeği (data/backups/, 14 gün tutulur).
function runMaintenance() {
  try {
    const target = dailyMaintenance();
    console.log(`[plaka-takip] bakım tamam, yedek: ${target}`);
  } catch (e) {
    console.error('[plaka-takip] bakım/yedek hatası:', e?.message ?? e);
  }
}
runMaintenance();
setInterval(runMaintenance, 6 * 3600_000).unref(); // günde ~4 kontrol; yedek günde 1 kez alınır

// --- girdi doğrulama yardımcıları ---
const isStr = (v, max) => typeof v === 'string' && v.length > 0 && v.length <= max;
const idStr = (v, max = 64) => {
  if (typeof v === 'number' && Number.isFinite(v)) v = String(v);
  return isStr(v, max) ? v : null;
};
const strOrNull = (v, max) => (typeof v === 'string' ? v.slice(0, max) || null : typeof v === 'number' ? String(v).slice(0, max) : null);
const VALID_REASONS = new Set(['submitted', 'tab_closed', 'navigated', 'pagehide', 'expired']);

// Eklentiden gelen kuyruk satırlarını güvenli şekle indirger (tip/uzunluk/tavan).
function cleanQueueRows(rows) {
  if (!Array.isArray(rows)) return [];
  return rows.slice(0, 1500)
    .filter((r) => r && (typeof r.talepId === 'string' || typeof r.talepId === 'number'))
    .map((r) => ({
      talepId: String(r.talepId).slice(0, 32),
      fileNumber: strOrNull(r.fileNumber, 64),
      customer: strOrNull(r.customer, 120),
      plate: strOrNull(r.plate, 20),
      brand: strOrNull(r.brand, 64),
      model: strOrNull(r.model, 64),
      dateStr: strOrNull(r.dateStr, 32),
    }));
}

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
        // Tip+uzunluk doğrulaması: truthy kontrolü yetmez — string olmayan alanlar
        // (örn. nesne) TTL süpürücüsünde DB yazımını patlatıp süreci çökertebilir.
        const claimKey = idStr(body.claimKey, 64);
        const talepId = idStr(body.talepId, 32);
        const operatorName = isStr(body.operatorName, 64) ? body.operatorName : null;
        const deviceId = idStr(body.deviceId, 64);
        if (!claimKey || !talepId || !operatorName || !deviceId) {
          return json(res, 400, { ok: false, error: 'eksik/geçersiz alan (claimKey, talepId, operatorName, deviceId)' });
        }
        // Eklenti open ile birlikte kuyruk satırlarını da gönderebilir (plaka hafızası).
        const queueRows = cleanQueueRows(body.queueRows);
        if (queueRows.length) upsertQueueRows(queueRows, new Date().toISOString());
        return json(res, 200, claims.open({ ...body, claimKey, talepId, operatorName, deviceId }));
      }

      if (path === '/api/claims/heartbeat') {
        if (!isStr(body.claimKey, 64)) return json(res, 400, { ok: false, error: 'claimKey gerekli' });
        return json(res, 200, claims.heartbeat(body.claimKey, body.visible === true ? true : body.visible === false ? false : undefined));
      }

      if (path === '/api/claims/close') {
        if (!isStr(body.claimKey, 64)) return json(res, 400, { ok: false, error: 'claimKey gerekli' });
        const reason = VALID_REASONS.has(body.reason) ? body.reason : 'tab_closed';
        return json(res, 200, claims.close(body.claimKey, reason));
      }

      if (path === '/api/queue/snapshot') {
        if (!Array.isArray(body.rows)) return json(res, 400, { ok: false, error: 'rows dizisi gerekli' });
        const nowMs = Date.now();
        if (nowMs - lastSnapshotMs < 30_000) return json(res, 200, { ok: true, throttled: true });
        lastSnapshotMs = nowMs;
        const rows = cleanQueueRows(body.rows);
        upsertQueueRows(rows, new Date().toISOString());
        claims.setQueueSnapshot(rows, body.partial === true);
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
