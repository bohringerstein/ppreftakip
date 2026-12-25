// SQLite kalıcı kayıt: kapanan claim'ler (geçmiş), çakışma denetim kaydı,
// talep->plaka hafızası (queue_cache). Node'un yerleşik 'node:sqlite' modülü — native bağımlılık yok.
import { DatabaseSync } from 'node:sqlite';
import { mkdirSync, readdirSync, unlinkSync, existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const dbPath = join(dirname(fileURLToPath(import.meta.url)), '..', 'data', 'takip.db');
mkdirSync(dirname(dbPath), { recursive: true });

const db = new DatabaseSync(dbPath);
db.exec('PRAGMA journal_mode = WAL');
db.exec('PRAGMA synchronous = NORMAL'); // WAL ile güvenli; commit başına fsync'i kaldırır

db.exec(`
CREATE TABLE IF NOT EXISTS claims (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  claim_key     TEXT,
  talep_id      TEXT,
  plate         TEXT,
  chassis       TEXT,
  brand         TEXT,
  model         TEXT,
  file_number   TEXT,
  customer      TEXT,
  operator      TEXT,
  device_id     TEXT,
  opened_ts     TEXT,
  closed_ts     TEXT,
  close_reason  TEXT,                -- submitted | tab_closed | navigated | pagehide | expired
  had_conflict  INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_claims_talep  ON claims(talep_id);
CREATE INDEX IF NOT EXISTS idx_claims_opened ON claims(opened_ts);
CREATE INDEX IF NOT EXISTS idx_claims_closed ON claims(closed_ts);
CREATE INDEX IF NOT EXISTS idx_claims_key    ON claims(claim_key);

CREATE TABLE IF NOT EXISTS conflicts (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  ts             TEXT,
  talep_id       TEXT,
  plate          TEXT,
  operators_json TEXT               -- JSON: [{name, deviceId, sinceTs}]
);

CREATE TABLE IF NOT EXISTS queue_cache (
  talep_id     TEXT PRIMARY KEY,
  plate        TEXT,
  file_number  TEXT,
  customer     TEXT,
  brand        TEXT,
  model        TEXT,
  date_str     TEXT,
  last_seen_ts TEXT
);
`);

const stClaimInsert = db.prepare(`
  INSERT INTO claims (claim_key, talep_id, plate, chassis, brand, model, file_number, customer,
                      operator, device_id, opened_ts, closed_ts, close_reason, had_conflict)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`);

// Kapanış sebebi önceliği: aynı claim için yarışan kapanışlarda (pagehide vs onUpdated)
// anlamlı olan kazanır — geç gelen 'submitted', önce yazılmış 'pagehide'ı ezer; tersi ezemez.
const REASON_RANK = { submitted: 3, navigated: 2, pagehide: 1, tab_closed: 1, expired: 0 };
const rank = (r) => REASON_RANK[r] ?? 0;

const stFindByKey = db.prepare(
  'SELECT id, close_reason, closed_ts, had_conflict FROM claims WHERE claim_key = ? ORDER BY id DESC LIMIT 1'
);
const stMergeClose = db.prepare(
  'UPDATE claims SET closed_ts = ?, close_reason = ?, had_conflict = ? WHERE id = ?'
);
const stSetReason = db.prepare('UPDATE claims SET close_reason = ? WHERE id = ?');
const stSetConflictFlag = db.prepare('UPDATE claims SET had_conflict = 1 WHERE id = ?');

export function saveClosedClaim(c) {
  // Aynı claim_key = aynı sekme oturumu. Reopen/bfcache sonrası ikinci kapanış
  // yeni satır açmasın; mevcut satır birleşsin (gönderildi + kapatıldı çiftlenmesi).
  const prev = c.claimKey ? stFindByKey.get(c.claimKey) : undefined;
  if (prev) {
    // Düşük öncelikli geç kapanış (örn. submit sonrası bfcache'ten dönüp ayrılma)
    // satırın sebebini VE süresini bozmasın — closed_ts yalnızca rank düşmüyorsa güncellenir.
    if (rank(c.closeReason) >= rank(prev.close_reason)) {
      const reason = rank(c.closeReason) > rank(prev.close_reason) ? c.closeReason : prev.close_reason;
      stMergeClose.run(c.closedTs, reason, prev.had_conflict || c.hadConflict ? 1 : 0, prev.id);
    } else if (c.hadConflict && !prev.had_conflict) {
      stSetConflictFlag.run(prev.id);
    }
    return;
  }
  stClaimInsert.run(
    c.claimKey, c.talepId, c.plate ?? null, c.chassis ?? null, c.brand ?? null, c.model ?? null,
    c.fileNumber ?? null, c.customer ?? null, c.operator, c.deviceId,
    c.openedTs, c.closedTs, c.closeReason, c.hadConflict ? 1 : 0
  );
}

// Claim bellekte yoksa (çoktan kapandıysa) geciken kapanışın sebebi daha öncelikliyse satırı günceller.
// Tazelik şartı: yarışan kapanışlar saniyeler içinde çözülür; saatler önce kapanmış bir satırı
// (örn. dün 'expired' olmuş talep, bugün Dashboard'a tıklanınca) yükseltmek sahte kayıt üretir.
export function upgradeCloseReason(claimKey, reason, maxAgeMin = 10) {
  const prev = stFindByKey.get(claimKey);
  if (!prev || rank(reason) <= rank(prev.close_reason)) return false;
  if (new Date(prev.closed_ts).getTime() < Date.now() - maxAgeMin * 60_000) return false;
  stSetReason.run(reason, prev.id);
  return true;
}

const stSubmitCandidates = db.prepare(`
  SELECT c.id, c.talep_id AS talepId, c.opened_ts AS openedTs, q.last_seen_ts AS lastSeenTs
  FROM claims c LEFT JOIN queue_cache q ON q.talep_id = c.talep_id
  WHERE c.closed_ts >= ?
    AND c.close_reason IN ('pagehide', 'tab_closed', 'navigated')
    AND c.closed_ts = (SELECT MAX(c2.closed_ts) FROM claims c2 WHERE c2.talep_id = c.talep_id)
    AND NOT EXISTS (SELECT 1 FROM claims c3 WHERE c3.talep_id = c.talep_id
                      AND c3.close_reason = 'submitted' AND c3.closed_ts >= ?)
`);

// Kuyrukta artık görünmeyen talep = portalda cevaplanmış talep. 'Kapatıldı/çıkıldı'
// kalan son kaydı 'gönderildi'ye yükseltir. Önceki snapshot'la kıyasa dayanmaz:
// kuyruk verisi saatler sonra gelse de (gün sonu, sunucu restart) düzeltme yapılır.
// "Son kayıt" kapanış zamanına göre seçilir (merge, satırları eski id'de güncellediği
// için MAX(id) yanıltır). Aynı talepte zaten 'submitted' satırı varsa yükseltme yapılmaz —
// çakışmayı kaybedip sekmesini kapatan operatöre kredi yazılmasın.
export function reconcileSubmitted(queueIds, activeTalepIds, windowHours = 48) {
  const since = new Date(Date.now() - windowHours * 3600_000).toISOString();
  let changed = false;
  for (const r of stSubmitCandidates.all(since, since)) {
    if (queueIds.has(r.talepId) || activeTalepIds.has(r.talepId)) continue;
    // Güvence: talep, operatör açtığı sıralarda gerçekten kuyruktaydı — çoktan
    // cevaplanmış eski bir talebin detayına bakıp kapatmak 'gönderildi' sayılmasın.
    const seen = r.lastSeenTs ? new Date(r.lastSeenTs).getTime() : 0;
    if (seen < new Date(r.openedTs).getTime() - 10 * 60_000) continue;
    stSetReason.run('submitted', r.id);
    changed = true;
  }
  return changed;
}

const stRecentSubmitted = db.prepare(`
  SELECT id, talep_id AS talepId FROM claims
  WHERE close_reason = 'submitted' AND closed_ts >= ? AND closed_ts <= ?
`);

// Ters yön düzeltmesi: 'submitted' yazılmış ama talep hâlâ kuyruktaysa gönderim
// gerçekleşmemiştir (örn. operatör işlem yapmadan Dashboard'a döndü). Gerçek gönderimde
// talep ~1 dk içinde kuyruktan düşer; 5 dk tanıma payından sonra hâlâ kuyruktaysa
// kayıt 'navigated'a indirilir. Pencere dar (2 sa) — portalın bir talebi kuyruğa
// geri alması gibi durumlarda eski gerçek gönderimlere dokunulmaz.
export function demoteFalseSubmitted(queueIds, activeTalepIds, { graceMin = 5, windowHours = 2 } = {}) {
  const now = Date.now();
  const since = new Date(now - windowHours * 3600_000).toISOString();
  const until = new Date(now - graceMin * 60_000).toISOString();
  let changed = false;
  for (const r of stRecentSubmitted.all(since, until)) {
    if (!queueIds.has(r.talepId) || activeTalepIds.has(r.talepId)) continue;
    stSetReason.run('navigated', r.id);
    changed = true;
  }
  return changed;
}

const stRecentConflict = db.prepare('SELECT 1 FROM conflicts WHERE talep_id = ? AND ts >= ? LIMIT 1');

// Aynı talep için kısa süre önce çakışma kaydı var mı? (reopen/yenileme çiftlenmesini önler)
export function hasRecentConflict(talepId, windowMin = 10) {
  return !!stRecentConflict.get(String(talepId), new Date(Date.now() - windowMin * 60_000).toISOString());
}

const stReportOps = db.prepare(`
  SELECT operator,
         SUM(CASE WHEN close_reason = 'submitted' THEN 1 ELSE 0 END) AS submitted,
         COUNT(*) AS total,
         SUM(had_conflict) AS conflicts,
         AVG(CASE WHEN close_reason = 'submitted'
              AND (julianday(closed_ts) - julianday(opened_ts)) * 86400.0 <= 7200
             THEN (julianday(closed_ts) - julianday(opened_ts)) * 86400.0 END) AS avgHandleSec
  FROM claims WHERE closed_ts >= ?
  GROUP BY operator ORDER BY submitted DESC, total DESC
`);
const stReportConflicts = db.prepare('SELECT COUNT(*) AS n FROM conflicts WHERE ts >= ?');

// Operatör bazlı günlük özet: gönderilen/toplam işlem, ortalama işlem süresi, çakışma.
export function dailyReport(sinceIso) {
  const operators = stReportOps.all(sinceIso).map((r) => ({
    operator: r.operator,
    submitted: r.submitted,
    total: r.total,
    conflicts: r.conflicts,
    avgHandleSec: r.avgHandleSec == null ? null : Math.round(r.avgHandleSec),
  }));
  return {
    since: sinceIso,
    operators,
    totals: {
      submitted: operators.reduce((a, o) => a + o.submitted, 0),
      total: operators.reduce((a, o) => a + o.total, 0),
      conflicts: stReportConflicts.get(sinceIso).n,
    },
  };
}

const stConflictInsert = db.prepare(
  'INSERT INTO conflicts (ts, talep_id, plate, operators_json) VALUES (?, ?, ?, ?)'
);

export function saveConflict({ ts, talepId, plate, operators }) {
  stConflictInsert.run(ts, talepId, plate ?? null, JSON.stringify(operators));
}

const stQueueUpsert = db.prepare(`
  INSERT INTO queue_cache (talep_id, plate, file_number, customer, brand, model, date_str, last_seen_ts)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT(talep_id) DO UPDATE SET
    plate = excluded.plate, file_number = excluded.file_number, customer = excluded.customer,
    brand = excluded.brand, model = excluded.model, date_str = excluded.date_str,
    last_seen_ts = excluded.last_seen_ts
`);

export function upsertQueueRows(rows, ts) {
  // Tek transaction: satır başına ayrı commit+fsync, büyük snapshot'ta senkron
  // sunucuyu saniyelerce bloke edebiliyordu.
  db.exec('BEGIN');
  try {
    for (const r of rows) {
      stQueueUpsert.run(
        String(r.talepId), r.plate ?? null, r.fileNumber ?? null, r.customer ?? null,
        r.brand ?? null, r.model ?? null, r.dateStr ?? null, ts
      );
    }
    db.exec('COMMIT');
  } catch (e) {
    db.exec('ROLLBACK');
    throw e;
  }
}

const stPlateLookup = db.prepare('SELECT * FROM queue_cache WHERE talep_id = ?');

// Talep ID'den plaka/araç bilgisi (eklenti plakayı çözemediyse yedek).
export function lookupQueueCache(talepId) {
  const r = stPlateLookup.get(String(talepId));
  if (!r) return null;
  return {
    plate: r.plate, fileNumber: r.file_number, customer: r.customer,
    brand: r.brand, model: r.model, dateStr: r.date_str,
  };
}

const stRecent = db.prepare(`
  SELECT talep_id, plate, brand, model, operator, opened_ts, closed_ts, close_reason, had_conflict
  FROM claims ORDER BY closed_ts DESC LIMIT ?
`);

export function recentClosed(limit = 20) {
  return stRecent.all(limit).map((r) => ({
    talepId: r.talep_id, plate: r.plate, brand: r.brand, model: r.model, operator: r.operator,
    openedTs: r.opened_ts, closedTs: r.closed_ts, reason: r.close_reason, hadConflict: !!r.had_conflict,
  }));
}

// Günlük bakım: eski satırları temizle + WAL dahil tutarlı tek dosya yedek al.
// Not: WAL modunda takip.db'yi tek başına kopyalamak son checkpoint sonrası her şeyi
// kaçırır — VACUUM INTO tam ve tutarlı bir kopya üretir.
const BACKUP_KEEP_DAYS = 14;

export function dailyMaintenance() {
  const iso = (days) => new Date(Date.now() - days * 86_400_000).toISOString();
  db.prepare('DELETE FROM queue_cache WHERE last_seen_ts < ?').run(iso(30));
  db.prepare('DELETE FROM conflicts  WHERE ts < ?').run(iso(180));
  db.prepare('DELETE FROM claims     WHERE closed_ts < ?').run(iso(365));

  const dir = join(dirname(dbPath), 'backups');
  mkdirSync(dir, { recursive: true });
  const today = new Date().toISOString().slice(0, 10);
  const target = join(dir, `takip-${today}.db`);
  if (!existsSync(target)) {
    db.exec(`VACUUM INTO '${target.replaceAll("'", "''")}'`);
  }
  const cutoff = new Date(Date.now() - BACKUP_KEEP_DAYS * 86_400_000).toISOString().slice(0, 10);
  for (const f of readdirSync(dir)) {
    const m = f.match(/^takip-(\d{4}-\d{2}-\d{2})\.db$/);
    if (m && m[1] < cutoff) unlinkSync(join(dir, f));
  }
  return target;
}

const stHistory = db.prepare(`
  SELECT talep_id, plate, brand, model, operator, device_id, opened_ts, closed_ts, close_reason, had_conflict
  FROM claims WHERE closed_ts >= ? ORDER BY closed_ts DESC
`);
const stConflictHistory = db.prepare('SELECT ts, talep_id, plate, operators_json FROM conflicts WHERE ts >= ? ORDER BY ts DESC');

export function history(sinceIso) {
  return {
    claims: stHistory.all(sinceIso).map((r) => ({
      talepId: r.talep_id, plate: r.plate, brand: r.brand, model: r.model, operator: r.operator,
      deviceId: r.device_id, openedTs: r.opened_ts, closedTs: r.closed_ts,
      reason: r.close_reason, hadConflict: !!r.had_conflict,
    })),
    conflicts: stConflictHistory.all(sinceIso).map((r) => ({
      ts: r.ts, talepId: r.talep_id, plate: r.plate, operators: JSON.parse(r.operators_json),
    })),
  };
}
