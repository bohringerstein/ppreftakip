// Bellek içi aktif claim deposu + durum makinesi + TTL süpürücü.
// Kalıcılık yok: sunucu yeniden başlarsa eklentiler heartbeat'te 'reopen' alır ve
// claim'lerini ≤20 sn içinde yeniden açar (kendi kendini onaran tasarım).
import {
  saveClosedClaim, saveConflict, lookupQueueCache, upgradeCloseReason,
  reconcileSubmitted, demoteFalseSubmitted, hasRecentConflict,
} from './db.js';

const claims = new Map();        // claimKey -> claim
const byTalep = new Map();       // talepId  -> Set<claimKey>

// Kuyruk anlık görüntüsü (panelin "sahipsiz bekleyenler" listesi için).
let queueRows = [];
let queueUpdatedAt = null;

let cfg = { heartbeatTtlSec: 180, staleAfterMin: 30 };
let onChange = () => {};

export function init(config, changeCallback) {
  cfg = { ...cfg, ...config };
  onChange = changeCallback;
  setInterval(sweep, 30_000).unref();
}

function now() { return new Date().toISOString(); }

// Gelen alanları güvenli string/null'a indirger: nesne/boolean gibi beklenmeyen tipler
// hem DB yazımında (node:sqlite TypeError) hem panelde sorun çıkarmasın.
function s(v, max = 200) {
  if (typeof v === 'string') return v.slice(0, max) || null;
  if (typeof v === 'number') return String(v).slice(0, max);
  return null;
}

// Aynı talepte AKTİF olan, farklı cihazdaki claim'ler (= çakışan operatörler).
function othersOn(talepId, deviceId) {
  const keys = byTalep.get(talepId);
  if (!keys) return [];
  const out = [];
  for (const k of keys) {
    const c = claims.get(k);
    if (c && c.deviceId !== deviceId) out.push(c);
  }
  return out;
}

function conflictInfo(talepId, deviceId) {
  const others = othersOn(talepId, deviceId);
  if (!others.length) return null;
  // Aynı operatörün birden çok sekmesi tek kayda iner.
  const seen = new Map();
  for (const c of others) {
    const prev = seen.get(c.deviceId);
    if (!prev || c.openedTs < prev.sinceTs) seen.set(c.deviceId, { name: c.operator, sinceTs: c.openedTs });
  }
  const operators = [...seen.values()].sort((a, b) => a.sinceTs.localeCompare(b.sinceTs));
  return { operators, firstOpener: operators[0].name };
}

export function open(p) {
  const ts = now();
  // Plaka eklentiden gelmediyse kuyruk hafızasından doldur.
  let plate = s(p.plate, 20);
  let extra = {};
  if (!plate) {
    const cached = lookupQueueCache(p.talepId);
    if (cached) { plate = cached.plate; extra = cached; }
  }
  // Sunucu restart'ında eklenti aynı claim'i yeniden açar; sayfanın gerçek açılış
  // zamanı (openedAt) makul aralıktaysa onu kullan — süre rozetleri ve firstOpener
  // sırası restart'ta sıfırlanmasın.
  let openedTs = ts;
  const openedAtMs = typeof p.openedAt === 'string' ? Date.parse(p.openedAt) : NaN;
  if (Number.isFinite(openedAtMs) && openedAtMs <= Date.now() && openedAtMs > Date.now() - 24 * 3600_000) {
    openedTs = new Date(openedAtMs).toISOString();
  }
  const claim = {
    claimKey: p.claimKey,
    talepId: String(p.talepId),
    plate,
    chassis: s(p.chassis, 40),
    brand: s(p.brand, 64) ?? extra.brand ?? null,
    model: s(p.model, 64) ?? extra.model ?? null,
    fileNumber: s(p.fileNumber, 64) ?? extra.fileNumber ?? null,
    customer: s(p.customer, 120) ?? extra.customer ?? null,
    operator: s(p.operatorName, 64),
    deviceId: s(p.deviceId, 64),
    plateSource: p.plateSource ?? (p.plate ? 'queue' : extra.plate ? 'server_cache' : 'fallback'),
    openedTs,
    lastSeenTs: ts,
    visible: true,
    hadConflict: false,
  };
  claims.set(claim.claimKey, claim);
  if (!byTalep.has(claim.talepId)) byTalep.set(claim.talepId, new Set());
  byTalep.get(claim.talepId).add(claim.claimKey);

  const conflict = conflictInfo(claim.talepId, claim.deviceId);
  if (conflict) {
    claim.hadConflict = true;
    const parties = othersOn(claim.talepId, claim.deviceId);
    for (const c of parties) c.hadConflict = true;
    // Aynı olayı tekrar yazma: sayfa yenileme / restart sonrası toplu reopen aynı
    // çakışmayı dakikada birkaç kez kaydedip günlük rapordaki sayacı şişiriyordu.
    if (!hasRecentConflict(claim.talepId)) {
      saveConflict({
        ts, talepId: claim.talepId, plate: claim.plate,
        operators: [
          { name: claim.operator, deviceId: claim.deviceId, sinceTs: ts },
          ...parties.map((c) => ({ name: c.operator, deviceId: c.deviceId, sinceTs: c.openedTs })),
        ],
      });
    }
  }
  onChange();
  return { ok: true, resolvedPlate: claim.plate, conflict };
}

export function heartbeat(claimKey, visible) {
  const c = claims.get(claimKey);
  if (!c) return { ok: false, reopen: true };
  c.lastSeenTs = now();
  if (typeof visible === 'boolean' && c.visible !== visible) { c.visible = visible; onChange(); }
  return { ok: true, conflict: conflictInfo(c.talepId, c.deviceId) };
}

export function close(claimKey, reason) {
  const c = claims.get(claimKey);
  if (!c) {
    // Claim zaten kapanmış: yarışta geç kalan ama daha anlamlı sebep
    // (örn. pagehide'dan sonra gelen 'submitted') kayıtlı satırı güncellesin.
    if (upgradeCloseReason(claimKey, reason || 'tab_closed')) onChange();
    return { ok: true }; // idempotent
  }
  claims.delete(claimKey);
  const set = byTalep.get(c.talepId);
  if (set) { set.delete(claimKey); if (!set.size) byTalep.delete(c.talepId); }
  saveClosedClaim({ ...c, closedTs: now(), closeReason: reason || 'tab_closed' });
  onChange();
  return { ok: true };
}

// TTL süpürücü: heartbeat'i kesilen claim'ler (çökme, uyku, ağ kopması) düşürülür.
// try/catch zorunlu: setInterval içindeki yakalanmayan istisna (örn. bozuk bir claim
// alanının DB yazımında patlaması) tüm süreci öldürür.
function sweep() {
  try {
    const cutoff = Date.now() - cfg.heartbeatTtlSec * 1000;
    for (const [key, c] of claims) {
      if (new Date(c.lastSeenTs).getTime() < cutoff) close(key, 'expired');
    }
  } catch (e) {
    console.error('[plaka-takip] sweep hatası:', e?.message ?? e);
  }
}

export function setQueueSnapshot(rows, partial = false) {
  const prevSize = queueRows.length;
  queueRows = rows;
  queueUpdatedAt = now();
  // Kısmi/şüpheli snapshot'ta uzlaştırma atlanır — eksik sayfa, kuyruktaki talepleri
  // "kayboldu" gösterip toplu yanlış 'gönderildi' üretir. Şüphe: eklenti partial
  // bildirdi YA DA kuyruk önceki görüntüye göre bir anda yarıdan fazla küçüldü.
  const suspicious = partial || (prevSize >= 10 && rows.length < prevSize / 2);
  if (!suspicious) {
    // Kuyrukta görünmeyen talepler cevaplanmıştır: 'kapatıldı' kalan son kayıtları
    // 'gönderildi'ye yükselt; hâlâ kuyrukta duran 'submitted' kayıtlarını geri indir.
    // Hâlâ aktif claim'i olan talebe dokunma — sebebi kendi kapanışında belli olur.
    const ids = new Set(rows.map((r) => String(r.talepId)));
    const active = new Set(byTalep.keys());
    reconcileSubmitted(ids, active);
    demoteFalseSubmitted(ids, active);
  }
  onChange();
}

export function getState(recentClosed) {
  const staleCutoff = Date.now() - cfg.staleAfterMin * 60_000;
  // Aynı operatör + aynı talep birden çok sekmede -> tek satır, tabCount artar.
  const merged = new Map(); // deviceId|talepId -> satır
  for (const c of claims.values()) {
    const k = `${c.deviceId}|${c.talepId}`;
    const row = merged.get(k);
    if (row) {
      row.tabCount += 1;
      if (c.openedTs < row.openedTs) row.openedTs = c.openedTs;
      if (c.lastSeenTs > row.lastSeenTs) row.lastSeenTs = c.lastSeenTs;
      row.visible = row.visible || c.visible;
    } else {
      merged.set(k, {
        talepId: c.talepId, plate: c.plate, chassis: c.chassis, brand: c.brand, model: c.model,
        fileNumber: c.fileNumber, operator: c.operator, deviceId: c.deviceId,
        openedTs: c.openedTs, lastSeenTs: c.lastSeenTs, visible: c.visible, tabCount: 1,
      });
    }
  }
  const activeClaims = [...merged.values()].map((row) => ({
    ...row,
    isStale: new Date(row.openedTs).getTime() < staleCutoff,
    conflictWith: (conflictInfo(row.talepId, row.deviceId)?.operators ?? []).map((o) => o.name),
  })).sort((a, b) => a.openedTs.localeCompare(b.openedTs));

  const claimedTaleps = new Set(activeClaims.map((r) => r.talepId));
  const pendingUnclaimed = queueRows.filter((r) => !claimedTaleps.has(String(r.talepId)));

  return {
    now: now(),
    activeClaims,
    pendingUnclaimed,
    queueUpdatedAt,
    recent: recentClosed,
  };
}
