// Bellek içi aktif claim deposu + durum makinesi + TTL süpürücü.
// Kalıcılık yok: sunucu yeniden başlarsa eklentiler heartbeat'te 'reopen' alır ve
// claim'lerini ≤20 sn içinde yeniden açar (kendi kendini onaran tasarım).
import { saveClosedClaim, saveConflict, lookupQueueCache, upgradeCloseReason, markSubmittedIfVanished } from './db.js';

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
  let plate = p.plate || null;
  let extra = {};
  if (!plate) {
    const cached = lookupQueueCache(p.talepId);
    if (cached) { plate = cached.plate; extra = cached; }
  }
  const claim = {
    claimKey: p.claimKey,
    talepId: String(p.talepId),
    plate,
    chassis: p.chassis ?? null,
    brand: p.brand ?? extra.brand ?? null,
    model: p.model ?? extra.model ?? null,
    fileNumber: p.fileNumber ?? extra.fileNumber ?? null,
    customer: p.customer ?? extra.customer ?? null,
    operator: p.operatorName,
    deviceId: p.deviceId,
    plateSource: p.plateSource ?? (p.plate ? 'queue' : extra.plate ? 'server_cache' : 'fallback'),
    openedTs: ts,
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
    saveConflict({
      ts, talepId: claim.talepId, plate: claim.plate,
      operators: [
        { name: claim.operator, deviceId: claim.deviceId, sinceTs: ts },
        ...parties.map((c) => ({ name: c.operator, deviceId: c.deviceId, sinceTs: c.openedTs })),
      ],
    });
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
function sweep() {
  const cutoff = Date.now() - cfg.heartbeatTtlSec * 1000;
  for (const [key, c] of claims) {
    if (new Date(c.lastSeenTs).getTime() < cutoff) close(key, 'expired');
  }
}

export function setQueueSnapshot(rows) {
  // Önceki görüntüde olup yenisinde olmayan talep portalda cevaplanmıştır:
  // az önce yanlışlıkla 'kapatıldı' kaydedilen claim'i 'gönderildi'ye yükselt.
  // Hâlâ aktif claim'i olan talebe dokunma — onun sebebi kendi kapanışında belli olur.
  const nowIds = new Set(rows.map((r) => String(r.talepId)));
  const vanished = queueRows
    .map((r) => String(r.talepId))
    .filter((id) => !nowIds.has(id) && !byTalep.has(id));
  queueRows = rows;
  queueUpdatedAt = now();
  if (vanished.length) markSubmittedIfVanished(vanished);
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
