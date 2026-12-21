/*
 * ACURA Repeater Reports (Dec 21 2026)
 * Feeds the acuramesh.org Report Cards, Advert Freshness strip, Packet Replay, Distance Records
 * and Forecast Scorecard.  GET /reports
 *   repeaters: per repeater ID (first 4 hex of its key): name, packets relayed in 24 h, last time
 *              it was heard in a path, last advert heard (time, flood or nearby), who it linked with
 *   recent:    the newest unique packets with the full list of repeater IDs they passed through
 *   records:   per day (Eastern time): most hops, longest single repeater-to-repeater hop,
 *              farthest repeater from the Atlantic City observer
 * Coordinates for repeaters come from coords.json (public MeshCore map positions, rounded) and
 * from adverts heard on the air. Distances are straight-line miles between those positions.
 */
'use strict';

let coords = {};
try { coords = require('./coords.json'); } catch (e) { coords = {}; }

const OBS = { lat: 39.3517, lon: -74.4577 }; // AC-RPT2-Observer1 area, Atlantic City

const seen = new Map();     // hash -> t
const recent = [];          // newest last: {t, ty, rt, p:[ids]}
const relay = new Map();    // 'YYYYMMDDHH' -> {id: count}
const lastPath = {};        // id -> t
const adverts = {};         // id -> {t, flood, name, lat, lon}
const days = {};            // 'YYYY-MM-DD' -> records
const heard = new Map();     // Welcome wall: pubkey prefix -> {n: name, r: role, f: first heard, l: last heard}. Never a location.
const advGeo = {};          // id -> [lat, lon] from adverts

function hourKey(t) { return new Date(t * 1000).toISOString().slice(0, 13); }
function dayKey(t) { return new Date(t * 1000).toLocaleDateString('en-CA', { timeZone: 'America/New_York' }); }
function where(id) { return advGeo[id] || coords[id] || null; }
function miles(a, b) {
  const r = Math.PI / 180, x = Math.sin((b[0] - a[0]) * r / 2), y = Math.sin((b[1] - a[1]) * r / 2);
  const q = x * x + Math.cos(a[0] * r) * Math.cos(b[0] * r) * y * y;
  return 7917.6 * Math.asin(Math.min(1, Math.sqrt(q)));
}

function onPacket(d, hash, now) {
  if (!d) return;
  const path = (d.path || []).map((p) => String(p).toLowerCase().slice(0, 4)).filter(Boolean);

  if (d.advert && d.advert.pk && (d.advert.role === 2 || d.advert.role === 3)) {
    const id = d.advert.pk.slice(0, 4).toLowerCase();
    const a = adverts[id] || {};
    a.t = now; a.flood = d.route === 'Flood' || d.route === 'TransportFlood';
    if (d.advert.name) a.name = String(d.advert.name).slice(0, 40);
    if (d.advert.lat !== null && !(d.advert.lat === 0 && d.advert.lon === 0)) advGeo[id] = [d.advert.lat, d.advert.lon];
    adverts[id] = a;
  }

  if (d.advert && d.advert.pk && d.advert.name) {
    const k = String(d.advert.pk).slice(0, 12).toLowerCase();
    const h = heard.get(k) || { f: now };
    h.n = String(d.advert.name).replace(/[\u0000-\u001f]/g, '').slice(0, 32);
    h.r = d.advert.role || 0;
    h.l = now;
    heard.set(k, h);
    if (heard.size > 3000) heard.delete(heard.keys().next().value);
  }

  if (seen.has(hash)) return;
  seen.set(hash, now);
  recent.push({ t: now, ty: d.type, rt: d.route, p: path });
  if (recent.length > 400) recent.splice(0, recent.length - 400);

  const hk = hourKey(now);
  const row = relay.get(hk) || {};
  for (const id of new Set(path)) { row[id] = (row[id] || 0) + 1; lastPath[id] = now; }
  relay.set(hk, row);

  // daily records
  const dk = dayKey(now);
  const rec = days[dk] || (days[dk] = { hops: null, hop: null, far: null });
  if (path.length && (!rec.hops || path.length > rec.hops.n)) rec.hops = { n: path.length, p: path.slice(0, 64), t: now, ty: d.type };
  for (let i = 1; i < path.length; i++) {
    const A = where(path[i - 1]), B = where(path[i]);
    if (!A || !B || path[i - 1] === path[i]) continue;
    const mi = miles(A, B);
    if (mi > 150) continue; // a 2-byte ID that matches the wrong far-away repeater
    if (!rec.hop || mi > rec.hop.mi) rec.hop = { a: path[i - 1], b: path[i], mi: Math.round(mi * 10) / 10, t: now };
  }
  for (const id of path) {
    const A = where(id);
    if (!A) continue;
    const mi = miles(A, [OBS.lat, OBS.lon]);
    if (mi > 250) continue;
    if (!rec.far || mi > rec.far.mi) rec.far = { id, mi: Math.round(mi * 10) / 10, t: now };
  }
}

function prune() {
  const now = Math.floor(Date.now() / 1000);
  for (const [h, t] of seen) if (now - t > 7200) seen.delete(h);
  const cut = hourKey(now - 25 * 3600);
  for (const k of relay.keys()) if (k < cut) relay.delete(k);
  const keep = Object.keys(days).sort().slice(-14);
  for (const k of Object.keys(days)) if (!keep.includes(k)) delete days[k];
}
setInterval(prune, 10 * 60 * 1000).unref();

function summary(names, links) {
  prune();
  const now = Math.floor(Date.now() / 1000);
  const nm = (id) => (names && names[id]) || '#' + id.toUpperCase();
  const tot = {};
  for (const row of relay.values()) for (const id in row) tot[id] = (tot[id] || 0) + row[id];
  const ids = new Set([...Object.keys(tot), ...Object.keys(adverts)]);
  const linkBy = {};
  for (const L of links || []) {
    const a = String(L[3] || '').slice(0, 4), b = String(L[4] || '').slice(0, 4);
    if (!a || !b) continue;
    (linkBy[a] = linkBy[a] || []).push([nm(b), L[2], b]);
    (linkBy[b] = linkBy[b] || []).push([nm(a), L[2], a]);
  }
  const reps = {};
  for (const id of ids) {
    const g = where(id);
    reps[id] = {
      name: nm(id),
      relayed24: tot[id] || 0,
      lastPath: lastPath[id] || 0,
      advert: adverts[id] || null,
      links: (linkBy[id] || []).sort((x, y) => y[1] - x[1]).slice(0, 12),
      geo: g ? [Math.round(g[0] * 100) / 100, Math.round(g[1] * 100) / 100] : null,
    };
  }
  const dec = (r) => r && {
    hops: r.hops && { n: r.hops.n, t: r.hops.t, path: r.hops.p.map(nm) },
    hop: r.hop && { a: nm(r.hop.a), b: nm(r.hop.b), mi: r.hop.mi, t: r.hop.t },
    far: r.far && { name: nm(r.far.id), mi: r.far.mi, t: r.far.t },
  };
  const rec = {};
  for (const k of Object.keys(days)) rec[k] = dec(days[k]);
  return {
    now,
    since: startedAt,
    repeaters: reps,
    recent: recent.slice(-150).reverse().map((r) => ({ t: r.t, ty: r.ty, rt: r.rt, ids: r.p, names: r.p.map(nm) })),
    records: rec,
    observer: OBS,
    heard: [...heard.entries()].map(([k, h]) => [k, h.n, h.r, h.f, h.l]),
  };
}
const startedAt = Math.floor(Date.now() / 1000);

module.exports = { onPacket, summary, _miles: miles };
