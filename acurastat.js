/*
 * ACURA Stat Reader (Dec 20 2026)
 * Reads the club's #acurastat MeshCore channel from the packets observers send to the hub,
 * and keeps the latest repeater readings that ACURA-Bot posts there (battery now; noise floor
 * and others when the bot reports them). Hashtag channels use a key made from the channel name,
 * so no password is needed. The hub only listens; it never transmits.
 *
 *   GET /stat   latest readings per repeater + the last ACURA-Bot messages
 *
 * Environment (optional): STAT_CHANNELS  comma list, default "#acurastat"
 *                         STAT_BOT       sender name starts with this, default "ACURA-Bot"
 */
'use strict';
const crypto = require('crypto');

const CHANNELS = (process.env.STAT_CHANNELS || '#acurastat').split(',').map((s) => s.trim()).filter(Boolean);
const BOT = (process.env.STAT_BOT || 'ACURA-Bot').toLowerCase();

const keys = CHANNELS.map((name) => {
  const secret = crypto.createHash('sha256').update(name, 'utf8').digest().slice(0, 16);
  const hash = crypto.createHash('sha256').update(secret).digest()[0];
  return { name, secret, hash };
});

const seen = new Map();      // packet hash -> time (each message is heard many times)
const msgs = [];             // last bot / channel messages
const rep = {};              // repeater name -> readings
const stats = { chanPackets: 0, decoded: 0, badMac: 0, since: Math.floor(Date.now() / 1000) };

function decryptGroupText(payload) {
  if (!payload || payload.length < 3 + 16) return null;
  const k = keys.find((x) => x.hash === payload[0]);
  if (!k) return null;
  stats.chanPackets++;
  const mac = payload.slice(1, 3);
  const ct = payload.slice(3);
  if (ct.length % 16 !== 0) return null;
  const hk = Buffer.concat([k.secret, Buffer.alloc(16)]);
  const want = crypto.createHmac('sha256', hk).update(ct).digest().slice(0, 2);
  if (!want.equals(mac)) { stats.badMac++; return null; }
  const d = crypto.createDecipheriv('aes-128-ecb', k.secret, null);
  d.setAutoPadding(false);
  const pt = Buffer.concat([d.update(ct), d.final()]);
  const ts = pt.readUInt32LE(0);
  let end = pt.indexOf(0, 5); if (end < 0) end = pt.length;
  const text = pt.slice(5, end).toString('utf8');
  const c = text.indexOf(': ');
  return { channel: k.name, ts, sender: c > 0 ? text.slice(0, c) : '', text: c > 0 ? text.slice(c + 2) : text };
}

/* Pull readings out of a bot message. Unknown formats are still kept in msgs[] so we can add them later. */
function parseReadings(text, t) {
  let n = 0;
  // Battery: NAME:4.17V(97% OK)  or  NAME:~4.09V(87% OK)
  for (const m of text.matchAll(/([A-Za-z0-9][A-Za-z0-9 _\-\/.]{0,40}?)\s*:\s*(~?)\s*(\d+(?:\.\d+)?)\s*V\s*\(\s*(\d{1,3})\s*%\s*([A-Za-z]*)\s*\)/g)) {
    const name = m[1].trim().replace(/^(ACURA\s+Batt|Batt)\s*/i, '').trim();
    if (!name) continue;
    const r = rep[name] || (rep[name] = {});
    r.batt = { v: parseFloat(m[3]), pct: parseInt(m[4], 10), status: m[5] || '', est: m[2] === '~', t };
    n++;
  }
  // Noise floor: NAME:-104dBm  or  NAME: NF -104
  for (const m of text.matchAll(/([A-Za-z0-9][A-Za-z0-9 _\-\/.]{0,40}?)\s*:\s*(?:NF\s*)?(-\d{2,3}(?:\.\d+)?)\s*dBm?/gi)) {
    const name = m[1].trim().replace(/^(ACURA\s+(Noise|NF)|Noise|NF)\s*/i, '').trim();
    if (!name) continue;
    const r = rep[name] || (rep[name] = {});
    r.noise = { dbm: parseFloat(m[2]), t };
    n++;
  }
  return n;
}

/* Called by server.js for every packet an observer sends. */
function onPacket(type, payload, hash, origin) {
  if (type !== 5) return; // GroupText only
  const now = Math.floor(Date.now() / 1000);
  if (hash && seen.has(hash)) return;
  let m;
  try { m = decryptGroupText(payload); } catch (e) { return; }
  if (!m) return;
  if (hash) seen.set(hash, now);
  stats.decoded++;
  const fromBot = m.sender.toLowerCase().indexOf(BOT) === 0;
  const found = fromBot ? parseReadings(m.text, now) : 0;
  msgs.push({ t: now, sent: m.ts, ch: m.channel, from: m.sender.slice(0, 50), bot: fromBot, text: m.text.slice(0, 400), readings: found, obs: origin });
  if (msgs.length > 60) msgs.splice(0, msgs.length - 60);
  if (seen.size > 2000) { for (const [k, v] of seen) { if (now - v > 3600) seen.delete(k); } }
}

function summary() {
  return { now: Math.floor(Date.now() / 1000), channels: CHANNELS, stats, repeaters: rep, messages: msgs.slice().reverse() };
}

module.exports = { onPacket, summary, decryptGroupText, parseReadings, _keys: keys };
