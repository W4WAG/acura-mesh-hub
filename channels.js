/*
 * ACURA Emergency Channels (Dec 21 2026)
 * Reads two public MeshCore hashtag channels from the packets observers send to the hub:
 *   #imok     - Safe & Well check-ins:   "OK Galloway, family of 4"
 *   #powerout - power outage reports:    "OUT Absecon"  /  "BACK Absecon" when power returns
 *   #mailbox  - Chris's mailbox bot. Only COUNTS how it is used (mail sent, inbox checks, help).
 *               The words of any mailbox message are never kept or shown.
 * The hub only listens (it never transmits). GET /ch returns the Safe & Well list and the
 * outage count by town for acuramesh.org. Hashtag channel keys come from the channel name,
 * so anyone who joins the channel in the MeshCore app can post to it.
 */
'use strict';
const crypto = require('crypto');

const CHANNELS = ['#imok', '#powerout', '#mailbox'];
const keys = CHANNELS.map((name) => {
  const secret = crypto.createHash('sha256').update(name, 'utf8').digest().slice(0, 16);
  return { name, secret, hash: crypto.createHash('sha256').update(secret).digest()[0] };
});

const SAFE_DAYS = 7;          // Safe & Well check-ins stay up this long
const OUT_HOURS = 12;         // an outage report counts this long unless "BACK" comes first

/* South Jersey towns: [name, lat, lon, ...other names people may type] */
const TOWNS = [
  ['Absecon', 39.4284, -74.4957], ['Atlantic City', 39.3643, -74.4229, 'AC', 'Chelsea', 'Chelsea Heights'],
  ['Brigantine', 39.4101, -74.3646], ['Buena', 39.5137, -74.9246], ['Buena Vista', 39.5180, -74.8890],
  ['Corbin City', 39.3015, -74.7499], ['Egg Harbor City', 39.5287, -74.6479],
  ['Egg Harbor Township', 39.3790, -74.6060, 'EHT', 'Egg Harbor Twp', 'Cardiff', 'Scullville', 'West Atlantic City', 'Bargaintown'],
  ['Estell Manor', 39.4120, -74.7424], ['Folsom', 39.6020, -74.8430],
  ['Galloway', 39.4818, -74.5300, 'Galloway Township', 'Galloway Twp', 'Smithville', 'Pomona', 'Oceanville', 'Germania', 'Cologne', 'South Egg Harbor', 'Conovertown'],
  ['Hamilton Township', 39.4523, -74.7277, 'Mays Landing', 'Hamilton Twp', 'Mizpah'],
  ['Hammonton', 39.6365, -74.8024], ['Linwood', 39.3398, -74.5752], ['Longport', 39.3120, -74.5293],
  ['Margate', 39.3279, -74.5035, 'Margate City'], ['Mullica Township', 39.5880, -74.6800, 'Mullica', 'Elwood', 'Sweetwater'],
  ['Northfield', 39.3704, -74.5502], ['Pleasantville', 39.3898, -74.5241], ['Port Republic', 39.5207, -74.4857],
  ['Somers Point', 39.3176, -74.5946], ['Ventnor', 39.3404, -74.4774, 'Ventnor City'], ['Weymouth', 39.3200, -74.8200, 'Dorothy'],
  ['Avalon', 39.1012, -74.7177], ['Cape May', 38.9351, -74.9060],
  ['Middle Township', 39.0826, -74.8238, 'Cape May Court House', 'Court House', 'Rio Grande', 'Whitesboro', 'Burleigh'],
  ['Dennis Township', 39.1915, -74.8238, 'Dennis Twp', 'Dennisville', 'Belleplain', 'Ocean View', 'South Seaville'],
  ['Lower Township', 38.9800, -74.9100, 'Lower Twp', 'Villas', 'North Cape May', 'Erma'],
  ['North Wildwood', 39.0001, -74.7993], ['Ocean City', 39.2776, -74.5746, 'OC'], ['Sea Isle City', 39.1534, -74.6929, 'Sea Isle'],
  ['Stone Harbor', 39.0476, -74.7607], ['Upper Township', 39.2050, -74.7200, 'Upper Twp', 'Marmora', 'Seaville', 'Petersburg', 'Tuckahoe', 'Strathmere', 'Beesleys Point'],
  ['Wildwood', 38.9918, -74.8149], ['Wildwood Crest', 38.9748, -74.8338], ['Woodbine', 39.2418, -74.8152],
  ['Vineland', 39.4864, -75.0260], ['Millville', 39.4021, -75.0393], ['Bridgeton', 39.4273, -75.2341],
  ['Little Egg Harbor', 39.5960, -74.3380, 'Tuckerton', 'Mystic Island'],
];
const NAMES = [];
for (const t of TOWNS) for (const n of [t[0], ...t.slice(3)]) NAMES.push([n.toLowerCase(), t]);
NAMES.sort((a, b) => b[0].length - a[0].length); // longest first: "Egg Harbor City" before "Egg Harbor"

function findTown(text) {
  const s = ' ' + String(text).toLowerCase().replace(/[^a-z0-9 ]+/g, ' ').replace(/\s+/g, ' ') + ' ';
  for (const [n, t] of NAMES) if (s.indexOf(' ' + n + ' ') >= 0) return t;
  return null;
}

function clean(s, max) {
  return String(s || '').replace(/https?:\/\/\S+/gi, '').replace(/[\u0000-\u001f<>]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
}

const seen = new Map();   // packet hash -> time
const safe = new Map();   // sender -> {name, town, text, t}
const outs = new Map();   // sender|town -> {name, town, t, back}
const recent = [];        // last 40 messages on either channel
const stats = { packets: 0, decoded: 0, since: Math.floor(Date.now() / 1000) };

function decrypt(payload) {
  if (!payload || payload.length < 3 + 16) return null;
  for (const k of keys) {
    if (k.hash !== payload[0]) continue;
    const mac = payload.slice(1, 3), ct = payload.slice(3);
    if (ct.length % 16 !== 0) continue;
    const want = crypto.createHmac('sha256', Buffer.concat([k.secret, Buffer.alloc(16)])).update(ct).digest().slice(0, 2);
    if (!want.equals(mac)) continue;
    const d = crypto.createDecipheriv('aes-128-ecb', k.secret, null);
    d.setAutoPadding(false);
    const pt = Buffer.concat([d.update(ct), d.final()]);
    let end = pt.indexOf(0, 5); if (end < 0) end = pt.length;
    const text = pt.slice(5, end).toString('utf8');
    const c = text.indexOf(': ');
    return { ch: k.name, sender: c > 0 ? text.slice(0, c) : 'Unknown', text: c > 0 ? text.slice(c + 2) : text };
  }
  return null;
}

function onPacket(type, payload, hash) {
  if (type !== 5) return; // GroupText
  stats.packets++;
  const now = Math.floor(Date.now() / 1000);
  if (seen.has(hash)) return;
  const m = decrypt(payload);
  if (!m) return;
  seen.set(hash, now);
  stats.decoded++;
  if (m.ch === '#mailbox') { mailbox(m, now); return; } // counts only, never the message
  const name = clean(m.sender, 40) || 'Unknown';
  const text = clean(m.text, 120);
  const town = findTown(text);
  recent.push({ t: now, ch: m.ch, from: name, text });
  if (recent.length > 40) recent.shift();

  if (m.ch === '#imok') {
    if (/^\s*(remove|delete|clear)\b/i.test(text)) { safe.delete(name.toLowerCase()); return; }
    safe.set(name.toLowerCase(), { name, town: town ? town[0] : '', text, t: now });
  } else if (m.ch === '#powerout') {
    const back = /\b(back|restored|returned)\b/i.test(text) || /^\s*(on|up)\b/i.test(text);
    const tn = town ? town[0] : '';
    outs.set(name.toLowerCase() + '|' + tn, { name, town: tn, t: now, back });
  }
}

/* #mailbox: per-day counts (Eastern time). Nothing anyone wrote is stored. */
const mail = { days: {}, last: 0, botLast: 0 };
function dayKey(t) { return new Date(t * 1000).toLocaleDateString('en-CA', { timeZone: 'America/New_York' }); }
function mailbox(m, now) {
  const tx = String(m.text || '').trim();
  const k = dayKey(now);
  const d = mail.days[k] || (mail.days[k] = { sent: 0, checks: 0, help: 0, other: 0, users: [] });
  let kind = 'other';
  if (/^(send\s*)?@\S+/i.test(tx)) kind = 'sent';
  else if (/^(inbox|check|mail|read)\b/i.test(tx)) kind = 'checks';
  else if (/^(menu|help|\?)/i.test(tx)) kind = 'help';
  if (kind === 'other' && /bot|mailbox|postmaster/i.test(m.sender || '')) { mail.botLast = now; return; }
  d[kind]++;
  const who = crypto.createHash('sha256').update(String(m.sender || '').toLowerCase()).digest('hex').slice(0, 10);
  if (!d.users.includes(who)) d.users.push(who);
  mail.last = now;
  const keep = Object.keys(mail.days).sort();
  while (keep.length > 14) delete mail.days[keep.shift()];
}
function mailSummary() {
  const out = {};
  for (const [k, d] of Object.entries(mail.days)) out[k] = { sent: d.sent, checks: d.checks, help: d.help, other: d.other, users: d.users.length };
  return { days: out, last: mail.last, botLast: mail.botLast };
}

function prune() {
  const now = Math.floor(Date.now() / 1000);
  for (const [h, t] of seen) if (now - t > 7200) seen.delete(h);
  for (const [k, v] of safe) if (now - v.t > SAFE_DAYS * 86400) safe.delete(k);
  for (const [k, v] of outs) if (now - v.t > OUT_HOURS * 3600) outs.delete(k);
}
setInterval(prune, 10 * 60 * 1000).unref();

function summary() {
  prune();
  const by = {};
  let unknown = 0;
  for (const v of outs.values()) {
    if (v.back) continue;
    if (!v.town) { unknown++; continue; }
    const t = TOWNS.find((x) => x[0] === v.town);
    const b = by[v.town] || (by[v.town] = { town: v.town, lat: t[1], lon: t[2], out: 0, last: 0 });
    b.out++; if (v.t > b.last) b.last = v.t;
  }
  const restored = [...outs.values()].filter((v) => v.back && v.town).map((v) => ({ town: v.town, t: v.t }));
  return {
    now: Math.floor(Date.now() / 1000),
    channels: CHANNELS,
    safeDays: SAFE_DAYS,
    outHours: OUT_HOURS,
    safe: [...safe.values()].sort((a, b) => b.t - a.t),
    outages: Object.values(by).sort((a, b) => b.out - a.out),
    unknownTown: unknown,
    restored,
    recent: recent.slice().reverse(),
    towns: TOWNS.map((t) => t[0]),
    mailbox: mailSummary(),
    stats,
  };
}

module.exports = { onPacket, summary, findTown, decrypt, _keys: keys };
