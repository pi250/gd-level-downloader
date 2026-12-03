// GD Level Downloader - local server (Node 18+, no dependencies)
// Usage: node server.js  ->  http://localhost:3000
//
// Env (all optional):
//   PORT=3000          listening port
//   TRUST_PROXY=1      number of reverse proxies in front of this server (nginx, Caddy...). Needed to see the
//                      real client IP through X-Forwarded-For. Leave at 0 when exposed directly (header is spoofable).
//   TRUST_CF=1         trust the CF-Connecting-IP header (only if you are really behind Cloudflare)
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const net = require('net');
const crypto = require('crypto');

const GD = 'https://www.boomlings.com/database/';
const SECRET = 'Wmfd2893gb7';
const PORT = process.env.PORT || 3000;
const PAGE_SIZE = 10;
const MAX_PAGE = 1000000;
const MAX_ID = 2147483647;

const TRUST_PROXY = Math.max(0, parseInt(process.env.TRUST_PROXY, 10) || 0);
const TRUST_CF = process.env.TRUST_CF === '1';

/* ------------------------------------------------------------------ *
 *  Config: cache TTLs, credit costs, per-IP bucket, upstream queue
 * ------------------------------------------------------------------ */
const DAY = 864e5;
const TTL = { search: DAY, users: DAY, user: DAY, download: DAY, preview: DAY, song: DAY, negative: 30e3 };
const COST = { search: 1, users: 1, user: 0, download: 2, preview: 2, song: 0, songdl: 2 };   // downloads 2, everything else 1 (profile = its level search)
const BUCKET = { max: 20, refillMs: 20e3 };                  // 20 credits, +1 every 20 s
const UP = { concurrent: 4, gapMs: 120, maxQueue: 80, maxWaitMs: 25e3, timeoutMs: 20e3 };
const CACHE_LIMITS = { entries: 3000, bytes: 96 * 1024 * 1024 };

class HttpError extends Error {
  constructor(status, message, extra) { super(message); this.status = status; if (extra) Object.assign(this, extra); }
}

/* ------------------------------------------------------------------ *
 *  In-memory cache (TTL + size-bounded, oldest-first eviction) and in-flight dedup
 * ------------------------------------------------------------------ */
function msToMadridMidnight() {
  const p = new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/Madrid', hourCycle: 'h23', hour: '2-digit', minute: '2-digit', second: '2-digit' }).formatToParts(new Date());
  const g = (t) => +p.find((x) => x.type === t).value;
  return 864e5 - ((g('hour') * 60 + g('minute')) * 60 + g('second')) * 1000;
}
let nextReset = Date.now() + msToMadridMidnight();       // cache is wiped every day at 00:00 Spanish time
class Cache {
  constructor(maxEntries, maxBytes) { this.m = new Map(); this.bytes = 0; this.maxEntries = maxEntries; this.maxBytes = maxBytes; }
  get(k) {
    const e = this.m.get(k);
    if (!e) return undefined;
    if (e.exp <= Date.now()) { this.del(k); return undefined; }
    this.m.delete(k); this.m.set(k, e);                      // refresh recency
    return e.v;
  }
  set(k, v, ttl) {
    const size = (v.body ? v.body.length : 0) + 256;
    if (size > this.maxBytes / 2) return;                    // never let one huge item flush everything
    this.del(k);
    this.m.set(k, { v, exp: Math.min(Date.now() + ttl, nextReset), size }); this.bytes += size;
    while (this.m.size > this.maxEntries || this.bytes > this.maxBytes) this.del(this.m.keys().next().value);
  }
  has(k) { const e = this.m.get(k); return !!e && e.exp > Date.now() && e.v.status === 200; }   // peek: no recency change
  del(k) { const e = this.m.get(k); if (e) { this.bytes -= e.size; this.m.delete(k); } }
  sweep() { const now = Date.now(); for (const [k, e] of this.m) if (e.exp <= now) this.del(k); }
}
const cache = new Cache(CACHE_LIMITS.entries, CACHE_LIMITS.bytes);
const inflight = new Map();
const levelIdx = new Map();                              // levels seen in cached searches (for the cache browser); wiped with the cache
(function scheduleReset() {
  setTimeout(() => { cache.m.clear(); cache.bytes = 0; levelIdx.clear(); nextReset = Date.now() + msToMadridMidnight(); scheduleReset(); }, msToMadridMidnight() + 1000).unref();
})();

/* ------------------------------------------------------------------ *
 *  Concurrent users: 200 slots, 10 min each. A slot is only taken away when someone is waiting.
 * ------------------------------------------------------------------ */
const MAX_USERS = 200, SESSION_MS = 10 * 60e3, STALE_MS = 150e3;
const active = new Map(), waiting = new Map();
function qTick() {
  const now = Date.now();
  for (const [k, v] of active) if (now - v.seen > STALE_MS) active.delete(k);
  for (const [k, v] of waiting) if (now - v.seen > STALE_MS) waiting.delete(k);
  let need = waiting.size - (MAX_USERS - active.size);
  if (need > 0) for (const [k, v] of active) { if (need <= 0) break; if (now - v.start >= SESSION_MS) { active.delete(k); need--; } }
  while (active.size < MAX_USERS && waiting.size) {
    const k = waiting.keys().next().value; waiting.delete(k); active.set(k, { start: now, seen: now });
  }
}
function qTouch(sid) {
  const now = Date.now();
  qTick();
  const a = active.get(sid), w = waiting.get(sid);
  if (a) a.seen = now; else if (w) w.seen = now;
  else if (active.size < MAX_USERS && !waiting.size) active.set(sid, { start: now, seen: now });
  else waiting.set(sid, { since: now, seen: now });
  qTick();
  return qInfo(sid);
}
function qInfo(sid) {
  const now = Date.now(), a = active.get(sid);
  if (a) return { state: 'active', users: active.size, max: MAX_USERS, queued: waiting.size };
  let pos = 0; for (const k of waiting.keys()) { pos++; if (k === sid) break; }
  const w = waiting.get(sid);
  return { state: 'queued', pos, waited: w ? Math.round((now - w.since) / 1000) : 0, users: active.size, max: MAX_USERS, queued: waiting.size };
}
setInterval(qTick, 10e3).unref();

/* ------------------------------------------------------------------ *
 *  Credits per IP (token bucket). Charged only when we must really call GD.
 * ------------------------------------------------------------------ */
const buckets = new Map();
function charge(ip, cost) {
  const now = Date.now();
  let b = buckets.get(ip);
  if (!b) { b = { tokens: BUCKET.max, t: now }; buckets.set(ip, b); }
  else { b.tokens = Math.min(BUCKET.max, b.tokens + (now - b.t) / BUCKET.refillMs); b.t = now; }
  if (b.tokens < cost) {
    const retryAfter = Math.max(1, Math.ceil((cost - b.tokens) * BUCKET.refillMs / 1000));
    throw new HttpError(429, 'Too many requests. Please wait ' + retryAfter + ' s before trying again.', { retryAfter });
  }
  b.tokens -= cost;
  return () => { b.tokens = Math.min(BUCKET.max, b.tokens + cost); };      // refund if GD failed
}

function peekCredits(ip) {
  const b = buckets.get(ip);
  return b ? Math.min(BUCKET.max, b.tokens + (Date.now() - b.t) / BUCKET.refillMs) : BUCKET.max;
}
const credHeaders = (ip) => ({ 'X-Credits': peekCredits(ip).toFixed(2), 'X-Credits-Max': String(BUCKET.max), 'X-Credits-Refill': String(BUCKET.refillMs) });
const searchKey = (type, page, diff, demon, rate, rated, q, len = '') => ['s', type, page, diff, demon, rate, rated, len, q.toLowerCase()].join('|');

function normIp(ip) {
  ip = String(ip || '').replace(/^::ffff:/i, '').split('%')[0];
  if (net.isIPv4(ip)) return ip;
  if (net.isIPv6(ip)) {                                      // bucket IPv6 by /64 so rotating addresses doesn't help
    const [h, t] = ip.split('::');
    const head = h ? h.split(':') : [], tail = t ? t.split(':') : [];
    const full = ip.includes('::') ? [...head, ...Array(Math.max(0, 8 - head.length - tail.length)).fill('0'), ...tail] : head;
    return full.slice(0, 4).map((x) => x.toLowerCase().replace(/^0+(?=.)/, '')).join(':') + '::/64';
  }
  return 'unknown';
}
function clientIp(req) {
  let ip = req.socket.remoteAddress;
  const cf = TRUST_CF && req.headers['cf-connecting-ip'];
  if (cf && net.isIP(cf)) ip = cf;
  else if (TRUST_PROXY) {
    const xff = String(req.headers['x-forwarded-for'] || '').split(',').map((s) => s.trim()).filter(Boolean);
    const c = xff[xff.length - TRUST_PROXY];                 // count from the right: the left side is client-controlled
    if (c && net.isIP(c)) ip = c;
  }
  return normIp(ip);
}

/* ------------------------------------------------------------------ *
 *  Soft global queue towards GD: max concurrency + minimum gap between requests.
 *  Requests wait their turn; only an overlong queue is rejected (503 + Retry-After).
 * ------------------------------------------------------------------ */
const Q = { active: 0, last: 0, timer: null, waiting: [] };
const busy = () => new HttpError(503, 'The server is busy talking to Geometry Dash. Please try again in a few seconds.',
  { retryAfter: Math.min(60, Math.ceil(Q.waiting.length * UP.gapMs / 1000) + 3) });
function pump() {
  while (Q.active < UP.concurrent && Q.waiting.length) {
    const wait = Q.last + UP.gapMs - Date.now();
    if (wait > 0) { if (!Q.timer) Q.timer = setTimeout(() => { Q.timer = null; pump(); }, wait); return; }
    const w = Q.waiting.shift(); clearTimeout(w.t);
    Q.active++; Q.last = Date.now(); w.resolve();
  }
}
function acquire() {
  return new Promise((resolve, reject) => {
    if (Q.waiting.length >= UP.maxQueue) return reject(busy());
    const w = { resolve, t: null };
    w.t = setTimeout(() => { const i = Q.waiting.indexOf(w); if (i >= 0) Q.waiting.splice(i, 1); reject(busy()); }, UP.maxWaitMs);
    Q.waiting.push(w); pump();
  });
}
const release = () => { Q.active--; pump(); };

/* ------------------------------------------------------------------ *
 *  GD client
 * ------------------------------------------------------------------ */
async function gd(endpoint, params) {
  await acquire();
  let r, t;
  try {
    r = await fetch(GD + endpoint + '.php', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'User-Agent': '' },
      body: new URLSearchParams({ gameVersion: '22', binaryVersion: '47', secret: SECRET, ...params }),
      signal: AbortSignal.timeout(UP.timeoutMs),
    });
    t = await r.text();
  } catch (e) {
    throw new HttpError(e && e.name === 'TimeoutError' ? 504 : 502, 'Could not reach the Geometry Dash servers. Please try again.');
  } finally { release(); }
  // "-1" is how GD says "nothing found": flag it so callers can show "no results" instead of an error
  if (t.trim() === '-1') { const e = new Error('Nothing found.'); e.empty = true; throw e; }
  if (!r.ok || t.startsWith('<') || /^error code/i.test(t)) {
    console.error('[gd]', endpoint, r.status, JSON.stringify(t.slice(0, 120)));
    throw new HttpError(502, 'Geometry Dash is not answering properly right now. Please try again in a moment.');
  }
  return t;
}

function parseObj(s, sep = ':') {
  const p = s.split(sep), o = {};
  for (let i = 0; i + 1 < p.length; i += 2) o[p[i]] = p[i + 1];
  return o;
}

const b64d = (s) => Buffer.from((s || '').replace(/-/g, '+').replace(/_/g, '/'), 'base64').toString('utf8');
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

const DIFF = { 0: 'N/A', 10: 'Easy', 20: 'Normal', 30: 'Hard', 40: 'Harder', 50: 'Insane' };
const DEMON = { 3: 'Easy Demon', 4: 'Medium Demon', 0: 'Hard Demon', 5: 'Insane Demon', 6: 'Extreme Demon' };
// demonFilter values used by the search endpoint -> resulting difficulty name
const DEMON_FILTER = { 1: 'Easy Demon', 2: 'Medium Demon', 3: 'Hard Demon', 4: 'Insane Demon', 5: 'Extreme Demon' };
const LEN = ['Tiny', 'Short', 'Medium', 'Long', 'XL', 'Platformer'];
const TYPES = new Set([0, 1, 2, 3, 4, 5, 6, 7, 10, 11, 16]);
const DIFF_OK = new Set(['-3', '-2', '-1', '1', '2', '3', '4', '5']);
const TIERS = ['featured', 'epic', 'legendary', 'mythic'];

function shape(l, creators) {
  let diff = DIFF[+l[9] || 0] || 'N/A';
  if (l[17] === '1') diff = DEMON[l[43] === undefined ? 0 : l[43]] || 'Demon';
  if (l[25] === '1') diff = 'Auto';
  const c = creators[l[6]] || {};
  const ep = +l[42] || 0;
  const rate = ep === 3 ? 'mythic' : ep === 2 ? 'legendary' : ep === 1 ? 'epic' : (+l[19] > 0 ? 'featured' : 'none');
  return {
    id: +l[1], name: l[2], author: c.name || 'Unknown', authorId: +l[6] || 0, accountId: +c.acc || 0,
    desc: b64d(l[3]), downloads: +l[10] || 0, likes: +l[14] || 0, stars: +l[18] || 0,
    length: LEN[+l[15]] || '?', difficulty: diff, coins: +l[37] || 0, rate,
    objects: +l[45] || 0, version: +l[5] || 1, song: +l[35] || 0, track: +l[12] || 0,
  };
}

// One raw request to the level search endpoint. Returns { list, more, total }.
async function fetchLevels(p) {
  let t;
  try { t = await gd('getGJLevels21', p); } catch (e) { if (e.empty) return { list: [], more: false, total: 0 }; throw e; }
  const parts = t.split('#');
  const creators = {};
  (parts[1] || '').split('|').filter(Boolean).forEach((c) => { const [uid, name, acc] = c.split(':'); creators[uid] = { name, acc }; });
  const list = (parts[0] || '').split('|').filter(Boolean).map((x) => shape(parseObj(x), creators));
  const [total, offset, amount] = (parts[3] || '').split(':').map(Number);
  const byCount = Number.isFinite(total) && total > 0 && Number.isFinite(offset) && Number.isFinite(amount) && offset + amount < total;
  return { list, more: list.length >= PAGE_SIZE || byCount, total: Number.isFinite(total) && total > 0 ? total : 0 };
}

// The GD server has its Legendary / Mythic filter flags the opposite way round from the level data.
// Instead of hard-coding that, we check what really comes back and correct ourselves (and remember it).
let swapTierFlags = false;
const flagFor = (tier) => (swapTierFlags && (tier === 'legendary' || tier === 'mythic')) ? (tier === 'legendary' ? 'mythic' : 'legendary') : tier;

async function search(a) {
  // Level ID typed in the box: look it up directly (works even if GD's text search misses it), then merge with normal results
  if (a.type === 0 && a.page === 0 && /^\d{1,10}$/.test(a.q) && +a.q > 0 && +a.q <= MAX_ID) {
    const [byId, norm] = await Promise.allSettled([idLookup(+a.q), searchText(a)]);
    const hit = byId.status === 'fulfilled' ? byId.value : null;
    if (norm.status === 'rejected' && !hit) throw norm.reason;
    const base = norm.status === 'fulfilled' ? norm.value : { levels: [], more: false, total: 0 };
    if (!hit) return base;
    const levels = [hit, ...base.levels.filter((l) => l.id !== hit.id)];
    return { levels, more: base.more, total: Math.max(base.total, levels.length) };
  }
  return searchText(a);
}
async function idLookup(id) {
  try {
    const { l, cr } = await levelRaw(id);
    if (!l[1]) return null;
    return shape(l, { [l[6]]: { name: cr[1], acc: cr[2] } });
  } catch (e) { if (e.empty) return null; throw e; }
}
async function searchText(a) {
  const type = a.type;
  const byUser = type === 5;
  const p = { str: a.q, page: String(a.page), type: String(type), total: '0' };

  let demon = '', tier = '', rated = '';
  if (!byUser) {
    if (a.len) p.len = a.len;                                // 0 Tiny … 4 XL, 5 Platformer
    if (a.diff) {
      p.diff = a.diff;
      if (a.diff === '-2' && a.demon) { demon = a.demon; p.demonFilter = demon; }
    }
    if (a.rate) tier = a.rate;
    if (a.rated === 'yes') { rated = 'yes'; p.star = '1'; }
    else if (a.rated === 'no') { rated = 'no'; p.noStar = '1'; }
  }

  const run = () => fetchLevels(tier ? { ...p, [flagFor(tier)]: '1' } : p);
  let res = await run();

  if ((tier === 'legendary' || tier === 'mythic') && res.list.length && !res.list.some((l) => l.rate === tier)) {
    const other = tier === 'legendary' ? 'mythic' : 'legendary';
    if (res.list.every((l) => l.rate === other)) { swapTierFlags = !swapTierFlags; res = await run(); }
  }

  // Safety net: only return levels that really match what was asked for
  let levels = res.list;
  if (tier === 'legendary' || tier === 'mythic') levels = levels.filter((l) => l.rate === tier);
  if (demon) levels = levels.filter((l) => l.difficulty === DEMON_FILTER[demon]);
  if (rated === 'yes') levels = levels.filter((l) => l.stars > 0);
  if (rated === 'no') levels = levels.filter((l) => l.stars === 0);
  if (a.len) levels = levels.filter((l) => l.length === LEN[+a.len]);
  return { levels, more: res.more, total: res.total };
}

// Player search. GD's endpoint tends to return ONLY the exact match when the name exists, so for
// page 0 we also query shorter prefixes of the name and keep every player whose name contains the text.
const mapUser = (x) => { const o = parseObj(x); return {
  id: +o[2] || 0, acc: +o[16] || 0, name: o[1] || '', stars: +o[3] || 0, demons: +o[4] || 0, cp: +o[8] || 0,
  moons: +o[52] || 0, coins: +o[13] || 0, userCoins: +o[17] || 0 }; };
async function userPage(q, page) {
  try {
    const parts = (await gd('getGJUsers20', { str: q, total: '0', page: String(page) })).split('#');
    const total = Number((parts[1] || '').split(':')[0]);
    return { users: (parts[0] || '').split('|').filter(Boolean).map(mapUser).filter((u) => u.id && u.name), total: Number.isFinite(total) ? total : 0 };
  } catch (e) { if (e.empty) return { users: [], total: 0 }; throw e; }
}
async function searchUsers(q, page) {
  const low = q.toLowerCase();
  const base = await userPage(q, page);
  let users = base.users, total = base.total;
  if (page === 0 && users.length <= 1 && q.length >= 2) {
    const extra = await Promise.all([1, 2, 3].map((k) => q.length - k >= 2 ? userPage(q.slice(0, -k), 0).catch(() => ({ users: [] })) : { users: [] }));
    users = [...users, ...extra.flatMap((r) => r.users)].filter((u) => u.name.toLowerCase().includes(low));
    total = 0; // merged list: single page
  }
  const seen = new Set();
  users = users.filter((u) => !seen.has(u.id) && seen.add(u.id));
  if (page === 0) users.sort((x, y) => (y.name.toLowerCase() === low) - (x.name.toLowerCase() === low));
  return { users: users.slice(0, PAGE_SIZE), total: total || users.length };
}

async function userInfo(acc) {
  const t = await gd('getGJUserInfo20', { targetAccountID: String(acc) });
  const o = parseObj(t.split('#')[0]);
  return { name: o[1], stars: +o[3] || 0, moons: +o[52] || 0, demons: +o[4] || 0, cp: +o[8] || 0, coins: +o[13] || 0, userCoins: +o[17] || 0, diamonds: +o[46] || 0 };
}

// Raw level download (cached ~10 min + in-flight dedupe) shared by ID search, download and preview
const rawFlight = new Map();
async function levelRaw(id) {
  const key = 'raw|' + id;
  let t; const hit = cache.get(key);
  if (hit) t = hit.body.toString('utf8');
  else {
    let p = rawFlight.get(key);
    if (!p) {
      p = gd('downloadGJLevel22', { levelID: String(id) })
        .then((x) => { cache.set(key, { status: 200, body: Buffer.from(x, 'utf8') }, TTL.download); return x; })
        .finally(() => rawFlight.delete(key));
      rawFlight.set(key, p);
    }
    t = await p;
  }
  const parts = t.split('#');
  const l = parseObj(parts[0]);
  const cr = (parts[3] || '').split(':');
  return { l, cr };
}

// GMD / GDLVL: plain-text plist exactly like GDShare / GD's own local-level format.
// k4 holds the level string as GD stores it (gzip + url-safe base64). The file is NOT compressed again.
function levelPlist(id, l, name, author) {
  const k = (key, tag, v) => '<k>' + key + '</k><' + tag + '>' + v + '</' + tag + '>';
  return '<?xml version="1.0"?><plist version="1.0" gjver="2.0"><dict>' +
    k('kCEK', 'i', 4) + k('k2', 's', esc(name)) + k('k3', 's', l[3] || '') + k('k4', 's', l[4]) +
    k('k5', 's', esc(author)) + k('k6', 'i', l[6] || 0) + k('k8', 'i', l[12] || 0) + k('k11', 'i', l[10] || 0) +
    '<k>k13</k><t />' + k('k16', 'i', l[5] || 1) + k('k21', 'i', 3) + k('k23', 'i', l[15] || 0) +
    k('k45', 'i', l[35] || 0) + k('k50', 'i', 45) + k('k80', 'i', 0) +
    '</dict></plist>';
}

async function buildGdlvl(id) {
  const { l, cr } = await levelRaw(id);
  if (!l[4]) throw Object.assign(new Error('This level has no downloadable data.'), { noData: true });
  const name = l[2] || ('Level ' + id);
  const xml = levelPlist(id, l, name, cr[1] || 'Unknown');
  const buf = Buffer.from(xml, 'utf8');
  return { name, xml, gdlvl: buf };
}

/* ------------------------------------------------------------------ *
 *  Level preview: decode the level string and return a compact object list
 * ------------------------------------------------------------------ */
function decodeLevelString(s) {
  if (s.includes(';')) return s;                                   // already plain
  const buf = Buffer.from(s.replace(/-/g, '+').replace(/_/g, '/'), 'base64');
  const o = { maxOutputLength: 96 * 1024 * 1024 };
  for (const f of [zlib.gunzipSync, zlib.inflateSync, zlib.inflateRawSync]) { try { return f(buf, o).toString('latin1'); } catch {} }
  throw new HttpError(422, 'Could not decode this level.');
}
const R = (arr) => new Set(arr);
const range = (a, b) => Array.from({ length: b - a + 1 }, (_, i) => a + i);
const K_SPIKE = R([8, 9, 39, 103, 392, 421, 422, 458, 1711, 1712, 1713]);
const K_SAW = R([88, 89, 98, 187, 188, 397, 398, 399, 675, 676, 677, 678, 679, 740, 741, 742, 1705, 1706, 1707, 1708, 1709, 1710, 1734, 1735, 1736]);
const K_RAMP = R([289, 291, 293, 294, 295, 296, 299, 301, 305, 307, 309, 310, 311, 315, 316, 317, 318, 321, 322, 323, 324, 325, 326, 327, 328, 329, 330, 331, 332, 333, 334, 337, 338, 339, 340, 341, 342, 343, 1338, 1339, 1340]);
const K_PAD = R([35, 67, 140, 1332]);
const K_ORB = R([36, 84, 141, 1022, 1330, 1333, 1704, 1751]);
const K_PORTAL = R([10, 11, 12, 13, 45, 46, 47, 99, 101, 111, 200, 201, 202, 203, 286, 287, 660, 745, 747, 749, 1331, 1933]);
const K_BLOCK = R([...range(1, 7), 40, ...range(62, 78), 81, 82, 83, ...range(90, 97), 100, 102, 143, 144, 145, 146, 147, 148, 149, 170, 171, 172, 173, 174, 175, 176, 177, 178, 179, ...range(467, 480), ...range(1903, 1912)]);
const K_TRIG = R([22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 55, 56, 57, 58, 59, 104, 105, 221, 717, 718, 743, 744, 899, 900, 901, 915, 1006, 1007, 1049, 1268, 1346, 1347, 1520, 1585, 1595, 1611, 1612, 1613, 1615, 1616, 1811, 1812, 1814, 1815, 1817, 1818, 1819, 1912, 1913, 1914, 1916, 1917, 1931, 1932, 1934, ...range(2015, 2070), ...range(2899, 3030), ...range(3600, 3700)]);
const kindOf = (id) => K_TRIG.has(id) ? -1 : K_RAMP.has(id) ? 7 : K_BLOCK.has(id) ? 0 : K_SPIKE.has(id) ? 1 : K_PAD.has(id) ? 2 : K_ORB.has(id) ? 3 : K_PORTAL.has(id) ? 4 : K_SAW.has(id) ? 6 : 5;
const PREVIEW_MAX = 100000;
const rgb = (c) => (c[0] << 16) | (c[1] << 8) | c[2];

function buildPreviewData(str) {
  const parts = str.split(';');
  const hp = parts[0].split(','), H = {};
  for (let i = 0; i + 1 < hp.length; i += 2) H[hp[i]] = hp[i + 1];
  const ch = {};
  if (H.kS38) for (const c of H.kS38.split('|')) {
    if (!c) continue;
    const q = c.split('_'), o = {};
    for (let i = 0; i + 1 < q.length; i += 2) o[q[i]] = q[i + 1];
    if (o[6]) ch[o[6]] = [+o[1] & 255, +o[2] & 255, +o[3] & 255];
  }
  const bg = ch[1000] || (H.kS1 !== undefined ? [+H.kS1 & 255, +H.kS2 & 255, +H.kS3 & 255] : [40, 125, 255]);
  const gr = ch[1001] || [0, 102, 255];
  const channels = {};
  for (const k of Object.keys(ch)) if (+k < 1000 || +k >= 1004) channels[k] = rgb(ch[k]);
  let objs = [];
  for (let i = 1; i < parts.length; i++) {
    const p = parts[i]; if (!p) continue;
    const q = p.split(','), o = {};
    for (let j = 0; j + 1 < q.length; j += 2) o[q[j]] = q[j + 1];
    const id = +o[1], kind = kindOf(id);
    if (!id || kind < 0) continue;
    let rot = +o[6] || 0; if (o[4] === '1') rot = (rot + 0) ; // flips handled client side via flags
    objs.push([kind, Math.round(+o[2] || 0), Math.round(+o[3] || 0), Math.round(rot), +o[21] || 0, (o[4] === '1' ? 1 : 0) | (o[5] === '1' ? 2 : 0)]);
  }
  const total = objs.length;
  if (objs.length > PREVIEW_MAX) objs = objs.filter((x) => x[0] !== 5);           // drop decoration first
  let step = 1;
  if (objs.length > PREVIEW_MAX) { step = Math.ceil(objs.length / PREVIEW_MAX); objs = objs.filter((_, i) => i % step === 0); }
  objs.sort((a, b) => a[1] - b[1]);
  const flat = new Array(objs.length * 6); let n = 0;
  for (const o of objs) for (const v of o) flat[n++] = v;
  return { bg: rgb(bg), ground: rgb(gr), channels, total, shown: objs.length, w: objs.length ? objs[objs.length - 1][1] : 0, o: flat };
}

async function buildPreview(id) {
  const { l } = await levelRaw(id);
  if (!l[4]) throw Object.assign(new Error('This level has no downloadable data.'), { noData: true });
  return { name: l[2] || ('Level ' + id), id, ...buildPreviewData(decodeLevelString(l[4])) };
}

/* ------------------------------------------------------------------ *
 *  Level song (Newgrounds)
 * ------------------------------------------------------------------ */
const OFFICIAL = ['Stereo Madness', 'Back on Track', 'Polargeist', 'Dry Out', 'Base After Base', "Can't Let Go", 'Jumper', 'Time Machine', 'Cycles', 'xStep',
  'Clutterfunk', 'Theory of Everything', 'Electroman Adventures', 'Clubstep', 'Electrodynamix', 'Hexagon Force', 'Blast Processing', 'Theory of Everything 2',
  'Geometrical Dominator', 'Deadlocked', 'Fingerdash', 'Dash'];
async function buildSong(sid, tr) {
  if (!sid) return { custom: false, name: OFFICIAL[tr] || 'Official Geometry Dash track', artist: 'RobTop / official soundtrack' };
  const ng = 'https://www.newgrounds.com/audio/';
  const out = { custom: true, id: sid, name: 'Song ' + sid, artist: '', size: '', page: ng + 'listen/' + sid, download: ng + 'download/' + sid };
  try {
    const t = await gd('getGJSongInfo', { songID: String(sid) });
    const p = t.split('~|~'), o = {};
    for (let i = 0; i + 1 < p.length; i += 2) o[p[i]] = p[i + 1];
    if (o[2]) { out.name = o[2]; out.artist = o[4] || ''; out.size = o[5] || ''; }
  } catch (e) { if (!e.empty) throw e; }
  return out;
}

const safe = (s) => s.replace(/[^\w\- ]+/g, '').trim().replace(/\s+/g, '_') || 'level';

/* ------------------------------------------------------------------ *
 *  Request validation. Anything odd -> 400 with a clean message.
 * ------------------------------------------------------------------ */
const CTRL = /[\u0000-\u001f\u007f]/;
function getInt(raw, name, min, max, def) {
  if (raw === '') { if (def !== undefined) return def; throw new HttpError(400, 'Missing parameter: ' + name + '.'); }
  if (!/^\d{1,10}$/.test(raw)) throw new HttpError(400, 'Invalid ' + name + '.');
  const n = Number(raw);
  if (n < min || n > max) throw new HttpError(400, name === 'page' ? 'Page out of range.' : 'Invalid ' + name + '.');
  return n;
}
function getText(raw, name, min, max) {
  const s = raw.trim();
  if (s.length < min) throw new HttpError(400, 'Enter ' + name + '.');
  if (s.length > max) throw new HttpError(400, 'Too long: ' + name + ' can have at most ' + max + ' characters.');
  if (CTRL.test(s)) throw new HttpError(400, 'Invalid characters in ' + name + '.');
  return s;
}
const oneOf = (raw, allowed, name) => {
  if (raw !== '' && !allowed.includes(raw)) throw new HttpError(400, 'Invalid ' + name + '.');
  return raw;
};

const json = (status, obj, extra) => ({ status, type: 'application/json; charset=utf-8', body: Buffer.from(JSON.stringify(obj)), ...extra });
const notFound = (msg) => json(404, { error: msg }, { ttl: TTL.negative });

function planSearch(g) {
  const type = getInt(g('type'), 'type', 0, 16, 0);
  if (!TYPES.has(type)) throw new HttpError(400, 'Invalid type.');
  const page = getInt(g('page'), 'page', 0, MAX_PAGE, 0);
  const q = getText(g('q'), 'the search text', 0, 100);
  const a = { type, page, q, diff: '', demon: '', rate: '', rated: '', len: '' };
  if (type === 5) {
    if (!/^\d{1,10}$/.test(q)) throw new HttpError(400, 'Invalid creator.');
  } else {
    a.diff = oneOf(g('diff'), [...DIFF_OK], 'difficulty');
    a.demon = oneOf(g('demon'), ['1', '2', '3', '4', '5'], 'demon difficulty');
    if (a.diff !== '-2') a.demon = '';
    a.rate = oneOf(g('rate'), TIERS, 'rate tier');
    a.rated = oneOf(g('rated'), ['yes', 'no'], 'status');
    a.len = oneOf(g('len'), ['0', '1', '2', '3', '4', '5'], 'length');
  }
  return {
    key: searchKey(type, page, a.diff, a.demon, a.rate, a.rated, q, a.len),
    ttl: TTL.search, cost: COST.search,
    run: async () => {
      const d = await search(a);
      for (const l of d.levels || []) { if (levelIdx.size > 30000) levelIdx.delete(levelIdx.keys().next().value); levelIdx.set(l.id, l); }
      return json(200, d);
    },
  };
}
function planUsers(g) {
  const q = getText(g('q'), 'a username', 1, 30);
  const page = getInt(g('page'), 'page', 0, MAX_PAGE, 0);
  return {
    key: ['u', page, q.toLowerCase()].join('|'), ttl: TTL.users, cost: COST.users,
    run: async () => json(200, await searchUsers(q, page)),
  };
}
function planUser(g) {
  const acc = getInt(g('accountID'), 'account', 1, MAX_ID);
  return {
    key: 'p|' + acc, ttl: TTL.user, cost: COST.user,
    run: async () => {
      try { return json(200, await userInfo(acc)); }
      catch (e) { if (e.empty) return notFound('User not found.'); throw e; }
    },
  };
}
function planDownload(g) {
  const id = getInt(g('id'), 'level ID', 1, MAX_ID);
  const fmt = oneOf(g('fmt'), ['gdlvl', 'gmd'], 'format') || 'gdlvl';
  return {
    key: 'd|' + id + '|' + fmt, ttl: TTL.download, cost: COST.download,
    run: async () => {
      try {
        const r = await buildGdlvl(id);
        return {
          status: 200, type: 'application/octet-stream',
          disposition: 'attachment; filename="' + safe(r.name) + '_' + id + '.' + fmt + '"',
          body: fmt === 'gmd' ? Buffer.from(r.xml, 'utf8') : r.gdlvl,
        };
      } catch (e) {
        if (e.noData) return notFound(e.message);
        if (e.empty) return notFound('Level not found.');
        throw e;
      }
    },
  };
}
function planPreview(g) {
  const id = getInt(g('id'), 'level ID', 1, MAX_ID);
  return {
    key: 'v|' + id, ttl: TTL.preview, cost: COST.preview,
    run: async () => {
      try { return json(200, await buildPreview(id)); }
      catch (e) { if (e.noData) return notFound(e.message); if (e.empty) return notFound('Level not found.'); throw e; }
    },
  };
}
function planSong(g) {
  const sid = getInt(g('sid'), 'song', 0, MAX_ID, 0), tr = getInt(g('tr'), 'track', 0, 99, 0);
  return { key: 'n|' + sid + '|' + (sid ? 0 : tr), ttl: TTL.song, cost: 0, run: async () => json(200, await buildSong(sid, tr)) };
}
function planSongDl(g) {
  const sid = getInt(g('sid'), 'song', 1, MAX_ID);
  return { key: 'sd|' + sid + '|' + Date.now() + '|' + Math.random(), ttl: 1e3, cost: COST.songdl,
    run: async () => json(200, { url: 'https://www.newgrounds.com/audio/download/' + sid }) };
}
const PLANS = { '/api/songdl': planSongDl, '/api/preview': planPreview, '/api/song': planSong,  '/api/search': planSearch, '/api/users': planUsers, '/api/user': planUser, '/api/download': planDownload };

/* ------------------------------------------------------------------ *
 *  Cache -> in-flight sharing -> credits -> upstream
 *  - cache hit: free
 *  - identical request already running: share its promise, free
 *  - otherwise: charge credits, run once, store, refund if it failed
 * ------------------------------------------------------------------ */
function cached(key, ttl, cost, ip, run, allowed = true) {
  const hit = cache.get(key);
  if (hit) return Promise.resolve({ v: hit, state: 'HIT' });
  const running = inflight.get(key);
  if (running) return running.then((v) => ({ v, state: 'SHARED' }));
  if (!allowed) throw new HttpError(403, 'The server is full. You are in the queue; only cached levels (\u26a1) are available until it is your turn.');
  const refund = charge(ip, cost);                           // throws HttpError 429 when out of credits
  const p = Promise.resolve().then(run).then(
    (v) => { cache.set(key, v, v.ttl || ttl); return v; },
    (e) => { refund(); throw e; },
  ).finally(() => inflight.delete(key));
  inflight.set(key, p);
  return p.then((v) => ({ v, state: 'MISS' }));
}

/* ------------------------------------------------------------------ *
 *  HTTP
 * ------------------------------------------------------------------ */
const SEC = {
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
  'Cross-Origin-Opener-Policy': 'same-origin',
  'Cross-Origin-Resource-Policy': 'same-origin',
  'Permissions-Policy': 'camera=(), microphone=(), geolocation=()',
};
const CSP = "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; " +
  "font-src https://fonts.gstatic.com; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

let page = { t: 0, body: null };
function indexHtml() {
  const f = path.join(__dirname, 'index.html');
  const st = fs.statSync(f);
  if (!page.body || st.mtimeMs !== page.t) page = { t: st.mtimeMs, body: fs.readFileSync(f) };
  return page.body;
}

const server = http.createServer(async (req, res) => {
  for (const k in SEC) res.setHeader(k, SEC[k]);
  const ip = clientIp(req);
  try {
    if ((req.url || '').length > 2048) throw new HttpError(414, 'URL too long.');
    let u;
    try { u = new URL(req.url, 'http://x'); } catch { throw new HttpError(400, 'Bad request.'); }
    const isApi = u.pathname.startsWith('/api/');
    if (req.method !== 'GET' && !(req.method === 'HEAD' && !isApi)) {
      res.setHeader('Allow', isApi ? 'GET' : 'GET, HEAD');
      throw new HttpError(405, 'Method not allowed.');
    }

    if (isApi) {
      if (u.pathname === '/api/status') {                    // free: my credits + which items are cached (no GD call, no cost)
        const list = (k, re) => (u.searchParams.get(k) || '').split(',').filter((x) => re.test(x)).slice(0, 50);
        const dl = {}, cr = [];
        for (const id of list('dl', /^\d{1,10}$/)) {
          const f = ['gdlvl', 'gmd'].filter((fm) => cache.has('d|' + +id + '|' + fm));
          if (f.length) dl[+id] = f;
        }
        for (const x of list('cr', /^\d{1,10}:\d{1,10}$/)) {
          const [uid, acc] = x.split(':').map(Number);
          if (cache.has(searchKey(5, 0, '', '', '', '', String(uid))) && (!acc || cache.has('p|' + acc))) cr.push(uid);
        }
        const body = Buffer.from(JSON.stringify({ dl, cr }));
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': body.length, 'Cache-Control': 'no-store', ...credHeaders(ip) });
        return res.end(body);
      }
      const sidH = String(req.headers['x-sid'] || '');
      const sid = /^[\w-]{8,64}$/.test(sidH) ? sidH : 'ip:' + ip;
      if (u.pathname === '/api/queue') {
        const raw = JSON.stringify(qTouch(sid));
        const etag = '"' + crypto.createHash('md5').update(raw).digest('hex').slice(0, 16) + '"';
        const hh = { ETag: etag, 'Cache-Control': 'no-cache', ...credHeaders(ip) };
        if (req.headers['if-none-match'] === etag) { res.writeHead(304, hh); return res.end(); }   // nothing changed: no body
        const body = Buffer.from(raw);
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': body.length, ...hh });
        return res.end(body);
      }
      if (u.pathname === '/api/cached') {                    // free: browse what the server already has cached (no GD call, no credits, no queue)
        const g = (k) => u.searchParams.get(k) || '';
        const page = getInt(g('page'), 'page', 0, MAX_PAGE, 0);
        const q = getText(g('q'), 'the search text', 0, 100).toLowerCase();
        const diff = oneOf(g('diff'), [...DIFF_OK], 'difficulty');
        const demon = diff === '-2' ? oneOf(g('demon'), ['1', '2', '3', '4', '5'], 'demon difficulty') : '';
        const rate = oneOf(g('rate'), TIERS, 'rate tier'), rated = oneOf(g('rated'), ['yes', 'no'], 'status');
        const len = oneOf(g('len'), ['0', '1', '2', '3', '4', '5'], 'length'), files = g('files') === '1';
        const DN = { '-3': 'Auto', '-1': 'N/A', 1: 'Easy', 2: 'Normal', 3: 'Hard', 4: 'Harder', 5: 'Insane' };
        const hasFile = (id) => cache.has('d|' + id + '|gdlvl') || cache.has('d|' + id + '|gmd') || cache.has('v|' + id);
        let nFiles = 0; const all = [];
        for (const l of levelIdx.values()) {
          const f = hasFile(l.id); if (f) nFiles++;
          if (files && !f) continue;
          if (q && !(l.name.toLowerCase().includes(q) || l.author.toLowerCase().includes(q) || String(l.id) === q)) continue;
          if (diff) {
            if (diff === '-2') { if (demon ? l.difficulty !== DEMON_FILTER[demon] : !l.difficulty.endsWith('Demon')) continue; }
            else if (l.difficulty !== DN[diff]) continue;
          }
          if (rate && l.rate !== rate) continue;
          if (rated === 'yes' && !l.stars) continue;
          if (rated === 'no' && l.stars) continue;
          if (len && l.length !== LEN[+len]) continue;
          all.push(l);
        }
        all.sort((a, b) => b.downloads - a.downloads);
        const cnt = {}; for (const [k, e] of cache.m) if (e.exp > Date.now()) { const t = k.split('|')[0]; cnt[t] = (cnt[t] || 0) + 1; }
        const stats = { levels: levelIdx.size, files: nFiles, downloads: cnt.d || 0, previews: cnt.v || 0, searches: cnt.s || 0, users: cnt.u || 0, profiles: cnt.p || 0, songs: cnt.n || 0, mb: +(cache.bytes / 1048576).toFixed(1), resetAt: nextReset };
        const body = Buffer.from(JSON.stringify({ levels: all.slice(page * PAGE_SIZE, (page + 1) * PAGE_SIZE), more: (page + 1) * PAGE_SIZE < all.length, total: all.length, stats }));
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': body.length, 'Cache-Control': 'no-store', ...credHeaders(ip) });
        return res.end(body);
      }
      const plan = PLANS[u.pathname];
      if (!plan) throw new HttpError(404, 'Not found.');
      const { key, ttl, cost, run } = plan((k) => u.searchParams.get(k) || '');
      const { v, state } = await cached(key, ttl, cost, ip, run, qTouch(sid).state === 'active');
      const h = { 'Content-Type': v.type, 'Content-Length': v.body.length, 'Cache-Control': 'no-store', 'X-Cache': state, 'X-Cost': String(state === 'MISS' ? cost : 0), ...credHeaders(ip) };
      if (v.disposition) h['Content-Disposition'] = v.disposition;
      res.writeHead(v.status, h);
      return res.end(v.body);
    }

    if (u.pathname === '/' || u.pathname === '/index.html') {
      const body = indexHtml();
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Length': body.length, 'Cache-Control': 'no-cache', 'Content-Security-Policy': CSP });
      return res.end(req.method === 'HEAD' ? undefined : body);
    }
    throw new HttpError(404, 'Not found.');
  } catch (e) {
    if (res.headersSent) return res.destroy();
    const status = e.status || 500;
    if (!e.status) console.error('[server]', e);
    const headers = { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...credHeaders(ip) };
    const out = { error: e.status ? e.message : 'Internal server error.' };
    if (e.retryAfter) { out.retryAfter = e.retryAfter; headers['Retry-After'] = String(e.retryAfter); }
    res.writeHead(status, headers);
    res.end(JSON.stringify(out));
  }
});

// housekeeping: expired cache entries and idle (fully recharged) buckets
setInterval(() => {
  cache.sweep();
  const now = Date.now();
  for (const [ip, b] of buckets) if (b.tokens + (now - b.t) / BUCKET.refillMs >= BUCKET.max) buckets.delete(ip);
}, 60e3).unref();

process.on('unhandledRejection', (e) => console.error('[unhandledRejection]', e));

server.listen(PORT, () => console.log('GD Level Downloader ready at http://localhost:' + PORT +
  (TRUST_PROXY ? ' (trusting ' + TRUST_PROXY + ' proxy hop' + (TRUST_PROXY > 1 ? 's' : '') + ')' : '')));
