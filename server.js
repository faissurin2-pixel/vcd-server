'use strict';
// ============================================================================
//  VICE CITY DRIFT — game server
//  * serves the game page (gzip/brotli) so friends only need a link
//  * accounts: register / login (scrypt-hashed passwords, token sessions)
//  * saves each player's profile (money, bag, cars, work level, weapons, armor, stats) with net-worth anti-cheat
//  * WebSocket room: relays player/vehicle state in ~15 Hz snapshots, chat,
//    gunfire, validated PvP hits, kill feed, shared time-of-day + weather
//  Run:  npm install  &&  node server.js        (see README.md)
// ============================================================================
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib'), crypto = require('crypto'), readline = require('readline');
const { WebSocketServer } = require('ws');

// ---------------------------------------------------------------- config
function readJson(f) { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch (e) { return {}; } }
const cfg = Object.assign({
  port: 8080, host: '0.0.0.0', serverName: 'VICE CITY DRIFT', maxPlayers: 16, tickHz: 15,
  gameFile: '', dataDir: path.join(__dirname, 'data'), allowRegister: true, admins: [], adminCode: '', adminNames: ['admin'], weaponEpoch: 0, trustProxy: false,
  daySec: 1200, startHour: 17.2, registerPerHourPerIp: 6, badWords: [], spawnProtectSec: 3, sessionDays: 14,
}, readJson(path.join(__dirname, 'config.json')));
const E = process.env, truthy = v => /^(1|true|yes|on)$/i.test(String(v));
if (E.HOST) cfg.host = E.HOST; if (E.DATA_DIR) cfg.dataDir = path.resolve(E.DATA_DIR); if (E.SERVER_NAME) cfg.serverName = E.SERVER_NAME; if (E.TRUST_PROXY !== undefined) cfg.trustProxy = truthy(E.TRUST_PROXY); if (E.ALLOW_REGISTER !== undefined) cfg.allowRegister = truthy(E.ALLOW_REGISTER); if (E.ADMINS) cfg.admins = E.ADMINS.split(',').map(x => x.trim()).filter(Boolean); if (E.ADMIN_CODE) cfg.adminCode = String(E.ADMIN_CODE).trim(); if (E.ADMIN_LOGIN_NAMES) cfg.adminNames = E.ADMIN_LOGIN_NAMES.split(',').map(x => x.trim().toLowerCase()).filter(Boolean); if (E.WEAPON_EPOCH) cfg.weaponEpoch = Math.max(0, parseInt(E.WEAPON_EPOCH, 10) || 0); // secret code: type /admin <code> in chat to become admin for the current session // env overrides (Docker / systemd)
if (process.env.PORT) cfg.port = +process.env.PORT; if (process.env.MAX_PLAYERS) cfg.maxPlayers = +process.env.MAX_PLAYERS; if (process.env.GAME_FILE) cfg.gameFile = process.env.GAME_FILE;
cfg.careers = {}; try { const cj = E.CAREERS ? JSON.parse(E.CAREERS) : null; if (cj && typeof cj === 'object') for (const k of Object.keys(cj)) cfg.careers[String(k).toLowerCase()] = String(cj[k]); } catch (e) { } // optional: CAREERS='{"name":"police"}' keeps careers across disk wipes on free hosts
const GAME_CANDIDATES = [cfg.gameFile, path.join(__dirname, 'public', 'index.html'), path.join(__dirname, '..', 'dist', 'game.html')].filter(Boolean);
const gamePath = GAME_CANDIDATES.find(f => { try { return fs.statSync(f).isFile(); } catch (e) { return false; } });
fs.mkdirSync(cfg.dataDir, { recursive: true });
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

// ---------------------------------------------------------------- utilities
const clamp = (v, a, b) => v < a ? a : v > b ? b : v;
const num = (v, d = 0) => (typeof v === 'number' && isFinite(v)) ? v : d;
const WEAPONS = { fists: { max: 45, range: 4 }, bat: { max: 110, range: 5 }, pistol: { max: 95, range: 110 }, smg: { max: 60, range: 100 }, shotgun: { max: 60, range: 55 }, rifle: { max: 75, range: 160 }, car: { max: 160, range: 20 }, expl: { max: 220, range: 40 } };
const NAME_RE = /^[\p{L}\p{N}_\-]{3,16}$/u;
function ipOf(req) { if (cfg.trustProxy && req.headers['x-forwarded-for']) return String(req.headers['x-forwarded-for']).split(',')[0].trim(); return (req.socket.remoteAddress || '').replace('::ffff:', ''); }
function cleanText(s, n) { return String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f​-‏‪-‮⁦-⁩]/g, '').replace(/\s+/g, ' ').trim().slice(0, n); }
function filterBad(s) { if (!cfg.badWords.length) return s; let o = s; for (const w of cfg.badWords) { if (!w) continue; o = o.replace(new RegExp(w.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'gi'), m => '*'.repeat(m.length)); } return o; }

// ---------------------------------------------------------------- account store (JSON file, atomic writes)
const RPD = JSON.parse(fs.readFileSync(path.join(__dirname, 'rp_data.json'), 'utf8')); // economy tables (shared with the client build)
const NEWBIE_POS = [-33.5, -39.5]; // plaza spawn (block 5,5) — new accounts appear next to the gift box
const emptyRP = () => ({ v: 1, inv: {}, cars: [], xp: 0, card: 0, st: 0, n: [100, 100, 100], seq: 1, s: { picked: 0, mined: 0, fished: 0, crafted: 0, sold: 0 } });
const DEFAULT_PROFILE = () => ({ money: 0, weapons: {}, cur: 'fists', armor: 0, packages: 0, missions: 0, kills: 0, pvpKills: 0, pvpDeaths: 0, playSec: 0, bank: 0, pos: NEWBIE_POS.slice(), rp: emptyRP(), look: emptyLook(), career: null });
const Store = {
  file: path.join(cfg.dataDir, 'accounts.json'), db: { users: {} }, dirty: false,
  load() { try { this.db = JSON.parse(fs.readFileSync(this.file, 'utf8')); if (!this.db.users) this.db.users = {}; } catch (e) { if (fs.existsSync(this.file)) { fs.copyFileSync(this.file, this.file + '.corrupt-' + Date.now()); log('! accounts.json unreadable, backup kept'); } } },
  flush() { if (!this.dirty) return; this.dirty = false; const tmp = this.file + '.tmp'; try { fs.writeFileSync(tmp, JSON.stringify(this.db)); fs.renameSync(tmp, this.file); } catch (e) { log('! save failed', e.message); this.dirty = true; } },
  get(name) { return this.db.users[String(name).toLowerCase()]; },
  mark() { this.dirty = true; },
};
Store.load();
// weapon reset epoch: every account remembers the epoch it was last "cleaned" at. Raising WEAPON_EPOCH (env) or running /clearguns takes all
// weapons from every account -- online players at once, offline / vault-restored accounts at their next login. State file keeps the live value on disk hosts.
// ---- vehicle speed multipliers set by admins (/speed): g = all vehicles, t = per vehicle type or group ("car" / "bike"). Sent to every client in the world message.
const SPD = { g: 1, t: {} }; const SPD_MIN = 0.2, SPD_MAX = 5;
function loadSpeed(o) { try { if (typeof o.g === 'number' && isFinite(o.g)) SPD.g = clamp(o.g, SPD_MIN, SPD_MAX); if (o.t && typeof o.t === 'object') for (const k of Object.keys(o.t).slice(0, 64)) if (/^[a-z0-9_]{2,24}$/.test(k) && typeof o.t[k] === 'number' && isFinite(o.t[k])) SPD.t[k] = clamp(o.t[k], SPD_MIN, SPD_MAX); } catch (e) { } }
if (E.VEHICLE_SPEED && isFinite(parseFloat(E.VEHICLE_SPEED))) SPD.g = clamp(parseFloat(E.VEHICLE_SPEED), SPD_MIN, SPD_MAX);
const STATE_FILE = path.join(cfg.dataDir, 'state.json');
try { const st = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')); if (st && st.weaponEpoch > cfg.weaponEpoch) cfg.weaponEpoch = st.weaponEpoch | 0; if (st && st.speed) loadSpeed(st.speed); } catch (e) { }
// guns are sold only in the gun shop now: this built-in floor strips every account's weapons once (at its next login / at start-up), whatever WEAPON_EPOCH says
const WEAPON_FLOOR = 20261212; if (cfg.weaponEpoch < WEAPON_FLOOR) cfg.weaponEpoch = WEAPON_FLOOR;
function saveState() { try { fs.writeFileSync(STATE_FILE, JSON.stringify({ weaponEpoch: cfg.weaponEpoch, speed: SPD })); } catch (e) { } }
function stripWeapons(u) { const p = u.profile, n = p.weapons && typeof p.weapons === 'object' ? Object.keys(p.weapons).length : 0; p.weapons = {}; p.cur = 'fists'; u.wEpoch = cfg.weaponEpoch; Store.mark(); return n; }
function epochCheck(u) { if ((u.wEpoch | 0) < cfg.weaponEpoch) { const n = stripWeapons(u); log('~ weapons removed (epoch ' + cfg.weaponEpoch + ') from', u.name, '(' + n + ')'); return true; } return false; }
for (const k in Store.db.users) epochCheck(Store.db.users[k]);
// accounts made before the RP economy: everybody restarts from $0 as a newbie (weapons / stats are kept)
for (const k in Store.db.users) { const pr = Store.db.users[k].profile; if (pr && !pr.rp) { pr.money = 0; pr.rp = emptyRP(); pr.pos = NEWBIE_POS.slice(); Store.mark(); } }
setInterval(() => Store.flush(), 4000).unref();
// rolling backups of the account file (startup + every 6 h, newest 24 kept) — a 24/7 server should survive a bad edit or a corrupted disk write
function backupAccounts() {
  try {
    if (!fs.existsSync(Store.file)) return; const dir = path.join(cfg.dataDir, 'backup'); fs.mkdirSync(dir, { recursive: true });
    const d = new Date(), p2 = n => String(n).padStart(2, '0'), stamp = d.getFullYear() + p2(d.getMonth() + 1) + p2(d.getDate()) + '-' + p2(d.getHours()) + p2(d.getMinutes());
    fs.copyFileSync(Store.file, path.join(dir, 'accounts-' + stamp + '.json'));
    const old = fs.readdirSync(dir).filter(f => /^accounts-\d{8}-\d{4}\.json$/.test(f)).sort(); while (old.length > 24) fs.unlinkSync(path.join(dir, old.shift()));
  } catch (e) { log('! backup failed', e.message); }
}
backupAccounts(); setInterval(() => { Store.flush(); backupAccounts(); }, 6 * 3600 * 1000).unref();

function hashPw(pw, salt) { return crypto.scryptSync(pw, salt, 64, { N: 16384, r: 8, p: 1 }); }
function makeUser(name, pw) { const salt = crypto.randomBytes(16); return { name, salt: salt.toString('hex'), hash: hashPw(pw, salt).toString('hex'), created: Date.now(), lastLogin: 0, profile: DEFAULT_PROFILE(), bank: { t: Date.now(), tokens: 40000 }, sus: 0, wEpoch: cfg.weaponEpoch }; }
function checkPw(u, pw) { try { const h = hashPw(pw, Buffer.from(u.salt, 'hex')), x = Buffer.from(u.hash, 'hex'); return h.length === x.length && crypto.timingSafeEqual(h, x); } catch (e) { return false; } }

// ---------------------------------------------------------------- vault: a signed copy of the account that lives in the player's own browser
// Hosts with a throw-away disk (Render free plan, Heroku, ...) wipe accounts.json on every restart. The server therefore hands each player an
// HMAC-signed snapshot of their account (name, password hash, profile, anti-cheat banks). If the account is unknown at login/register the client
// sends the snapshot back together with the password; a valid signature + correct password recreates the account. Set VAULT_SECRET (>=16 chars) on
// such hosts so the signature key survives restarts; on a normal disk the key is generated once and kept in <dataDir>/vault.key.
const VAULT_KEY = (() => {
  if (E.VAULT_SECRET && E.VAULT_SECRET.length >= 16) return crypto.createHash('sha256').update(String(E.VAULT_SECRET)).digest();
  const f = path.join(cfg.dataDir, 'vault.key'); let k = null;
  try { k = Buffer.from(fs.readFileSync(f, 'utf8').trim(), 'hex'); } catch (e) { }
  if (!k || k.length < 16) { k = crypto.randomBytes(32); try { fs.writeFileSync(f, k.toString('hex'), { mode: 0o600 }); } catch (e) { } }
  return k;
})();
const vaultSign = body => crypto.createHmac('sha256', VAULT_KEY).update(body).digest('base64url');
function vaultOf(u) {
  try { const body = Buffer.from(JSON.stringify({ v: 1, n: u.name, s: u.salt, h: u.hash, c: u.created, t: Date.now(), p: u.profile, b: u.bank, g: u.giftDebt || 0, x: u.xpBank || null, u: u.sus || 0, e: u.wEpoch | 0, f: Array.isArray(u.fr) ? u.fr : [], bk: Array.isArray(u.bl) ? u.bl : [], dl: u.dl && u.dl.d > 0 ? { d: u.dl.d | 0, s: u.dl.s | 0 } : null })).toString('base64url'); return body + '.' + vaultSign(body); } catch (e) { return ''; }
}
function vaultRead(str, key) {
  if (typeof str !== 'string' || str.length < 20 || str.length > 60000) return null; const i = str.indexOf('.'); if (i < 1) return null;
  const body = str.slice(0, i), a = Buffer.from(str.slice(i + 1)), b = Buffer.from(vaultSign(body)); if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  let d; try { d = JSON.parse(Buffer.from(body, 'base64url').toString('utf8')); } catch (e) { return null; }
  if (!d || d.v !== 1 || typeof d.n !== 'string' || d.n.toLowerCase() !== key || typeof d.s !== 'string' || typeof d.h !== 'string' || !d.p || typeof d.p !== 'object') return null; return d;
}
function tryRestore(key, pass, vault, stamp) { // recreate a forgotten account from its signed snapshot (needs the right password, or a valid session token whose password-hash stamp matches)
  if (!vault || Store.get(key)) return null; const d = vaultRead(vault, key); if (!d) return null;
  const u = { name: d.n, salt: d.s, hash: d.h, created: d.c || Date.now(), lastLogin: Date.now(), profile: d.p, bank: d.b && typeof d.b.tokens === 'number' ? d.b : { t: Date.now(), tokens: 40000 }, giftDebt: d.g || 0, sus: d.u || 0, wEpoch: d.e | 0 };
  if (d.dl && Number.isInteger(d.dl.d) && Number.isInteger(d.dl.s) && d.dl.d > 0 && d.dl.s > 0 && d.dl.s < 100000) u.dl = { d: d.dl.d, s: d.dl.s }; // daily-reward streak survives a wiped server disk
  if (d.x) u.xpBank = d.x; if (Array.isArray(d.f)) u.fr = d.f.filter(k => typeof k === 'string' && k.length < 40).slice(0, 50); if (Array.isArray(d.bk)) u.bl = d.bk.filter(k => typeof k === 'string' && k.length < 40).slice(0, 50); if (stamp) { if (String(u.hash).slice(0, 12) !== stamp) return null; } else if (!checkPw(u, pass)) return null;
  Store.db.users[key] = u; Store.mark(); Store.flush(); log('↺ account restored from vault', u.name); return u;
}

// profile validation: the client reports its progress, the server sanity-checks it.
// Money, bag contents and cars are all valued together ("net worth"); net worth may only rise as fast as a human could plausibly earn it.
const RP_RATE = 200, RP_BANK = 100000; // $/s allowance, banked burst
const rpClamp = (v, a, b, d) => (typeof v === 'number' && isFinite(v)) ? clamp(v, a, b) : d;
// ---- car tuning (mods): per owned car { e,t,w,b,y,s,n: level, f,h,k: option index, u: 0 = none else 0x1000000|rgb }. Levels are clamped to the catalogue; the paid value counts as net worth (rpWorth) so mods cannot be invented for free.
const MODK = ['e', 't', 'w', 'b', 'y', 's', 'n'], MODSEL = ['f', 'h', 'k'];
function cleanMods(m) {
  const r = {}; if (!m || typeof m !== 'object') return r;
  for (const k of MODK) { const n = RPD.mods[k].lv.length, v = Math.floor(rpClamp(m[k], 0, n, 0)); if (v) r[k] = v; }
  for (const k of MODSEL) { const n = RPD.mods[k].lv.length - 1, v = Math.floor(rpClamp(m[k], 0, n, 0)); if (v) r[k] = v; }
  const u = Math.floor(rpClamp(m.u, 0, 0x1ffffff, 0)); if (u >= 0x1000000) r.u = u; if (m.q) r.q = 1;
  return r;
}
function modValue(t, m) {
  if (!m) return 0; const P = RPD.cars[t].price; let v = 0;
  for (const k of MODK) for (let i = 0; i < (m[k] | 0); i++) v += RPD.mods[k].lv[i].pct * P;
  for (const k of MODSEL) if (m[k]) v += RPD.mods[k].lv[m[k]].pct * P;
  if (m.u) v += RPD.mods.u.pct * P; return v;
}
function cleanRP(o, old) {
  const r = emptyRP(); if (!o || typeof o !== 'object') return old || r;
  if (o.inv && typeof o.inv === 'object') for (const k of Object.keys(o.inv)) { const it = RPD.items[k]; if (!it) continue; const n = Math.floor(rpClamp(o.inv[k], 0, 9999, 0)); if (n > 0) r.inv[k] = it.unique ? 1 : n; }
  let wt = 0, cap = RPD.bag.base; for (const k in r.inv) { wt += RPD.items[k].w * r.inv[k]; if (RPD.items[k].bag) cap += RPD.items[k].bag; }
  if (wt > cap + 15) return null; // more than the bag can physically hold
  if (Array.isArray(o.cars)) { const ids = new Set(); for (const c of o.cars.slice(0, 12)) { if (!c || !RPD.cars[c.t]) continue; let id = Math.floor(rpClamp(c.id, 1, 1e9, 0)); if (!id || ids.has(id)) continue; ids.add(id); r.cars.push({ id, t: c.t, c: Math.floor(rpClamp(c.c, 0, 0xffffff, 0xffffff)), hp: rpClamp(c.hp, 0, 100, 100), wr: c.wr ? 1 : 0, m: cleanMods(c.m) }); } }
  r.xp = Math.floor(rpClamp(o.xp, 0, 1e7, 0)); r.card = Math.floor(rpClamp(o.card, 0, 3, 0)); r.st = o.st ? 1 : 0;
  if (Array.isArray(o.n)) r.n = [0, 1, 2].map(i => Math.round(rpClamp(o.n[i], 0, 100, 100)));
  r.seq = Math.floor(rpClamp(o.seq, 1, 1e9, 1)); for (const c of r.cars) r.seq = Math.max(r.seq, c.id + 1);
  if (o.s && typeof o.s === 'object') for (const k in r.s) r.s[k] = Math.floor(rpClamp(o.s[k], 0, 1e9, 0));
  // work cards are bought with level: tier 2 needs level 4, tier 3 needs level 9 — and a card can never be dropped or skipped upward by more than one tier at a time
  const K = RPD.levels.k, lvl = 1 + Math.floor(Math.sqrt(r.xp / K)); const maxCard = lvl >= RPD.levels.card3.lvl ? 3 : lvl >= RPD.levels.card2.lvl ? 2 : 1; if (r.card > maxCard) r.card = maxCard; if (old && r.card > old.card + 1) r.card = old.card + 1;
  if (old && old.st) r.st = 1; // the starter pack can be claimed once per account
  return r;
}
function rpWorth(rp, money) { let v = money; for (const k in rp.inv) v += RPD.items[k].p * rp.inv[k]; for (const c of rp.cars) v += (RPD.cars[c.t].price + modValue(c.t, c.m)) * RPD.carResale; return v; }
// ---- FASHION HOUSE: skins + wearables. 'o' = ids the account owns, 's' = skin worn (null = CJ), 'e' = { slot: item id } worn.
// Ownership can only grow; every id must exist in the catalogue; the catalogue value of what a client claims counts as net worth (see sanitizeProfile),
// so something the account did not pay for is treated as invented income and clamped like any other.
const FA = RPD.fashion || { slots: [], skins: [], items: [] }, FA_SK = {}, FA_IT = {}; for (const s of FA.skins) FA_SK[s.id] = s; for (const i of FA.items) FA_IT[i.id] = i;
function emptyLook() { return { s: null, o: [], e: {} }; }
function cleanLook(o, old) {
  const base = old && typeof old === 'object' ? old : emptyLook(), r = { s: null, o: Array.isArray(base.o) ? base.o.filter(id => FA_SK[id] || FA_IT[id]) : [], e: {} }, own = new Set(r.o);
  if (!o || typeof o !== 'object') { r.s = base.s && FA_SK[base.s] ? base.s : null; for (const sl in (base.e || {})) if (FA_IT[base.e[sl]] && FA_IT[base.e[sl]].slot === sl) r.e[sl] = base.e[sl]; return r; } // an older client that sends no look keeps the saved one
  if (Array.isArray(o.o)) for (const id of o.o.slice(0, 400)) if (typeof id === 'string' && (FA_SK[id] || FA_IT[id]) && !own.has(id)) { own.add(id); r.o.push(id); }
  if (typeof o.s === 'string' && FA_SK[o.s] && own.has(o.s)) r.s = o.s;
  if (o.e && typeof o.e === 'object') for (const sl of FA.slots) { const id = o.e[sl]; if (typeof id === 'string' && FA_IT[id] && FA_IT[id].slot === sl && own.has(id)) r.e[sl] = id; }
  return r;
}
function lookWorth(L) { let v = 0; if (L && Array.isArray(L.o)) for (const id of L.o) v += (FA_SK[id] || FA_IT[id] || { p: 0 }).p; return v; }
const lookPub = L => L ? { s: L.s || null, e: L.e || {} } : { s: null, e: {} };

// ================================================================
//  CAREERS — police / doctor / mechanic. Only an admin can give one (/career name job, or the admin panel's career tab). It is stored in the
//  account (and so in its signed vault copy) and a client can never write it: sanitizeProfile keeps the stored value. On duty = uniform + skills + salary.
// ================================================================
const CAREERS = { police: { n: 'ตำรวจ', ic: '🚓', pay: 500 }, doctor: { n: 'หมอ', ic: '🩺', pay: 550 }, mechanic: { n: 'ช่างซ่อม', ic: '🔧', pay: 400 } };
const CAREER_WORDS = { police: 'police', cop: 'police', 'ตำรวจ': 'police', doctor: 'doctor', doc: 'doctor', 'หมอ': 'doctor', mechanic: 'mechanic', mech: 'mechanic', 'ช่าง': 'mechanic', 'ช่างซ่อม': 'mechanic', none: null, off: null, remove: null, 'ถอด': null, 'ไม่มี': null };
const parseCareer = w => { w = String(w || '').trim().toLowerCase(); return Object.prototype.hasOwnProperty.call(CAREER_WORDS, w) ? CAREER_WORDS[w] : undefined; }; // undefined = not a career word, null = remove
const careerOf = u => { const k = cfg.careers[String(u.name).toLowerCase()] || (u.profile && u.profile.career); return CAREERS[k] ? k : null; };
const SALARY_SEC = Math.max(5, +E.CAREER_SALARY_SEC || 300), CUFF_MS = 120000, CUFF_ESC_MS = 180000, JAIL_S = 100, SVC_CAP_HOUR = 4000, SVC_PAY = { heal: 200, rev: 400, repair: 250, jail: 300 };
function dutyOff(c, quiet) { if (!c.duty) return; c.duty = false; c.dutyAcc = 0; for (const v of clients.values()) if (v.cuff && v.cuff.by === c.id) uncuff(v, 'ตำรวจออกจากเวร'); if (!quiet) bcast({ t: 'cduty', id: c.id, cr: careerOf(c.u) || '', du: 0 }); rosterDirty = true; }
function uncuff(v, why) { if (!v.cuff) return; v.cuff = null; send(v, { t: 'cuff', on: 0, why: why || '' }); bcast({ t: 'cuffst', id: v.id, on: 0 }); }
function jailGo(v, secs, by) { // lock a player in the cells of the police station for secs seconds (also survives a reconnect)
  const now = Date.now(); secs = clamp(Math.floor(secs) || JAIL_S, 10, 1800); if (v.cuff) uncuff(v, 'ส่งเข้าห้องขัง'); if (v.ride) rideEnd(v, 'ถูกจับเข้าคุก');
  v.jail = { until: now + secs * 1000, by: by ? by.name : '' }; v.u.jailUntil = v.jail.until; Store.mark(); const w = RPD.work && RPD.work.police; if (w) v.tpTo = { x: w.x, z: w.z, until: now + TP.WAIT };
  send(v, { t: 'jail', on: 1, s: secs, by: by ? by.name : '' }); sys('🔒 ' + v.name + ' ถูกจับเข้าห้องขัง ' + secs + ' วินาที' + (by ? ' (โดย ' + by.name + ')' : '')); log('~ jail', v.name, secs + 's', by ? 'by ' + by.name : '');
}
function jailFree(v, why) { if (!v.jail) return; v.jail = null; v.u.jailUntil = 0; Store.mark(); const w = RPD.work && RPD.work.police; if (w) v.tpTo = { x: w.x, z: w.z, until: Date.now() + TP.WAIT }; send(v, { t: 'jail', on: 0, why: why || '' }); log('~ jail end', v.name, why || ''); }
function setCareer(u, cr, by) {
  const old = careerOf(u); u.profile.career = cr; Store.mark(); Store.flush(); const t = online.get(u.name.toLowerCase());
  if (t) { if (old !== careerOf(u)) dutyOff(t); send(t, { t: 'career', cr: careerOf(u) || '' }); pushVault(t); rosterDirty = true; if (cr) send(t, { t: 'chat', id: 0, name: 'ระบบ', m: '🎖 คุณได้รับอาชีพ ' + CAREERS[cr].ic + ' ' + CAREERS[cr].n + ' จากแอดมิน (ติดบัญชีถาวร) — ไปเข้าเวรที่' + (RPD.work && RPD.work[cr] ? RPD.work[cr].n : 'ที่ทำงาน') + ' (กด U)' }); }
  log('* career', u.name, old || '-', '->', cr || '-', 'by', by ? by.name : 'console');
  return { online: !!t, env: !!cfg.careers[String(u.name).toLowerCase()] };
}
function svcPay(c, v, kind) { // a service was really delivered (the patient's / owner's client confirmed it was needed): small bonus, capped per hour
  const now = Date.now(), n = SVC_PAY[kind] | 0; if (!n || !c.duty) return; c.svcPaid = (c.svcPaid || []).filter(e => now - e[0] < 3600000); const sum = c.svcPaid.reduce((a, e) => a + e[1], 0); if (sum + n > SVC_CAP_HOUR) return;
  const key = v.id + ':' + kind; c.svcT = c.svcT || {}; if (now - (c.svcT[key] || 0) < 60000) return; c.svcT[key] = now; c.svcPaid.push([now, n]);
  deliver(c, { k: 'money', n }, CAREERS[careerOf(c.u)].ic + ' ค่าบริการ'); log('~ service', kind, c.name, '->', v.name, '$' + n);
}
function careerAct(c, cr, m) {
  const k = String(m.k || ''), v = clients.get(m.to | 0), now = Date.now(); if (!v || v === c || !v.st || !c.st) return;
  const dist = Math.hypot(c.st.p[0] - v.st.p[0], c.st.p[2] - v.st.p[2]);
  if (cr === 'police' && k === 'cuff') {
    if (dist > 5) return sys('ผู้ต้องสงสัยอยู่ไกลเกินไป (ต้องอยู่ใกล้ไม่เกิน 5 ม.)', c);
    if (v.cuff) { if (v.cuff.by === c.id) { uncuff(v, 'ตำรวจปล่อยตัว'); sys('🔓 ปลดกุญแจมือ ' + v.name, c); } return; }
    if (!v.alive || v.ride || isAdminC(v) || v.st.c || v.jail) return sys('ใส่กุญแจมือคนนี้ไม่ได้ (ต้องไม่อยู่ในรถ ไม่ได้อยู่ในคุก และไม่ใช่แอดมิน)', c);
    v.cuff = { by: c.id, until: now + CUFF_MS }; send(v, { t: 'cuff', on: 1, by: c.name, bid: c.id, s: CUFF_MS / 1000 }); bcast({ t: 'cuffst', id: v.id, on: 1 }); sys('🔗 ' + c.name + ' ใส่กุญแจมือ ' + v.name); log('~ cuff', c.name, '->', v.name);
  } else if (cr === 'police' && k === 'escort') { // the suspect walks behind the officer until released / jailed
    if (!v.cuff || v.cuff.by !== c.id) return; v.cuff.esc = !v.cuff.esc; if (v.cuff.esc) v.cuff.until = now + CUFF_ESC_MS; send(v, { t: 'cuffesc', on: v.cuff.esc ? 1 : 0 }); sys(v.cuff.esc ? '🚶 คุมตัว ' + v.name + ' เดินตามคุณ (กด X อีกครั้งเพื่อให้หยุด)' : '✋ ให้ ' + v.name + ' หยุดอยู่กับที่', c);
  } else if (cr === 'police' && k === 'jail') { // only at the police station, only a suspect this officer has cuffed
    const wk = RPD.work && RPD.work.police, q = c.st.p; if (!wk || !(Math.hypot(q[0] - wk.x, q[2] - wk.z) <= wk.r + 6)) return sys('ต้องพาตัวมาที่สถานีตำรวจก่อนถึงจะส่งเข้าห้องขังได้', c);
    if (!v.cuff || v.cuff.by !== c.id) return sys('ต้องเป็นคนที่คุณใส่กุญแจมืออยู่เท่านั้น', c); if (dist > 8) return sys('ผู้ต้องหาอยู่ไกลเกินไป', c);
    jailGo(v, JAIL_S, c); svcPay(c, v, 'jail');
  } else if (cr === 'police' && k === 'fine') {
    const n = clamp(Math.floor(num(m.n)), 50, 5000); if (dist > 10) return sys('ผู้ถูกปรับอยู่ไกลเกินไป', c); c.fineT = c.fineT || {}; if (now - (c.fineT[v.id] || 0) < 20000) return sys('เพิ่งออกใบสั่งให้คนนี้ รอสักครู่', c); c.fineT[v.id] = now; v.fineLog = (v.fineLog || []).filter(e => now - e[0] < 600000); if (v.fineLog.reduce((a, e) => a + e[1], 0) + n > 5000) return sys('คนนี้ถูกปรับไปแล้วเมื่อสักครู่ (สูงสุด $5,000 ต่อ 10 นาที)', c); v.fineLog.push([now, n]);
    send(v, { t: 'fined', n, by: c.name }); sys('🧾 ออกใบสั่ง ' + v.name + ' ' + money$(n) + ' แล้ว', c); log('~ fine', c.name, '->', v.name, n);
  } else if (cr === 'doctor' && k === 'heal') {
    if (dist > 5) return sys('ผู้ป่วยอยู่ไกลเกินไป (ต้องอยู่ใกล้ไม่เกิน 5 ม.)', c);
    c.actT = c.actT || {}; if (now - (c.actT.heal || 0) < 2500) return; c.actT.heal = now;
    v.svc = { by: c.id, k: v.alive ? 'heal' : 'rev', t: now }; send(v, { t: v.alive ? 'cheal' : 'crev', by: c.name });
  } else if (cr === 'mechanic' && k === 'repair') {
    if (v.car == null || !v.st.c || dist > 9) return sys('ไม่พบรถของผู้เล่นคนนี้ในระยะ', c);
    c.actT = c.actT || {}; if (now - (c.actT.repair || 0) < 3000) return; c.actT.repair = now;
    v.svc = { by: c.id, k: 'repair', t: now }; send(v, { t: 'crepair', by: c.name });
  }
}
function bankOf(u) { const now = Date.now(), b = u.bank || (u.bank = { t: now, tokens: 40000 }); b.tokens = Math.min(RP_BANK * 2, b.tokens + (now - b.t) / 1000 * RP_RATE); b.t = now; return b; }
const CREDIT_TTL = 30 * 60 * 1000;
function sanitizeProfile(u, p) {
  const old = u.profile, out = Object.assign({}, old); if (!p || typeof p !== 'object') return old;
  const now = Date.now(), b = u.bank || (u.bank = { t: now, tokens: 40000 }); b.tokens = Math.min(RP_BANK, b.tokens + (now - b.t) / 1000 * RP_RATE); b.t = now;
  const oldRP = old.rp || emptyRP(), oldLook = cleanLook(old.look, null); let newLook = cleanLook(p.look, oldLook), newRP = cleanRP(p.rp, oldRP); let m = typeof p.money === 'number' && isFinite(p.money) ? clamp(Math.floor(p.money), 0, 99999999) : old.money;
  const oldBk = old.bank | 0; let bk = typeof p.bank === 'number' && isFinite(p.bank) ? clamp(Math.floor(p.bank), 0, 99999999) : oldBk; // bank balance: counted in net worth, so a deposit / withdraw changes nothing and an invented balance needs allowance like any other income
  if (!newRP) { u.sus = (u.sus || 0) + 1; log('! bag overweight for', u.name); newRP = oldRP; m = old.money; bk = oldBk; newLook = oldLook; }
  else {
    const grant = (!oldRP.st && newRP.st) ? RPD.starter.money + RPD.cars[RPD.starter.car].price * RPD.carResale : 0;
    let rise = rpWorth(newRP, m + bk) + lookWorth(newLook) - rpWorth(oldRP, old.money + oldBk) - lookWorth(oldLook) - grant;
    if (u.credit > 0 && now - (u.creditT || 0) > CREDIT_TTL) u.credit = 0; // an unclaimed admin grant does not stay valid forever
    if (rise > 0 && u.credit > 0) { const use = Math.min(u.credit, rise); u.credit -= use; rise -= use; } // admin grants are spent first, so they never eat the normal earning allowance
    if (rise > 0) { if (rise > b.tokens + 1) { u.sus = (u.sus || 0) + 1; log('! net-worth clamp for', u.name, '+' + Math.round(rise), '(allowed ' + Math.floor(b.tokens) + ')'); newRP = oldRP; m = old.money; bk = oldBk; newLook = oldLook; } else b.tokens -= rise; } else if (rise < 0 && u.giftDebt > 0) { const rf = Math.min(u.giftDebt, -rise); u.giftDebt -= rf; b.tokens += rf; } // gifts: the giver's allowance was debited when the gift was sent; it comes back as the bag really gets lighter
    // XP can only rise at a human pace (a rare jewel craft is ~60 XP) — otherwise the work card tiers could be faked
    const dx = newRP.xp - oldRP.xp; if (dx > 0) { const bx = u.xpBank || (u.xpBank = { t: now, v: 1500 }); bx.v = Math.min(4000, bx.v + (now - bx.t) / 1000 * 25); bx.t = now; if (dx > bx.v + 1) { newRP = Object.assign({}, newRP, { xp: oldRP.xp, card: Math.min(newRP.card, oldRP.card) }); u.sus = (u.sus || 0) + 1; log('! xp clamp for', u.name); } else bx.v -= dx; }
  }
  out.money = m; out.bank = bk; out.rp = newRP; out.look = newLook;
  if (p.weapons && typeof p.weapons === 'object') { const w = {}; for (const k of Object.keys(p.weapons)) { if (!WEAPONS[k] || k === 'fists' || k === 'car' || k === 'expl') continue; const a = p.weapons[k]; if (!Array.isArray(a)) continue; w[k] = [clamp(Math.floor(num(a[0])), 0, 99), clamp(Math.floor(num(a[1])), 0, 500)]; } out.weapons = w; }
  if (typeof p.cur === 'string' && (p.cur === 'fists' || out.weapons[p.cur])) out.cur = p.cur;
  out.armor = clamp(Math.round(num(p.armor, old.armor)), 0, 100);
  out.packages = clamp(Math.floor(num(p.packages, old.packages)), 0, 999); out.missions = clamp(Math.floor(num(p.missions, old.missions)), 0, 99999); out.kills = clamp(Math.floor(num(p.kills, old.kills)), 0, 9999999);
  if (Array.isArray(p.pos) && p.pos.length === 2 && isFinite(p.pos[0]) && isFinite(p.pos[1]) && Math.abs(p.pos[0]) < 2500 && Math.abs(p.pos[1]) < 2500) out.pos = [Math.round(p.pos[0] * 10) / 10, Math.round(p.pos[1] * 10) / 10];
  u.profile = out; Store.mark(); return out;
}

// ---------------------------------------------------------------- sessions + brute-force throttles
// Sessions are signed tokens (HMAC with a key derived from VAULT_SECRET / vault.key), not entries in memory, so a restart or a redeploy of the
// server does not log anybody out. A token carries the account, the admin flag, the expiry and a stamp of the password hash (a new password kills old tokens).
const SESSION_KEY = crypto.createHmac('sha256', VAULT_KEY).update('session-v1').digest();
const sessMac = body => crypto.createHmac('sha256', SESSION_KEY).update(body).digest('base64url');
function newSession(key, adm) { const u = Store.db.users[key]; const body = Buffer.from(JSON.stringify({ k: key, a: adm ? 1 : 0, e: Date.now() + cfg.sessionDays * 864e5, p: u ? String(u.hash).slice(0, 12) : '' })).toString('base64url'); return body + '.' + sessMac(body); }
function readSessionRaw(tok) { // signature + expiry only: does not need the account to still exist on this server
  try {
    tok = String(tok || ''); const i = tok.indexOf('.'); if (i < 1 || tok.length > 600) return null; const body = tok.slice(0, i), mac = tok.slice(i + 1), want = sessMac(body);
    if (mac.length !== want.length || !crypto.timingSafeEqual(Buffer.from(mac), Buffer.from(want))) return null;
    const d = JSON.parse(Buffer.from(body, 'base64url').toString('utf8')); if (!d || !(d.e > Date.now()) || typeof d.k !== 'string') return null; return { key: d.k, adm: !!d.a, p: String(d.p || '') };
  } catch (e) { return null; }
}
function readSession(tok) {
  try {
    tok = String(tok || ''); const i = tok.indexOf('.'); if (i < 1 || tok.length > 600) return null; const body = tok.slice(0, i), mac = tok.slice(i + 1), want = sessMac(body);
    if (mac.length !== want.length || !crypto.timingSafeEqual(Buffer.from(mac), Buffer.from(want))) return null;
    const d = JSON.parse(Buffer.from(body, 'base64url').toString('utf8')); if (!d || !(d.e > Date.now())) return null;
    const u = Store.db.users[d.k]; if (!u || (d.p && String(u.hash).slice(0, 12) !== d.p)) return null; return { key: d.k, adm: !!d.a };
  } catch (e) { return null; }
}
// the account named "admin" (ADMIN_LOGIN_NAMES) that logs in with the ADMIN_CODE as its password is admin straight away — checked only after the normal login succeeded.
// Nobody else is admin just because of their password, and the reserved name can only be registered with that password.
const sha = x => crypto.createHash('sha256').update(String(x)).digest();
const adminLogin = (key, p) => cfg.adminCode.length >= 8 && (cfg.adminNames || []).includes(key) && crypto.timingSafeEqual(sha(p), sha(cfg.adminCode));
const reservedName = key => cfg.adminCode.length >= 8 && (cfg.adminNames || []).includes(key);
const throttle = new Map(); // key -> {n, t, lock}
function tooMany(key) { const r = throttle.get(key); return r && r.lock > Date.now(); }
function fail(key, limit = 6, lockMs = 90000) { const n = Date.now(); let r = throttle.get(key); if (!r || n - r.t > 600000) r = { n: 0, t: n, lock: 0 }; r.n++; if (r.n >= limit) { r.lock = n + lockMs; r.n = 0; r.t = n; } throttle.set(key, r); }
const regLog = new Map(); // ip -> [timestamps]
setInterval(() => { const n = Date.now(); for (const [k, r] of throttle) if (n - r.t > 900000 && r.lock < n) throttle.delete(k); for (const [k, a] of regLog) { const f = a.filter(t => n - t < 36e5); if (f.length) regLog.set(k, f); else regLog.delete(k); } }, 120000).unref();

// ---------------------------------------------------------------- HTTP: game page + JSON API
const files = {}; // cached compressed game page
function loadGame() {
  if (!gamePath) { log('! no game file found (put game.html in server/public/index.html)'); return; }
  const raw = fs.readFileSync(gamePath), st = fs.statSync(gamePath); files.etag = '"' + st.size.toString(36) + '-' + Math.floor(st.mtimeMs).toString(36) + '"'; files.raw = raw;
  zlib.gzip(raw, { level: 6 }, (e, b) => { if (!e) { files.gz = b; log('game page gzip ready:', (b.length / 1048576).toFixed(1), 'MB (raw ' + (raw.length / 1048576).toFixed(1) + ' MB)'); } });
  zlib.brotliCompress(raw, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 6, [zlib.constants.BROTLI_PARAM_SIZE_HINT]: raw.length } }, (e, b) => { if (!e) { files.br = b; log('game page brotli ready:', (b.length / 1048576).toFixed(1), 'MB'); } });
}
loadGame();
function readBody(req, cb, max = 2048) { let s = '', done = false; req.on('data', c => { s += c; if (s.length > max && !done) { done = true; req.destroy(); } }); req.on('end', () => { if (done) return; try { cb(JSON.parse(s || '{}')); } catch (e) { cb(null); } }); }
function json(res, code, obj) { const b = JSON.stringify(obj); res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' }); res.end(b); }
function profileOut(u) { return Object.assign({}, u.profile, { career: careerOf(u) }); }
const online = new Map(); // account key -> client
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET,POST', 'Access-Control-Allow-Headers': 'Content-Type', 'Access-Control-Max-Age': '600' }); return res.end(); }
  if ((req.method === 'GET' || req.method === 'HEAD') && (url === '/' || url === '/index.html' || url === '/game.html')) {
    if (!files.raw) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('game file not found on the server'); }
    const ae = String(req.headers['accept-encoding'] || ''), h = { 'Content-Type': 'text/html; charset=utf-8', 'ETag': files.etag, 'Cache-Control': 'no-cache', 'Vary': 'Accept-Encoding' };
    if (req.headers['if-none-match'] === files.etag) { res.writeHead(304, h); return res.end(); }
    let body = files.raw; if (/\bbr\b/.test(ae) && files.br) { h['Content-Encoding'] = 'br'; body = files.br; } else if (/\bgzip\b/.test(ae) && files.gz) { h['Content-Encoding'] = 'gzip'; body = files.gz; }
    h['Content-Length'] = body.length; res.writeHead(200, h); return res.end(req.method === 'HEAD' ? undefined : body);
  }
  if (url === '/favicon.ico') { res.writeHead(204); return res.end(); }
  if (req.method === 'GET' && url === '/api/status') return json(res, 200, { ok: true, name: cfg.serverName, players: clients.size, max: cfg.maxPlayers, register: cfg.allowRegister });
  if (req.method === 'POST' && url === '/api/resume') { // a player whose session is still valid but whose account this server forgot (wiped disk after a restart) hands back its signed copy
    const ip = ipOf(req);
    return readBody(req, b => {
      if (!b || typeof b.token !== 'string') return json(res, 400, { ok: false });
      if (tooMany('ip:' + ip)) return json(res, 429, { ok: false });
      const raw = readSessionRaw(b.token); if (!raw || !raw.p) return json(res, 401, { ok: false, why: 'token' });
      if (Store.db.users[raw.key]) return json(res, 200, { ok: !!readSession(b.token), same: true }); // nothing to restore (or the name now belongs to somebody else)
      const ru = tryRestore(raw.key, null, b.vault, raw.p); if (!ru) { fail('ip:' + ip, 20); return json(res, 200, { ok: false, why: 'vault' }); }
      epochCheck(ru); return json(res, 200, { ok: true, restored: true, vault: vaultOf(ru) });
    }, 65536);
  }
  if (req.method === 'POST' && (url === '/api/login' || url === '/api/register')) {
    const ip = ipOf(req), reg = url === '/api/register';
    return readBody(req, b => {
      if (!b || typeof b.user !== 'string' || typeof b.pass !== 'string') return json(res, 400, { ok: false, err: 'bad request' });
      const name = cleanText(b.user, 16), pass = b.pass.slice(0, 64), key = name.toLowerCase();
      if (tooMany('ip:' + ip) || tooMany('u:' + key)) return json(res, 429, { ok: false, err: 'ลองผิดบ่อยเกินไป รอสักครู่แล้วลองใหม่' });
      if (reg) {
        const ru = tryRestore(key, pass, b.vault); // account was forgotten by the server (wiped disk) but the browser still has its signed copy
        if (ru) { epochCheck(ru); return json(res, 200, { ok: true, token: newSession(key, adminLogin(key, pass)), name: ru.name, profile: profileOut(ru), vault: vaultOf(ru), restored: true }); }
        if (reservedName(key) && !adminLogin(key, pass)) { fail('ip:' + ip); return json(res, 403, { ok: false, err: 'ชื่อนี้ถูกสงวนไว้สำหรับแอดมิน' }); }
        if (!cfg.allowRegister) return json(res, 403, { ok: false, err: 'เซิร์ฟเวอร์นี้ปิดรับสมัครใหม่' });
        if (!NAME_RE.test(name)) return json(res, 400, { ok: false, err: 'ชื่อผู้ใช้ต้องยาว 3-16 ตัว (ตัวอักษร/ตัวเลข/_/-)' });
        if (pass.length < 6) return json(res, 400, { ok: false, err: 'รหัสผ่านต้องยาวอย่างน้อย 6 ตัว' });
        if (Store.get(name)) return json(res, 409, { ok: false, err: 'ชื่อนี้ถูกใช้แล้ว' });
        const arr = (regLog.get(ip) || []).filter(t => Date.now() - t < 36e5); if (arr.length >= cfg.registerPerHourPerIp) return json(res, 429, { ok: false, err: 'สมัครจาก IP นี้บ่อยเกินไป' }); arr.push(Date.now()); regLog.set(ip, arr);
        const u = makeUser(name, pass); u.lastLogin = Date.now(); Store.db.users[key] = u; Store.mark(); Store.flush(); log('+ new account', name);
        return json(res, 200, { ok: true, token: newSession(key, adminLogin(key, pass)), name: u.name, profile: profileOut(u), vault: vaultOf(u), isNew: true });
      }
      let restored = false, u = Store.get(name); if (!u && b.vault) { u = tryRestore(key, pass, b.vault); restored = !!u; }
      if (!u || !checkPw(u, pass)) { fail('ip:' + ip); fail('u:' + key); return json(res, 401, { ok: false, err: 'ชื่อหรือรหัสผ่านไม่ถูกต้อง' }); }
      if (u.banned) return json(res, 403, { ok: false, err: 'บัญชีนี้ถูกระงับ' });
      epochCheck(u); u.lastLogin = Date.now(); Store.mark(); return json(res, 200, Object.assign({ ok: true, token: newSession(key, adminLogin(key, pass)), name: u.name, profile: profileOut(u), vault: vaultOf(u) }, restored ? { restored: true } : {}));
    }, 65536);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('not found');
});

// ---------------------------------------------------------------- realtime room
const wss = new WebSocketServer({ noServer: true, maxPayload: 8192, perMessageDeflate: false });
const clients = new Map(); let nextId = 1;
const world = { t0: Date.now(), hour0: cfg.startHour, rain: 0, rainTarget: 0, nextWeather: Date.now() + 120000, hourOverride: null };
function worldHour() { return (world.hour0 + (Date.now() - world.t0) / 1000 * 24 / cfg.daySec) % 24; }
function setHour(h) { world.hour0 = h; world.t0 = Date.now(); }
function worldMsg() { return JSON.stringify({ t: 'world', h: +worldHour().toFixed(3), rain: world.rainTarget, sp: SPD }); }
function send(c, o) { if (c.ws.readyState === 1) { try { c.ws.send(typeof o === 'string' ? o : JSON.stringify(o)); } catch (e) { } } }
function bcast(o, except) { const s = typeof o === 'string' ? o : JSON.stringify(o); for (const c of clients.values()) if (c !== except) send(c, s); }
function sys(text, to) { const m = { t: 'chat', id: 0, name: '', m: text, sys: 1 }; if (to) send(to, m); else bcast(m); }
function pub(c) { return { id: c.id, name: c.name, k: c.u.profile.pvpKills, d: c.u.profile.pvpDeaths, ping: c.ping | 0, lk: lookPub(c.u.profile.look), cr: careerOf(c.u) || undefined, du: c.duty ? 1 : 0 }; }
function byName(n) { n = String(n).toLowerCase(); for (const c of clients.values()) if (c.name.toLowerCase() === n) return c; return null; }

server.on('upgrade', (req, sock, head) => {
  const q = new URL(req.url, 'http://x'); if (q.pathname !== '/ws') { sock.destroy(); return; }
  const s = readSession(q.searchParams.get('token')); const u = s ? Store.db.users[s.key] : null;
  wss.handleUpgrade(req, sock, head, ws => {
    if (!u) { ws.send(JSON.stringify({ t: 'err', code: 'auth', m: 'เซสชันหมดอายุ กรุณาเข้าสู่ระบบใหม่' })); return ws.close(); }
    if (u.banned) { ws.send(JSON.stringify({ t: 'err', code: 'ban', m: 'บัญชีนี้ถูกระงับ' })); return ws.close(); }
    const key = u.name.toLowerCase(); const prev = online.get(key); if (prev) { send(prev, { t: 'err', code: 'dup', m: 'มีการเข้าสู่ระบบบัญชีนี้จากที่อื่น' }); prev.ws.close(); removeClient(prev); }
    if (clients.size >= cfg.maxPlayers) { ws.send(JSON.stringify({ t: 'err', code: 'full', m: 'เซิร์ฟเวอร์เต็ม (' + cfg.maxPlayers + ' คน)' })); return ws.close(); }
    addClient(ws, u, key, ipOf(req), !!(s && s.adm));
  });
});
function addClient(ws, u, key, ip, adm) {
  const c = { id: nextId++, ws, u, key, name: u.name, ip, st: null, car: null, alive: true, protUntil: Date.now() + cfg.spawnProtectSec * 1000, ping: 0, pgN: 0, pgT: 0, bucket: 200, bt: Date.now(), lastChat: 0, chatN: [], lastFire: 0, hitBank: 40, hitT: Date.now(), lastHurtBy: null, lastSave: 0, joined: Date.now(), muted: false, dirty: false, lastSeen: Date.now() };
  if (adm) c.admin = true;
  clients.set(c.id, c); online.set(key, c);
  send(c, { t: 'welcome', id: c.id, name: c.name, admin: isAdminC(c) ? 1 : 0, profile: profileOut(u), server: { name: cfg.serverName, max: cfg.maxPlayers, hz: cfg.tickHz, daySec: cfg.daySec }, players: [...clients.values()].filter(o => o !== c).map(pub), world: { h: +worldHour().toFixed(3), rain: world.rainTarget, sp: SPD } });
  send(c, inboxOf(u)); if (pendTotal(u) > 0) send(c, { t: 'pend', a: pendTotal(u) });
  if (adm) { send(c, { t: 'adm', on: 1 }); log('* admin login for', c.name); }
  if (isAdminC(c)) send(c, { t: 'god', on: godOn(c) ? 1 : 0 });
  if ((u.jailUntil || 0) > Date.now()) { c.jail = { until: u.jailUntil, by: '' }; const w = RPD.work && RPD.work.police; if (w) c.tpTo = { x: w.x, z: w.z, until: Date.now() + TP.WAIT * 3 }; send(c, { t: 'jail', on: 1, s: Math.ceil((u.jailUntil - Date.now()) / 1000), resume: 1 }); }
  rosterDirty = true; bcast({ t: 'join', p: pub(c) }, c); sys('➜ ' + c.name + ' เข้าร่วมเกม'); log('+ join', c.name, '(' + clients.size + ')');
  ws.on('message', (d, bin) => { if (bin) return onAudio(c, d); onMessage(c, d); });
  ws.on('close', () => removeClient(c)); ws.on('error', () => { });
  c.lastPong = Date.now(); ws.on('pong', () => { c.lastPong = Date.now(); }); // a browser tab that is busy (shader compile, loading) can stall for seconds, so be tolerant
}
function removeClient(c) {
  if (!clients.has(c.id)) return; for (const v of clients.values()) if (v.cuff && v.cuff.by === c.id) uncuff(v, 'ตำรวจออกจากเกม'); if (c.call) callHang(c); taxiReqs.delete(c.id); for (const p of paxOf(c)) rideEnd(p, 'ผู้ขับออกจากเกม'); rideEnd(c); clients.delete(c.id); if (online.get(c.key) === c) online.delete(c.key); c.u.profile.playSec += Math.round((Date.now() - c.joined) / 1000); Store.mark(); Store.flush();
  bcast({ t: 'leave', id: c.id }); sys('✕ ' + c.name + ' ออกจากเกม'); log('- leave', c.name, '(' + clients.size + ')');
}
// ================================================================
//  PASSENGERS — a player can ride in the car another player is driving. The server decides who may board and where they sit,
//  keeps the riders in the snapshot (flag 128 = hidden inside a car) and ends the ride when the driver leaves, dies or drives off without them.
//  c.pax = driver's setting: 0 everyone, 1 friends only, 2 nobody.  c.ride = { o: driver client, car: driver's car id, seat 1..3 }
// ================================================================
const PAX = { MAX: 3, BOARD: 8, RANGE: 60 }; const BIKE_T = new Set(['wave110', 'wave110i', 'wave125', 'wave125i', 'giorno', 'serpico', 'wave125red', 'rangsit', 'forza350', 'xmax300', 'pcx', 's1000rr', 'h2r', 'knuckle']); // two-wheelers carry the rider plus ONE pillion passenger // RANGE is generous on purpose: the rider is streamed from an interpolated copy of the car, so at 200 km/h it lags a few car lengths behind the driver
function paxOf(o) { const l = []; for (const c of clients.values()) if (c.ride && c.ride.o === o) l.push(c); return l; }
function paxSend(o) { if (o && clients.has(o.id)) send(o, { t: 'pax', l: paxOf(o).map(p => ({ id: p.id, n: p.name, s: p.ride.seat })) }); }
function rideEnd(c, why) { const r = c.ride; if (!r) return; taxiOnRideEnd(c); c.ride = null; if (c.st) c.st.f = (c.st.f | 0) & ~128; if (why && clients.has(c.id)) send(c, { t: 'rx', m: why }); paxSend(r.o); }
function rideStart(c, m) {
  const now = Date.now(); if (now - (c.lastRq || 0) < 700) return; c.lastRq = now; const fail = why => send(c, { t: 'rq', ok: 0, m: why });
  if (c.ride) return fail('คุณอยู่บนรถคันหนึ่งอยู่แล้ว'); if (!c.alive || !c.st || c.st.c) return fail('ขึ้นรถไม่ได้ตอนนี้');
  let o = null; for (const q of clients.values()) if (q.id === (m.o | 0)) o = q; if (!o || o === c) return fail('ไม่พบผู้ขับ');
  if (!o.alive || !o.st || !o.st.c || o.ride) return fail('เจ้าของรถไม่ได้ขับอยู่');
  const mode = o.taxi ? 0 : o.pax | 0; if (mode === 2) return fail('เจ้าของรถไม่รับผู้โดยสาร'); if (mode === 1 && !ph(o.u).fr.includes(c.key)) return fail('รถคันนี้รับเฉพาะเพื่อนของผู้ขับ');
  const dx = c.st.p[0] - o.st.p[0], dz = c.st.p[2] - o.st.p[2]; if (dx * dx + dz * dz > PAX.BOARD * PAX.BOARD) return fail('อยู่ไกลจากรถเกินไป');
  const used = new Set(paxOf(o).map(p => p.ride.seat)); let seat = 1; while (seat <= PAX.MAX && used.has(seat)) seat++; const maxSeat = BIKE_T.has(o.st.c[0]) ? 1 : PAX.MAX; if (seat > maxSeat) return fail(maxSeat === 1 ? 'มอเตอร์ไซค์ซ้อนได้แค่ 1 คน' : 'ที่นั่งเต็มแล้ว');
  c.ride = { o, car: o.car, seat }; c.st.f = (c.st.f | 0) | 128; send(c, { t: 'rq', ok: 1, o: o.id, n: o.name, seat, car: o.car }); paxSend(o); taxiOnBoard(c, o); log('* ride', c.name, '->', o.name, 'seat', seat);
}
function rideCheck() {
  for (const c of clients.values()) { const r = c.ride; if (!r) continue; const o = r.o;
    if (!clients.has(o.id)) { rideEnd(c, 'ผู้ขับออกจากเกม'); continue; } if (!c.alive) { rideEnd(c, null); continue; }
    if (!o.alive || !o.st || !o.st.c || o.car !== r.car) { rideEnd(c, 'ผู้ขับลงจากรถแล้ว'); continue; }
    if (c.st) { const dx = c.st.p[0] - o.st.p[0], dz = c.st.p[2] - o.st.p[2]; if (dx * dx + dz * dz > PAX.RANGE * PAX.RANGE) rideEnd(c, 'หลุดจากรถ'); } }
}
// ================================================================
//  TAXI — a player can go "on duty", other players call a taxi (pickup = where they stand, destination = their waypoint), a driver accepts,
//  the passenger boards through the normal passenger system, the SERVER measures the distance the driver covers while the passenger is aboard,
//  and when the passenger gets out the fare (base + per metre) is taken from the passenger's cash first, then bank, and credited to the driver's
//  bank account through the transfer pipeline. A passenger who cannot cover it pays what they have. Nothing is created: the driver gets exactly what was taken.
// ================================================================
const TX = { BASE: 60, PER_M: 0.15, MAX: 5000, MIN_DIST: 30, REQ_TTL: +process.env.TX_REQ_TTL || 90000, PICK_TTL: +process.env.TX_PICK_TTL || 300000, RANGE: 3000, PAY_WAIT: +process.env.TX_PAY_WAIT || 8000 };
const taxiReqs = new Map(); // passenger id -> { c, x, z, dx, dz, t }
const trips = new Map();    // passenger id -> { pax, drv, pk, dk, st: 'pickup' | 'ride' | 'pay', t0, dist, lx, lz, fare, payBy }
const fareOf = d => clamp(Math.round((TX.BASE + d * TX.PER_M) / 5) * 5, TX.BASE, TX.MAX);
const txs = (c, o) => { if (c && clients.has(c.id)) send(c, Object.assign({ t: 'txs' }, o)); };
function taxiList(d) { const me = d.st ? d.st.p : null, l = []; if (!me) return l; for (const r of taxiReqs.values()) { if (!clients.has(r.c.id) || r.c === d) continue; const dist = Math.hypot(r.x - me[0], r.z - me[2]); if (dist <= TX.RANGE) l.push({ id: r.c.id, n: r.c.name, x: Math.round(r.x), z: Math.round(r.z), dx: r.dx == null ? null : Math.round(r.dx), dz: r.dz == null ? null : Math.round(r.dz), d: Math.round(dist) }); } return l.sort((a, b) => a.d - b.d).slice(0, 8); }
function taxiPush() { for (const d of clients.values()) if (d.taxi && !d.trip) send(d, { t: 'txr', l: taxiList(d) }); }
function taxiCancel(tr, who, why) { // pickup phase over
  trips.delete(tr.pax.id); tr.drv.trip = null; tr.pax.trip = null; const wm = why || 'ยกเลิกการเรียกแท็กซี่';
  if (who !== tr.pax) txs(tr.pax, { st: 'cancel', m: wm }); if (who !== tr.drv) txs(tr.drv, { st: 'cancel', m: wm }); taxiPush();
}
function taxiCall(c, m) {
  const now = Date.now(); if (now - (c.lastTx || 0) < 1000) return; c.lastTx = now;
  if (c.taxi) return txs(c, { st: 'err', m: 'ปิดโหมดคนขับแท็กซี่ก่อนจึงจะเรียกแท็กซี่ได้' }); if (!c.alive || !c.st) return txs(c, { st: 'err', m: 'เรียกแท็กซี่ไม่ได้ตอนนี้' });
  if (c.ride || c.st.c) return txs(c, { st: 'err', m: 'คุณอยู่บนรถอยู่แล้ว' }); if (trips.has(c.id) || taxiReqs.has(c.id)) return txs(c, { st: 'err', m: 'คุณมีการเรียกแท็กซี่อยู่แล้ว' });
  const hasD = finite([m.dx, m.dz], 2) && Math.abs(m.dx) < 3000 && Math.abs(m.dz) < 3000; taxiReqs.set(c.id, { c, x: c.st.p[0], z: c.st.p[2], dx: hasD ? m.dx : null, dz: hasD ? m.dz : null, t: now });
  const n = [...clients.values()].filter(d => d.taxi && !d.trip).length; txs(c, { st: 'wait', n }); taxiPush(); log('~ taxi call', c.name, '(' + n + ' drivers on duty)');
}
function taxiAccept(d, m) {
  const now = Date.now(); if (now - (d.lastTx || 0) < 600) return; d.lastTx = now; if (!d.taxi || d.trip) return; const fail = w => txs(d, { st: 'err', m: w });
  if (!d.alive || !d.st || !d.st.c || d.ride) return fail('ต้องขับรถอยู่จึงจะรับงานได้');
  const r = taxiReqs.get(m.id | 0); if (!r || !clients.has(r.c.id)) { taxiPush(); return fail('งานนี้ถูกยกเลิกหรือมีคนรับไปแล้ว'); }
  taxiReqs.delete(r.c.id); const tr = { pax: r.c, drv: d, pk: r.c.key, dk: d.key, st: 'pickup', t0: now, dist: 0, lx: 0, lz: 0, dest: r.dx == null ? null : [r.dx, r.dz] }; trips.set(r.c.id, tr); r.c.trip = tr; d.trip = tr;
  txs(r.c, { st: 'go', drv: d.name, id: d.id }); txs(d, { st: 'go', pid: r.c.id, pn: r.c.name, x: Math.round(r.x), z: Math.round(r.z), dx: r.dx == null ? null : Math.round(r.dx), dz: r.dz == null ? null : Math.round(r.dz) }); taxiPush(); log('~ taxi accept', d.name, '<-', r.c.name);
}
function taxiOnBoard(pax, drv) { const tr = trips.get(pax.id); if (!tr || tr.drv !== drv || tr.st !== 'pickup') return; tr.st = 'ride'; tr.dist = 0; tr.t0 = Date.now(); tr.lx = drv.st.p[0]; tr.lz = drv.st.p[2]; txs(pax, { st: 'ride', dest: tr.dest }); txs(drv, { st: 'ride', dest: tr.dest }); }
function taxiOnRideEnd(pax) { const tr = trips.get(pax.id); if (tr && tr.st === 'ride') taxiFinish(tr); }
function taxiFinish(tr) {
  if (tr.dist < TX.MIN_DIST) { taxiCancel(tr, null, 'ขึ้นแล้วลงทันที — ไม่คิดค่าโดยสาร'); return; }
  tr.st = 'pay'; tr.fare = fareOf(tr.dist); tr.payBy = Date.now() + TX.PAY_WAIT; const pc = tr.pax;
  if (clients.has(pc.id) && pc.ws.readyState === 1) send(pc, { t: 'txf', n: tr.fare, drv: tr.drv.name, d: Math.round(tr.dist) }); else taxiCharge(tr, null);
}
function taxiCharge(tr, p) {
  if (tr.st !== 'pay') return; tr.st = 'done'; trips.delete(tr.pax.id); tr.pax.trip = null; tr.drv.trip = null;
  const pu = Store.db.users[tr.pk], du = Store.db.users[tr.dk]; if (!pu || !du) return; if (p && typeof p === 'object') sanitizeProfile(pu, p);
  const pr = pu.profile, cash = Math.min(tr.fare, Math.max(0, pr.money | 0)), bank = Math.min(tr.fare - cash, Math.max(0, pr.bank | 0)), paid = cash + bank; pr.money = (pr.money | 0) - cash; pr.bank = (pr.bank | 0) - bank; const now = Date.now();
  if (paid > 0) { txAdd(pu, { o: 1, k: tr.dk, n: '🚕 ' + du.name, a: paid, ts: now }); ph(du); if (!Array.isArray(du.pend)) du.pend = []; const rec = { f: '🚕 ' + pu.name, k: tr.pk, a: paid, ts: now }; if (du.pend.length >= PAY.PEND) du.pend[du.pend.length - 1].a += paid; else du.pend.push(rec); }
  Store.mark(); if (clients.has(tr.pax.id)) send(tr.pax, { t: 'txpaid', n: paid, cash, bank, fare: tr.fare, drv: du.name }); txs(tr.pax, { st: 'done', n: paid, fare: tr.fare });
  const dc = online.get(tr.dk); if (dc) { txs(dc, { st: 'done', n: paid, fare: tr.fare, short: tr.fare - paid, pn: pu.name }); send(dc, { t: 'pend', a: pendTotal(du) }); } taxiPush();
  log('~ taxi fare', pu.name, '->', du.name, '$' + paid + (paid < tr.fare ? ' (of ' + tr.fare + ')' : ''), Math.round(tr.dist) + ' m');
}
function taxiTick() { // 1 Hz: distance meter, time-outs
  const now = Date.now();
  for (const [id, r] of taxiReqs) if (!clients.has(id)) taxiReqs.delete(id); else if (now - r.t > TX.REQ_TTL) { taxiReqs.delete(id); txs(r.c, { st: 'cancel', m: 'ไม่มีคนขับรับงาน — ลองเรียกใหม่อีกครั้ง' }); taxiPush(); }
  for (const tr of [...trips.values()]) {
    if (tr.st === 'pickup') { if (!clients.has(tr.pax.id) || !clients.has(tr.drv.id) || !tr.drv.taxi) taxiCancel(tr, null, !clients.has(tr.pax.id) ? 'ผู้โดยสารออกจากเกม' : 'คนขับยกเลิกงาน'); else if (now - tr.t0 > TX.PICK_TTL) taxiCancel(tr, null, 'หมดเวลารับผู้โดยสาร'); }
    else if (tr.st === 'ride') { const o = tr.drv; if (o.st) { const d = Math.hypot(o.st.p[0] - tr.lx, o.st.p[2] - tr.lz); if (d < 150) tr.dist += d; tr.lx = o.st.p[0]; tr.lz = o.st.p[2]; } const m = { st: 'meter', d: Math.round(tr.dist), fare: fareOf(tr.dist) }; txs(tr.pax, m); txs(tr.drv, m); }
    else if (tr.st === 'pay' && now > tr.payBy) taxiCharge(tr, null);
  }
  for (const d of clients.values()) if (d.taxi && !d.trip && now % 5000 < 1000) send(d, { t: 'txr', l: taxiList(d) });
}
function taxiMsg(c, m) {
  switch (m.op) {
    case 'duty': { const on = !!m.on; if (on === !!c.taxi) return; if (on && (c.trip || taxiReqs.has(c.id))) return; c.taxi = on; if (on) { send(c, { t: 'txr', l: taxiList(c) }); sys('🚕 คุณเข้าสู่โหมดคนขับแท็กซี่ — ผู้โดยสารจะเรียกคุณได้', c); } else { if (c.trip && c.trip.st === 'pickup') taxiCancel(c.trip, c, 'คนขับยกเลิกงาน'); sys('🚕 ออกจากโหมดคนขับแท็กซี่', c); } break; }
    case 'call': taxiCall(c, m); break;
    case 'accept': taxiAccept(c, m); break;
    case 'cancel': { const r = taxiReqs.get(c.id); if (r) { taxiReqs.delete(c.id); txs(c, { st: 'cancel', m: 'ยกเลิกแล้ว' }); taxiPush(); } else if (c.trip && c.trip.st === 'pickup') taxiCancel(c.trip, c, c.trip.pax === c ? 'ผู้โดยสารยกเลิก' : 'คนขับยกเลิกงาน'); break; }
    case 'pay': { const tr = c.trip; if (tr && tr.st === 'pay' && tr.pax === c) taxiCharge(tr, m.p); break; }
  }
}
// ================================================================
//  BANK — phone transfers between accounts. The sender's balance is debited HERE (server side, from the saved profile) and the money waits
//  in the receiver's u.pend list until the receiver's client claims it (works while the receiver is offline too). The claim adds it to the
//  stored profile on the server, so a late periodic save cannot undo it. u.tx = last transfers, u.paid = { t: window start, n: sent in 24 h }.
// ================================================================
const PAY = { MAX: 100000, DAY: +process.env.PAY_DAY || 1000000, GAP: process.env.PAY_GAP != null ? +process.env.PAY_GAP || 0 : 1500, HIST: 20, PEND: +process.env.PAY_PEND || 30, MINPLAY: process.env.PAY_MIN_PLAY != null ? Math.max(0, +process.env.PAY_MIN_PLAY || 0) : 300 };
function payErr(c, text) { send(c, { t: 'payerr', m: text }); }
function txAdd(u, rec) { const L = Array.isArray(u.tx) ? u.tx : (u.tx = []); L.push(rec); if (L.length > PAY.HIST) L.splice(0, L.length - PAY.HIST); }
function pendTotal(u) { let a = 0; if (Array.isArray(u.pend)) for (const r of u.pend) a += r.a | 0; return a; }
function paidToday(u) { return u.paid && Date.now() - u.paid.t < 864e5 ? u.paid.n : 0; }
function bankInfo(c) { const u = c.u; send(c, { t: 'bank', tx: Array.isArray(u.tx) ? u.tx : [], left: Math.max(0, PAY.DAY - paidToday(u)), max: PAY.MAX, bal: u.profile.bank | 0 }); }
function payStart(c, m) {
  const now = Date.now(); if (now - (c.lastPay || 0) < PAY.GAP) return payErr(c, 'โอนถี่เกินไป รอสักครู่'); c.lastPay = now;
  const n = Math.floor(num(m.n)); if (!(n >= 1 && n <= PAY.MAX)) return payErr(c, 'โอนได้ครั้งละ $1 – $' + PAY.MAX.toLocaleString('en-US'));
  const tk = keyArg(m.to), tu = Store.db.users[tk]; if (!tu) return payErr(c, 'ไม่พบผู้รับชื่อนี้'); if (tk === c.key) return payErr(c, 'โอนให้ตัวเองไม่ได้');
  if (c.u.profile.playSec + (now - c.joined) / 1000 < PAY.MINPLAY) return payErr(c, 'บัญชีใหม่ต้องเล่นอย่างน้อย ' + Math.ceil(PAY.MINPLAY / 60) + ' นาทีก่อนจึงจะโอนเงินได้');
  ph(tu); if (tu.bl.includes(c.key)) return payErr(c, 'โอนให้ผู้เล่นนี้ไม่ได้');
  if (Array.isArray(tu.pend) && tu.pend.length >= PAY.PEND) return payErr(c, 'ผู้รับมีเงินโอนค้างรับเต็มแล้ว ลองใหม่ภายหลัง');
  if (m.p && typeof m.p === 'object') sanitizeProfile(c.u, m.p); // the client sends its current profile first, so the balance checked below is up to date
  const pr = c.u.profile; if ((pr.bank | 0) < n) return payErr(c, 'เงินในบัญชีธนาคารไม่พอ — ฝากเงินสดเข้าธนาคารก่อน');
  const used = paidToday(c.u); if (used + n > PAY.DAY) return payErr(c, 'เกินวงเงินโอนต่อวัน (เหลือ $' + Math.max(0, PAY.DAY - used).toLocaleString('en-US') + ')');
  pr.bank = (pr.bank | 0) - n; if (c.u.paid && now - c.u.paid.t < 864e5) c.u.paid.n += n; else c.u.paid = { t: now, n };
  txAdd(c.u, { o: 1, k: tk, n: tu.name, a: n, ts: now });
  if (!Array.isArray(tu.pend)) tu.pend = []; tu.pend.push({ f: c.name, k: c.key, a: n, ts: now }); Store.mark();
  send(c, { t: 'payok', n, to: tu.name, bal: pr.bank, left: Math.max(0, PAY.DAY - paidToday(c.u)) });
  const tc = online.get(tk); if (tc) send(tc, { t: 'pend', a: pendTotal(tu) }); log('~ pay', c.name, '->', tu.name, '$' + n);
}
function payClaim(c, m) {
  const u = c.u, L = Array.isArray(u.pend) ? u.pend : []; if (m && m.p && typeof m.p === 'object') sanitizeProfile(u, m.p);
  let sum = 0; const got = [], rest = [], pr = u.profile;
  for (const r of L) { if ((pr.bank | 0) + sum + r.a > 99999999) { rest.push(r); continue; } sum += r.a; got.push([r.f, r.a]); txAdd(u, { o: 0, k: r.k, n: r.f, a: r.a, ts: r.ts }); }
  if (sum > 0) { pr.bank = (pr.bank | 0) + sum; u.pend = rest; Store.mark(); }
  send(c, { t: 'claimed', a: sum, l: got, bal: pr.bank | 0 }); if (sum > 0) log('~ claim', c.name, '$' + sum);
}
// ================================================================
//  MOVEMENT CHECK — the client reports its own position, so a modified client could speed-hack or teleport. Every state report is compared with
//  an allowance of distance (refilled per second, with a small burst so lag spikes pass). A report that moves further than the allowance is
//  DROPPED (everybody else keeps seeing the last accepted position) and counted; a jump is only accepted a few times a minute (respawn after
//  arrest teleports to the station), and a respawn after death is always free. An honest client that gets flagged is snapped back by 'rb'.
// ================================================================
const MV = { FOOT: +process.env.MV_FOOT || 30, CAR: +process.env.MV_CAR || 130, BURST: 3, JUMP_FOOT: 120, JUMP_CAR: 450, JUMPS: 3, WIN: 60000, NOTE: 30000 };
function moveOk(c, p, veh, respawn, now) {
  const g = c.mv; if (!g) { c.mv = { x: p[0], y: p[1], z: p[2], px: p[0], pz: p[2], t: now, bud: 0, jumps: [], rb: 0, note: 0, bad: 0 }; return true; }
  const tp = c.tpTo; if (tp) { // an admin teleport was ordered: the first report that lands near the destination becomes the new baseline (nothing else is waved through)
    if (now > tp.until) c.tpTo = null; else if (Math.hypot(p[0] - tp.x, p[2] - tp.z) < TP.NEAR) { c.tpTo = null; g.x = g.px = p[0]; g.y = p[1]; g.z = g.pz = p[2]; g.t = now; g.bud = 0; return true; }
  }
  const step = Math.hypot(p[0] - g.px, p[2] - g.pz); g.px = p[0]; g.pz = p[2]; // distance since the previous REPORT (accepted or not): a teleport is one big step, a speed hack is many small ones
  const vm = veh ? MV.CAR : MV.FOOT, dt = clamp((now - g.t) / 1000, 0, 10); g.t = now; g.bud = Math.min(vm * MV.BURST, g.bud + vm * dt);
  const d = Math.hypot(p[0] - g.x, p[2] - g.z);
  if (d <= g.bud + 0.5) { g.bud = Math.max(0, g.bud - d); g.x = p[0]; g.y = p[1]; g.z = p[2]; return true; }
  if (respawn) { g.bud = 0; g.x = p[0]; g.y = p[1]; g.z = p[2]; return true; } // coming back to life: hospital / station
  if (step > (veh ? MV.JUMP_CAR : MV.JUMP_FOOT)) { // a teleport: allowed a few times per minute (arrest -> police station), never in a stream
    g.jumps = g.jumps.filter(t => now - t < MV.WIN); if (g.jumps.length < MV.JUMPS) { g.jumps.push(now); g.bud = 0; g.x = p[0]; g.y = p[1]; g.z = p[2]; return true; }
  }
  g.bad++; c.u.sus = (c.u.sus || 0) + (g.bad % 10 === 1 ? 1 : 0);
  if (now - g.rb > 1500) { g.rb = now; send(c, { t: 'rb', x: g.x, y: g.y, z: g.z }); }
  if (now - g.note > MV.NOTE) { g.note = now; log('! movement', c.name, Math.round(d) + ' m in ' + dt.toFixed(2) + ' s', veh ? '(vehicle)' : '(on foot)', 'x' + g.bad); for (const o of clients.values()) if (isAdminC(o)) sys('⚠ ' + c.name + ' ขยับผิดปกติ (' + Math.round(d) + ' ม. ใน ' + dt.toFixed(1) + ' วิ' + (veh ? ' · รถ' : ' · เดิน') + ') — เซิร์ฟเวอร์ไม่รับตำแหน่งนี้', o); }
  return false;
}
// ================================================================
//  ADMIN TELEPORT — /tp x z · /tp name (go to a player) · /bring name (pull a player to you). The server decides who may move and where; the target
//  client moves itself when it gets {t:'tp'}, and the movement check is told to accept the first report near the destination (c.tpTo).
// ================================================================
const TP = { NEAR: 45, WAIT: 8000, LIM: 2950 };
function tpGo(t, x, y, z, from, by) { // move client t to (x, z); y optional (standing on something); from = other player's name, by = 1 when an admin pulled this player
  if (t.ride) rideEnd(t, 'แอดมินวาร์ปคุณ'); // a passenger is taken out of the car first (the client leaves the seat on 'rx', then moves on 'tp')
  t.tpTo = { x, z, until: Date.now() + TP.WAIT };
  const m = { t: 'tp', x: Math.round(x * 10) / 10, z: Math.round(z * 10) / 10 }; if (isFinite(y)) m.y = Math.round(y * 10) / 10; if (from) m.n = from; if (by) m.by = 1; send(t, m);
}
function tpCmd(c, bring, arg) {
  if (!c.alive || !c.st || !c.st.p) return sys('วาร์ปไม่ได้ตอนนี้ (ตายอยู่ หรือยังไม่เข้าเกม)', c);
  const usage = bring ? 'ใช้: /bring ชื่อผู้เล่น (ดึงผู้เล่นมาหาคุณ)' : 'ใช้: /tp x z (พิกัด) หรือ /tp ชื่อผู้เล่น — หรือใช้แท็บ 🌀 วาร์ป ในแผงแอดมิน';
  if (!arg) return sys(usage, c);
  const xy = !bring && /^(-?\d+(?:\.\d+)?)[\s,]+(-?\d+(?:\.\d+)?)$/.exec(arg);
  if (xy) { const x = +xy[1], z = +xy[2]; if (!(Math.abs(x) <= TP.LIM && Math.abs(z) <= TP.LIM)) return sys('พิกัดอยู่นอกแมพ (ต้องอยู่ในช่วง ±' + TP.LIM + ')', c); log('* tp', c.name, '->', Math.round(x) + ',' + Math.round(z)); tpGo(c, x, null, z); return sys('🌀 วาร์ปไปที่ ' + Math.round(x) + ', ' + Math.round(z), c); }
  const t = byName(arg); if (!t) return sys('ไม่พบผู้เล่นชื่อนั้น — ' + usage, c); if (t === c) return sys('นั่นคือตัวคุณเอง', c);
  if (!t.alive || !t.st || !t.st.p) return sys(t.name + ' ยังไม่พร้อม (ตายอยู่ หรือยังไม่เข้าเกม)', c);
  const mover = bring ? t : c, anchor = bring ? c : t, p = anchor.st.p, off = mover.st && mover.st.c ? 7 : 3; // a car needs more room than a person
  tpGo(mover, p[0] + off, p[1], p[2], anchor.name, bring ? 1 : 0); log('* ' + (bring ? 'bring' : 'tp'), bring ? t.name + ' -> ' + c.name : c.name + ' -> ' + t.name);
  return sys(bring ? '🌀 ดึง ' + t.name + ' มาหาคุณแล้ว' : '🌀 วาร์ปไปหา ' + t.name + ' แล้ว', c);
}
// ================================================================
//  DAILY REWARD (Thai calendar day, streak of up to 7 days) and LEADERBOARDS (net worth / PvP kills / play time, cached 20 s)
// ================================================================
const DAILY = [500, 750, 1000, 1250, 1500, 1750, 3000], dayKey = t => Math.floor((t + 7 * 36e5) / 864e5);
function dailyClaim(c) {
  const u = c.u, now = Date.now(), day = dayKey(now), dl = u.dl || { d: 0, s: 0 }; if (now - (c.lastDl || 0) < 1500) return; c.lastDl = now;
  if (dl.d === day) return send(c, { t: 'daily', ok: 0, s: dl.s, next: DAILY[dl.s % 7] });
  const s = dl.d === day - 1 ? dl.s + 1 : 1, g = { k: 'money', n: DAILY[(s - 1) % 7] }, why = deliver(c, g, 'รางวัลล็อกอินรายวัน (วันที่ ' + s + ')', null);
  if (why) return send(c, { t: 'daily', ok: 0, s: dl.s, next: g.n, why });
  u.dl = { d: day, s }; Store.mark(); send(c, { t: 'daily', ok: 1, n: g.n, s, next: DAILY[s % 7] }); pushVault(c); log('* daily', c.name, '$' + g.n, 'streak', s);
}
let lbCache = null;
function leaders() {
  const now = Date.now(); if (lbCache && now - lbCache.t < 20000) return lbCache;
  const rows = []; for (const k in Store.db.users) { const u = Store.db.users[k], pr = u.profile; if (!pr || k === 'admin' || cfg.admins.some(a => a.toLowerCase() === k)) continue; const oc = online.get(k);
    rows.push({ k, n: u.name, w: Math.round(rpWorth(pr.rp || emptyRP(), (pr.money | 0) + (pr.bank | 0))), kl: pr.pvpKills | 0, d: pr.pvpDeaths | 0, p: Math.floor((pr.playSec | 0) + (oc ? (now - oc.joined) / 1000 : 0)), on: oc ? 1 : 0 }); }
  const by = (f) => rows.filter(r => f(r) > 0).sort((a, b) => f(b) - f(a) || a.n.localeCompare(b.n));
  lbCache = { t: now, n: rows.length, w: by(r => r.w), k: by(r => r.kl), p: by(r => r.p) }; return lbCache;
}
function lbSend(c) {
  if (Date.now() - (c.lastLb || 0) < 1500) return; c.lastLb = Date.now(); const L = leaders(), rk = a => { const i = a.findIndex(r => r.k === c.key); return i < 0 ? 0 : i + 1; };
  send(c, { t: 'lb', n: L.n, w: L.w.slice(0, 10).map(r => [r.n, r.w, r.on]), k: L.k.slice(0, 10).map(r => [r.n, r.kl, r.d, r.on]), p: L.p.slice(0, 10).map(r => [r.n, r.p, r.on]), me: { w: rk(L.w), k: rk(L.k), p: rk(L.p) }, dl: { s: (c.u.dl && c.u.dl.d === dayKey(Date.now())) ? c.u.dl.s : 0, next: (c.u.dl && c.u.dl.d === dayKey(Date.now()) ? DAILY[c.u.dl.s % 7] : DAILY[(c.u.dl && c.u.dl.d === dayKey(Date.now()) - 1 ? c.u.dl.s : 0) % 7]) } });
}
function finite(a, n) { if (!Array.isArray(a) || a.length < n || a.length > 24) return false; for (let i = 0; i < n; i++) if (typeof a[i] !== 'number' || !isFinite(a[i])) return false; return true; }

// ================================================================
//  PHONE — friends, private SMS (history, offline delivery, location cards) and voice calls relayed over the game socket
//  u.fr = friend keys, u.bl = blocked keys, u.sms[key] = { u: unread, l: [{ o: 1 if I sent it, m, ts, loc?, k?: 'call'|'miss'|'noans'|'decl', d? }] }
// ================================================================
const PHN = { FR: 50, BL: 50, TH: 20, MSG: 30, RING_MS: +process.env.PHONE_RING_MS || 30000, MAX_CALL_MS: 3 * 3600e3 };
const callsLive = new Set();
function ph(u) { if (!Array.isArray(u.fr)) u.fr = []; if (!Array.isArray(u.bl)) u.bl = []; if (!u.sms || typeof u.sms !== 'object') u.sms = {}; return u; }
function nameOf(k) { const o = Store.db.users[k]; return o ? o.name : k; }
function perr(c, text) { send(c, { t: 'perr', m: text }); }
function cleanLoc(l) { if (!l || typeof l !== 'object') return null; const x = +l.x, z = +l.z; if (!isFinite(x) || !isFinite(z) || Math.abs(x) > 3000 || Math.abs(z) > 3000) return null; return { x: Math.round(x), z: Math.round(z), n: cleanText(l.n, 60) }; }
function lastTs(t) { const r = t.l[t.l.length - 1]; return r ? r.ts : 0; }
function thread(u, k) {
  ph(u); let t = u.sms[k];
  if (!t) { const ks = Object.keys(u.sms); if (ks.length >= PHN.TH) { ks.sort((a, b) => lastTs(u.sms[a]) - lastTs(u.sms[b])); delete u.sms[ks[0]]; } t = u.sms[k] = { u: 0, l: [] }; }
  return t;
}
function addRec(u, k, rec, unread) { const t = thread(u, k); t.l.push(rec); if (t.l.length > PHN.MSG) t.l.splice(0, t.l.length - PHN.MSG); if (unread) t.u = Math.min(99, (t.u || 0) + 1); }
function inboxOf(u) {
  ph(u);
  const th = Object.keys(u.sms).map(k => { const t = u.sms[k], r = t.l[t.l.length - 1] || {}; return { k, n: nameOf(k), m: r.m || '', loc: r.loc ? 1 : 0, kd: r.k || '', o: r.o | 0, ts: r.ts || 0, u: t.u || 0 }; }).sort((a, b) => b.ts - a.ts);
  return { t: 'inbox', th, fr: u.fr.map(k => ({ k, n: nameOf(k) })), bl: u.bl.map(k => ({ k, n: nameOf(k) })) };
}
function pushVault(c) { send(c, { t: 'vault', v: vaultOf(c.u) }); }
function keyArg(v) { return String(v == null ? '' : v).toLowerCase().slice(0, 40); }

function smsSend(c, m) {
  const now = Date.now(); if (c.muted) return perr(c, 'คุณถูกปิดแชต');
  c.smsN = (c.smsN || []).filter(t => now - t < 10000); if (now - (c.lastSms || 0) < 400 || c.smsN.length >= 8) return perr(c, 'ส่งข้อความถี่เกินไป รอสักครู่');
  const tk = keyArg(m.to), tu = Store.db.users[tk]; if (tk === c.key) return perr(c, 'ส่งหาตัวเองไม่ได้'); if (!tu) return perr(c, 'ไม่พบผู้เล่นชื่อนี้');
  const text = cleanText(m.m, 140), loc = cleanLoc(m.loc); if (!text && !loc) return;
  c.lastSms = now; c.smsN.push(now); ph(c.u); ph(tu);
  const rec = { o: 1, m: text, ts: now }; if (loc) rec.loc = loc; addRec(c.u, tk, rec, false);
  if (!tu.bl.includes(c.key)) { // a blocked sender is not told: the message just never arrives
    const r2 = { o: 0, m: text, ts: now }; if (loc) r2.loc = loc; addRec(tu, c.key, r2, true);
    const tc = online.get(tk); if (tc) send(tc, { t: 'sms', k: c.key, from: c.name, m: text, loc, ts: now });
  }
  Store.mark(); send(c, { t: 'smsok', k: tk, n: tu.name, m: text, loc, ts: now });
}
function friendOp(c, m) {
  const now = Date.now(); if (now - (c.lastFr || 0) < 300) return; c.lastFr = now;
  const k = keyArg(m.k), tu = Store.db.users[k]; if (!tu || k === c.key) return perr(c, 'ไม่พบผู้เล่น'); ph(c.u);
  const op = m.op, isF = op === 'add' || op === 'del', L = isF ? c.u.fr : c.u.bl, i = L.indexOf(k);
  if (op === 'add' || op === 'block') {
    if (i < 0) { if (L.length >= (isF ? PHN.FR : PHN.BL)) return perr(c, isF ? 'รายชื่อเพื่อนเต็ม' : 'รายชื่อที่บล็อกเต็ม'); L.push(k); }
    if (op === 'block') { c.u.fr = c.u.fr.filter(x => x !== k); if (c.call && (c.call.a === c ? c.call.b : c.call.a).key === k) endCall(c.call, 'end'); }
  } else if (op === 'del' || op === 'unblock') { if (i >= 0) L.splice(i, 1); } else return;
  Store.mark(); send(c, inboxOf(c.u)); pushVault(c);
}
function threadGet(c, m) { const k = keyArg(m.k); ph(c.u); const t = c.u.sms[k]; send(c, { t: 'thread', k, n: nameOf(k), l: t ? t.l : [] }); if (t && t.u) { t.u = 0; Store.mark(); } }

function callStart(c, m) {
  const now = Date.now(); if (c.muted) return perr(c, 'คุณถูกปิดแชต'); if (c.call) return perr(c, 'คุณกำลังคุยสายอยู่แล้ว'); if (now - (c.lastCall || 0) < 2500) return perr(c, 'โทรถี่เกินไป รอสักครู่');
  const tk = keyArg(m.to), tu = Store.db.users[tk]; if (!tu || tk === c.key) return perr(c, 'ไม่พบผู้เล่นชื่อนี้'); c.lastCall = now;
  const tc = online.get(tk); if (!tc) return send(c, { t: 'callst', st: 'offline', k: tk, w: tu.name });
  if (ph(tu).bl.includes(c.key) || tc.call) return send(c, { t: 'callst', st: 'busy', k: tk, w: tu.name }); // a blocked caller just hears "busy"
  const call = { a: c, b: tc, st: 'ring', t0: now, t1: 0, timer: null }; c.call = call; tc.call = call; callsLive.add(call);
  call.timer = setTimeout(() => endCall(call, 'noanswer'), PHN.RING_MS);
  send(tc, { t: 'ring', k: c.key, w: c.name }); send(c, { t: 'callst', st: 'ring', k: tk, w: tu.name });
}
function callAnswer(c, m) {
  const call = c.call; if (!call || call.st !== 'ring' || call.b !== c) return;
  if (!m.ok) return endCall(call, 'declined');
  call.st = 'on'; call.t1 = Date.now(); clearTimeout(call.timer); call.timer = setTimeout(() => endCall(call, 'end'), PHN.MAX_CALL_MS);
  send(call.a, { t: 'callst', st: 'on', k: c.key, w: c.name }); send(c, { t: 'callst', st: 'on', k: call.a.key, w: call.a.name });
}
function callHang(c) { const call = c.call; if (!call) return; endCall(call, call.st === 'ring' ? (call.a === c ? 'cancel' : 'declined') : 'end'); }
function endCall(call, why) {
  if (!call || call.st === 'done') return; const was = call.st; call.st = 'done'; clearTimeout(call.timer); callsLive.delete(call);
  const a = call.a, b = call.b; if (a.call === call) a.call = null; if (b.call === call) b.call = null;
  const ts = Date.now(), dur = was === 'on' ? Math.round((ts - call.t1) / 1000) : 0;
  if (was === 'on') { addRec(a.u, b.key, { o: 1, k: 'call', d: dur, ts }, false); addRec(b.u, a.key, { o: 0, k: 'call', d: dur, ts }, false); }
  else if (why === 'noanswer' || why === 'cancel') { addRec(a.u, b.key, { o: 1, k: 'noans', ts }, false); addRec(b.u, a.key, { o: 0, k: 'miss', ts }, true); }
  else if (why === 'declined') { addRec(a.u, b.key, { o: 1, k: 'decl', ts }, false); addRec(b.u, a.key, { o: 0, k: 'decl', ts }, false); }
  Store.mark();
  const stA = why === 'noanswer' ? 'noanswer' : why === 'declined' ? 'declined' : 'end', stB = why === 'noanswer' || why === 'cancel' ? 'missed' : 'end';
  send(a, { t: 'callst', st: stA, k: b.key, w: b.name, dur }); send(b, { t: 'callst', st: stB, k: a.key, w: a.name, dur });
  send(a, inboxOf(a.u)); send(b, inboxOf(b.u));
}
const VOX_R = 30, VOX_MAX = 8; // proximity voice: hearing range (m) and the most listeners one frame is copied to
function onProx(c, buf) { // 0x02 + mu-law samples from a player holding the talk key -> 0x02 + sender id (u16 LE) + samples, to everyone within VOX_R
  if (!c.vox || c.muted || !c.st || (c.call && c.call.st === 'on')) return; const n = buf.length; if (n < 20 || n > 700) return;
  const now = Date.now(); c.aTok = Math.min(100, (c.aTok == null ? 100 : c.aTok) + (now - (c.aT || now)) / 1000 * 60); c.aT = now; if (--c.aTok < 0) { c.aTok = 0; return; } c.lastSeen = now;
  const x = c.st.p[0], z = c.st.p[2], near = [];
  for (const o of clients.values()) { if (o === c || !o.st || o.ws.readyState !== 1 || o.ws.bufferedAmount > 120000) continue; const dx = o.st.p[0] - x, dz = o.st.p[2] - z, d2 = dx * dx + dz * dz; if (d2 <= VOX_R * VOX_R) near.push([d2, o]); }
  if (!near.length) return; if (near.length > VOX_MAX) { near.sort((a, b) => a[0] - b[0]); near.length = VOX_MAX; }
  const out = Buffer.allocUnsafe(n + 2); out[0] = 2; out.writeUInt16LE(c.id & 0xffff, 1); buf.copy(out, 3, 1);
  for (const [, o] of near) { try { o.ws.send(out, { binary: true }); } catch (e) { } }
}
function onAudio(c, buf) { // one binary frame = 0x01 + G.711 mu-law samples (8 kHz mono); relayed untouched to the other side of the call
  if (Buffer.isBuffer(buf) && buf[0] === 2) return onProx(c, buf);
  const call = c.call; if (!call || call.st !== 'on' || !Buffer.isBuffer(buf)) return; const n = buf.length; if (n < 2 || n > 1100) return;
  const now = Date.now(); c.aTok = Math.min(100, (c.aTok == null ? 100 : c.aTok) + (now - (c.aT || now)) / 1000 * 60); c.aT = now; if (--c.aTok < 0) { c.aTok = 0; return; }
  c.lastSeen = now; const p = call.a === c ? call.b : call.a; if (p.ws.readyState !== 1 || p.ws.bufferedAmount > 120000) return; try { p.ws.send(buf, { binary: true }); } catch (e) { }
}
function onMessage(c, raw) {
  const now = Date.now(); c.bucket = Math.min(240, c.bucket + (now - c.bt) / 1000 * 120); c.bt = now; if (--c.bucket < 0) { if (c.bucket < -200) { send(c, { t: 'err', code: 'flood', m: 'ส่งข้อมูลถี่เกินไป' }); c.ws.close(); } return; }
  let m; try { m = JSON.parse(raw); } catch (e) { return; } if (!m || typeof m.t !== 'string') return; c.lastSeen = now;
  switch (m.t) {
    case 's': { // player (+ optional vehicle) state
      if (!finite(m.p, 9)) return; const p = m.p; if (Math.abs(p[0]) > 3000 || Math.abs(p[2]) > 3000) return;
      const st = { p: p.slice(0, 9).map(v => Math.round(v * 100) / 100), w: typeof m.w === 'string' && WEAPONS[m.w] ? m.w : 'fists' }; st.f = p[9] | 0;
      if (!moveOk(c, st.p, !!c.ride || (Array.isArray(m.c) && m.c.length >= 14), !c.alive && !(st.f & 4), now)) return; // implausible jump / speed: keep the last accepted state
      if (Array.isArray(m.c) && m.c.length >= 14 && typeof m.c[0] === 'string' && m.c[0].length < 24 && finite(m.c.slice(1), 13)) { const k = m.c.slice(0, 16); k[0] = cleanText(k[0], 20); if (k.length > 15) { const ex = k[15]; k[15] = (Number.isInteger(ex) && ex > 0 && ex < 2048) ? ex : 0; } if (k.length > 14) { const lk = k[14]; k[14] = (Number.isInteger(lk) && lk > 0 && lk < 34359738368) ? lk : 0; } st.c = k; c.car = k[2]; } else c.car = null;
      if (c.ride) { if (st.c) rideEnd(c, null); else st.f |= 128; } else st.f &= ~128; // 128 is set by the server only: it marks a rider hidden inside someone else's car
      const wasAlive = c.alive; c.alive = !(st.f & 4); if (!wasAlive && c.alive) c.protUntil = now + cfg.spawnProtectSec * 1000;
      if (!c.lp || Math.hypot(st.p[0] - c.lp[0], st.p[2] - c.lp[1]) > 1.5) { c.lp = [st.p[0], st.p[2]]; c.lastMoveT = now; }
      c.st = st; c.dirty = true; break;
    }
    case 'chat': {
      let text = cleanText(m.m, 140); if (!text) return; if (c.muted) return sys('คุณถูกปิดแชต', c);
      c.chatN = c.chatN.filter(t => now - t < 10000); if (now - c.lastChat < 600 || c.chatN.length >= 8) return sys('พิมพ์ช้าลงหน่อย', c); c.lastChat = now; c.chatN.push(now);
      if (text[0] === '/') return command(c, text);
      bcast({ t: 'chat', id: c.id, name: c.name, m: filterBad(text) }); break;
    }
    case 'fire': { // gunshot / melee swing, shown to everybody else
      const w = WEAPONS[m.w] && m.w !== 'car' && m.w !== 'expl' ? m.w : null; if (!w || !c.alive || c.cuff || c.jail) return; if (now - c.lastFire < 40) return; c.lastFire = now;
      const o = { t: 'fire', id: c.id, w }; if (finite(m.o, 3) && finite(m.d, 3)) { o.o = m.o.slice(0, 3).map(v => Math.round(v * 100) / 100); o.d = m.d.slice(0, 3).map(v => Math.round(v * 1000) / 1000); } bcast(o, c); break;
    }
    case 'hit': { // shooter-reported damage on another player, plausibility-checked then forwarded to the victim
      const v = clients.get(m.v | 0); if (!v || v === c || !c.alive || c.cuff || c.jail || !v.alive || !c.st || !v.st) return; if (godOn(v)) return; const wk = WEAPONS[m.w] ? m.w : null; if (!wk) return; const W = WEAPONS[wk];
      if (wk === 'car' && (v.ride || c.ride)) return; /* a passenger sitting in a car can neither be run over nor run anybody over */ const d = clamp(num(m.d), 0, W.max); if (d <= 0) return; const dx = c.st.p[0] - v.st.p[0], dz = c.st.p[2] - v.st.p[2]; if (Math.hypot(dx, dz) > W.range + 25) return;
      c.hitBank = Math.min(40, c.hitBank + (now - c.hitT) / 1000 * 30); c.hitT = now; if (--c.hitBank < 0) return; if (now < v.protUntil) return;
      v.lastHurtBy = { id: c.id, w: wk, t: now }; send(v, { t: 'hurt', from: c.id, d, h: m.h ? 1 : 0, w: wk }); break;
    }
    case 'hitcar': { // damage dealt to a car driven by another player -> forwarded to that car's owner
      const v = clients.get(m.v | 0); if (!v || v === c || !c.st || !v.st || !v.car) return; const d = clamp(num(m.d), 0, 60); if (d <= 0) return; if (Math.hypot(c.st.p[0] - v.st.p[0], c.st.p[2] - v.st.p[2]) > 200) return;
      v.lastHurtBy = { id: c.id, w: 'car', t: now }; send(v, { t: 'carhit', from: c.id, d }); break;
    }
    case 'died': {
      if (!c.alive && c.deadReported && now - c.deadReported < 2000) return; c.deadReported = now; c.alive = false;
      const lh = c.lastHurtBy && now - c.lastHurtBy.t < 9000 ? c.lastHurtBy : null, k = lh ? clients.get(lh.id) : null; c.lastHurtBy = null;
      c.u.profile.pvpDeaths++; if (k && k !== c) k.u.profile.pvpKills++; Store.mark();
      bcast({ t: 'kill', k: k ? k.id : 0, v: c.id, w: lh ? lh.w : (m.w === 'wasted' ? 'wasted' : ''), kk: k ? k.u.profile.pvpKills : 0, vd: c.u.profile.pvpDeaths }); break;
    }
    case 'cduty': { const cr = careerOf(c.u); if (!cr) return; const on = !!m.on; if (on === !!c.duty) return; if (now - (c.lastDuty || 0) < 1500) return; c.lastDuty = now; if (on) { const wk = RPD.work && RPD.work[cr], q = c.st && c.st.p; // duty can only be started at the workplace of your own career (position is the client's last reported one; +6 m for lag)
        if (!wk || !q || !(Math.hypot(q[0] - wk.x, q[2] - wk.z) <= wk.r + 6)) { sys('ต้องไปเข้าเวรที่' + (wk ? wk.n : 'ที่ทำงาน') + 'ก่อน', c); return; }
        c.duty = true; c.dutyAcc = 0; c.lastMoveT = now; bcast({ t: 'cduty', id: c.id, cr, du: 1 }); rosterDirty = true; log('~ on duty', c.name, cr); } else { dutyOff(c); log('~ off duty', c.name, cr); } break; }
    case 'cact': { const cr = careerOf(c.u); if (!cr || !c.duty || !c.alive || !c.st) return; if (now - (c.lastAct || 0) < 500) return; c.lastAct = now; careerAct(c, cr, m); break; }
    case 'csvc': { const sv = c.svc; c.svc = null; if (!sv || now - sv.t > 20000) return; const by = clients.get(sv.by); if (by && by.duty && String(m.k) === sv.k) svcPay(by, c, sv.k); break; }
    case 'give': { // item gift to a nearby player. Value moves between the two net-worth allowances, so the anti-cheat sees a transfer instead of income
      const v = clients.get(m.to | 0), it = RPD.items[m.id], n = Math.floor(num(m.n)); if (!v || v === c || !it || it.unique || n < 1 || n > 999 || !c.st || !v.st) return;
      if (!m.back) { if (now - (c.lastGive || 0) < 1200) return; c.lastGive = now; }
      if (Math.hypot(c.st.p[0] - v.st.p[0], c.st.p[2] - v.st.p[2]) > 10) return sys('ผู้รับอยู่ไกลเกินไป', c);
      const val = it.p * n, bc = bankOf(c.u), bv = bankOf(v.u); bc.tokens = Math.max(-RP_BANK, bc.tokens - val); c.u.giftDebt = Math.min(RP_BANK * 2, (c.u.giftDebt || 0) + val); bv.tokens = Math.min(RP_BANK * 2, bv.tokens + val); Store.mark();
      send(v, { t: 'gift', from: c.id, name: c.name, id: m.id, n, back: m.back ? 1 : 0 }); log('~ give', c.name, '->', v.name, m.id, 'x' + n); break;
    }
    case 'save': { if (now - c.lastSave < 2000) return; c.lastSave = now; sanitizeProfile(c.u, m.p); if (now < (c.stripUntil || 0)) stripWeapons(c.u); if (now - (c.lastVault || 0) > 3000) { c.lastVault = now; send(c, { t: 'vault', v: vaultOf(c.u) }); } break; }
    case 'alist': { if (!isAdminC(c) || now - (c.lastAl || 0) < 800) return; c.lastAl = now;
      send(c, { t: 'alist', n: Object.keys(Store.db.users).length, ep: cfg.weaponEpoch, g: m.g ? { box: GBOX, cars: GCARS, tiers: TIER_TH } : undefined, p: [...clients.values()].map(o => { const pr = o.u.profile; return { id: o.id, name: o.name, ping: o.ping | 0, money: Math.floor(pr.money || 0), w: Object.keys(pr.weapons || {}), mu: o.muted ? 1 : 0, k: pr.pvpKills | 0, d: pr.pvpDeaths | 0, ps: pr.playSec | 0, adm: isAdminC(o) ? 1 : 0, cr: careerOf(o.u) || '', du: o.duty ? 1 : 0 }; }) }); break; }
    case 'sms': smsSend(c, m); break;
    case 'tget': threadGet(c, m); break;
    case 'inbox': send(c, inboxOf(c.u)); break;
    case 'fr': friendOp(c, m); break;
    case 'call': callStart(c, m); break;
    case 'callans': callAnswer(c, m); break;
    case 'callend': callHang(c); break;
    case 'vox': c.vox = m.on ? 1 : 0; break;
    case 'cmute': { const call = c.call; if (call && call.st === 'on') send(call.a === c ? call.b : call.a, { t: 'cmute', on: m.on ? 1 : 0 }); break; }
    case 'agrant': { if (!isAdminC(c) || now - (c.lastGr || 0) < 400) return; c.lastGr = now; adminGrant(c, m); break; } // structured admin grant from the panel (no chat rate limit, still admin-only)
    case 'pg': { if (m.n === c.pgN && c.pgT) { c.ping = Math.round(now - c.pgT); c.pgT = 0; } break; }
    case 'rq': rideStart(c, m); break;
    case 'rx': rideEnd(c, null); break;
    case 'pxm': c.pax = clamp(m.v | 0, 0, 2); break;
    case 'pay': payStart(c, m); break;
    case 'look': { if (now - (c.lastLook || 0) < 400) return; c.lastLook = now; const before = JSON.stringify(lookPub(c.u.profile.look)); sanitizeProfile(c.u, m.p); const lk = lookPub(c.u.profile.look); if (JSON.stringify(lk) !== before) { bcast({ t: 'look', id: c.id, lk }); rosterDirty = true; } break; }
    case 'claim': payClaim(c, m); break;
    case 'bank': bankInfo(c); break;
    case 'daily': dailyClaim(c); break;
    case 'tx': taxiMsg(c, m); break;
    case 'lb': lbSend(c); break;
    case 'bye': { c.ws.close(); break; }
  }
}
// ---------------------------------------------------------------- admin grants: money / items / cars / weapons / gacha
// The client keeps its own bag and wallet, so a grant is pushed to the (online) player, and its value is added to a one-off
// "credit" that the net-worth check spends first (sanitizeProfile) — a grant can therefore never be mistaken for cheating.
const CAR_NAMES = { fiat: 'Fiat Linea', sedan: 'Sedan', willys: 'Willys Jeep', van: 'Van', triton: 'Triton', suv: 'SUV', muscle: 'Muscle', mustang: 'Mustang GT', sports: 'Sports', skyline: 'Skyline R34', m1: 'BMW M1', m1t: 'M1 Turbo', testarossa: 'Testarossa' };
const GRANT_WEAPONS = { bat: 'ไม้เบสบอล', pistol: 'ปืนพก', smg: 'SMG', shotgun: 'ช็อตกัน', rifle: 'ปืนไรเฟิล' };
const TIER_TH = ['ธรรมดา', 'หายาก', 'อีพิค', 'ตำนาน'];
// gacha boxes: odds per tier [common, rare, epic, legend] for money and for cars, plus the cash range of each tier
const GBOX = {
  bronze: { n: 'ทองแดง', mw: [60, 30, 9, 1], cw: [70, 25, 4.5, 0.5], mr: [[1000, 3000], [3000, 8000], [8000, 20000], [40000, 60000]] },
  silver: { n: 'เงิน', mw: [50, 32, 14, 4], cw: [40, 40, 17, 3], mr: [[5000, 15000], [15000, 40000], [40000, 100000], [150000, 250000]] },
  gold: { n: 'ทอง', mw: [40, 35, 20, 5], cw: [10, 35, 40, 15], mr: [[30000, 80000], [80000, 200000], [200000, 500000], [500000, 1000000]] },
};
const GCARS = [['fiat', 'sedan', 'willys', 'van'], ['triton', 'suv', 'muscle', 'mustang'], ['sports', 'skyline'], ['m1', 'm1t', 'testarossa']].map(a => a.filter(t => RPD.cars[t]));
const rnd = () => crypto.randomInt(0, 1000000000) / 1e9;
const pickW = w => { let r = rnd() * w.reduce((a, b) => a + b, 0); for (let i = 0; i < w.length; i++) if ((r -= w[i]) < 0) return i; return w.length - 1; };
const money$ = n => '$' + Math.round(n).toLocaleString('en-US');
function findItem(q) { q = String(q || '').trim(); if (RPD.items[q]) return q; const l = q.toLowerCase(); for (const k in RPD.items) if (k.toLowerCase() === l || RPD.items[k].n === q) return k; for (const k in RPD.items) if (l.length >= 2 && RPD.items[k].n.toLowerCase().includes(l)) return k; return null; }
function bagRoom(rp, id) { const it = RPD.items[id]; if (it.unique) return rp.inv[id] ? 0 : 1; if (!it.w) return 99999; let wt = 0, cap = RPD.bag.base; for (const k in rp.inv) { wt += RPD.items[k].w * rp.inv[k]; if (RPD.items[k].bag) cap += RPD.items[k].bag; } return Math.max(0, Math.floor((cap - wt + 1e-6) / it.w)); }
function grantLabel(g) { return g.k === 'money' ? money$(g.n) : g.k === 'item' ? RPD.items[g.id].n + ' x' + g.n : g.k === 'car' ? CAR_NAMES[g.car] || g.car : GRANT_WEAPONS[g.w] || g.w; }
function deliver(t, g, from, gacha) { // t = an online client. Returns null when delivered, otherwise the reason it could not be
  const u = t.u, now = Date.now(), pr = u.profile, rp = pr.rp || emptyRP(); let val = 0;
  if (g.k === 'money') { g.n = Math.min(g.n, 99999999 - Math.floor(pr.money || 0)); if (g.n < 1) return 'กระเป๋าเงินเต็ม'; val = g.n; }
  else if (g.k === 'item') { g.n = Math.min(g.n, bagRoom(rp, g.id)); if (g.n < 1) return 'กระเป๋าเต็ม'; val = RPD.items[g.id].p * g.n; }
  else if (g.k === 'car') { if (rp.cars.length >= 12) return 'โรงรถเต็ม (12 คัน)'; val = RPD.cars[g.car].price * RPD.carResale; }
  else if (g.k === 'weapon') { t.stripUntil = 0; }
  else return 'ชนิดของไม่ถูกต้อง';
  if (u.credit > 0 && now - (u.creditT || 0) > CREDIT_TTL) u.credit = 0;
  if (val > 0) { u.credit = Math.min(1e9, (u.credit || 0) + val); u.creditT = now; Store.mark(); }
  send(t, Object.assign({ t: 'grant', from: from || '' }, g, gacha ? { gacha } : {})); return null;
}
function adminGrant(c, s) {
  if (!isAdminC(c) || !s || typeof s !== 'object') return; const k = String(s.k || ''), to = String(s.to || '').trim();
  const T = to.toLowerCase() === 'all' || to === '*' ? [...clients.values()] : [byName(to)].filter(Boolean);
  if (!T.length) return sys('ไม่พบผู้เล่นที่ออนไลน์ชื่อ "' + cleanText(to, 20) + '" (แจกของได้เฉพาะคนที่ออนไลน์อยู่)', c);
  const box = GBOX[s.box] ? s.box : 'bronze', B = GBOX[box], gacha = k === 'gmoney' || k === 'gcar'; let base = null;
  if (k === 'money') { const n = Math.floor(num(s.n)); if (!(n >= 1 && n <= 10000000)) return sys('จำนวนเงินต้อง 1 – 10,000,000', c); base = { k: 'money', n }; }
  else if (k === 'item') { const id = findItem(s.id); if (!id) return sys('ไม่พบไอเท็มนี้ (ใช้รหัสหรือชื่อไทย เช่น bread / ขนมปัง)', c); const n = RPD.items[id].unique ? 1 : clamp(Math.floor(num(s.n, 1)), 1, 999); base = { k: 'item', id, n }; }
  else if (k === 'car') { if (!RPD.cars[s.car]) return sys('ไม่พบรถรุ่นนี้ — รุ่นที่มี: ' + Object.keys(RPD.cars).join(', '), c); base = { k: 'car', car: s.car }; }
  else if (k === 'weapon') { if (!GRANT_WEAPONS[s.w]) return sys('ไม่พบอาวุธนี้ — มี: ' + Object.keys(GRANT_WEAPONS).join(', '), c); base = { k: 'weapon', w: s.w }; }
  else if (!gacha) return sys('คำสั่งแจกของไม่ถูกต้อง', c);
  let ok = 0, lastLabel = ''; const bad = [], best = { tier: -1 };
  for (const t of T) {
    let g, gc = null;
    if (k === 'gmoney') { const ti = pickW(B.mw), r = B.mr[ti]; g = { k: 'money', n: Math.round((r[0] + rnd() * (r[1] - r[0])) / 100) * 100 }; gc = { box, tier: ti, kind: 'money' }; }
    else if (k === 'gcar') { const ti = pickW(B.cw), pool = GCARS[ti].length ? GCARS[ti] : GCARS[0], tt = pool[crypto.randomInt(0, pool.length)]; g = { k: 'car', car: tt }; gc = { box, tier: ti, kind: 'car' }; }
    else g = Object.assign({}, base);
    const why = deliver(t, g, c.name, gc); if (why) { bad.push(t.name + ' (' + why + ')'); continue; } ok++; lastLabel = grantLabel(g);
    log('* grant', k, grantLabel(g), '->', t.name, 'by', c.name + (gc ? ' [' + box + ' ' + TIER_TH[gc.tier] + ']' : ''));
    if (gc && gc.tier > best.tier) { best.tier = gc.tier; best.name = t.name; best.label = grantLabel(g); }
    if (gc && gc.tier >= 2) sys('🎰 ' + t.name + ' เปิดกาชา' + (gc.kind === 'car' ? 'รถ' : 'เงิน') + 'ตู้' + B.n + ' ได้ [' + TIER_TH[gc.tier] + '] ' + grantLabel(g) + '!');
  }
  const what = gacha ? 'กาชา' + (k === 'gcar' ? 'รถ' : 'เงิน') + ' (ตู้' + B.n + ')' : 'แจก ' + (T.length === 1 && lastLabel ? lastLabel : grantLabel(base));
  let msg = ok ? '🎁 ' + what + ' → ' + (T.length === 1 ? T[0].name : ok + ' คน') + ' สำเร็จ' : '✖ ' + what + ' ไม่สำเร็จ';
  if (gacha && ok && best.tier >= 0) msg += ' · ' + (T.length === 1 ? 'ได้' : 'ดีที่สุด ' + best.name + ' ได้') + ' [' + TIER_TH[best.tier] + '] ' + best.label;
  if (bad.length) msg += ' · ข้าม: ' + bad.slice(0, 4).join(', ') + (bad.length > 4 ? ' +' + (bad.length - 4) : '');
  sys(msg, c);
}
// ---------------------------------------------------------------- admin take-away: money / bank / a car / items from an account (online or offline)
// An offline account is edited in place. An online player's own client holds the wallet and the bag, so it is told to remove the things itself
// ({t:'take'}) and saves; a decrease is always accepted by the net-worth check.
function adminTake(c, s) {
  if (!isAdminC(c) || !s || typeof s !== 'object') return; const k = String(s.k || ''), to = String(s.to || '').trim(), u = Store.get(to);
  if (!u) return sys('ไม่พบบัญชีชื่อ "' + cleanText(to, 20) + '"', c); const t = online.get(u.name.toLowerCase()), pr = u.profile, rp = pr.rp || (pr.rp = emptyRP()); let what = '', msg = null;
  const all = /^all$/i.test(String(s.n || '')) || s.all, n = all ? Infinity : Math.floor(Number(String(s.n == null ? '' : s.n).replace(/[,_$]/g, '')) || 0);
  if (k === 'money' || k === 'bank') {
    if (!all && !(n >= 1)) return sys('ใส่จำนวนเงินที่จะริบ (ตัวเลข หรือ all)', c); const have = Math.floor(pr[k] || 0), take = Math.min(n, have); if (!t && take <= 0) return sys(u.name + ' ไม่มี' + (k === 'bank' ? 'เงินในธนาคาร' : 'เงินสด') + 'ให้ริบ', c); what = (k === 'bank' ? 'เงินในธนาคาร ' : 'เงินสด ') + (t ? (all ? 'ทั้งหมด' : money$(n)) : money$(take));
    if (t) msg = { t: 'take', k, n: all ? 1e9 : n }; else pr[k] = have - take;
  } else if (k === 'car') {
    const key = String(s.car || '').trim().toLowerCase(), allCars = key === 'all'; if (!allCars && !RPD.cars[key]) return sys('ไม่พบรุ่นรถ — ใช้รหัสรุ่น เช่น sedan, skyline หรือ all', c);
    what = 'รถ ' + (allCars ? 'ทุกคัน' : (CAR_NAMES[key] || key)); if (t) msg = { t: 'take', k: 'car', car: key }; else { const before = rp.cars.length; let done = false; rp.cars = rp.cars.filter(r => { if (allCars) return false; if (!done && r.t === key) { done = true; return false; } return true; }); what += ' (' + (before - rp.cars.length) + ' คัน)'; if (before === rp.cars.length) return sys(u.name + ' ไม่มีรถรุ่นนี้', c); }
  } else if (k === 'item') {
    const id = findItem(s.id); if (!id) return sys('ไม่พบไอเท็มนี้ (ใช้รหัสหรือชื่อไทย)', c); if (!all && !(n >= 1)) return sys('ใส่จำนวน (ตัวเลข หรือ all)', c); what = RPD.items[id].n + ' x' + (all ? 'ทั้งหมด' : n);
    if (t) msg = { t: 'take', k: 'item', id, n: all ? 1e9 : n }; else { const have = rp.inv[id] | 0; if (!have) return sys(u.name + ' ไม่มี ' + RPD.items[id].n, c); const left = all ? 0 : Math.max(0, have - n); if (left) rp.inv[id] = left; else delete rp.inv[id]; }
  } else return sys('ชนิดที่ริบไม่ถูกต้อง', c);
  if (t) { send(t, Object.assign(msg, { by: c.name })); } else { Store.mark(); Store.flush(); }
  log('* take', k, what, '<-', u.name, 'by', c.name); sys('🗑 ริบ ' + what + ' จาก ' + u.name + (t ? ' (ผู้เล่นออนไลน์ — เกมของเขาจะหักให้เอง)' : ' (บัญชีออฟไลน์ — แก้ในบัญชีแล้ว)'), c);
}
const isAdminC = c => !!c.admin || cfg.admins.some(n => n.toLowerCase() === c.name.toLowerCase());
const godOn = c => isAdminC(c) && !c.godOff; // admins are immortal unless they switch it off with /god off
function stripLive(t) { t.stripUntil = Date.now() + 6000; send(t, { t: 'strip' }); } // player is online: the client drops its guns right away
function command(c, text) {
  const [cmd, ...rest] = text.slice(1).split(' '), arg = rest.join(' ').trim(), isAdmin = isAdminC(c);
  switch (cmd.toLowerCase()) {
    case 'w': case 'msg': { const sp = arg.indexOf(' '); if (sp < 0) return sys('ใช้: /w ชื่อ ข้อความ', c); const t = byName(arg.slice(0, sp)); if (!t) return sys('ไม่พบผู้เล่นชื่อนั้น', c); const m = filterBad(cleanText(arg.slice(sp + 1), 140)); send(t, { t: 'chat', id: c.id, name: c.name, m, to: 1 }); send(c, { t: 'chat', id: c.id, name: c.name, m, to: 2, toName: t.name }); return; }
    case 'fine': { const sp = arg.search(/\s/), nm = sp > 0 ? arg.slice(0, sp) : arg, n = sp > 0 ? arg.slice(sp).trim() : ''; const v = byName(nm); if (!v) return sys('ใช้: /fine ชื่อผู้เล่น จำนวนเงิน (ตำรวจที่เข้าเวรเท่านั้น)', c); if (careerOf(c.u) !== 'police' || !c.duty || !c.alive) return sys('ต้องเป็นตำรวจที่เข้าเวรอยู่', c); return careerAct(c, 'police', { k: 'fine', to: v.id, n }); }
    case 'players': case 'list': return sys('ออนไลน์ ' + clients.size + '/' + cfg.maxPlayers + ': ' + [...clients.values()].map(o => o.name).join(', '), c);
    case 'admin': { // /admin <code> — unlocks the admin commands for this connection only (never saved); /admin off — give them up
      if (arg.toLowerCase() === 'off') { c.admin = false; send(c, { t: 'adm', on: isAdminC(c) ? 1 : 0 }); return sys('ออกจากโหมดแอดมินแล้ว', c); }
      if (cfg.adminCode.length < 8) return sys('เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งรหัสแอดมิน (ตั้งค่า ADMIN_CODE อย่างน้อย 8 ตัว)', c);
      if (c.admin) return sys('คุณเป็นแอดมินอยู่แล้ว — พิมพ์ /help ดูคำสั่ง', c);
      const k = 'adm:' + c.ip; if (tooMany(k)) return sys('ใส่รหัสผิดบ่อยเกินไป รอสักครู่แล้วลองใหม่', c);
      const h = x => crypto.createHash('sha256').update(String(x)).digest();
      if (!crypto.timingSafeEqual(h(arg), h(cfg.adminCode))) { fail(k, 5, 300000); log('! wrong admin code from', c.name, c.ip); return sys('รหัสแอดมินไม่ถูกต้อง', c); }
      c.admin = true; send(c, { t: 'adm', on: 1 }); log('* admin mode ON for', c.name); return sys('✔ เปิดโหมดแอดมินแล้ว (ใช้ได้จนกว่าจะออกจากเกม) — พิมพ์ /help ดูคำสั่ง', c);
    }
    case 'help': return sys('คำสั่ง: /w ชื่อ ข้อความ · /players · /admin รหัส · /fine ชื่อ จำนวน (ตำรวจเข้าเวร) · ' + (isAdmin ? '/kick ชื่อ · /kill ชื่อ · /revive ชื่อ|all · /god on|off · /jail ชื่อ [วินาที] · /unjail ชื่อ · /takemoney ชื่อ จำนวน|all · /takecar ชื่อ รุ่น|all · /takeitem ชื่อ ไอเท็ม [จำนวน|all] · /mute ชื่อ · /unmute ชื่อ · /ban ชื่อ · /unban ชื่อ · /passwd ชื่อ รหัสใหม่ · /career ชื่อ police|doctor|mechanic|none · /clearguns [ชื่อ] · /givemoney ชื่อ|all จำนวน · /giveitem ชื่อ|all ไอเท็ม [จำนวน] · /givecar ชื่อ|all รุ่น · /giveweapon ชื่อ|all อาวุธ · /gacha money|car ชื่อ|all [bronze|silver|gold] · /speed [รุ่นรถ|car|bike] ตัวคูณ · /spawn รุ่นรถ (เสกรถข้างหน้าตัว รวมรถทหาร) · /tp x z · /tp ชื่อ (วาร์ปไปหาผู้เล่น) · /bring ชื่อ (ดึงผู้เล่นมาหาตัว) · /say ข้อความ · /time 0-24 · /rain 0-1 · /admin off' : 'Tab = รายชื่อผู้เล่น'), c);
  }
  if (!isAdmin) return sys('ไม่รู้จักคำสั่ง (พิมพ์ /help)', c);
  switch (cmd.toLowerCase()) {
    case 'career': { const sp = arg.search(/\s/), nm = sp > 0 ? arg.slice(0, sp) : arg, role = sp > 0 ? arg.slice(sp).trim() : ''; const u = Store.get(nm); if (!u) return sys('ไม่พบบัญชีชื่อนั้น — ใช้: /career ชื่อ police|doctor|mechanic|none', c); const cr = parseCareer(role); if (cr === undefined) return sys('อาชีพที่มี: police (ตำรวจ) · doctor (หมอ) · mechanic (ช่างซ่อม) · none (ถอดอาชีพ)', c);
      const r = setCareer(u, cr, c); return sys((cr ? '🎖 ให้อาชีพ ' + CAREERS[cr].ic + ' ' + CAREERS[cr].n + ' แก่ ' + u.name + ' แล้ว (ติดบัญชีถาวร)' : '🎖 ถอดอาชีพของ ' + u.name + ' แล้ว') + (r.online ? '' : ' · ออฟไลน์: ข้อมูลสำรองในเบราว์เซอร์ของเขาจะอัปเดตเมื่อล็อกอินครั้งถัดไป') + (r.env ? ' · ⚠ ชื่อนี้ถูกล็อกด้วย env CAREERS บนเซิร์ฟเวอร์' : ''), c); }
    case 'kick': { const t = byName(arg); if (!t) return sys('ไม่พบผู้เล่น', c); send(t, { t: 'err', code: 'kick', m: 'คุณถูกเตะออกจากเซิร์ฟเวอร์' }); t.ws.close(); return sys(t.name + ' ถูกเตะ'); }
    case 'mute': case 'unmute': { const t = byName(arg); if (!t) return sys('ไม่พบผู้เล่น', c); t.muted = cmd.toLowerCase() === 'mute'; return sys(t.name + (t.muted ? ' ถูกปิดแชต' : ' เปิดแชตแล้ว'), c); }
    case 'ban': case 'unban': { const u = Store.get(arg); if (!u) return sys('ไม่พบบัญชีชื่อนั้น', c); if (u === c.u) return sys('แบนตัวเองไม่ได้', c); if (cmd.toLowerCase() === 'ban' && cfg.admins.map(x => x.toLowerCase()).includes(u.name.toLowerCase())) return sys('แบนแอดมินประจำไม่ได้', c);
      u.banned = cmd.toLowerCase() === 'ban'; Store.mark(); const t = byName(arg); if (t && u.banned) { send(t, { t: 'err', code: 'ban', m: 'บัญชีนี้ถูกระงับ' }); t.ws.close(); } log('* ' + cmd.toLowerCase(), u.name, 'by', c.name); return sys(u.name + (u.banned ? ' ถูกแบน' : ' ปลดแบนแล้ว'), c); }
    case 'passwd': { const sp = arg.indexOf(' '), u = sp > 0 ? Store.get(arg.slice(0, sp)) : null, pw = sp > 0 ? arg.slice(sp + 1).trim() : ''; if (!u || pw.length < 6 || pw.length > 64) return sys('ใช้: /passwd ชื่อ รหัสใหม่ (6-64 ตัว)', c);
      const salt = crypto.randomBytes(16); u.salt = salt.toString('hex'); u.hash = hashPw(pw, salt).toString('hex'); Store.mark(); Store.flush(); log('* password reset for', u.name, 'by', c.name); return sys('เปลี่ยนรหัสผ่านของ ' + u.name + ' แล้ว', c); }
    case 'clearguns': { // no name = every account on the server
      if (arg) { const u = Store.get(arg); if (!u) return sys('ไม่พบบัญชีชื่อนั้น', c); const n = stripWeapons(u); Store.flush(); const t = byName(arg); if (t) stripLive(t); log('* guns removed from', u.name, 'by', c.name); return sys('ลบปืนของ ' + u.name + ' แล้ว (' + n + ' กระบอก)', c); }
      cfg.weaponEpoch++; saveState(); let accs = 0, guns = 0; for (const k in Store.db.users) { const u = Store.db.users[k], n = stripWeapons(u); if (n) { accs++; guns += n; } } for (const t of clients.values()) stripLive(t);
      Store.flush(); log('* ALL guns removed by', c.name, '-> epoch', cfg.weaponEpoch, '(' + accs + ' accounts, ' + guns + ' guns)');
      return sys('🔫 ลบปืนทุกบัญชีแล้ว: ' + accs + ' บัญชี / ' + guns + ' กระบอก (epoch ' + cfg.weaponEpoch + ') — บน Render ให้ตั้ง WEAPON_EPOCH=' + cfg.weaponEpoch + ' ใน Environment เพื่อให้คงอยู่หลังรีเซ็ต', c); }
    case 'givemoney': { const [to, n] = arg.split(/\s+/); return adminGrant(c, { k: 'money', to, n: Number(String(n).replace(/[,_$]/g, '')) }); }
    case 'giveitem': { const [to, id, n] = arg.split(/\s+/); return adminGrant(c, { k: 'item', to, id, n: n === undefined ? 1 : Number(n) }); }
    case 'givecar': { const [to, car] = arg.split(/\s+/); return adminGrant(c, { k: 'car', to, car }); }
    case 'giveweapon': { const [to, w] = arg.split(/\s+/); return adminGrant(c, { k: 'weapon', to, w }); }
    case 'gacha': { const [kind, to, box] = arg.split(/\s+/); if (kind !== 'money' && kind !== 'car') return sys('ใช้: /gacha money|car ชื่อ|all [bronze|silver|gold]', c); return adminGrant(c, { k: kind === 'car' ? 'gcar' : 'gmoney', to, box }); }
    case 'spawn': { const key = String(arg.split(/\s+/)[0] || '').toLowerCase(); if (!/^[a-z0-9_]{2,24}$/.test(key)) return sys('ใช้: /spawn รุ่นรถ เช่น /spawn ratel หรือ /spawn sedan (ดูรายชื่อในแผงแอดมิน แท็บ 🚗 เสกรถ)', c); log('* spawn', key, 'by', c.name); return send(c, { t: 'spawn', k: key }); }
    case 'tp': case 'warp': return tpCmd(c, false, arg);
    case 'bring': case 'tphere': return tpCmd(c, true, arg);
    case 'speed': { // /speed · /speed 1.5 (everything) · /speed <type|car|bike> 2 · /speed reset  — multiplies the top speed and acceleration of vehicles
      const a = arg.split(/\s+/).filter(Boolean), show = () => 'ความเร็วรถ: ทั้งเกม ×' + SPD.g + (Object.keys(SPD.t).length ? ' · เฉพาะรุ่น ' + Object.keys(SPD.t).map(k => k + ' ×' + SPD.t[k]).join(', ') : '') + '  (ช่วง ' + SPD_MIN + '–' + SPD_MAX + ')';
      if (!a.length) return sys(show(), c);
      if (a[0].toLowerCase() === 'reset') { SPD.g = 1; SPD.t = {}; }
      else if (a.length === 1) { const x = parseFloat(a[0]); if (!isFinite(x)) return sys('ใช้: /speed 1.5 · /speed รุ่นรถ|car|bike 2 · /speed รุ่นรถ off · /speed reset', c); SPD.g = +clamp(x, SPD_MIN, SPD_MAX).toFixed(2); }
      else { const k = a[0].toLowerCase(); if (!/^[a-z0-9_]{2,24}$/.test(k)) return sys('ชื่อรุ่นรถไม่ถูกต้อง', c); if (a[1].toLowerCase() === 'off' || a[1] === '1') delete SPD.t[k]; else { const x = parseFloat(a[1]); if (!isFinite(x)) return sys('ใช้: /speed รุ่นรถ 2', c); if (Object.keys(SPD.t).length >= 40 && !(k in SPD.t)) return sys('ตั้งค่าเฉพาะรุ่นได้สูงสุด 40 รายการ', c); SPD.t[k] = +clamp(x, SPD_MIN, SPD_MAX).toFixed(2); } }
      saveState(); bcast(worldMsg()); log('~ vehicle speed', JSON.stringify(SPD), 'by', c.name); return sys('✔ ' + show(), c); }
    case 'god': { const a = arg.toLowerCase(); c.godOff = a === 'off' || a === '0' ? true : a === 'on' || a === '1' ? false : !c.godOff; send(c, { t: 'god', on: godOn(c) ? 1 : 0 }); return sys(godOn(c) ? '🛡 โหมดอมตะ: เปิด (ไม่ตาย ไม่เจ็บ รถไม่พัง)' : '🛡 โหมดอมตะ: ปิด — คุณตายได้เหมือนผู้เล่นทั่วไป', c); }
    case 'kill': { const t = byName(arg); if (!t) return sys('ไม่พบผู้เล่นออนไลน์ชื่อนั้น — ใช้: /kill ชื่อ', c); if (!t.alive) return sys(t.name + ' ตายอยู่แล้ว', c); send(t, { t: 'akill', by: c.name }); log('* kill', t.name, 'by', c.name); return sys('☠ สั่งตาย ' + t.name + ' แล้ว', c); }
    case 'revive': case 'raise': { const T = arg.toLowerCase() === 'all' ? [...clients.values()].filter(x => !x.alive) : [byName(arg)].filter(Boolean); if (!T.length) return sys(arg.toLowerCase() === 'all' ? 'ไม่มีใครตายอยู่' : 'ไม่พบผู้เล่นออนไลน์ชื่อนั้น — ใช้: /revive ชื่อ (หรือ /revive all)', c); for (const t of T) { send(t, { t: 'arev', by: c.name }); log('* revive', t.name, 'by', c.name); } return sys('💖 ชุบชีวิต/ฟื้นพลังชีวิต ' + (T.length === 1 ? T[0].name : T.length + ' คน') + ' แล้ว', c); }
    case 'jail': { const sp = arg.search(/\s/), nm = sp > 0 ? arg.slice(0, sp) : arg, sec = sp > 0 ? parseInt(arg.slice(sp)) : JAIL_S, t = byName(nm); if (!t) return sys('ไม่พบผู้เล่นออนไลน์ชื่อนั้น — ใช้: /jail ชื่อ [วินาที]', c); if (isAdminC(t) && t !== c) return sys('ขังแอดมินด้วยกันไม่ได้', c); jailGo(t, sec || JAIL_S, c); return sys('🔒 ขัง ' + t.name + ' แล้ว', c); }
    case 'unjail': { const t = byName(arg); if (!t || !t.jail) return sys('ผู้เล่นคนนี้ไม่ได้ถูกขังอยู่', c); jailFree(t, 'แอดมินปล่อยตัว'); return sys('🔓 ปล่อยตัว ' + t.name + ' แล้ว', c); }
    case 'takemoney': case 'takebank': { const sp = arg.lastIndexOf(' '), to = sp > 0 ? arg.slice(0, sp) : arg, n = sp > 0 ? arg.slice(sp + 1) : ''; return adminTake(c, { k: cmd.toLowerCase() === 'takebank' ? 'bank' : 'money', to, n }); }
    case 'takecar': { const sp = arg.lastIndexOf(' '); if (sp < 0) return sys('ใช้: /takecar ชื่อ รุ่นรถ|all', c); return adminTake(c, { k: 'car', to: arg.slice(0, sp), car: arg.slice(sp + 1) }); }
    case 'takeitem': { const a = arg.split(/\s+/); if (a.length < 2) return sys('ใช้: /takeitem ชื่อ ไอเท็ม [จำนวน|all]', c); const last = a[a.length - 1], num$ = /^(all|\d+)$/i.test(last) && a.length >= 3; return adminTake(c, { k: 'item', to: a[0], id: (num$ ? a.slice(1, -1) : a.slice(1)).join(' '), n: num$ ? last : 'all' }); }
    case 'say': return sys('📢 ' + arg);
    case 'time': { const h = parseFloat(arg); if (isFinite(h)) { setHour(((h % 24) + 24) % 24); bcast(worldMsg()); } return; }
    case 'rain': { const r = clamp(parseFloat(arg) || 0, 0, 1); world.rainTarget = r; world.nextWeather = Date.now() + 240000; bcast(worldMsg()); return; }
  }
  sys('ไม่รู้จักคำสั่ง (พิมพ์ /help)', c);
}

// ---------------------------------------------------------------- tick: snapshots, ping, world clock, weather
let tickN = 0, secN = 0, rosterDirty = false;
setInterval(() => {
  tickN++; rideCheck(); const arr = []; for (const c of clients.values()) if (c.st && c.dirty) { const s = c.st, o = [c.id].concat(s.p); o.push(s.f, s.w); if (s.c) o.push(s.c); else if (c.ride) o.push(null, c.ride.o.id); arr.push(o); c.dirty = false; c.snapped = true; }
  if (arr.length) { const msg = JSON.stringify({ t: 'snap', p: arr }); for (const c of clients.values()) { if (arr.length === 1 && arr[0][0] === c.id) continue; send(c, msg); } } // the receiver ignores its own entry
}, Math.round(1000 / cfg.tickHz));
setInterval(() => { // 1 Hz: ping probes, idle kick, weather
  const now = Date.now();
  for (const c of clients.values()) { if (now - c.lastSeen > 45000) { send(c, { t: 'err', code: 'idle', m: 'หมดเวลาการเชื่อมต่อ' }); c.ws.close(); continue; } if (now - c.lastPong > 30000) { c.ws.terminate(); continue; } try { c.ws.ping(); } catch (e) { } c.pgN = (c.pgN + 1) & 0xffff; c.pgT = now; send(c, { t: 'pg', n: c.pgN }); }
  if (now > world.nextWeather) { world.rainTarget = world.rainTarget > 0.1 ? 0 : (Math.random() < 0.45 ? +(0.5 + Math.random() * 0.5).toFixed(2) : 0); world.nextWeather = now + 110000 + Math.random() * 150000; bcast(worldMsg()); }
  for (const c of clients.values()) {
    if (c.cuff && (now > c.cuff.until || !clients.has(c.cuff.by))) uncuff(c, 'หมดเวลา');
    if (c.jail && now > c.jail.until) jailFree(c, 'ครบเวลาแล้ว');
    if (c.duty) { const cr = careerOf(c.u); if (!cr) { dutyOff(c); continue; } if (now - (c.lastMoveT || 0) < 150000 && c.alive) c.dutyAcc = (c.dutyAcc || 0) + 1; if (c.dutyAcc >= SALARY_SEC) { c.dutyAcc = 0; deliver(c, { k: 'money', n: CAREERS[cr].pay }, CAREERS[cr].ic + ' เงินเดือน' + CAREERS[cr].n); log('~ salary', c.name, cr, CAREERS[cr].pay); } }
  }
  taxiTick(); secN++; if (secN % 10 === 0) bcast(worldMsg()); if (secN % 3 === 0 || rosterDirty) { rosterDirty = false; bcast({ t: 'roster', p: [...clients.values()].map(pub) }); }
}, 1000).unref();

// ---------------------------------------------------------------- console (admin) + shutdown
if (process.stdin.isTTY) {
  const rl = readline.createInterface({ input: process.stdin });
  rl.on('line', line => {
    const [cmd, ...r] = line.trim().split(' '), arg = r.join(' ');
    if (cmd === 'list') { for (const c of clients.values()) console.log(c.id, c.name, c.ip, c.ping + 'ms'); }
    else if (cmd === 'kick') { const t = byName(arg); if (t) { send(t, { t: 'err', code: 'kick', m: 'คุณถูกเตะออกจากเซิร์ฟเวอร์' }); t.ws.close(); } }
    else if (cmd === 'say') sys('📢 ' + arg);
    else if (cmd === 'ban' || cmd === 'unban') { const u = Store.get(arg); if (u) { u.banned = cmd === 'ban'; Store.mark(); const t = byName(arg); if (t && u.banned) { send(t, { t: 'err', code: 'ban', m: 'บัญชีนี้ถูกระงับ' }); t.ws.close(); } console.log(cmd, u.name); } }
    else if (cmd === 'passwd') { const [n, p] = arg.split(' '); const u = Store.get(n || ''); if (u && p && p.length >= 6) { const salt = crypto.randomBytes(16); u.salt = salt.toString('hex'); u.hash = hashPw(p, salt).toString('hex'); Store.mark(); console.log('password changed for', u.name); } else console.log('usage: passwd <user> <newpassword(>=6)>'); }
    else if (cmd === 'save') { Store.mark(); Store.flush(); console.log('saved'); }
    else if (cmd === 'quit' || cmd === 'exit') shutdown();
    else console.log('commands: list | kick <name> | say <msg> | ban <name> | unban <name> | passwd <name> <pw> | save | quit');
  });
}
function shutdown() { log('saving & shutting down...'); for (const c of clients.values()) { try { c.ws.close(1001); } catch (e) { } } Store.mark(); Store.flush(); process.exit(0); }
process.on('SIGINT', shutdown); process.on('SIGTERM', shutdown);
process.on('uncaughtException', e => { console.error('uncaught', e); }); process.on('unhandledRejection', e => { console.error('unhandled', e); });

for (const n of cfg.admins) if (!Store.get(n)) log('! admin account "' + n + '" is not registered yet — register it FIRST, otherwise someone else could take that name');
server.listen(cfg.port, cfg.host, () => {
  log('============================================');
  log(' ' + cfg.serverName + '  —  up on port ' + cfg.port + '  (max ' + cfg.maxPlayers + ' players)');
  log(' game:  ' + (gamePath || 'NOT FOUND'));
  log(' open:  http://localhost:' + cfg.port + '   (friends on your network: http://<your-ip>:' + cfg.port + ')');
  log('============================================');
});
