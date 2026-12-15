/** ConcertIt Phase A security primitives: one-time codes, opaque session
 * tokens, rate limiting, structured logging. Pure / dependency-free so the
 * Mario pipeline can adopt them incrementally (AUTH_MODE=optional default).
 * Secrets are never stored in plaintext: codes -> HMAC-SHA256(pepper),
 * session tokens -> SHA-256. See schema.sql for the Postgres target model;
 * the JSON store here is the single-instance pilot equivalent. */
import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

/* ---------------------------------------------------------- one-time codes */
// Crockford base32 (no I/L/O/U): unambiguous when read aloud / typed.
export const CODE_ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
export function normalizeCode(raw) {
  return String(raw ?? '').toUpperCase().replace(/[^0-9A-Z]/g, '')
    .replace(/[IL]/g, '1').replace(/O/g, '0').replace(/U/g, 'V');
}
const checkChar = (body) => CODE_ALPHABET[[...body].reduce((s, c) => s + CODE_ALPHABET.indexOf(c), 0) % 32];
/** 12 random chars (60 bits) + 1 check char, grouped K7QX-9M2D-TR4V-C. */
export function generateCode() {
  const bytes = randomBytes(12);
  const body = [...bytes].map((b) => CODE_ALPHABET[b & 31]).join('');
  const full = body + checkChar(body);
  return `${full.slice(0, 4)}-${full.slice(4, 8)}-${full.slice(8, 12)}-${full.slice(12)}`;
}
export function isWellFormedCode(raw) {
  const c = normalizeCode(raw);
  return c.length === 13 && [...c].every((ch) => CODE_ALPHABET.includes(ch)) && checkChar(c.slice(0, 12)) === c[12];
}
export const hashCode = (raw, pepper) =>
  createHmac('sha256', pepper).update(normalizeCode(raw)).digest('hex');
export const hashToken = (token) => createHash('sha256').update(String(token)).digest('hex');
export const newToken = () => randomBytes(32).toString('base64url'); // 256-bit opaque
export const newId = (prefix) => `${prefix}_${randomBytes(16).toString('base64url')}`;
export function safeEqual(a, b) {
  const ba = Buffer.from(String(a ?? '')), bb = Buffer.from(String(b ?? ''));
  return ba.length === bb.length && ba.length > 0 && timingSafeEqual(ba, bb);
}

/* --------------------------------------------------------------- rate limit */
/** Fixed-window limiter. check(key, limit, windowMs) -> {ok, retryAfterSec} */
export class RateLimiter {
  constructor(now = () => Date.now()) { this.now = now; this.hits = new Map(); }
  check(key, limit, windowMs) {
    const t = this.now(), bucket = Math.floor(t / windowMs);
    const k = `${key}:${bucket}`;
    const n = (this.hits.get(k) ?? 0) + 1;
    this.hits.set(k, n);
    if (this.hits.size > 50000) for (const key2 of this.hits.keys()) if (!key2.endsWith(`:${bucket}`)) this.hits.delete(key2);
    return n <= limit ? { ok: true, remaining: limit - n }
      : { ok: false, retryAfterSec: Math.ceil(((bucket + 1) * windowMs - t) / 1000) };
  }
}

/* ------------------------------------------------------------ logging */
/** Structured JSON log; IPs/devices are salted-hash truncated, never raw. */
export const logHash = (v, salt = '') => v ? createHash('sha256').update(salt + v).digest('hex').slice(0, 12) : undefined;
export function makeLogger(salt = '', sink = (line) => console.log(line)) {
  return (level, event, fields = {}) =>
    sink(JSON.stringify({ ts: new Date().toISOString(), level, event, ...fields }));
}

/* ------------------------------------------------------------ auth store */
/** Single-instance JSON store (atomic rename). All mutations are synchronous
 * in-process, which makes code redemption atomic here; schema.sql carries
 * the equivalent conditional-UPDATE transaction for multi-instance. */
export class AuthStore {
  constructor(dataDir, pepper) {
    mkdirSync(dataDir, { recursive: true });
    this.file = join(dataDir, 'auth.json');
    this.pepper = pepper;
    this.db = existsSync(this.file)
      ? JSON.parse(readFileSync(this.file, 'utf8'))
      : { codes: {}, entitlements: {}, sessions: {}, showEpoch: {}, groupPasses: {} };
  }
  save() {
    const tmp = `${this.file}.tmp`;
    writeFileSync(tmp, JSON.stringify(this.db), { mode: 0o600 });
    renameSync(tmp, this.file);
  }
  createCodeBatch({ showId, count = 1, role = 'viewer', expiresAt = null, batchLabel = null }) {
    const n = Math.min(Math.max(1, Math.round(count) || 1), 10000);
    const codes = [];
    for (let i = 0; i < n; i++) {
      let code, hash, guard = 0;
      do { code = generateCode(); hash = hashCode(code, this.pepper); } while (this.db.codes[hash] && ++guard < 10);
      if (this.db.codes[hash]) continue;
      this.db.codes[hash] = { id: newId('code'), showId, role, status: 'active', expiresAt,
        batchLabel, hint: normalizeCode(code).slice(0, 3), createdAt: new Date().toISOString(), redeemedAt: null };
      codes.push(code); // plaintext returned ONCE to admin; never persisted
    }
    this.save();
    return codes;
  }
  /** Redeem -> {sessionToken, entitlement} or null (identical failure for
   * unknown / used / expired / malformed: no oracle). */
  redeem(rawCode, deviceId = null, ttlMs = 90 * 24 * 3600e3) {
    if (!isWellFormedCode(rawCode)) return null;
    const rec = this.db.codes[hashCode(rawCode, this.pepper)];
    if (!rec || rec.status !== 'active') return null;
    if (rec.expiresAt && Date.parse(rec.expiresAt) < Date.now()) { rec.status = 'expired'; this.save(); return null; }
    rec.status = 'redeemed'; rec.redeemedAt = new Date().toISOString();
    const entitlement = { id: newId('ent'), showId: rec.showId, role: rec.role, deviceId,
      status: 'active', createdAt: rec.redeemedAt, expiresAt: new Date(Date.now() + ttlMs).toISOString() };
    this.db.entitlements[entitlement.id] = entitlement;
    const session = this.issueSession(entitlement, ttlMs);
    this.save();
    return { ...session, entitlement };
  }
  issueSession(entitlement, ttlMs = 72 * 3600e3) {
    const token = newToken();
    const expiresAt = new Date(Date.now() + ttlMs).toISOString();
    this.db.sessions[hashToken(token)] = { entitlementId: entitlement.id, showId: entitlement.showId,
      role: entitlement.role, deviceId: entitlement.deviceId ?? null,
      epoch: this.db.showEpoch[entitlement.showId] ?? 0, expiresAt };
    return { sessionToken: token, expiresAt };
  }
  /** Direct token (organizer/attendee join) without a code. */
  issueDirectToken({ showId, role = 'attendee', deviceId = null, ttlMs = 72 * 3600e3 }) {
    const entitlement = { id: newId('ent'), showId, role, deviceId, status: 'active',
      createdAt: new Date().toISOString(), expiresAt: new Date(Date.now() + ttlMs).toISOString() };
    this.db.entitlements[entitlement.id] = entitlement;
    const session = this.issueSession(entitlement, ttlMs);
    this.save();
    return { ...session, entitlement };
  }
  authenticate(token) {
    if (!token) return null;
    const s = this.db.sessions[hashToken(token)];
    if (!s || Date.parse(s.expiresAt) < Date.now()) return null;
    if ((this.db.showEpoch[s.showId] ?? 0) !== s.epoch) return null; // epoch bump = revoke all
    const ent = this.db.entitlements[s.entitlementId];
    if (!ent || ent.status !== 'active') return null;
    return { entitlementId: s.entitlementId, showId: s.showId, role: s.role, deviceId: s.deviceId };
  }
  revokeEntitlement(id) {
    const ent = this.db.entitlements[id];
    if (!ent) return false;
    ent.status = 'revoked'; this.save(); return true;
  }
  /* ---- group pass: N pre-created seats, invite token hashed at rest.
   * Seat claim is atomic in-process (single instance); schema.sql has the
   * SKIP LOCKED equivalent. Owner = entitlement created at purchase. */
  createGroupPass({ showId, seats = 5, role = 'viewer', ownerDeviceId = null, ttlMs = 90*24*3600e3 }) {
    const n = Math.min(Math.max(2, Math.round(seats)||5), 50);
    const owner = { id: newId('ent'), showId, role, deviceId: ownerDeviceId, status:'active',
      createdAt:new Date().toISOString(), expiresAt:new Date(Date.now()+ttlMs).toISOString() };
    this.db.entitlements[owner.id]=owner;
    const inviteToken = newToken();
    const pass = { id:newId('grp'), showId, role, ownerEntitlementId:owner.id, status:'active',
      inviteHash: hashToken(inviteToken), inviteExpiresAt:new Date(Date.now()+7*24*3600e3).toISOString(),
      seats:Array.from({length:n},()=>({id:newId('seat'),status:'open',entitlementId:null,deviceId:null,releases:0})),
      createdAt:new Date().toISOString(), expiresAt:owner.expiresAt, failedClaims:0 };
    pass.seats[0]={...pass.seats[0],status:'claimed',entitlementId:owner.id,deviceId:ownerDeviceId};
    this.db.groupPasses ??= {}; this.db.groupPasses[pass.id]=pass;
    const session=this.issueSession(owner,ttlMs); this.save();
    return { groupPass:this.publicGroupPass(pass), inviteToken, ...session, entitlement:owner };
  }
  publicGroupPass(pass){ return { id:pass.id, showId:pass.showId, role:pass.role, status:pass.status,
    seatsTotal:pass.seats.length, seatsClaimed:pass.seats.filter(x=>x.status==='claimed').length,
    seats:pass.seats.map(x=>({id:x.id,status:x.status})), inviteExpiresAt:pass.inviteExpiresAt, expiresAt:pass.expiresAt }; }
  findGroupByInvite(token){ if(!token) return null; const h=hashToken(token);
    return Object.values(this.db.groupPasses??{}).find(g=>safeEqual(g.inviteHash,h))??null; }
  claimGroupSeat(inviteToken, deviceId=null, ttlMs=90*24*3600e3){
    const pass=this.findGroupByInvite(inviteToken);
    if(!pass||pass.status!=='active'||Date.parse(pass.inviteExpiresAt)<Date.now()) return null;
    const seat=pass.seats.find(x=>x.status==='open');
    if(!seat){ pass.failedClaims=(pass.failedClaims??0)+1;
      if(pass.failedClaims>3*pass.seats.length){ pass.inviteHash=hashToken(newToken()); pass.failedClaims=0; } // auto-rotate on abuse
      this.save(); return { error:'group_full' }; }
    const ent={id:newId('ent'),showId:pass.showId,role:pass.role,deviceId,status:'active',
      createdAt:new Date().toISOString(),expiresAt:pass.expiresAt,groupPassId:pass.id,seatId:seat.id};
    this.db.entitlements[ent.id]=ent; seat.status='claimed'; seat.entitlementId=ent.id; seat.deviceId=deviceId;
    const session=this.issueSession(ent,ttlMs); this.save();
    return { ...session, entitlement:ent, groupPass:this.publicGroupPass(pass), seatId:seat.id };
  }
  rotateGroupInvite(passId, ownerEntitlementId){
    const pass=this.db.groupPasses?.[passId];
    if(!pass||pass.ownerEntitlementId!==ownerEntitlementId) return null;
    const inviteToken=newToken(); pass.inviteHash=hashToken(inviteToken);
    pass.inviteExpiresAt=new Date(Date.now()+7*24*3600e3).toISOString(); this.save();
    return { inviteToken, groupPass:this.publicGroupPass(pass) };
  }
  releaseGroupSeat(passId, seatId, ownerEntitlementId){
    const pass=this.db.groupPasses?.[passId];
    if(!pass||pass.ownerEntitlementId!==ownerEntitlementId) return null;
    const seat=pass.seats.find(x=>x.id===seatId);
    if(!seat||seat.status!=='claimed'||seat.entitlementId===ownerEntitlementId||seat.releases>=3) return null;
    if(seat.entitlementId&&this.db.entitlements[seat.entitlementId]) this.db.entitlements[seat.entitlementId].status='revoked';
    seat.status='open'; seat.entitlementId=null; seat.deviceId=null; seat.releases++;
    this.save(); return { groupPass:this.publicGroupPass(pass) };
  }
  bumpShowEpoch(showId) { this.db.showEpoch[showId] = (this.db.showEpoch[showId] ?? 0) + 1; this.save(); return this.db.showEpoch[showId]; }
}

/** Pepper: env CODE_PEPPER, else a persisted random secret (0600) so codes
 * survive restarts on a single instance. Rotate = invalidate unredeemed. */
export function loadPepper(dataDir) {
  if (process.env.CODE_PEPPER) return process.env.CODE_PEPPER;
  mkdirSync(dataDir, { recursive: true });
  const f = join(dataDir, '.code-pepper');
  if (existsSync(f)) return readFileSync(f, 'utf8').trim();
  const pepper = randomBytes(32).toString('hex');
  writeFileSync(f, pepper, { mode: 0o600 });
  return pepper;
}
