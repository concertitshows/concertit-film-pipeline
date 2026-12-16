/** ConcertIt join spine (Claude P0, Dec 16 2026): show registry with
 * public QR join codes, consent-gated attendee tokens, resumable chunk
 * uploads with per-device limits, per-song plan splitting.
 * Storage-agnostic: local disk now, R2 presigned multipart swaps in behind
 * the same API once credentials exist (needs Diego yes/spend). */
import { createHmac, randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { hashToken, newId, safeEqual } from './security.mjs';

export const CONSENT_VERSION = '2026-12-16.v1';
// Streaming segments (Dec 16): 90 min at 30s segments = 180 clips / ~8.1 GB
// per phone at 1080p, so clip/byte caps must cover a full show of segments.
export const LIMITS = { maxClipsPerDevice: 3000, maxBytesPerDevice: 16 * 1024 ** 3, maxChunkBytes: 16 * 1024 ** 2 };

const safeId = (s) => String(s ?? '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 80);
export const normalizeJoinCode = (raw) => String(raw ?? '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);

export class ShowStore {
  constructor(dataDir, pepper) {
    mkdirSync(dataDir, { recursive: true });
    this.file = join(dataDir, 'shows.json');
    this.pepper = pepper;
    this.db = existsSync(this.file) ? JSON.parse(readFileSync(this.file, 'utf8'))
      : { shows: {}, uploads: {}, clips: {} };
    this.db.shows ??= {}; this.db.uploads ??= {}; this.db.clips ??= {};
  }
  save() { const t = `${this.file}.tmp`; writeFileSync(t, JSON.stringify(this.db), { mode: 0o600 }); renameSync(t, this.file); }
  codeHash(code) { return createHmac('sha256', this.pepper).update('join:' + normalizeJoinCode(code)).digest('hex'); }

  createShow({ showId, joinCode, title, artist, venue, startsAt, endsAt }) {
    const id = safeId(showId); if (!id) throw new Error('showId required');
    const code = normalizeJoinCode(joinCode) || randomBytes(4).toString('hex').toUpperCase();
    if (code.length < 4) throw new Error('joinCode too short');
    if (Object.values(this.db.shows).some((s) => safeEqual(s.joinCodeHash, this.codeHash(code)) && s.showId !== id))
      throw new Error('joinCode already in use');
    const show = { showId: id, title: title ?? id, artist: artist ?? null, venue: venue ?? null,
      startsAt: startsAt ?? null, endsAt: endsAt ?? null,
      joinCodeHash: this.codeHash(code), createdAt: new Date().toISOString() };
    this.db.shows[id] = show; this.save();
    return { ...show, joinCode: code, joinPath: `/j/${code}` }; // code shown once to admin
  }
  showByCode(code) {
    const h = this.codeHash(code);
    return Object.values(this.db.shows).find((s) => safeEqual(s.joinCodeHash, h)) ?? null;
  }
  publicShow(show) {
    return show && { showId: show.showId, title: show.title, artist: show.artist, venue: show.venue,
      startsAt: show.startsAt, endsAt: show.endsAt, consentVersion: CONSENT_VERSION };
  }
  /** Token TTL: until 48h after show end (Claude P0), else 72h. */
  tokenTtlMs(show, now = Date.now()) {
    const end = show?.endsAt ? Date.parse(show.endsAt) : NaN;
    return Number.isFinite(end) ? Math.max(3600e3, end + 48 * 3600e3 - now) : 72 * 3600e3;
  }
  deviceUsage(showId, deviceKey) {
    const clips = Object.values(this.db.clips).filter((c) => c.showId === showId && c.deviceKey === deviceKey);
    return { clips: clips.length, bytes: clips.reduce((s, c) => s + (c.bytes || 0), 0) };
  }
  createUpload({ showId, clipId, totalBytes, capturedAtMs, role, deviceKey, entitlementId, segment = null }) {
    const id = safeId(clipId); if (!id) throw new Error('clipId required');
    const total = Math.round(Number(totalBytes));
    if (!Number.isFinite(total) || total <= 0) throw new Error('totalBytes required');
    const usage = this.deviceUsage(showId, deviceKey);
    if (usage.clips >= LIMITS.maxClipsPerDevice) throw Object.assign(new Error('device clip limit'), { code: 429 });
    if (usage.bytes + total > LIMITS.maxBytesPerDevice) throw Object.assign(new Error('device byte limit'), { code: 429 });
    const uploadId = newId('upl');
    this.db.uploads[uploadId] = { uploadId, showId, clipId: id, totalBytes: total,
      capturedAtMs: Number(capturedAtMs) || null, role: ['board', 'anchor', 'fan'].includes(role) ? role : 'fan',
      deviceKey, entitlementId, segment, received: 0, status: 'open', createdAt: new Date().toISOString() };
    this.save();
    return this.db.uploads[uploadId];
  }
  upload(id) { return this.db.uploads[id] ?? null; }
  setReceived(id, received, status) {
    const u = this.db.uploads[id]; if (!u) return null;
    u.received = received; if (status) u.status = status; this.save(); return u;
  }
  completeUpload(id, bytes) {
    const u = this.db.uploads[id]; if (!u) return null;
    u.status = 'complete'; u.received = bytes; u.completedAt = new Date().toISOString();
    this.db.clips[`${u.showId}/${u.clipId}`] = { showId: u.showId, clipId: u.clipId, bytes,
      capturedAtMs: u.capturedAtMs, role: u.role, deviceKey: u.deviceKey, entitlementId: u.entitlementId,
      completedAt: u.completedAt };
    this.save(); return u;
  }
  clipsForShow(showId) { return Object.values(this.db.clips).filter((c) => c.showId === showId); }
}

/** Split a render plan into per-song sub-plans. Song windows are master
 * timeline ms; segments are clipped to each window. Pure + tested. */
export function splitPlanBySongs(plan, songs) {
  if (!Array.isArray(songs) || !songs.length) return [];
  return songs.map((song, i) => {
    const startMs = Number(song.startMs), endMs = Number(song.endMs);
    const segments = [];
    for (const s of plan.segments ?? []) {
      const captureMs = Number(s.timelineStartMs) > 0 ? Number(s.timelineStartMs) : Number(s.capturedAtMs);
      if (!Number.isFinite(captureMs)) continue;
      const segStart = captureMs + (Number(s.startSec) || 0) * 1000;
      const durMs = (Number(s.durationSec) > 0 ? Number(s.durationSec)
        : (Number(s.endSec) || 0) - (Number(s.startSec) || 0)) * 1000;
      const segEnd = segStart + durMs;
      const a = Math.max(segStart, startMs), b = Math.min(segEnd, endMs);
      if (b - a < 300) continue;
      segments.push({ ...s, startSec: (a - captureMs) / 1000, endSec: (b - captureMs) / 1000,
        durationSec: (b - a) / 1000 });
    }
    return { songIndex: i, title: song.title ?? `Song ${i + 1}`,
      showId: `${safeId(plan.showId)}--song${i + 1}`,
      plan: { ...plan, showId: `${safeId(plan.showId)}--song${i + 1}`, segments } };
  }).filter((x) => x.plan.segments.length);
}

export const deviceKeyOf = (deviceId, entitlementId) =>
  hashToken(String(deviceId || entitlementId || 'unknown')).slice(0, 24);

/** Consent + resumable upload page served at /j/<code>. No external assets. */
export function joinPageHtml(show, code) {
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  return `<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ConcertIt — ${esc(show.title)}</title>
<style>body{font-family:system-ui,sans-serif;background:#0B0B10;color:#F7F5FF;margin:0;padding:24px}
.card{max-width:520px;margin:auto}h1{font-size:28px}.accent{color:#8B5CF6}
label{display:block;margin:16px 0;line-height:1.45}button{background:#8B5CF6;color:#fff;border:0;
padding:16px 24px;border-radius:999px;font-size:17px;width:100%}button:disabled{opacity:.4}
input[type=file]{margin:16px 0;width:100%}progress{width:100%;height:20px}.small{opacity:.75;font-size:14px}</style></head>
<body><div class="card"><h1>Film a moment. <span class="accent">Live the night.</span></h1>
<p><strong>${esc(show.artist ?? show.title)}</strong>${show.venue ? ` · ${esc(show.venue)}` : ''}</p>
<p>Film a moment or two, put your phone away, and upload your clips here after the show.
Contributors get the finished film free.</p>
<label><input type="checkbox" id="age"> I am 18 or older.</label>
<label><input type="checkbox" id="consent"> I give ConcertIt and the artist permission to use
clips I upload from this show in the finished concert film and its promotion. I filmed them myself.</label>
<button id="join" disabled>Join this show</button>
<div id="up" hidden><input type="file" id="files" accept="video/*" multiple>
<button id="send">Upload clips</button><progress id="bar" value="0" max="100"></progress>
<p class="small" id="status"></p></div>
<p class="small">Consent version ${CONSENT_VERSION}. Uploads resume automatically if your connection drops.</p></div>
<script>
const code=${JSON.stringify(normalizeJoinCode(code))};
const $=id=>document.getElementById(id);
const deviceId=localStorage.getItem('ci-device')||(()=>{const d=crypto.randomUUID();localStorage.setItem('ci-device',d);return d})();
let token=localStorage.getItem('ci-token-'+code)||'';
const gate=()=>{$('join').disabled=!($('age').checked&&$('consent').checked)};
$('age').onchange=gate;$('consent').onchange=gate;
if(token){$('up').hidden=false;$('join').textContent='Joined ✓'}
$('join').onclick=async()=>{const r=await fetch('/v1/join',{method:'POST',headers:{'Content-Type':'application/json'},
body:JSON.stringify({code,consent:true,age18:true,deviceId,consentVersion:${JSON.stringify(CONSENT_VERSION)}})});
if(!r.ok){$('status').textContent='Could not join — check the code and try again.';return}
const d=await r.json();token=d.sessionToken;localStorage.setItem('ci-token-'+code,token);
$('up').hidden=false;$('join').textContent='Joined ✓'};
const CHUNK=4*1024*1024;
async function uploadFile(file){
 const clipId='web-'+deviceId.slice(0,8)+'-'+file.name.replace(/[^a-zA-Z0-9_-]/g,'').slice(0,40)+'-'+file.size;
 const r=await fetch('/v1/shows/'+window.__showId+'/uploads',{method:'POST',
  headers:{'Content-Type':'application/json',Authorization:'Bearer '+token},
  body:JSON.stringify({clipId,totalBytes:file.size,capturedAtMs:file.lastModified,deviceId})});
 if(!r.ok)throw new Error('init '+r.status);const u=await r.json();
 let off=u.received||0;
 while(off<file.size){const part=file.slice(off,off+CHUNK);
  const c=await fetch('/v1/uploads/'+u.uploadId+'/chunks/'+off,{method:'PUT',
   headers:{Authorization:'Bearer '+token},body:part});
  if(!c.ok)throw new Error('chunk '+c.status);off=(await c.json()).received;
  $('bar').value=Math.round(off/file.size*100)}
 const done=await fetch('/v1/uploads/'+u.uploadId+'/complete',{method:'POST',
  headers:{Authorization:'Bearer '+token}});if(!done.ok)throw new Error('complete '+done.status)}
$('send').onclick=async()=>{try{await navigator.wakeLock?.request('screen').catch(()=>{});$('status').textContent='Keep this screen open while uploading.';for(const f of $('files').files){$('status').textContent='Uploading '+f.name;await uploadFile(f)}
$('status').textContent='All clips uploaded. Thank you — film a moment, live the night.'}
catch(e){$('status').textContent='Upload paused ('+e.message+'). Tap Upload again to resume.'}};
fetch('/v1/join/'+code).then(r=>r.json()).then(d=>{window.__showId=d.show.showId});
</script></body></html>`;
}
