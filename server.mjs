#!/usr/bin/env node
/** ConcertIt film-pipeline worker: clip upload storage + professional
 *  timestamp-synced, audio-refined, best-shot automatic ffmpeg splice.
 *
 *  PUT  /jobs/:showId/clips/:clipId   raw video bytes (streamed to disk)
 *  POST /render {showId, artist, cut, segments:[{
 *         clipId, startSec, endSec, score,
 *         timelineStartMs,  // epoch ms of source time 0 (capture start);
 *                           // segment master start = timelineStartMs + startSec*1000
 *         capturedAtMs,     // fallback capture-start epoch ms if timelineStartMs absent
 *         durationSec }]}
 *  GET  /jobs/:showId                 {stage, filmUrl, fanAngles, analysis,
 *                                      chosenSegments, error, ...}
 *  GET  /films/:showId.mp4            finished film (Range supported)
 *  GET  /health
 *
 *  How a film is built (never a placeholder; <1 usable clip fails the job):
 *   1. Probe + analyse every clip from its actual media: sampled-frame
 *      sharpness/exposure/contrast/saturation/motion, black/frozen rejection,
 *      per-second window scores, audio RMS/clipping/silence, resolution/fps.
 *   2. Audio sync (CG consensus): smoothed-onset/log-RMS fingerprint feature,
 *      ALL-PAIRS cross-correlation with offset voting on a sync graph
 *      (weighted-median relaxation, outlier-edge rejection). Two modes:
 *      'occurrence' (live shows) gates audio to +/-3 s around timestamps so
 *      repeated choruses cannot misalign; 'content' (demo/replay, or
 *      plan.syncMode) searches globally and ignores sequential timestamps.
 *      NEVER silent concat: content-mode angles that fail sync are excluded
 *      and reported, occurrence-mode fallbacks are flagged in analysis.
 *   3. Master timeline partition: overlapping angles never replay the same
 *      moment. The covered timeline is cut into intervals (angle boundaries +
 *      1 s grid), the best-scoring covering angle wins each interval (with a
 *      small incumbent bonus), adjacent wins merge, shots under ~2.5 s are
 *      absorbed by a covering neighbour. Gaps are spliced out (film = covered
 *      moments only, no black gaps), cuts stay aligned to the master timeline.
 *   4. Render: portrait FILM_WIDTH x FILM_HEIGHT (default 720x1280), 30 fps,
 *      H.264 crf ~21 veryfast, AAC 48 kHz, 80 ms audio crossfades at cuts,
 *      two-pass loudnorm + limiter, 0.15 s head/tail trim at film edges,
 *      faststart. Sequential ffmpeg throughout (512 MB hosts).
 *
 *  Storage: DATA_DIR (default ./data). On ephemeral hosts the film lives
 *  until spin-down; the app re-runs the pipeline on launch and the worker
 *  re-renders from re-uploaded angles, so nothing is lost permanently.
 */
import { createServer } from 'node:http';
import { createReadStream, createWriteStream, existsSync, linkSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { join } from 'node:path';
import { createHash, randomBytes } from 'node:crypto';
import { AuthStore, RateLimiter, loadPepper, logHash, makeLogger, safeEqual } from './security.mjs';
import { CONSENT_VERSION, LIMITS, ShowStore, deviceKeyOf, joinPageHtml, normalizeJoinCode, splitPlanBySongs } from './join.mjs';
import { RECOGNITION_PROVIDERS, SongCatalog, applyRecognition, needsRecognition, normalizeSongs, parentShowId, recognizeSample, recognitionConfigured, songShowId } from './songs.mjs';
import { SegmentStore, assembleTimeline, normalizeSegment, segmentClipId, segmentsToPlanSegments, songCompleteness } from './segments.mjs';
import { WaitlistStore, handleSignup } from './waitlist.mjs';
import { pathToFileURL } from 'node:url';

const exec = promisify(execFile);
export const PIPELINE_VERSION = '4.0.0-spar-streaming'; // fast render + all-pairs graph + mel-FFT coarse / GCC-PHAT fine + immutable timeline + span invariant
const PORT = Number(process.env.PORT ?? 8787);
const DATA = process.env.DATA_DIR ?? join(process.cwd(), 'data');
const MAX_CLIP_BYTES = clampInt(process.env.MAX_CLIP_BYTES, 1024*1024*1024, 1024*1024, 4*1024*1024*1024);
const AUTH_MODE = ['off','optional','enforce'].includes(process.env.AUTH_MODE) ? process.env.AUTH_MODE : 'optional'; // optional = Mario-safe; enforce before pilot
const ADMIN_TOKEN = process.env.ADMIN_TOKEN ?? '';
const CORS_ORIGINS = (process.env.CORS_ORIGINS ?? '').split(',').map(x=>x.trim()).filter(Boolean);
const FFMPEG_TIMEOUT_MS = clampInt(process.env.FFMPEG_TIMEOUT_MS, 600000, 5000, 3600000);
const RATE = { api: clampInt(process.env.RATE_API_PER_MIN,300,10,100000), upload: clampInt(process.env.RATE_UPLOAD_PER_HOUR,60,1,100000),
  render: clampInt(process.env.RATE_RENDER_PER_HOUR,30,1,100000), redeemFail: clampInt(process.env.RATE_REDEEM_FAIL_15MIN,8,1,100000),
  download: clampInt(process.env.RATE_DOWNLOAD_PER_HOUR,120,1,100000) };
const FILM_W = clampInt(process.env.FILM_WIDTH, 1080, 144, 2160); // premium default 1080x1920
const FILM_H = clampInt(process.env.FILM_HEIGHT, 1920, 144, 3840);
const FILM_CRF = clampInt(process.env.FILM_CRF, 18, 14, 32); // premium: crf18
const FILM_PRESET = ['ultrafast', 'superfast', 'veryfast', 'faster', 'fast', 'medium'].includes(process.env.FILM_PRESET)
  ? process.env.FILM_PRESET : 'medium'; // premium preset; per-song = same settings as full film
const MIN_SHOT_SEC = 2.5;
const EDGE_TRIM_SEC = 0.15;
const XFADE_SEC = 0.08;
const SYNC_SEARCH_MS = 3000;
const ENVELOPE_HZ = 100; // 10 ms onset-envelope hop

mkdirSync(DATA, { recursive: true });
const pepper = loadPepper(DATA);
const authStore = new AuthStore(DATA, pepper);
const showStore = new ShowStore(DATA, pepper);
const waitlistStore = new WaitlistStore(DATA);
if (process.env.SEED_SHOW_JSON) { try { const seed = JSON.parse(process.env.SEED_SHOW_JSON);
  if (!showStore.showByCode(seed.joinCode)) showStore.createShow(seed); } catch {} }
const songCatalog = new SongCatalog(DATA);
const segmentStore = new SegmentStore(DATA);
const STREAM_WINDOW_MS = clampInt(process.env.STREAM_WINDOW_MS, 300000, 30000, 3600000); // fallback render unit when no setlist yet
const STREAM_RERENDER_MS = clampInt(process.env.STREAM_RERENDER_MS, 600000, 0, 86400000); // late-angle re-render throttle pre-show-end
const limiter = new RateLimiter();
const log = makeLogger(process.env.LOG_SALT ?? 'concertit');
if (AUTH_MODE !== 'enforce') log('warn','auth_not_enforced',{mode:AUTH_MODE,msg:'set AUTH_MODE=enforce before pilot'});
if (!ADMIN_TOKEN) log('warn','admin_token_unset',{msg:'admin endpoints disabled until ADMIN_TOKEN set'});
const safe = (s) => String(s ?? '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 80);
const clipPath = (show, clip) => join(DATA, safe(show), `${safe(clip)}.mp4`);
const filmPath = (show, hash) => join(DATA, safe(show), hash ? `directors-cut-${safe(hash)}.mp4` : 'directors-cut.mp4');
const filmFileOf = (show, meta) => meta?.filmFile ? join(DATA, safe(show), safe(meta.filmFile)+'.mp4') : filmPath(show, meta?.hash);
const metaPath = (show) => join(DATA, safe(show), 'job.json');
const jobs = new Map();

function clampInt(v, dflt, lo, hi) { const n = Math.round(Number(v)); return Number.isFinite(n) ? Math.min(hi, Math.max(lo, n)) : dflt; }
const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
const round = (v, d = 3) => { const p = 10 ** d; return Math.round(v * p) / p; };
const mean = (a) => (a.length ? a.reduce((s, x) => s + x, 0) / a.length : 0);

function loadMeta(show) {
  if (jobs.has(show)) return jobs.get(show);
  try { const m = JSON.parse(readFileSync(metaPath(show), 'utf8')); jobs.set(show, m); return m; }
  catch { return null; }
}
function saveMeta(show, m) { mkdirSync(join(DATA, safe(show)), { recursive: true }); jobs.set(show, m); writeFileSync(metaPath(show), JSON.stringify(m, null, 2)); }
const securityHeaders = (req) => {
  const origin = req?.headers?.origin;
  const h = { 'X-Content-Type-Options':'nosniff', 'X-Frame-Options':'DENY', 'Referrer-Policy':'no-referrer',
    'Cross-Origin-Resource-Policy':'same-site', 'Cache-Control':'no-store',
    'Strict-Transport-Security':'max-age=31536000; includeSubDomains',
    'Content-Security-Policy':"default-src 'none'; frame-ancestors 'none'" };
    // The public site's waitlist form posts cross-origin to /v1/waitlist;
    // allow its origins there even when CORS_ORIGINS (app origins) is unset,
    // otherwise browsers block the fetch and signups silently fall back.
    const waitlistSite = ['https://concertitshows.com', 'https://www.concertitshows.com'];
    const isWaitlist = (() => { try { return new URL(req?.url ?? '', 'http://x').pathname === '/v1/waitlist'; } catch { return false; } })();
    if (origin && (CORS_ORIGINS.includes('*') || CORS_ORIGINS.includes(origin) || (isWaitlist && waitlistSite.includes(origin))))
      h['Access-Control-Allow-Origin'] = CORS_ORIGINS.includes('*') && !isWaitlist ? '*' : origin;
    if (isWaitlist) h['Vary'] = 'Origin';
  return h;
};
const json = (res, code, obj, req) => { if(!res.headersSent) res.writeHead(code, { 'Content-Type': 'application/json', ...securityHeaders(req ?? res.req) }).end(JSON.stringify(obj)); };

/** Run ffmpeg, streaming stdout chunks to onChunk. Bounded memory. */
const hardenFfmpeg = (args) => ['-nostdin','-protocol_whitelist','file,pipe,concat,lavfi', ...args];
function ffmpegStream(args, onChunk) {
  return new Promise((resolve, reject) => {
    const p = spawn('ffmpeg', hardenFfmpeg(args), { stdio: ['ignore', 'pipe', 'pipe'] });
    const killer = setTimeout(() => { try{p.kill('SIGKILL');}catch{} }, FFMPEG_TIMEOUT_MS);
    let err = '';
    p.stdout.on('data', onChunk);
    p.stderr.on('data', (c) => { err = (err + c).slice(-4000); });
    p.on('error', (e)=>{clearTimeout(killer);reject(e);});
    p.on('close', (code) => { clearTimeout(killer); code === 0 ? resolve() : reject(new Error(`ffmpeg exited ${code}: ${err.slice(-600)}`)); });
  });
}
async function ffmpeg(args) {
  try { return await exec('ffmpeg', hardenFfmpeg(args), { maxBuffer: 16 * 1024 * 1024, timeout: FFMPEG_TIMEOUT_MS, killSignal: 'SIGKILL' }); }
  catch (e) { throw new Error(`ffmpeg failed: ${String(e.stderr ?? e.message).slice(-600)}`); }
}

/* ------------------------------------------------------------------ probe */
async function probe(file) {
  const { stdout } = await exec('ffprobe', ['-v', 'error', '-protocol_whitelist','file,pipe', '-show_streams', '-show_format', '-of', 'json', file],
    { maxBuffer: 4 * 1024 * 1024, timeout: 60000, killSignal:'SIGKILL' });
  const data = JSON.parse(stdout);
  const v = (data.streams ?? []).find((s) => s.codec_type === 'video');
  const a = (data.streams ?? []).find((s) => s.codec_type === 'audio');
  if (!v) throw new Error('no video stream');
  const fpsOf = (r) => { const [n, d] = String(r ?? '').split('/').map(Number); return d ? n / d : (Number(r) || 0); };
  const durationSec = Number(data.format?.duration ?? v.duration ?? 0);
  // Hostile-media allowlist (Claude P0): containers/codecs/dimensions only.
  const fmt = String(data.format?.format_name ?? '');
  if (!/(^|,)(mov|mp4|m4a|3gp|3g2|mj2)(,|$)/.test(fmt)) throw new Error(`rejected container ${fmt||'unknown'}`);
  if (!['h264','hevc','mpeg4'].includes(v.codec_name)) throw new Error(`rejected video codec ${v.codec_name}`);
  if (a && !['aac','mp3','pcm_s16le','pcm_s24le','alac'].includes(a.codec_name)) throw new Error(`rejected audio codec ${a.codec_name}`);
  if ((data.streams ?? []).length > 4 || (data.streams ?? []).some((x)=>['attachment','data','subtitle'].includes(x.codec_type)))
    throw new Error('rejected extra/attachment streams');
  if ((v.width??0) > 4096 || (v.height??0) > 4096 || durationSec > 6*3600) throw new Error('rejected dimensions/duration');
  return {
    width: v.width ?? 0, height: v.height ?? 0, codec: v.codec_name ?? null,
    fps: round(fpsOf(v.avg_frame_rate) || fpsOf(v.r_frame_rate), 2),
    durationSec: round(durationSec), sizeBytes: Number(data.format?.size ?? 0),
    hasAudio: Boolean(a), audioCodec: a?.codec_name ?? null,
    audioSampleRate: a ? Number(a.sample_rate ?? 0) : 0, audioChannels: a?.channels ?? 0,
  };
}

/* ------------------------------------------------------- frame analysis */
// Component scorers, all 0..100.
const sharpScore = (lapVar) => clamp(((Math.log10(lapVar + 1) - 0.3) / 3.0) * 100, 0, 100);
const exposureScore = (m) => (m >= 80 && m <= 175 ? 100 : clamp(100 - (m < 80 ? (80 - m) * 1.6 : (m - 175) * 1.4), 0, 100));
const contrastScore = (std) => clamp((std / 48) * 100, 0, 100);
const saturationScore = (s) => (s >= 0.12 && s <= 0.75 ? 100 : clamp(100 - (s < 0.12 ? (0.12 - s) * 700 : (s - 0.75) * 120), 0, 100));
function stabilityScore(diff) {
  if (diff == null) return 70;
  if (diff < 0.3) return 25;                    // frozen / locked still
  if (diff < 2) return 65 + diff * 12;          // gentle
  if (diff <= 16) return 100;                   // lively but stable
  if (diff <= 38) return 100 - (diff - 16) * 2.2;
  return clamp(52 - (diff - 38) * 1.2, 5, 52);  // shaky / whip
}
const audioWindowScore = (rmsDb, clipFrac) => {
  let s;
  if (rmsDb <= -55) s = 8;                       // silence
  else if (rmsDb < -34) s = 8 + (rmsDb + 55) * 3.4;
  else if (rmsDb <= -11) s = 100;
  else s = clamp(100 - (rmsDb + 11) * 7, 30, 100); // hot
  return clamp(s - clipFrac * 220, 0, 100);      // clipping penalty
};

async function analyzeFrames(file, startSec, endSec) {
  const dur = Math.max(0.1, endSec - startSec);
  const sampleFps = clamp(180 / dur, 0.2, 2);    // <= ~180 frames, bounded
  const S = 96, frameBytes = S * S * 3;
  const frames = [];
  let buf = Buffer.alloc(0), prevLuma = null, idx = 0;
  // -skip_frame nokey: decode keyframes only (~1-2/s on phones). The fps
  // filter alone still decodes every full-res frame before dropping —
  // that was ~1/3 of total render time. Window scores use nearest frame,
  // so keyframe sampling is plenty for sharpness/exposure/black/frozen.
  await ffmpegStream(['-v', 'error', '-skip_frame', 'nokey', '-ss', String(startSec), '-i', file, '-t', String(dur),
    '-vf', `fps=${sampleFps.toFixed(4)},scale=${S}:${S},format=rgb24`, '-f', 'rawvideo', '-'], (chunk) => {
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    while (buf.length >= frameBytes) {
      const f = buf.subarray(0, frameBytes); buf = buf.subarray(frameBytes);
      const luma = new Float32Array(S * S);
      let sum = 0, sumSq = 0, satSum = 0, black = 0, clipped = 0;
      for (let i = 0, p = 0; i < S * S; i++, p += 3) {
        const r = f[p], g = f[p + 1], b = f[p + 2];
        const y = 0.299 * r + 0.587 * g + 0.114 * b;
        luma[i] = y; sum += y; sumSq += y * y;
        const mx = Math.max(r, g, b), mn = Math.min(r, g, b);
        satSum += mx > 0 ? (mx - mn) / mx : 0;
        if (y < 16) black++;
        if (y > 246 || y < 6) clipped++;
      }
      const n = S * S, m = sum / n;
      const std = Math.sqrt(Math.max(0, sumSq / n - m * m));
      // Laplacian variance (sharpness) on interior pixels.
      let lapSum = 0, lapSq = 0, lapN = 0;
      for (let y = 1; y < S - 1; y++) for (let x = 1; x < S - 1; x++) {
        const i = y * S + x;
        const lap = 4 * luma[i] - luma[i - 1] - luma[i + 1] - luma[i - S] - luma[i + S];
        lapSum += lap; lapSq += lap * lap; lapN++;
      }
      const lapMean = lapSum / lapN;
      const lapVar = Math.max(0, lapSq / lapN - lapMean * lapMean);
      let diff = null;
      if (prevLuma) { let d = 0; for (let i = 0; i < n; i += 4) d += Math.abs(luma[i] - prevLuma[i]); diff = d / (n / 4); }
      prevLuma = luma;
      frames.push({
        t: startSec + idx / sampleFps, meanLuma: m, contrastStd: std,
        saturation: satSum / n, lapVar, blackFrac: black / n, clippedFrac: clipped / n, diff,
      });
      idx++;
    }
  });
  return frames;
}

/* ------------------------------------------------------- audio analysis */
/** Iterative radix-2 FFT (in-place, real/imag Float64Arrays). */
function fft(re, im, invert = false) {
  const n = re.length;
  for (let i = 1, j = 0; i < n; i++) {
    let bit = n >> 1;
    for (; j & bit; bit >>= 1) j ^= bit;
    j ^= bit;
    if (i < j) { [re[i], re[j]] = [re[j], re[i]]; [im[i], im[j]] = [im[j], im[i]]; }
  }
  for (let len = 2; len <= n; len <<= 1) {
    const ang = (invert ? 2 : -2) * Math.PI / len;
    const wr = Math.cos(ang), wi = Math.sin(ang);
    for (let i = 0; i < n; i += len) {
      let cwr = 1, cwi = 0;
      for (let k = 0; k < len / 2; k++) {
        const ur = re[i + k], ui = im[i + k];
        const vr = re[i + k + len / 2] * cwr - im[i + k + len / 2] * cwi;
        const vi = re[i + k + len / 2] * cwi + im[i + k + len / 2] * cwr;
        re[i + k] = ur + vr; im[i + k] = ui + vi;
        re[i + k + len / 2] = ur - vr; im[i + k + len / 2] = ui - vi;
        const nwr = cwr * wr - cwi * wi; cwi = cwr * wi + cwi * wr; cwr = nwr;
      }
    }
  }
  if (invert) for (let i = 0; i < n; i++) { re[i] /= n; im[i] /= n; }
}
const MEL_BANDS = 8, MEL_HZ = 50; // 20 ms hop, 8 log bands 100 Hz-8 kHz

/** Decode mono PCM, keep only a 100 Hz RMS/peak/clip envelope + onset curve. */
async function analyzeAudio(file, startSec, endSec, hasAudio) {
  const dur = Math.max(0.1, endSec - startSec);
  const hops = Math.max(1, Math.ceil(dur * ENVELOPE_HZ));
  const rms = new Float32Array(hops), peak = new Float32Array(hops), clip = new Float32Array(hops);
  if (!hasAudio) return { rms, peak, clip, onset: new Float32Array(hops), mel: null, silent: true };
  const SR = 16000, hopSamples = SR / ENVELOPE_HZ;
  let hop = 0, inHop = 0, sumSq = 0, pk = 0, clipped = 0, carry = Buffer.alloc(0);
  // Mel-FFT coarse sync feature, computed streaming (512 window / 320 hop
  // at 16 kHz = 50 Hz frames). Bounded: 8 bands x 50 Hz x 4 B = 1.6 KB/s.
  const melFrames = Math.max(1, Math.ceil(dur * MEL_HZ));
  const mel = new Float32Array(melFrames * MEL_BANDS);
  const melWin = new Float32Array(512); let melFill = 0, melFrame = 0, sinceMel = 0, melPos = 0; // ring buffer
  const hann = Array.from({ length: 512 }, (_, i) => 0.5 - 0.5 * Math.cos(2 * Math.PI * i / 511));
  const bandBins = [];
  { const edges = Array.from({ length: MEL_BANDS + 1 }, (_, b) => 100 * Math.pow(80, b / MEL_BANDS));
    for (let b = 0; b < MEL_BANDS; b++) {
      const lo = Math.max(1, Math.floor(edges[b] * 512 / SR)), hi = Math.min(256, Math.ceil(edges[b + 1] * 512 / SR));
      bandBins.push([lo, Math.max(lo + 1, hi)]);
    } }
  const pushMel = () => {
    if (melFrame >= melFrames) return;
    const re = new Float64Array(512), im = new Float64Array(512);
    for (let i = 0; i < 512; i++) re[i] = melWin[(melPos + i) % 512] * hann[i];
    fft(re, im);
    for (let b = 0; b < MEL_BANDS; b++) {
      const [lo, hi] = bandBins[b]; let acc = 0;
      for (let k = lo; k < hi; k++) acc += Math.hypot(re[k], im[k]);
      mel[melFrame * MEL_BANDS + b] = Math.log(acc / (hi - lo) + 1e-6);
    }
    melFrame++;
  };
  const flush = () => {
    if (hop >= hops) return;
    rms[hop] = Math.sqrt(sumSq / Math.max(1, inHop));
    peak[hop] = pk; clip[hop] = clipped / Math.max(1, inHop);
    hop++; inHop = 0; sumSq = 0; pk = 0; clipped = 0;
  };
  await ffmpegStream(['-v', 'error', '-ss', String(startSec), '-i', file, '-t', String(dur),
    '-map', '0:a:0', '-ac', '1', '-ar', String(SR), '-f', 's16le', '-'], (chunk) => {
    const b = carry.length ? Buffer.concat([carry, chunk]) : chunk;
    const usable = b.length - (b.length % 2);
    for (let off = 0; off < usable; off += 2) {
      const x = b.readInt16LE(off) / 32768;
      sumSq += x * x; const ax = Math.abs(x); if (ax > pk) pk = ax; if (ax > 0.99) clipped++;
      melWin[melPos] = x; melPos = (melPos + 1) % 512; if (melFill < 512) melFill++;
      if (++sinceMel >= 320 && melFill >= 512) { pushMel(); sinceMel = 0; }
      if (++inHop >= hopSamples) flush();
    }
    carry = b.subarray(usable);
  });
  if (inHop > 0) flush();
  const onset = new Float32Array(hops);
  for (let i = 1; i < hops; i++) {
    onset[i] = Math.max(0, Math.log(rms[i] + 1e-4) - Math.log(rms[i - 1] + 1e-4));
  }
  // 30 ms smoothing: timing stays sharp, single-hop noise softens.
  const smooth = new Float32Array(hops);
  for (let i = 0; i < hops; i++) smooth[i] = (onset[i - 1] ?? 0) * 0.25 + onset[i] * 0.5 + (onset[i + 1] ?? 0) * 0.25;
  let maxRms = 0; for (let i = 0; i < hops; i++) if (rms[i] > maxRms) maxRms = rms[i];
  return { rms, peak, clip, onset: smooth, mel: { bands: MEL_BANDS, hz: MEL_HZ, frames: melFrame, data: mel.subarray(0, melFrame * MEL_BANDS) }, silent: maxRms < 0.0005 };
}

/** Per-~1 s window scores from frames + audio envelope. */
function buildWindows(frames, audio, startSec, endSec) {
  // Pointer walk (frames are time-ordered): O(windows + frames), so a
  // 4-hour film's 14,400 windows stay cheap — no duration cap.
  const windows = [];
  let fi = 0;
  for (let ws = Math.floor(startSec); ws < endSec; ws += 1) {
    while (fi < frames.length - 1 && frames[fi + 1].t < ws + 0.5) fi++;
    const inWin = [];
    for (let j = fi; j < frames.length && frames[j].t < ws + 1; j++)
      if (frames[j].t >= ws) inWin.push(frames[j]);
    const near = inWin.length ? inWin : (frames.length ? [frames[fi]] : []);
    const h0 = clamp(Math.round((ws - startSec) * ENVELOPE_HZ), 0, audio.rms.length);
    const h1 = clamp(Math.round((ws + 1 - startSec) * ENVELOPE_HZ), h0, audio.rms.length);
    let aSq = 0, aClip = 0, aPeak = 0;
    for (let h = h0; h < h1; h++) { aSq += audio.rms[h] ** 2; aClip += audio.clip[h]; aPeak = Math.max(aPeak, audio.peak[h]); }
    const aRms = h1 > h0 ? Math.sqrt(aSq / (h1 - h0)) : 0;
    const rmsDb = aRms > 0 ? 20 * Math.log10(aRms) : -90;
    const clipFrac = h1 > h0 ? aClip / (h1 - h0) : 0;
    const comp = {
      sharpness: mean(near.map((f) => sharpScore(f.lapVar))),
      exposure: mean(near.map((f) => exposureScore(f.meanLuma))),
      contrast: mean(near.map((f) => contrastScore(f.contrastStd))),
      saturation: mean(near.map((f) => saturationScore(f.saturation))),
      stability: (() => { const d = near.filter((f) => f.diff != null); return d.length ? mean(d.map((f) => stabilityScore(f.diff))) : 70; })(),
      audio: audioWindowScore(rmsDb, clipFrac),
    };
    const blackFrac = mean(near.map((f) => f.blackFrac));
    const meanLuma = mean(near.map((f) => f.meanLuma));
    const diffs = near.map((f) => f.diff).filter((d) => d != null);
    const frozen = diffs.length > 0 && mean(diffs) < 0.3;
    let score = comp.sharpness * 0.32 + comp.exposure * 0.15 + comp.contrast * 0.12
      + comp.saturation * 0.08 + comp.stability * 0.13 + comp.audio * 0.20;
    if (blackFrac > 0.92 || meanLuma < 12) score *= 0.05;
    else if (frozen) score *= 0.35;
    windows.push({
      sourceStartSec: ws, score: round(score, 1),
      sharpness: round(comp.sharpness, 1), exposure: round(comp.exposure, 1),
      contrast: round(comp.contrast, 1), saturation: round(comp.saturation, 1),
      stability: round(comp.stability, 1), audio: round(comp.audio, 1),
      audioRmsDb: round(rmsDb, 1), audioPeak: round(aPeak), clippingFrac: round(clipFrac, 4),
      blackFrac: round(blackFrac), frozen,
    });
  }
  return windows;
}

function resolutionFpsScore(p) {
  const px = Math.max(1, p.width * p.height);
  const res = clamp(((Math.log2(px) - Math.log2(320 * 240)) / (Math.log2(1080 * 1920) - Math.log2(320 * 240))) * 100, 5, 100);
  const fps = p.fps >= 24 && p.fps <= 60 ? 100 : p.fps > 60 ? 90 : clamp((p.fps / 24) * 100, 10, 100);
  return round(res * 0.7 + fps * 0.3, 1);
}

/* ------------------------------------------------------------- sync */
/** Sync feature: two channels derived from the cached analysis envelopes.
 *  Mario root cause (Dec 14): raw onset spikes are ~1 hop (10 ms) wide, so
 *  a 50 ms coarse sweep steps over the true peak — r falls 0.63 -> 0.07
 *  with a 20 ms grid offset — and quiet room audio (-35..-39 dB RMS) gave
 *  best confidences of only 0.35-0.49, below the 0.6 gate, so no angle
 *  synced and the film spliced all 6 clips sequentially (185.7 s).
 *  Fix: Gaussian-smooth the onset (sigma 30 ms) and add a detrended
 *  log-RMS channel; on the real Mario audio the combined feature peaks at
 *  r=0.65-0.83 with a peak wide enough for a 50 ms coarse sweep, then a
 *  10 ms fine pass around the top coarse peaks lands the exact offset. */
function syncFeature(audio) {
  if (audio._syncFeat) return audio._syncFeat;
  const onset = audio.onset, n = onset.length;
  const smooth = (arr, sigma) => {
    const radius = Math.ceil(sigma * 3), kernel = [];
    let kSum = 0;
    for (let i = -radius; i <= radius; i++) { const w = Math.exp(-0.5 * (i / sigma) ** 2); kernel.push(w); kSum += w; }
    const out = new Float32Array(arr.length);
    for (let i = 0; i < arr.length; i++) {
      let acc = 0;
      for (let k = -radius; k <= radius; k++) {
        const j = clamp(i + k, 0, arr.length - 1);
        acc += arr[j] * kernel[k + radius];
      }
      out[i] = acc / kSum;
    }
    return out;
  };
  const normalize = (arr) => {
    let meanV = 0; for (const v of arr) meanV += v; meanV /= Math.max(1, arr.length);
    let sq = 0; for (const v of arr) sq += (v - meanV) ** 2;
    const sd = Math.sqrt(sq / Math.max(1, arr.length)) || 1;
    const out = new Float32Array(arr.length);
    for (let i = 0; i < arr.length; i++) out[i] = (arr[i] - meanV) / sd;
    return out;
  };
  const channels = [normalize(smooth(onset, 3))];
  if (audio.rms?.length === n) {
    const logRms = new Float32Array(n);
    for (let i = 0; i < n; i++) logRms[i] = Math.log(audio.rms[i] + 1e-4);
    // Detrend with a 1 s moving average so slow level drift between
    // phones/positions does not dominate the correlation.
    const half = 50, prefix = new Float64Array(n + 1);
    for (let i = 0; i < n; i++) prefix[i + 1] = prefix[i] + logRms[i];
    const detrended = new Float32Array(n);
    for (let i = 0; i < n; i++) {
      const a = Math.max(0, i - half), b = Math.min(n, i + half + 1);
      detrended[i] = logRms[i] - (prefix[b] - prefix[a]) / (b - a);
    }
    channels.push(normalize(smooth(detrended, 2)));
  }
  // Mel-FFT coarse channels (Claude CGC): spectral shape survives room/
  // position/gain differences that flatten onset/RMS. Resampled 50->100 Hz
  // onto the envelope grid; each band normalized, half weight per band.
  if (audio.mel?.frames > 50) {
    const { bands, frames, data } = audio.mel;
    for (let b = 0; b < bands; b++) {
      const arr = new Float32Array(n);
      for (let i = 0; i < n; i++) {
        const f = Math.min(frames - 1, Math.floor(i * MEL_HZ / ENVELOPE_HZ));
        arr[i] = data[f * bands + b];
      }
      const norm = normalize(smooth(arr, 2));
      for (let i = 0; i < n; i++) norm[i] *= 0.3;
      channels.push(norm);
    }
  }
  const prefixes = channels.map((arr) => {
    const sum = new Float64Array(arr.length + 1), sq = new Float64Array(arr.length + 1);
    for (let i = 0; i < arr.length; i++) { sum[i + 1] = sum[i] + arr[i]; sq[i + 1] = sq[i] + arr[i] * arr[i]; }
    return { sum, sq };
  });
  audio._syncFeat = { channels, prefixes, length: n };
  return audio._syncFeat;
}

/** Pearson cross-correlation of sync features over delta in +/-3 s
 *  (or global for demo/replay). Returns best correction to B's nominal
 *  timeline start, or null. */
function correlateOffset(anchor, cand, allowGlobalAudioSync = false) {
  if (anchor.audio.silent || cand.audio.silent) return null;
  const featA = syncFeature(anchor.audio), featB = syncFeature(cand.audio);
  const chanCount = Math.min(featA.channels.length, featB.channels.length);
  // Diego Dec 14: BOTH timestamps + audio. Production: timestamps primary
  // (repeated choruses make audio-only matching ambiguous) — audio search is
  // constrained to +/-3s around the timestamp placement and matches
  // inconsistent with timestamps are rejected. Global audio-led search is
  // ONLY for demo/replay tests (e.g. Mario: same section replayed 6 times,
  // timestamps sequential) or explicit plan.allowGlobalAudioSync.
  const nominalOverlapSec = (Math.min(anchor.adjEndMs, cand.nominalStartMs + cand.durSec*1000)
    - Math.max(anchor.adjStartMs, cand.nominalStartMs)) / 1000;
  const globalSearch = allowGlobalAudioSync && nominalOverlapSec < 2;
  const loDelta = globalSearch ? Math.round(anchor.adjStartMs + 5000 - cand.durSec*1000 - cand.nominalStartMs) : -SYNC_SEARCH_MS;
  const hiDelta = globalSearch ? Math.round(anchor.adjEndMs - 5000 - cand.nominalStartMs) : SYNC_SEARCH_MS;
  const evaluate = (deltaMs, capHops = 4000, channels = chanCount) => {
    const bStart = cand.nominalStartMs + deltaMs;
    const ovStart = Math.max(anchor.adjStartMs, bStart);
    const ovEnd = Math.min(anchor.adjEndMs, bStart + cand.durSec * 1000);
    const ovSec = (ovEnd - ovStart) / 1000;
    if (ovSec < (globalSearch ? 5 : 2)) return null;
    let a0 = Math.round((anchor.startSec + (ovStart - anchor.adjStartMs) / 1000 - anchor.analysisStartSec) * ENVELOPE_HZ);
    let a1 = Math.round((anchor.startSec + (ovEnd - anchor.adjStartMs) / 1000 - anchor.analysisStartSec) * ENVELOPE_HZ);
    if (a1 - a0 > capHops) { const mid = (a0 + a1) >> 1; a0 = mid - capHops / 2; a1 = mid + capHops / 2; }
    const shift = Math.round((((cand.startSec - anchor.startSec)
      - (bStart - anchor.adjStartMs) / 1000)
      - (cand.analysisStartSec - anchor.analysisStartSec)) * ENVELOPE_HZ);
    const b0 = a0 + shift, b1 = a1 + shift;
    if (a0 < 0 || b0 < 0 || a1 > featA.length || b1 > featB.length) return null;
    const n = a1 - a0;
    if (n < 200) return null;
    let num = 0, varA = 0, varB = 0;
    for (let ch = 0; ch < channels; ch++) {
      const pA = featA.prefixes[ch], pB = featB.prefixes[ch];
      const sumA = pA.sum[a1] - pA.sum[a0], sumB = pB.sum[b1] - pB.sum[b0];
      varA += (pA.sq[a1] - pA.sq[a0]) - (sumA * sumA) / n;
      varB += (pB.sq[b1] - pB.sq[b0]) - (sumB * sumB) / n;
      const cA = featA.channels[ch], cB = featB.channels[ch];
      let sumAB = 0;
      for (let i = 0; i < n; i++) sumAB += cA[a0 + i] * cB[b0 + i];
      num += sumAB - (sumA * sumB) / n;
    }
    if (!(varA > 1e-9) || !(varB > 1e-9) || !Number.isFinite(num)) return null;
    const r = num / Math.sqrt(varA * varB);
    return Number.isFinite(r) ? { deltaMs, r, ovSec } : null;
  };
  // Coarse 50 ms sweep over the smoothed feature (peak is now ~100 ms
  // wide), then a 10 ms fine pass around each of the top separated
  // coarse peaks so a grid offset can never hide the true alignment.
  const coarse = [];
  const coarseStep = chanCount > 2 ? 100 : 50; // mel peak is wide
  for (let deltaMs = loDelta; deltaMs <= hiDelta; deltaMs += coarseStep) {
    const res = evaluate(deltaMs, 1500);
    if (res) coarse.push(res);
  }
  if (!coarse.length) return null;
  coarse.sort((x, y) => y.r - x.r);
  const peaks = [];
  for (const res of coarse) {
    if (peaks.length >= 5) break;
    if (peaks.every((p) => Math.abs(p.deltaMs - res.deltaMs) > 200)) peaks.push(res);
  }
  const fine = [];
  for (const peak of peaks) {
    for (let d = -110; d <= 110; d += 10) {
      const res = evaluate(peak.deltaMs + d, 4000, Math.min(2, chanCount));
      if (res) fine.push(res);
    }
  }
  fine.sort((x, y) => y.r - x.r);
  const best = fine[0];
  const second = Math.max(
    fine.find((x) => Math.abs(x.deltaMs - best.deltaMs) > 200)?.r ?? 0,
    coarse.find((x) => Math.abs(x.deltaMs - best.deltaMs) > 200)?.r ?? 0);
  // Parabolic sub-hop refinement around the fine peak.
  const at = (d) => fine.find((x) => x.deltaMs === d)?.r;
  const rm = at(best.deltaMs - 10), rp = at(best.deltaMs + 10);
  let refined = best.deltaMs;
  if (rm != null && rp != null) {
    const denom = rm - 2 * best.r + rp;
    if (denom < 0) refined = best.deltaMs + clamp((0.5 * (rm - rp) / denom) * 10, -10, 10);
  }
  // GCC-PHAT fine refinement on the smoothed-onset channel over the best
  // overlap: phase-only weighting sharpens the lag peak. Applied only when
  // it agrees with the Pearson peak within 50 ms (else Pearson stands).
  let gccLagMs = null;
  try {
    const segLen = 4096, aSeg = new Float64Array(segLen), bSeg = new Float64Array(segLen);
    const bStart = cand.nominalStartMs + best.deltaMs;
    const ovStart = Math.max(anchor.adjStartMs, bStart);
    const a0 = Math.round((anchor.startSec + (ovStart - anchor.adjStartMs) / 1000 - anchor.analysisStartSec) * ENVELOPE_HZ);
    const shift = Math.round((((cand.startSec - anchor.startSec) - (bStart - anchor.adjStartMs) / 1000)
      - (cand.analysisStartSec - anchor.analysisStartSec)) * ENVELOPE_HZ);
    const cA = featA.channels[0], cB = featB.channels[0];
    let filled = 0;
    for (let i = 0; i < segLen; i++) {
      const ai = a0 + i, bi = a0 + shift + i;
      if (ai >= 0 && ai < featA.length && bi >= 0 && bi < featB.length) { aSeg[i] = cA[ai]; bSeg[i] = cB[bi]; filled++; }
    }
    if (filled > 500) {
      const aIm = new Float64Array(segLen), bIm = new Float64Array(segLen);
      fft(aSeg, aIm); fft(bSeg, bIm);
      const cRe = new Float64Array(segLen), cIm = new Float64Array(segLen);
      for (let k = 0; k < segLen; k++) {
        const pr = aSeg[k] * bSeg[k] + aIm[k] * bIm[k];
        const pi = aIm[k] * bSeg[k] - aSeg[k] * bIm[k];
        const mag = Math.hypot(pr, pi) || 1;
        cRe[k] = pr / mag; cIm[k] = pi / mag;
      }
      fft(cRe, cIm, true);
      let peakLag = 0, peakVal = -Infinity;
      for (let lag = -10; lag <= 10; lag++) {
        const v = cRe[(lag + segLen) % segLen];
        if (v > peakVal) { peakVal = v; peakLag = lag; }
      }
      // cRe[lag] peaks when B is delayed by lag hops vs A at best.deltaMs,
      // so the correction moves cand earlier by lag hops.
      gccLagMs = -peakLag * 10;
      if (Math.abs(gccLagMs) <= 50) refined = best.deltaMs + gccLagMs;
    }
  } catch { /* PHAT is refinement only */ }
  const atBoundary = !globalSearch && Math.abs(best.deltaMs) >= SYNC_SEARCH_MS - 10;
  const confident = globalSearch
    ? best.r >= 0.55 && (best.r - second >= 0.08 || best.r >= 0.8)
    : best.r >= 0.5 && (best.r - second >= 0.05 || best.r >= 0.8) && !atBoundary;
  return { deltaMs: Math.round(refined), confidence: round(clamp(best.r, 0, 1)), secondPeak: round(second), overlapSec: round(best.ovSec, 1), confident, gccLagMs, melChannels: Math.max(0, chanCount - 2) };
}

function windowScoreAt(cand, sourceSec) {
  if (!cand.windows.length) return cand.clipScore;
  const idx = clamp(Math.floor(sourceSec) - cand.windows[0].sourceStartSec, 0, cand.windows.length - 1);
  return cand.windows[idx].score;
}
const scoreAtMaster = (cand, masterMs) =>
  0.75 * windowScoreAt(cand, cand.startSec + (masterMs - cand.adjStartMs) / 1000) + 0.25 * cand.clipScore;

/* ------------------------------------------------- cinematic editing */
/** v3.2 (Diego + CG): cuts are motivated, never metronomic.
 *  - Candidate cuts come from musical events (audio onset/energy peaks and
 *    phrase drops), coverage boundaries, and quality collapses — not a timer.
 *  - Angles have roles: a home angle the film returns to, a motif angle for
 *    musical peaks, detail/energy angles. Reuse is encouraged after an
 *    absence (decaying reuse penalty + motivated-return bonus), so the same
 *    angle reappears in later sections instead of round-robin rotation.
 *  - Shot-length targets are energy-matched with log-normal variation:
 *    high energy cuts sooner, quiet passages breathe, no two shots forced
 *    to the same length.
 *  - Beam-search sequence optimization over (cut point, angle) with quality,
 *    transition, reuse, role, and musical-cut terms. */
function hash01(str) { let h = 2166136261; for (const ch of String(str)) { h ^= ch.charCodeAt(0); h = Math.imul(h, 16777619); } return ((h >>> 0) % 10000) / 10000; }
function audioHopAt(cand, masterMs) {
  if (!cand.audio?.rms?.length) return -1;
  const src = cand.startSec + (masterMs - cand.adjStartMs) / 1000;
  return Math.round((src - (cand.analysisStartSec ?? cand.startSec)) * ENVELOPE_HZ);
}
function energyAt(usable, masterMs) {
  let best = 0;
  for (const c of usable) {
    if (masterMs < c.adjStartMs || masterMs >= c.adjEndMs || c.audio?.silent) continue;
    const h = audioHopAt(c, masterMs);
    if (h >= 0 && h < c.audio.rms.length) best = Math.max(best, c.audio.rms[h]);
  }
  return best; // raw RMS, normalized by caller
}
function musicalEvents(usable, minStart, maxEnd) {
  const ref = [...usable].filter((c) => !c.audio?.silent && c.audio?.onset?.length)
    .sort((a, b) => (b.adjEndMs - b.adjStartMs) - (a.adjEndMs - a.adjStartMs))[0];
  const events = new Map(); // masterMs -> strength 0..1
  if (ref) {
    const onset = ref.audio.onset, rms = ref.audio.rms;
    const rmsPrefix = new Float64Array(rms.length + 1);
    for (let i = 0; i < rms.length; i++) rmsPrefix[i + 1] = rmsPrefix[i] + rms[i];
    const sorted = [...onset].sort((a, b) => a - b);
    const p90 = sorted[Math.floor(sorted.length * 0.985)] || sorted[sorted.length-1] || 1;
    for (let h = 15; h < onset.length - 15; h++) {
      const masterMs = ref.adjStartMs + ((ref.analysisStartSec ?? ref.startSec) + h / ENVELOPE_HZ - ref.startSec) * 1000;
      if (masterMs <= minStart || masterMs >= maxEnd) continue;
      let isPeak = onset[h] > 0.35 * p90;
      for (let k = -12; k <= 12 && isPeak; k++) if (onset[h + k] > onset[h]) isPeak = false;
      // Phrase boundary: sustained energy drop/rise over ~0.8 s.
      // Prefix sums: slice+mean per hop was O(n*160) with allocations.
      const before = (rmsPrefix[h] - rmsPrefix[Math.max(0, h - 80)]) / Math.min(80, h);
      const after = (rmsPrefix[Math.min(rms.length, h + 80)] - rmsPrefix[h]) / Math.max(1, Math.min(80, rms.length - h));
      const phrase = before > 0.01 && Math.abs(Math.log((after + 1e-4) / (before + 1e-4))) > 0.55;
      if (isPeak || phrase) {
        const key = Math.round(masterMs / 100) * 100;
        events.set(key, Math.max(events.get(key) ?? 0, clamp(onset[h] / (p90 || 1), 0.25, 1)));
      }
    }
  }
  return events;
}
function assignRoles(usable) {
  const ranked = [...usable].sort((a, b) =>
    (b.clipScore + Math.min(20, (b.adjEndMs - b.adjStartMs) / 30000)) - (a.clipScore + Math.min(20, (a.adjEndMs - a.adjStartMs) / 30000)));
  usable.forEach((c) => { c.role = 'support'; });
  if (ranked[0]) ranked[0].role = 'home';
  // Motif: best remaining angle that looks different (stability/sharpness profile).
  const motif = ranked.slice(1).sort((a, b) => {
    const diff = (c) => Math.abs((c.breakdown?.stability ?? 70) - (ranked[0].breakdown?.stability ?? 70))
      + Math.abs((c.breakdown?.sharpness ?? 70) - (ranked[0].breakdown?.sharpness ?? 70));
    return (b.clipScore + diff(b) * 0.3) - (a.clipScore + diff(a) * 0.3);
  })[0];
  if (motif) motif.role = 'motif';
  for (const c of usable) if (c.role === 'support') {
    if ((c.breakdown?.sharpness ?? 0) >= 78) c.role = 'detail';
    else if ((c.breakdown?.stability ?? 100) < 62) c.role = 'energy';
  }
}

/** Partition covered master timeline into a cinematic shot sequence. */
export function partitionTimeline(cands) {
  const usable = cands.filter((c) => c.usable);
  if (!usable.length) return { shots: [], coveredSec: 0, spanSec: 0, gaps: [] };
  assignRoles(usable);
  const minStart = Math.min(...usable.map((c) => c.adjStartMs));
  const maxEnd = Math.max(...usable.map((c) => c.adjEndMs));
  // Covered runs (gaps spliced out, as before).
  const bounds = new Set([minStart, maxEnd]);
  for (const c of usable) { bounds.add(c.adjStartMs); bounds.add(c.adjEndMs); }
  const sortedBounds = [...bounds].sort((a, b) => a - b);
  const runs = [], gaps = [];
  for (let i = 0; i < sortedBounds.length - 1; i++) {
    const t0 = sortedBounds[i], t1 = sortedBounds[i + 1], mid = (t0 + t1) / 2;
    if (usable.some((c) => mid >= c.adjStartMs && mid < c.adjEndMs)) {
      const last = runs[runs.length - 1];
      if (last && last.endMs === t0) last.endMs = t1; else runs.push({ startMs: t0, endMs: t1 });
    } else if (t1 > t0) gaps.push({ startMs: t0, endMs: t1 });
  }
  const events = musicalEvents(usable, minStart, maxEnd);
  // Energy normalization across the timeline.
  let eMax = 0.001;
  // Precompute a 250 ms energy grid once; beam search called energyAt
  // (loop over all angles) for every candidate shot — millions of calls.
  const gridMs = 250, gridN = Math.max(1, Math.ceil((maxEnd - minStart) / gridMs) + 1);
  const eGrid = new Float32Array(gridN);
  for (let i = 0; i < gridN; i++) { eGrid[i] = energyAt(usable, minStart + i * gridMs); if (eGrid[i] > eMax) eMax = eGrid[i]; }
  const energyNorm = (t) => clamp((eGrid[clamp(Math.round((t - minStart) / gridMs), 0, gridN - 1)] ?? 0) / eMax, 0, 1);

  const allShots = [];
  for (const run of runs) {
    const runDur = (run.endMs - run.startMs) / 1000;
    if (runDur < 0.3) continue;
    // Candidate cut points: musical events + coverage bounds + quality
    // collapses + irregular fallback points (golden-ratio spacing, only so
    // a long event-free passage can still cut; they carry a cut penalty).
    const pts = new Map([[run.startMs, 1], [run.endMs, 1]]);
    for (const [t, s] of events) if (t > run.startMs && t < run.endMs) pts.set(t, Math.max(pts.get(t) ?? 0, s));
    for (const b of sortedBounds) if (b > run.startMs && b < run.endMs) pts.set(b, Math.max(pts.get(b) ?? 0, 0.6));
    for (let t = run.startMs + 1000; t < run.endMs; t += 1000) {
      const covering = usable.filter((c) => t >= c.adjStartMs && t < c.adjEndMs);
      if (covering.length && Math.max(...covering.map((c) => scoreAtMaster(c, t))) < 38)
        pts.set(t, Math.max(pts.get(t) ?? 0, 0.7)); // quality collapse: motivated cut
    }
    let ft = run.startMs, fi = 0;
    while (ft < run.endMs) { ft += (3.1 + ((fi++ * 0.6180339887) % 1) * 5.7) * 1000; if (ft < run.endMs) pts.set(Math.round(ft), Math.max(pts.get(Math.round(ft)) ?? 0, 0.08)); }
    const points = [...pts.keys()].sort((a, b) => a - b);
    const strength = (t) => pts.get(t) ?? 0;

    // Beam search over shot sequences.
    let beam = [{ idx: 0, shots: [], score: 0, last: null, lastUseEnd: new Map(), useSec: new Map() }];
    let finished = [];
    const beamWidth = runDur > 600 ? 48 : runDur > 180 ? 120 : 420; // 4 h set: narrow beam, shots unbounded
    for (let step = 0; step < points.length + 2 && beam.length; step++) {
      const next = [];
      for (const st of beam) {
        const t0 = points[st.idx];
        if (t0 >= run.endMs) { finished.push(st); continue; }
        for (let j = st.idx + 1; j < points.length; j++) {
          const t1 = points[j], dur = (t1 - t0) / 1000;
          const isEnd = t1 >= run.endMs;
          if (dur < 1.6 && !isEnd) continue;
          if (dur > 12.5 && !isEnd) break;
          if (dur < 0.3) continue;
          const mid = (t0 + t1) / 2, energy = energyNorm(mid);
          for (const cand of usable) {
            if (cand === st.last) continue; // a hold is one longer shot, not pieces
            if (t0 < cand.adjStartMs || t1 > cand.adjEndMs) continue;
            // Quality over the shot (sampled).
            let q = 0, n = 0;
            for (let t = t0 + 250; t < t1; t += 500) { q += scoreAtMaster(cand, t); n++; }
            q = n ? q / n : scoreAtMaster(cand, mid);
            if (q < 22 && usable.some((c) => c !== cand && t0 >= c.adjStartMs && t1 <= c.adjEndMs)) continue;
            // Energy-matched log-normal shot-length target with variation.
            const baseTarget = 6.9 - energy * 3.7; // 3.2s hot .. 6.9s quiet
            const vary = Math.exp((hash01(`${cand.clipId}:${st.shots.length}:${Math.round(t0 / 1000)}`)-0.5)*0.62);
            const target = clamp(baseTarget * vary, 1.8, 13);
            const lengthPenalty = 430 * (Math.log(dur / target) ** 2);
            let s = q * dur * 0.45 - lengthPenalty;
            const isCut = st.last && st.last !== cand;
            if (isCut) {
              s -= 7; // transition penalty
              if (st.last.role === cand.role) s -= 4; // similar-angle cut reads as a jump
              s += strength(t0) * 16; // musical-event cut bonus
              if (strength(t0) < 0.2) s -= 6; // unmotivated cut
            }
            if (cand === st.last) s += 3; // continuity, but length penalty ends the hold
            // Reuse: penalize quick returns, reward motivated returns.
            const sinceUse = st.lastUseEnd.has(cand) ? (t0 - st.lastUseEnd.get(cand)) / 1000 : Infinity;
            if (isCut && sinceUse < 20) s -= 14 * Math.exp(-sinceUse / 7);
            if (isCut && sinceUse >= 8 && cand.role === 'home') s += 11; // return home
            if (isCut && sinceUse >= 6 && cand.role === 'motif' && energy > 0.55) s += 9; // motif at a peak
            if (cand.role === 'home') s += 2.5;
            if (cand.role === 'motif') s += energy * 5;
            if (cand.role === 'energy') s += energy * 4 - (1 - energy) * 3;
            if (cand.role === 'detail') s += (1 - energy) * 3;
            // Share balance: no angle monopolizes, none is round-robin forced.
            const share = (st.useSec.get(cand) ?? 0) / Math.max(1, runDur);
            if (share > 0.42) s -= (share - 0.42) * 60;
            const lastUseEnd = new Map(st.lastUseEnd); lastUseEnd.set(cand, t1);
            const useSec = new Map(st.useSec); useSec.set(cand, (useSec.get(cand) ?? 0) + dur);
            next.push({
              idx: j, score: st.score + s, last: cand, lastUseEnd, useSec,
              shots: [...st.shots, { cand, startMs: t0, endMs: t1, role: cand.role,
                energy: round(energy, 2), targetSec: round(target, 1),
                cutStrength: round(strength(t0), 2),
                cutReason: !st.shots.length ? 'opening' : cand === st.last ? 'hold'
                  : strength(t0) >= 0.5 ? 'musical-event' : sinceUse >= 8 && cand.role === 'home' ? 'return-home'
                  : sinceUse >= 6 && cand.role === 'motif' ? 'motif-return' : 'best-angle' }],
            });
          }
        }
      }
      // Prune: keep best per (position,last angle) plus diversity.
      // Round-robin by position so long-shot states (higher raw integral)
      // cannot crowd out shorter-shot sequences still early in the timeline.
      const byPos = new Map();
      for (const st of next) { if (!byPos.has(st.idx)) byPos.set(st.idx, []); byPos.get(st.idx).push(st); }
      for (const list of byPos.values()) list.sort((a, b) => b.score - a.score);
      const kept = [], perKey = new Map();
      for (let rank = 0; kept.length < beamWidth; rank++) {
        let added = false;
        for (const list of byPos.values()) {
          const st = list[rank]; if (!st) continue;
          const key = `${st.idx}:${st.last?.clipId}`;
          if ((perKey.get(key) ?? 0) >= 8) continue;
          perKey.set(key, (perKey.get(key) ?? 0) + 1); kept.push(st); added = true;
          if (kept.length >= beamWidth) break;
        }
        if (!added) break;
      }
      beam = kept;
      const done = beam.filter((st) => points[st.idx] >= run.endMs);
      if (done.length) { finished.push(...done); beam = beam.filter((st) => points[st.idx] < run.endMs); }
    }
    finished.push(...beam.filter((st) => points[st.idx] >= run.endMs));
    if (!finished.length) { // fallback: best covering angle, whole run
      const mid = (run.startMs + run.endMs) / 2;
      const cand = usable.filter((c) => mid >= c.adjStartMs && mid < c.adjEndMs)
        .sort((a, b) => scoreAtMaster(b, mid) - scoreAtMaster(a, mid))[0];
      if (cand) allShots.push({ cand, startMs: run.startMs, endMs: run.endMs, role: cand.role, cutReason: 'only-angle' });
      continue;
    }
    finished.sort((a, b) => b.score - a.score);
    // Merge consecutive same-angle shots (holds chosen in pieces).
    for (const shot of finished[0].shots) {
      const last = allShots[allShots.length - 1];
      if (last && last.cand === shot.cand && last.endMs === shot.startMs) last.endMs = shot.endMs;
      else allShots.push({ ...shot });
    }
  }
  const mergedGaps = [];
  for (const g of gaps) {
    const last = mergedGaps[mergedGaps.length - 1];
    if (last && last.endMs === g.startMs) last.endMs = g.endMs; else mergedGaps.push({ ...g });
  }
  const coveredSec = allShots.reduce((s, x) => s + (x.endMs - x.startMs) / 1000, 0);
  return { shots: allShots, coveredSec: round(coveredSec), spanSec: round((maxEnd - minStart) / 1000), gaps: mergedGaps, minStartMs: minStart, maxEndMs: maxEnd };
}


/* ------------------------------------------------------------- render */
async function renderPartVideo(src, startSec, durSec, out, probeInfo) {
  // Source already at film size (app records 720p portrait): scale/crop
  // is a no-op that still touches every pixel. Skip it.
  const exact = probeInfo && probeInfo.width === FILM_W && probeInfo.height === FILM_H;
  const vf = exact ? 'fps=30,setsar=1,format=yuv420p'
    : `scale=${FILM_W}:${FILM_H}:force_original_aspect_ratio=increase,crop=${FILM_W}:${FILM_H},fps=30,setsar=1,format=yuv420p`;
  await ffmpeg(['-y', '-v', 'error', '-ss', String(startSec), '-i', src, '-t', String(durSec),
    '-vf', vf, '-map', '0:v:0', '-an', '-c:v', 'libx264', '-preset', FILM_PRESET, '-crf', String(FILM_CRF),
    '-g', '60', '-video_track_timescale', '30000', '-r', '30', out]);
}

async function renderPartAudio(src, cand, startSec, durSec, extSec, fadeEdges, out) {
  const total = durSec + extSec * 2;
  const wantStart = startSec - extSec;
  const padLeft = Math.max(0, -wantStart);
  const inStart = Math.max(0, wantStart);
  const fades = fadeEdges
    ? `,afade=t=in:st=0:d=${XFADE_SEC},afade=t=out:st=${Math.max(0, total - XFADE_SEC).toFixed(3)}:d=${XFADE_SEC}` : '';
  const filter = `${padLeft > 0 ? `adelay=${Math.round(padLeft * 1000)}:all=1,` : ''}`
    + `aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,apad,atrim=0:${total.toFixed(3)},asetpts=N/SR/TB${fades}`;
  if (cand.probe.hasAudio) {
    // PCM parts: AAC-encoding every part, then re-encoding the crossfade,
    // then re-encoding loudnorm was 3 lossy encodes + loudnorm's 192 kHz
    // upsampling (4 s per 32 s of audio locally). One AAC encode at the end.
    await ffmpeg(['-y', '-v', 'error', '-ss', String(inStart), '-i', src, '-t', String(total - padLeft),
      '-map', '0:a:0', '-af', filter, '-c:a', 'pcm_s16le', '-ar', '48000', '-ac', '2', out]);
  } else {
    await ffmpeg(['-y', '-v', 'error', '-f', 'lavfi', '-i', 'anullsrc=channel_layout=stereo:sample_rate=48000',
      '-t', String(total), '-af', filter, '-c:a', 'pcm_s16le', '-ar', '48000', '-ac', '2', out]);
  }
}

/** Two-pass loudnorm; falls back to dynaudnorm + limiter. */
async function loudnormAudio(mixed, out) {
  let measured = null;
  try {
    const { stderr } = await exec('ffmpeg', hardenFfmpeg(['-v', 'info', '-i', mixed,
      '-af', 'loudnorm=I=-14:TP=-1.5:LRA=11:print_format=json', '-f', 'null', '-']),
      { maxBuffer: 4 * 1024 * 1024, timeout: FFMPEG_TIMEOUT_MS, killSignal:'SIGKILL' }).catch((e) => ({ stderr: String(e.stderr ?? '') }));
    const m = stderr.match(/\{\s*"input_i"[\s\S]*?\}/);
    if (m) measured = JSON.parse(m[0]);
  } catch { /* fall through */ }
  const norm = measured && Number.isFinite(Number(measured.input_i)) && Number(measured.input_i) > -70
    ? `loudnorm=I=-14:TP=-1.5:LRA=11:measured_I=${measured.input_i}:measured_TP=${measured.input_tp}:measured_LRA=${measured.input_lra}:measured_thresh=${measured.input_thresh}:offset=${measured.target_offset}:linear=true`
    : 'dynaudnorm=f=150:g=15:p=0.95';
  await ffmpeg(['-y', '-v', 'error', '-i', mixed,
    '-af', `${norm},alimiter=limit=0.95,aresample=48000`,
    '-c:a', 'aac', '-b:a', '192k', '-ar', '48000', '-ac', '2', out]);
  return measured ? 'loudnorm-2pass' : 'dynaudnorm';
}

async function render(showId, plan, base, hash) {
  const dir = join(DATA, safe(showId)); mkdirSync(dir, { recursive: true });
  const scratch = [];
  try {
    /* ---- candidates: probe + analyse each unique clip once ---- */
    const clipInfo = new Map();
    for (const s of plan.segments) {
      if (!safe(s.clipId)) throw new Error('segment missing clipId');
      if (!clipInfo.has(s.clipId)) {
        const file = clipPath(showId, s.clipId);
        if (!existsSync(file)) throw new Error(`missing uploaded clip ${s.clipId}`);
        clipInfo.set(s.clipId, { file, ranges: [] });
      }
      clipInfo.get(s.clipId).ranges.push(s);
    }
    // Analyse clips in parallel (concurrency 3): no gain on a 0.1-CPU
    // free host, large gain on any real worker. Analysis is cached per
    // clip (size+range key) so retries/re-renders skip it entirely.
    const analyseOne = async ([clipId, info]) => {
      info.probe = await probe(info.file).catch((e) => { throw new Error(`clip ${clipId} unusable: ${e.message}`); });
      const starts = info.ranges.map((s) => Math.max(0, Number(s.startSec) || 0));
      const ends = info.ranges.map((s) => {
        const end = Number(s.endSec) > 0 ? Number(s.endSec) : (Number(s.durationSec) > 0 ? Number(s.durationSec) : info.probe.durationSec);
        return Math.min(end, info.probe.durationSec || end);
      });
      info.analysisStartSec = Math.min(...starts);
      info.analysisEndSec = Math.max(...ends);
      if (info.analysisEndSec - info.analysisStartSec < 0.2) throw new Error(`clip ${clipId} has no usable range`);
      const cacheFile = join(dir, `analysis-${safe(clipId)}-${info.probe.sizeBytes}-${Math.round(info.analysisStartSec*100)}-${Math.round(info.analysisEndSec*100)}.json`);
      let cached = null;
      try { cached = JSON.parse(readFileSync(cacheFile, 'utf8')); } catch { /* cold */ }
      if (cached?.windows?.length) {
        // Buffer.from may return a pooled slice: respect byteOffset/length
        // or the envelope decodes as garbage/NaN on warm-cache re-renders.
        const dec = (b64) => { const b = Buffer.from(b64, 'base64');
          return new Float32Array(b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength)); };
        info.audio = { rms: dec(cached.rms), peak: dec(cached.peak), clip: dec(cached.clip), onset: dec(cached.onset), silent: cached.silent,
          mel: cached.mel ? { bands: cached.mel.bands, hz: cached.mel.hz, frames: cached.mel.frames, data: dec(cached.mel.data) } : null };
        info.windows = cached.windows;
      } else {
        const [frames, audio] = await Promise.all([
          analyzeFrames(info.file, info.analysisStartSec, info.analysisEndSec),
          analyzeAudio(info.file, info.analysisStartSec, info.analysisEndSec, info.probe.hasAudio),
        ]);
        if (!frames.length) throw new Error(`clip ${clipId} decoded no frames`);
        info.audio = audio;
        info.windows = buildWindows(frames, info.audio, info.analysisStartSec, info.analysisEndSec);
        try {
          const enc = (a) => Buffer.from(a.buffer, a.byteOffset, a.byteLength).toString('base64');
          const melCache = info.audio.mel && info.analysisEndSec - info.analysisStartSec <= 900
            ? { bands: info.audio.mel.bands, hz: info.audio.mel.hz, frames: info.audio.mel.frames, data: enc(info.audio.mel.data) } : null;
          writeFileSync(cacheFile, JSON.stringify({ windows: info.windows, silent: info.audio.silent, mel: melCache,
            rms: enc(info.audio.rms), peak: enc(info.audio.peak), clip: enc(info.audio.clip), onset: enc(info.audio.onset) }));
        } catch { /* cache is best-effort */ }
      }
      const avg = (k) => round(mean(info.windows.map((w) => w[k])), 1);
      info.breakdown = {
        sharpness: avg('sharpness'), exposure: avg('exposure'), contrast: avg('contrast'),
        saturation: avg('saturation'), stability: avg('stability'), audio: avg('audio'),
        resolutionFps: resolutionFpsScore(info.probe),
        blackFrac: round(mean(info.windows.map((w) => w.blackFrac))),
        frozenWindows: info.windows.filter((w) => w.frozen).length,
        audioRmsDb: round(mean(info.windows.map((w) => Math.max(-90, w.audioRmsDb))), 1),
        clippingFrac: round(mean(info.windows.map((w) => w.clippingFrac)), 4),
      };
      const mediaScore = mean(info.windows.map((w) => w.score)) * 0.85 + info.breakdown.resolutionFps * 0.15;
      info.mediaScore = round(mediaScore, 1);
      info.meanLumaBlack = info.breakdown.blackFrac > 0.97;
    };
    {
      const entries = [...clipInfo.entries()]; let nextIdx = 0;
      await Promise.all(Array.from({ length: Math.min(3, entries.length) }, async () => {
        while (nextIdx < entries.length) await analyseOne(entries[nextIdx++]);
      }));
    }

    /* ---- segment candidates on the nominal master timeline ---- */
    const cands = [];
    let seqCursorMs = null;
    for (const s of plan.segments) {
      const info = clipInfo.get(s.clipId);
      const startSec = clamp(Number(s.startSec) || 0, 0, info.probe.durationSec);
      let endSec = Number(s.endSec) > 0 ? Number(s.endSec)
        : (Number(s.durationSec) > 0 ? startSec + Number(s.durationSec) : info.probe.durationSec);
      endSec = clamp(endSec, startSec, info.probe.durationSec || endSec);
      const durSec = endSec - startSec;
      const captureMs = Number(s.timelineStartMs) > 0 ? Number(s.timelineStartMs)
        : (Number(s.capturedAtMs) > 0 ? Number(s.capturedAtMs) : null);
      let nominalStartMs;
      if (captureMs != null) nominalStartMs = captureMs + startSec * 1000;
      else {
        // No timestamp: splice sequentially after everything placed so far.
        if (seqCursorMs == null) {
          const known = cands.map((c) => c.nominalStartMs + c.durSec * 1000);
          seqCursorMs = known.length ? Math.max(...known) : 0;
        }
        nominalStartMs = seqCursorMs;
      }
      seqCursorMs = Math.max(seqCursorMs ?? -Infinity, nominalStartMs + durSec * 1000);
      const appScoreRaw = Number(s.score);
      const appScore = Number.isFinite(appScoreRaw) ? round(appScoreRaw <= 1 ? appScoreRaw * 100 : clamp(appScoreRaw, 0, 100), 1) : null;
      const clipScore = round(appScore == null ? info.mediaScore : info.mediaScore * 0.85 + appScore * 0.15, 1);
      const usable = durSec >= 0.3 && !info.meanLumaBlack;
      cands.push({
        clipId: s.clipId, role: ['board','anchor','fan'].includes(s.role) ? s.role : 'fan', file: info.file, probe: info.probe, windows: info.windows, audio: info.audio,
        analysisStartSec: info.analysisStartSec, breakdown: info.breakdown,
        startSec: round(startSec), endSec: round(endSec), durSec: round(durSec),
        nominalStartMs: Math.round(nominalStartMs), hasTimestamp: captureMs != null,
        appScore, clipScore, mediaScore: info.mediaScore, usable,
        rejectedReason: usable ? null : (durSec < 0.3 ? 'segment shorter than 0.3s' : 'black video'),
        syncOffsetMs: 0, syncConfidence: 0, syncMethod: 'timestamp', syncSecondPeak: null, syncOverlapSec: null, syncVotes: 0, syncResidualMs: null,
        adjStartMs: Math.round(nominalStartMs), adjEndMs: Math.round(nominalStartMs + durSec * 1000),
      });
    }
    if (!cands.some((c) => c.usable)) {
      throw new Error(`no usable clips (${cands.map((c) => `${c.clipId}: ${c.rejectedReason}`).join('; ')})`);
    }

    /* ---- audio sync: all-pairs offset-voting graph (CG consensus) ---- */
    // Modes: 'content' = align by audio content globally (demo/replay:
    // same section filmed sequentially, timestamps are NOT occurrence
    // times); 'occurrence' = live show, timestamps gate audio to +/-3 s
    // so a repeated chorus can never pull a clip to the wrong occurrence.
    const syncMode = plan.syncMode === 'content' || plan.syncMode === 'occurrence'
      ? plan.syncMode
      : (plan.allowGlobalAudioSync === true || String(showId).startsWith('demo-') ? 'content' : 'occurrence');
    const syncWarnings = [];
    const eligible = cands.filter((c) => c.usable && c.hasTimestamp && !c.audio.silent)
      .sort((a, b) => b.mediaScore * Math.sqrt(Math.min(b.durSec, 30)) - a.mediaScore * Math.sqrt(Math.min(a.durSec, 30)));
    const anchor = eligible.find((c) => c.role === 'board') ?? eligible.find((c) => c.role === 'anchor') ?? eligible[0] ?? null; // board audio is sync truth (Claude P0)
    if (anchor) {
      // All-pairs edges (capped: arena-scale sets pair against the best
      // angles + timestamp neighbours instead of O(n^2) correlations).
      const MAX_GRAPH = 60;
      const graphCands = eligible.slice(0, MAX_GRAPH);
      if (eligible.length > MAX_GRAPH) syncWarnings.push(`sync graph capped at ${MAX_GRAPH} best angles of ${eligible.length}`);
      const edges = []; // {a, b, relMs: adjStart_b - adjStart_a, weight, res}
      const bestObs = new Map();
      for (const ref of graphCands) {
        for (const cand of graphCands) {
          if (ref === cand) continue;
          if (syncMode === 'occurrence') {
            const ov = Math.min(ref.nominalStartMs + ref.durSec * 1000, cand.nominalStartMs + cand.durSec * 1000)
              - Math.max(ref.nominalStartMs, cand.nominalStartMs);
            if (ov < 2000) continue; // no shared occurrence to correlate
          }
          const res = correlateOffset(ref, cand, syncMode === 'content');
          if (!res) continue;
          const prev = bestObs.get(cand);
          if (!prev || res.confidence > prev.confidence) bestObs.set(cand, res);
          if (res.confident) {
            edges.push({ a: ref, b: cand, relMs: (cand.nominalStartMs + res.deltaMs) - ref.nominalStartMs,
              weight: res.confidence * Math.sqrt(Math.min(res.overlapSec, 40)), res });
          }
        }
      }
      // Offset voting: positions solved by weighted-median relaxation over
      // neighbour predictions, anchor fixed; edges with large residuals
      // (wrong-occurrence / ambiguous peaks) are rejected and re-solved.
      const pos = new Map([[anchor, anchor.nominalStartMs]]);
      const solve = (activeEdges) => {
        pos.clear(); pos.set(anchor, anchor.nominalStartMs);
        for (let iter = 0; iter < 30; iter++) {
          let changed = false;
          for (const cand of graphCands) {
            if (cand === anchor) continue;
            const votes = [];
            for (const e of activeEdges) {
              if (e.b === cand && pos.has(e.a)) votes.push({ v: pos.get(e.a) + e.relMs, w: e.weight });
              else if (e.a === cand && pos.has(e.b)) votes.push({ v: pos.get(e.b) - e.relMs, w: e.weight });
            }
            if (!votes.length) continue;
            votes.sort((x, y) => x.v - y.v);
            const totalW = votes.reduce((sum, x) => sum + x.w, 0);
            let acc = 0, median = votes[votes.length - 1].v;
            for (const vote of votes) { acc += vote.w; if (acc >= totalW / 2) { median = vote.v; break; } }
            if (!pos.has(cand) || Math.abs(pos.get(cand) - median) > 1) { pos.set(cand, median); changed = true; }
          }
          if (!changed) break;
        }
      };
      let activeEdges = edges;
      solve(activeEdges);
      const residualLimit = syncMode === 'content' ? 250 : 150;
      const kept = activeEdges.filter((e) => !pos.has(e.a) || !pos.has(e.b)
        || Math.abs((pos.get(e.b) - pos.get(e.a)) - e.relMs) <= residualLimit);
      if (kept.length < activeEdges.length) {
        syncWarnings.push(`rejected ${activeEdges.length - kept.length} outlier sync edges (residual > ${residualLimit}ms)`);
        activeEdges = kept; solve(activeEdges);
      }
      // Occurrence mode: re-centre on median clock correction (anchor's
      // clock may be the outlier). Content offsets are legitimately huge.
      if (syncMode === 'occurrence' && pos.size >= 3) {
        const offsets = [...pos.entries()].map(([c, v]) => v - c.nominalStartMs).sort((a, b) => a - b);
        const median = offsets[Math.floor(offsets.length / 2)];
        if (Math.abs(median) >= 50) for (const [c, v] of pos) pos.set(c, v - median);
      }
      for (const cand of cands) {
        const obs = bestObs.get(cand);
        if (pos.has(cand)) {
          const adj = Math.round(pos.get(cand));
          cand.adjStartMs = adj;
          cand.adjEndMs = adj + Math.round(cand.durSec * 1000);
          cand.syncOffsetMs = adj - cand.nominalStartMs;
          const myEdges = activeEdges.filter((e) => (e.a === cand || e.b === cand) && pos.has(e.a) && pos.has(e.b));
          cand.syncVotes = myEdges.length;
          cand.syncResidualMs = myEdges.length
            ? round(mean(myEdges.map((e) => Math.abs((pos.get(e.b) - pos.get(e.a)) - e.relMs))), 1) : 0;
          cand.syncConfidence = cand === anchor ? 1
            : round(clamp(mean(myEdges.map((e) => e.res.confidence)) || obs?.confidence || 0, 0, 1));
          cand.syncSecondPeak = obs?.secondPeak ?? null;
          cand.syncOverlapSec = obs?.overlapSec ?? null;
          cand.syncMethod = cand === anchor ? 'anchor' : 'audio-graph';
        } else if (cand.usable && cand.hasTimestamp) {
          cand.syncConfidence = obs?.confidence ?? 0;
          cand.syncSecondPeak = obs?.secondPeak ?? null;
          cand.syncOverlapSec = obs?.overlapSec ?? null;
          cand.syncVotes = 0; cand.syncResidualMs = null;
          cand.syncMethod = 'timestamp';
        }
      }
      syncWarnings.push(`sync graph: ${pos.size}/${graphCands.length} angles placed, ${activeEdges.length} confident edges, mode=${syncMode}`);
    } else {
      syncWarnings.push('no sync-eligible angles (silent or untimestamped)');
    }
    // Bisect hook (demo only): force every sync offset to 0 to prove the
    // span invariant below catches sequential-concat placement.
    if (plan.debugForceSyncOffsetsZero === true && String(showId).startsWith('demo-')) {
      for (const cand of cands) {
        cand.adjStartMs = cand.nominalStartMs;
        cand.adjEndMs = cand.nominalStartMs + Math.round(cand.durSec * 1000);
        cand.syncOffsetMs = 0;
      }
      syncWarnings.push('DEBUG forceSyncOffsetsZero applied');
    }
    // NEVER silent concat. Content mode: an unsynced angle has no valid
    // placement — exclude + report it; if that leaves <2 of many, fail the
    // job loudly instead of splicing clips sequentially. Occurrence mode:
    // timestamp placement is valid, but the fallback is flagged, not silent.
    if (syncMode === 'content') {
      const placed = cands.filter((c) => c.usable && (c.syncMethod === 'anchor' || c.syncMethod === 'audio-graph'));
      for (const cand of cands) {
        if (cand.usable && cand.syncMethod === 'timestamp') {
          cand.usable = false;
          cand.rejectedReason = `content sync failed (confidence ${cand.syncConfidence}, votes ${cand.syncVotes ?? 0})`;
          syncWarnings.push(`excluded ${cand.clipId}: ${cand.rejectedReason}`);
        }
      }
      if (!placed.length) throw new Error(`content sync failed for all angles; refusing sequential concat (${syncWarnings.join('; ')})`);
      if (cands.length > 1 && placed.length < 2)
        throw new Error(`content sync placed only ${placed.length}/${cands.length} angles; refusing sequential concat (${syncWarnings.join('; ')})`);
    } else {
      for (const cand of cands) {
        if (cand.usable && cand.syncMethod === 'timestamp')
          syncWarnings.push(`${cand.clipId} on timestamp placement (audio sync confidence ${cand.syncConfidence})`);
      }
    }

    // Immutable Timeline: placements freeze here; partition/render read
    // only this snapshot, so no later stage can drift a clip (the
    // clips-vs-cuts confusion: clips are placed once, cuts are chosen
    // intervals over the frozen timeline).
    const timeline = Object.freeze(cands.filter((c) => c.usable).map((c) => Object.freeze({
      clipId: c.clipId, startMs: c.adjStartMs, endMs: c.adjEndMs,
      syncMethod: c.syncMethod, syncConfidence: c.syncConfidence,
    })));

    /* ---- partition + edge trims ---- */
    const { shots, coveredSec, spanSec, gaps, minStartMs } = partitionTimeline(cands);
    if (!shots.length) throw new Error('no covered timeline to render');
    // Span invariant (Claude CGC): with confident overlapping sync, the
    // covered span must be << sum of clip durations. Span ~= sum means
    // clips were concatenated sequentially, not synced — fail loudly.
    const placedClips = timeline.filter((t) => t.syncMethod === 'anchor' || t.syncMethod === 'audio-graph');
    const sumPlacedDurSec = placedClips.reduce((sum, t) => sum + (t.endMs - t.startMs) / 1000, 0);
    const spanToSumRatio = sumPlacedDurSec > 0 ? round(spanSec / sumPlacedDurSec) : null;
    if (syncMode === 'content' && placedClips.length > 1 && spanToSumRatio > 0.85) {
      throw new Error(`sync invariant violated: span ${round(spanSec, 1)}s ~= sum of clip durations ${round(sumPlacedDurSec, 1)}s (ratio ${spanToSumRatio}); refusing sequential concat (${syncWarnings.join('; ')})`);
    }
    const chosen = shots.map((shot, i) => {
      let { startMs, endMs } = shot;
      // Trim camera-handling edges at the film head/tail only — interior
      // angle cuts and gap splices stay sync-exact, so film duration is
      // covered timeline minus at most 0.3 s.
      if (i === 0 && (endMs - startMs) / 1000 > EDGE_TRIM_SEC * 4) startMs += EDGE_TRIM_SEC * 1000;
      if (i === shots.length - 1 && (endMs - startMs) / 1000 > EDGE_TRIM_SEC * 4) endMs -= EDGE_TRIM_SEC * 1000;
      const cand = shot.cand;
      const sourceStartSec = cand.startSec + (startMs - cand.adjStartMs) / 1000;
      const sourceEndSec = cand.startSec + (endMs - cand.adjStartMs) / 1000;
      const mid = (startMs + endMs) / 2;
      return {
        clipId: cand.clipId, cand, timelineStartMs: Math.round(startMs), timelineEndMs: Math.round(endMs),
        sourceStartSec: round(sourceStartSec), sourceEndSec: round(sourceEndSec),
        durationSec: round((endMs - startMs) / 1000),
        score: round(scoreAtMaster(cand, mid), 1), syncOffsetMs: cand.syncOffsetMs,
        role: shot.role ?? cand.role ?? null, cutReason: shot.cutReason ?? null, energy: shot.energy ?? null,
      };
    }).filter((s) => s.durationSec >= 0.1);
    if (!chosen.length) throw new Error('no shots survived trimming');
    const totalDurSec = round(chosen.reduce((s, x) => s + x.durationSec, 0));

    /* ---- render parts sequentially (bounded memory) ---- */
    // CONTINUOUS MASTER AUDIO (Claude lead, Diego's 2 skips): audio does
    // NOT follow video cuts. One primary backbone (best audio x coverage)
    // carries the whole film; only where it doesn't cover does a fill
    // angle take over, crossfaded 80ms equal-power at that boundary only.
    // Per-shot backbone switching + xfade at every cut = audible skips.
    const audioCands = cands.filter((c) => c.usable && !c.audio.silent);
    const coverSec = (c) => chosen.reduce((sum, sh) => {
      const a = Math.max(sh.timelineStartMs, c.adjStartMs), b = Math.min(sh.timelineEndMs, c.adjEndMs);
      return sum + Math.max(0, b - a) / 1000; }, 0);
    const boardCand = audioCands.find((c) => c.role === 'board' && coverSec(c) > 0);
    const primary = boardCand ?? [...audioCands].sort((a,b) =>
      ((b.breakdown?.audio ?? 0) * Math.sqrt(coverSec(b) + 1)) -
      ((a.breakdown?.audio ?? 0) * Math.sqrt(coverSec(a) + 1)))[0] ?? null;
    for (const shot of chosen) {
      const midMs = (shot.timelineStartMs + shot.timelineEndMs) / 2;
      const covers = (c) => c && shot.timelineStartMs >= c.adjStartMs && shot.timelineEndMs <= c.adjEndMs;
      const backbone = covers(primary) ? primary
        : audioCands.filter((c) => midMs >= c.adjStartMs && midMs < c.adjEndMs)
            .sort((a,b) => (b.breakdown?.audio ?? 0) - (a.breakdown?.audio ?? 0))[0] ?? shot.cand;
      shot.audioClipId = backbone.clipId; shot._backbone = backbone;
    }
    // Merge consecutive shots on same backbone + contiguous timeline into
    // ONE audio span: no splice at all inside a span.
    const audioSpans = [];
    for (const shot of chosen) {
      const last = audioSpans[audioSpans.length - 1];
      if (last && last.backbone === shot._backbone && Math.abs(last.timelineEndMs - shot.timelineStartMs) < 2) {
        last.timelineEndMs = shot.timelineEndMs; last.durationSec = round(last.durationSec + shot.durationSec);
      } else audioSpans.push({ backbone: shot._backbone, timelineStartMs: shot.timelineStartMs,
        timelineEndMs: shot.timelineEndMs, durationSec: shot.durationSec });
    }
    const useXfade = audioSpans.length > 1 && audioSpans.length <= 24;
    const videoParts = [], audioParts = [];
    for (const [i, shot] of chosen.entries()) {
      const vPart = join(dir, `vpart${i}.mp4`); scratch.push(vPart);
      await renderPartVideo(shot.cand.file, shot.sourceStartSec, shot.durationSec, vPart, shot.cand.probe);
      videoParts.push(vPart);
    }
    for (const [i, span] of audioSpans.entries()) {
      const aPart = join(dir, `apart${i}.wav`); scratch.push(aPart);
      const bb = span.backbone;
      const audioSrcStart = bb.startSec + (span.timelineStartMs - bb.adjStartMs) / 1000;
      await renderPartAudio(bb.file, bb, audioSrcStart, span.durationSec,
        useXfade ? XFADE_SEC / 2 : 0, !useXfade && audioSpans.length > 1, aPart);
      audioParts.push(aPart);
    }
    const audioSwitches = Math.max(0, audioSpans.length - 1);
    const vList = join(dir, 'vlist.txt'); scratch.push(vList);
    writeFileSync(vList, videoParts.map((p) => `file '${p}'`).join('\n'));
    const videoOnly = join(dir, 'video-only.mp4'); scratch.push(videoOnly);
    await ffmpeg(['-y', '-v', 'error', '-f', 'concat', '-safe', '0', '-i', vList, '-map', '0:v:0', '-c', 'copy', videoOnly]);

    const mixed = join(dir, 'mixed.wav'); scratch.push(mixed);
    if (useXfade) {
      const inputs = audioParts.flatMap((p) => ['-i', p]);
      let graph = '', prev = '0:a';
      for (let i = 1; i < audioParts.length; i++) {
        const out = i === audioParts.length - 1 ? 'ax' : `a${i}`;
        graph += `[${prev}][${i}:a]acrossfade=d=${XFADE_SEC}:c1=qsin:c2=qsin[${out}];`;
        prev = out;
      }
      graph += `[ax]atrim=start=${XFADE_SEC / 2}:duration=${totalDurSec},asetpts=N/SR/TB,apad,atrim=0:${totalDurSec}[aout]`;
      await ffmpeg(['-y', '-v', 'error', ...inputs, '-filter_complex', graph, '-map', '[aout]',
        '-c:a', 'pcm_s16le', '-ar', '48000', '-ac', '2', mixed]);
    } else if (audioParts.length === 1) {
      await ffmpeg(['-y', '-v', 'error', '-i', audioParts[0], '-af', `apad,atrim=0:${totalDurSec}`,
        '-c:a', 'pcm_s16le', '-ar', '48000', '-ac', '2', mixed]);
    } else {
      const aList = join(dir, 'alist.txt'); scratch.push(aList);
      writeFileSync(aList, audioParts.map((p) => `file '${p}'`).join('\n'));
      await ffmpeg(['-y', '-v', 'error', '-f', 'concat', '-safe', '0', '-i', aList, '-map', '0:a:0', '-c', 'copy', mixed]);
    }
    const finalAudio = join(dir, 'final-audio.m4a'); scratch.push(finalAudio);
    // Static gain from the already-computed analysis envelope (target
    // ~-14 LUFS via RMS, limiter catches peaks) replaces two-pass
    // loudnorm, whose measure+apply at 192 kHz cost ~13% of render time
    // and scales linearly with film length. Dynamics stay untouched.
    let eSq = 0, eN = 0, ePeak = 0;
    for (const shot of chosen) {
      const bb = cands.find((c) => c.clipId === shot.audioClipId) ?? shot.cand;
      const h0 = clamp(Math.round((shot.timelineStartMs - bb.adjStartMs) / 10), 0, bb.audio.rms.length);
      const h1 = clamp(Math.round((shot.timelineEndMs - bb.adjStartMs) / 10), h0, bb.audio.rms.length);
      for (let h = h0; h < h1; h++) { eSq += bb.audio.rms[h] ** 2; ePeak = Math.max(ePeak, bb.audio.peak[h]); eN++; }
    }
    const rmsDb = eN && eSq > 0 ? 10 * Math.log10(eSq / eN) : -20;
    const gainDb = clamp(-17 - rmsDb, -12, 18); // RMS -17 dBFS ~= -14 LUFS for music
    await ffmpeg(['-y', '-v', 'error', '-i', mixed,
      '-af', `volume=${gainDb.toFixed(2)}dB,alimiter=limit=0.95,aresample=48000`,
      '-c:a', 'aac', '-b:a', '256k', '-ar', '48000', '-ac', '2', finalAudio]);
    const audioProcessing = `gain${gainDb >= 0 ? '+' : ''}${gainDb.toFixed(1)}dB+limiter`;
    await ffmpeg(['-y', '-v', 'error', '-i', videoOnly, '-i', finalAudio,
      '-map', '0:v:0', '-map', '1:a:0', '-map_metadata', '-1', '-map_chapters', '-1', '-t', String(totalDurSec), '-c', 'copy',
      '-movflags', '+faststart', filmPath(showId, hash)]);

    const fmt = JSON.parse((await exec('ffprobe', ['-v','error','-protocol_whitelist','file,pipe','-show_entries','format=duration,size','-of','json', filmPath(showId, hash)], {timeout:60000,killSignal:'SIGKILL'})).stdout).format;
    const analysis = {
      pipelineVersion: PIPELINE_VERSION, syncMode, syncWarnings, timeline,
      // Clips (placed angles) vs cuts (chosen shots) are different things.
      placedClipCount: placedClips.length, shotCount: chosen.length,
      sumPlacedClipDurSec: round(sumPlacedDurSec, 1), spanToSumRatio,
      // Coverage-aware: film = union of placed coverage, NOT the span all
      // angles share and NOT the sum of clip durations.
      unionCoverageSec: coveredSec,
      allAnglesOverlapSec: (() => { const u = cands.filter((c) => c.usable);
        return u.length ? round(Math.max(0, Math.min(...u.map((c) => c.adjEndMs)) - Math.max(...u.map((c) => c.adjStartMs))) / 1000, 1) : 0; })(),
      masterTimelineStartMs: minStartMs, coveredDurationSec: coveredSec, masterSpanSec: spanSec,
      gapCount: gaps.length, totalGapSec: round(gaps.reduce((s, g) => s + (g.endMs - g.startMs) / 1000, 0)),
      gaps: gaps.map((g) => ({ startMs: g.startMs, endMs: g.endMs, durationSec: round((g.endMs - g.startMs) / 1000) })),
      audioCrossfadeSec: useXfade ? XFADE_SEC : 0, audioProcessing, audioSwitches, audioSpanCount: audioSpans.length, masterAudioClipId: primary?.clipId ?? null,
      maxSimultaneousAngles: Math.max(0, ...chosen.map((sh) => cands.filter((c)=>c.usable && sh.timelineStartMs>=c.adjStartMs && sh.timelineStartMs<c.adjEndMs).length)),
      multiAngleCoverageSec: round(chosen.filter((sh)=>cands.filter((c)=>c.usable && sh.timelineStartMs>=c.adjStartMs && sh.timelineStartMs<c.adjEndMs).length>1).reduce((a,sh)=>a+sh.durationSec,0)),
      clips: cands.map((c) => ({
        clipId: c.clipId, usable: c.usable, rejectedReason: c.rejectedReason,
        probe: c.probe, score: c.clipScore, appScore: c.appScore, scoreBreakdown: c.breakdown,
        sourceStartSec: c.startSec, sourceEndSec: c.endSec,
        nominalTimelineStartMs: c.nominalStartMs, adjustedTimelineStartMs: c.adjStartMs,
        syncOffsetMs: c.syncOffsetMs, syncConfidence: c.syncConfidence, syncMethod: c.syncMethod, syncSecondPeak: c.syncSecondPeak ?? null, syncOverlapSec: c.syncOverlapSec ?? null, syncVotes: c.syncVotes ?? 0, syncResidualMs: c.syncResidualMs ?? null,
        windows: c.windows.length > 1800
          ? c.windows.filter((_, i) => i % Math.ceil(c.windows.length / 1800) === 0) : c.windows,
      })),
    };
    return {
      stage: 'ready', showId, artist: plan.artist, cut: plan.cut ?? 'directors',
      pipelineVersion: PIPELINE_VERSION,
      fanAngles: new Set(chosen.map((s) => s.clipId)).size,
      clipIds: [...new Set(plan.segments.map((s) => s.clipId))],
      filmUrl: `${base}/films/${safe(showId)}/${safe(hash)}.mp4`, filmFile: `directors-cut-${safe(hash)}`, jobHash: hash, status: 'ready', clipCount: new Set(plan.segments.map((x) => x.clipId)).size,
      durationSec: round(Number(fmt.duration)), sizeBytes: Number(fmt.size),
      coveredDurationSec: coveredSec, masterSpanSec: spanSec,
      width: FILM_W, height: FILM_H, fps: 30,
      chosenSegments: chosen.map(({ cand, ...rest }) => rest),
      analysis, renderedAt: new Date().toISOString(),
    };
  } finally {
    for (const f of scratch) { try { rmSync(f, { force: true }); } catch { /* scratch */ } }
  }
}

/** Idempotency: version + full plan incl. timeline metadata + clip sizes. */
function planHash(showId, plan) {
  const segments = [...plan.segments].sort((a,b)=>String(a.clipId).localeCompare(String(b.clipId))).map((s) => {
    let size = 0; try { size = statSync(clipPath(showId, s.clipId)).size; } catch { /* missing: render will fail */ }
    return {
      clipId: s.clipId, startSec: s.startSec ?? null, endSec: s.endSec ?? null,
      score: s.score ?? null, timelineStartMs: s.timelineStartMs ?? null,
      capturedAtMs: s.capturedAtMs ?? null, durationSec: s.durationSec ?? null, clipBytes: size,
    };
  });
  return createHash('sha256').update(JSON.stringify({
    v: PIPELINE_VERSION, artist: plan.artist ?? null, cut: plan.cut ?? 'directors', syncMode: plan.syncMode ?? null,
    w: FILM_W, h: FILM_H, crf: FILM_CRF, segments,
  })).digest('hex').slice(0, 24);
}

const activeRenders = new Map(); // showId -> hash, this process only
const activeUploads = new Map(); // `${showId}/${clipId}` -> {showId, clipId, bytes, totalBytes, startedAt}
function uploadInfo(showId) {
  // Dec 14 Mario 0/6: film status reported clipCount 0 / status none
  // for the entire (long) upload because meta only exists after
  // finalize — nobody could tell uploading from stuck. Always report
  // stored clips + live in-flight upload bytes, meta or not.
  let storedClipCount = 0, storedBytes = 0;
  try {
    for (const f of readdirSync(join(DATA, safe(showId)))) {
      if (!f.endsWith('.mp4') || f.startsWith('directors-cut') || f.startsWith('vpart') || f === 'video-only.mp4') continue;
      storedClipCount += 1;
      try { storedBytes += statSync(join(DATA, safe(showId), f)).size; } catch { /* racing rename */ }
    }
  } catch { /* show dir not created yet */ }
  const uploads = [...activeUploads.values()].filter((u) => u.showId === showId)
    .map((u) => ({ clipId: u.clipId, bytes: u.bytes, totalBytes: u.totalBytes, startedAt: u.startedAt }));
  return { storedClipCount, storedBytes, activeUploads: uploads,
    uploadingBytes: uploads.reduce((s, u) => s + u.bytes, 0) };
}


/** Backend-first (Diego Dec 14): rendering is triggered by upload-complete/
 *  finalize in the background, NEVER by opening My Shows. Tap = GET
 *  /shows/:id/film and play filmUrl. Idempotent on jobHash (show + sorted
 *  segments incl. clip bytes + render version): same clip set returns the
 *  stored film, no re-render, no re-upload. */
function filmStatus(showId, base) {
  const up = uploadInfo(showId);
  const m = loadMeta(showId);
  if (!m) return { status: 'none', showId, filmUrl: null, jobHash: null, clipCount: 0, durationSec: null, ...up };
  const file = filmFileOf(showId, m);
  const clipCount = m.clipCount ?? m.clipIds?.length ?? m.fanAngles ?? 0;
  if (m.stage === 'ready' && existsSync(file)) return {
    status: 'ready', showId, filmUrl: `${base}/films/${safe(showId)}/${safe(m.hash)}.mp4`,
    jobHash: m.hash ?? null, clipCount, clipIds: m.clipIds ?? [], durationSec: m.durationSec ?? null,
    sizeBytes: m.sizeBytes ?? null, renderedAt: m.renderedAt ?? null, pipelineVersion: m.pipelineVersion ?? PIPELINE_VERSION, ...up };
  if (m.stage === 'ready') return { status: 'failed', showId, filmUrl: null, jobHash: m.hash ?? null, clipCount,
    clipIds: m.clipIds ?? [], durationSec: null, error: 'stored film missing after server restart (ephemeral disk); retry re-renders from uploaded clips if present', ...up };
  if (m.stage === 'splicing') {
    if (activeRenders.has(showId)) return { status: 'running', showId, filmUrl: null, jobHash: m.hash ?? null, clipCount, clipIds: m.clipIds ?? [], durationSec: null, ...up };
    return { status: 'failed', showId, filmUrl: null, jobHash: m.hash ?? null, clipCount, clipIds: m.clipIds ?? [], durationSec: null,
      error: 'render interrupted by server restart; retry resumes', ...up };
  }
  if (m.stage === 'failed') return { status: 'failed', showId, filmUrl: null, jobHash: m.hash ?? null, clipCount, clipIds: m.clipIds ?? [], durationSec: null, error: m.error ?? 'render failed', ...up };
  return { status: 'pending', showId, filmUrl: null, jobHash: m.hash ?? null, clipCount, clipIds: m.clipIds ?? [], durationSec: null, ...up };
}
function startRender(showId, plan, base, res, { retryOnly = false } = {}) {
  const hash = planHash(showId, plan);
  const existing = loadMeta(showId);
  const clipIds = [...new Set(plan.segments.map((x) => x.clipId))];
  if (existing?.stage === 'ready' && existing.hash === hash && existsSync(filmFileOf(showId, existing)))
    return json(res, 200, filmStatus(showId, base)); // same clip set: stored film, NO re-render
  if (activeRenders.has(showId)) return json(res, 202, filmStatus(showId, base));
  if (retryOnly && existing?.stage === 'ready' && existing.hash === hash)
    return json(res, 200, filmStatus(showId, base));
  const job = { stage: 'splicing', status: 'running', showId, hash, jobHash: hash, pipelineVersion: PIPELINE_VERSION,
    fanAngles: clipIds.length, clipCount: clipIds.length, clipIds, plan, startedAt: new Date().toISOString() };
  saveMeta(showId, job); activeRenders.set(showId, hash); json(res, 202, filmStatus(showId, base));
  render(showId, plan, base, hash)
    .then((done) => saveMeta(showId, { ...done, hash, jobHash: hash, plan }))
    .catch((e) => saveMeta(showId, { stage: 'failed', status: 'failed', showId, hash, jobHash: hash, pipelineVersion: PIPELINE_VERSION, clipCount: clipIds.length, clipIds, plan, error: String(e.message ?? e) }))
    .finally(() => activeRenders.delete(showId));
}

/* ---- Streaming segments (Diego Dec 16): render while recording ---- */
const fakeRes = () => ({ headersSent: false, writeHead() { return this; }, end() {} });
function linkClip(showId, unitShowId, clipId) {
  const src = clipPath(showId, clipId), dst = clipPath(unitShowId, clipId);
  mkdirSync(join(DATA, safe(unitShowId)), { recursive: true });
  if (existsSync(src) && !existsSync(dst)) {
    try { linkSync(src, dst); } catch { writeFileSync(dst, readFileSync(src)); }
  }
}
/** Render units: catalog songs when a setlist/log exists, else fixed
 * 5-min windows from the first segment — either way rendering starts
 * during the show, never waits for stop. */
function streamUnits(showId, doc) {
  const songs = songCatalog.load(showId).songs;
  if (songs.length) return songs.map((song) => ({ kind: 'song', index: song.index,
    title: song.title, startMs: song.startMs, endMs: song.endMs, unitShowId: songShowId(showId, song.index) }));
  if (!doc.segments.length) return [];
  const t0 = Math.min(...doc.segments.map((x) => x.capturedStartMs));
  const t1 = Math.max(...doc.segments.map((x) => x.capturedStartMs + x.durationSec * 1000));
  const units = [];
  for (let start = t0, i = 0; start < t1; start += STREAM_WINDOW_MS, i++)
    units.push({ kind: 'window', index: i, title: `Window ${i + 1}`, startMs: start,
      endMs: start + STREAM_WINDOW_MS, unitShowId: `${safe(showId)}--win${i + 1}` });
  return units;
}
function streamStatus(showId, base) {
  const doc = segmentStore.load(showId);
  const timeline = assembleTimeline(doc.segments);
  const showEnded = Boolean(doc.showEndedAt);
  return { showId, showEnded, showEndedAt: doc.showEndedAt,
    segmentCount: doc.segments.length,
    sessions: timeline.sessions.map(({ segments, ...rest }) => rest),
    conflicts: timeline.conflicts,
    units: streamUnits(showId, doc).map((u) => {
      const st = filmStatus(u.unitShowId, base);
      return { ...u, completeness: songCompleteness(u, doc.segments, { showEnded }),
        render: doc.songRenders[`${u.kind}:${u.index}`] ?? null,
        status: st.status, filmUrl: st.status === 'ready' ? st.filmUrl : null,
        durationSec: st.durationSec ?? null };
    }),
    fullFilm: filmStatus(showId, base) };
}
/** Final stitch = assembly of pre-rendered units (stream-copy concat,
 * same encode params), not a fresh full-show render. Falls back to a
 * normal full render only if some unit never rendered. */
async function stitchStreamFilm(showId, base) {
  const doc = segmentStore.load(showId);
  if (!doc.showEndedAt || !doc.segments.length) return false;
  const units = streamUnits(showId, doc);
  const ready = units.map((u) => ({ u, meta: loadMeta(u.unitShowId) }))
    .filter(({ u, meta }) => meta?.stage === 'ready' && existsSync(filmFileOf(u.unitShowId, meta)));
  if (!units.length || ready.length < units.length) return false;
  const fullPlan = { showId, segments: segmentsToPlanSegments(doc.segments) };
  for (const u of units) { // stale partial unit render must re-render with full angle set first
    const split = splitPlanBySongs(fullPlan, [u])[0];
    const want = [...new Set((split?.plan.segments ?? []).map((x) => x.clipId))].sort();
    const have = doc.songRenders[`${u.kind}:${u.index}`]?.segmentIds ?? [];
    if (JSON.stringify(want) !== JSON.stringify(have)) { triggerStreamRenders(showId, base); return false; }
  }
  const plan = { showId, artist: null, cut: 'directors', segments: segmentsToPlanSegments(doc.segments) };
  const hash = createHash('sha256').update(JSON.stringify(
    ready.map(({ meta }) => meta.hash))).digest('hex').slice(0, 24);
  const existing = loadMeta(showId);
  if (existing?.stage === 'ready' && existing.hash === hash && existsSync(filmFileOf(showId, existing))) return true;
  const dir = join(DATA, safe(showId)); mkdirSync(dir, { recursive: true });
  const list = join(dir, 'stitch-list.txt');
  writeFileSync(list, ready.map(({ u, meta }) => `file '${filmFileOf(u.unitShowId, meta)}'`).join('\n'));
  await ffmpeg(['-y', '-v', 'error', '-f', 'concat', '-safe', '0', '-i', list,
    '-map', '0:v:0', '-map', '0:a:0', '-c', 'copy', '-movflags', '+faststart', filmPath(showId, hash)]);
  rmSync(list, { force: true });
  const fmt = JSON.parse((await exec('ffprobe', ['-v','error','-protocol_whitelist','file,pipe',
    '-show_entries','format=duration,size','-of','json', filmPath(showId, hash)],
    { timeout: 60000, killSignal: 'SIGKILL' })).stdout).format;
  saveMeta(showId, { stage: 'ready', status: 'ready', showId, hash, jobHash: hash,
    filmFile: `directors-cut-${hash}`, pipelineVersion: PIPELINE_VERSION, plan,
    clipIds: [...new Set(plan.segments.map((x) => x.clipId))],
    clipCount: new Set(plan.segments.map((x) => x.clipId)).size,
    durationSec: round(Number(fmt.duration)), sizeBytes: Number(fmt.size),
    stitchedFromUnits: ready.map(({ u }) => u.unitShowId), renderedAt: new Date().toISOString() });
  log('info','stream_stitched',{showId,units:ready.length,durationSec:round(Number(fmt.duration))});
  return true;
}
const stitchWatchers = new Set();
function watchStitch(showId, base) {
  if (stitchWatchers.has(showId)) return;
  stitchWatchers.add(showId);
  let tries = 0;
  const timer = setInterval(async () => {
    tries++;
    try { if (await stitchStreamFilm(showId, base)) { clearInterval(timer); stitchWatchers.delete(showId); return; } }
    catch (e) { log('warn','stitch_failed',{showId,error:String(e.message??e)}); }
    if (tries > 360) { clearInterval(timer); stitchWatchers.delete(showId); } // ~30 min
  }, 5000);
  timer.unref?.();
}
/** Incremental trigger on every segment arrival: render each unit whose
 * range just became complete; throttle late-angle re-renders until
 * show end (final stitch then uses the complete angle set). */
function triggerStreamRenders(showId, base) {
  try {
    const doc = segmentStore.load(showId);
    if (!doc.segments.length) return;
    const showEnded = Boolean(doc.showEndedAt);
    const plan = { showId, artist: null, cut: 'directors', segments: segmentsToPlanSegments(doc.segments) };
    for (const unit of streamUnits(showId, doc)) {
      const comp = songCompleteness(unit, doc.segments, { showEnded });
      if (!comp.complete) continue;
      const split = splitPlanBySongs(plan, [unit])[0];
      if (!split?.plan.segments.length) continue;
      const unitPlan = { ...split.plan, showId: unit.unitShowId };
      const segIds = [...new Set(unitPlan.segments.map((x) => x.clipId))].sort();
      const key = `${unit.kind}:${unit.index}`;
      const prev = doc.songRenders[key];
      if (prev && JSON.stringify(prev.segmentIds) === JSON.stringify(segIds)) continue;
      if (prev && !showEnded && Date.now() - Date.parse(prev.startedAt ?? 0) < STREAM_RERENDER_MS) continue;
      if (activeRenders.has(unit.unitShowId)) { // newer angle set arrived mid-render: re-trigger after, never swallow
        const t = setTimeout(() => triggerStreamRenders(showId, base), 3000); t.unref?.(); continue; }
      for (const segm of unitPlan.segments) linkClip(showId, unit.unitShowId, segm.clipId);
      segmentStore.markSongRender(showId, key, { segmentIds: segIds, startedAt: new Date().toISOString(),
        completeness: comp, unitShowId: unit.unitShowId });
      startRender(unit.unitShowId, unitPlan, base, fakeRes());
      log('info','stream_unit_render',{showId,unit:unit.unitShowId,segments:segIds.length,showEnded});
    }
    if (showEnded) watchStitch(showId, base);
  } catch (e) { log('warn','stream_trigger_failed',{showId,error:String(e.message??e)}); }
}
async function registerStreamSegment(showId, input, { deviceKey = null, bytes = null, base }) {
  const seg = normalizeSegment(input);
  const file = clipPath(showId, seg.clipId);
  if (!existsSync(file)) throw Object.assign(new Error('segment clip not uploaded'), { code: 409 });
  // Probe is truth for duration (client clock/estimate can drift).
  const probed = await probe(file).catch(() => null);
  if (probed?.durationSec > 0) seg.durationSec = probed.durationSec;
  const out = segmentStore.register(showId, seg, { deviceKey, bytes: bytes ?? statSync(file).size });
  if (!out.duplicate) triggerStreamRenders(showId, base);
  return out;
}

const MAX_JSON_BYTES = 256 * 1024;
const readJsonBody = (req, cb) => { let body='', over=false;
  req.on('data',(c)=>{ body+=c; if(body.length>MAX_JSON_BYTES && !over){ over=true; cb(null, new Error('body too large')); req.destroy(); }});
  req.on('end',()=>{ if(!over) cb(body); }); };
const clientIp = (req) => String(req.headers['x-forwarded-for'] ?? req.socket?.remoteAddress ?? '').split(',')[0].trim();
const bearer = (req) => { const h = String(req.headers.authorization ?? ''); return h.startsWith('Bearer ') ? h.slice(7).trim() : null; };
const isAdmin = (req) => Boolean(ADMIN_TOKEN) && safeEqual(bearer(req) ?? '', ADMIN_TOKEN);
const ROLES = { viewer:1, attendee:2, organizer:3 };
/** Returns true if allowed. Optional mode: no token = allowed (Mario),
 * present-but-invalid/wrong-show token = rejected. Enforce: token required
 * except demo-* shows. Admin always allowed. */
function authorize(req, res, showId, minRole='viewer') {
  if (isAdmin(req)) return true;
  const token = bearer(req);
  if (!token) {
    if (AUTH_MODE === 'enforce' && !String(showId).startsWith('demo-')) { json(res,401,{error:'unauthorized'},req); return false; }
    return true;
  }
  const auth = authStore.authenticate(token);
  if (!auth || (auth.showId !== showId && auth.showId !== parentShowId(showId)) || (ROLES[auth.role]??0) < (ROLES[minRole]??1)) { json(res,401,{error:'unauthorized'},req); return false; }
  req.auth = auth; return true;
}
function rate(req, res, kind, limit, windowMs, extra='') {
  const r = limiter.check(`${kind}:${logHash(clientIp(req))}:${extra}`, limit, windowMs);
  if (!r.ok) { res.setHeader('Retry-After', String(r.retryAfterSec)); json(res,429,{error:'rate_limited',retryAfterSec:r.retryAfterSec},req); return false; }
  return true;
}
const isMp4Family = (file) => { try { const b = readFileSync(file).subarray(4,12).toString('latin1');
  return b.startsWith('ftyp') && /(isom|iso2|mp41|mp42|avc1|dash|M4V |M4A |qt  |3gp)/.test(b.slice(4)); } catch { return false; } };

export function createFilmServer() {
  const server = createServer((req, res) => {
    const started = Date.now(); const requestId = randomBytes(8).toString('hex');
    res.req = req; res.setHeader('X-Request-Id', requestId);
    res.on('finish', () => log('info','http',{requestId,method:req.method,path:new URL(req.url,'http://x').pathname,
      status:res.statusCode,ms:Date.now()-started,ip:logHash(clientIp(req),process.env.LOG_SALT??'')}));
    const url = new URL(req.url, 'http://x');
    const base = `${req.headers['x-forwarded-proto'] ?? 'http'}://${req.headers.host}`;
    const seg = url.pathname.split('/').filter(Boolean).map((x)=>{try{return decodeURIComponent(x);}catch{return x;}});
    if (req.method === 'OPTIONS') { res.writeHead(204, { ...securityHeaders(req), 'Access-Control-Allow-Methods': 'GET,PUT,POST', 'Access-Control-Allow-Headers': 'Content-Type,Range,Authorization' }).end(); return; }
    if (!rate(req,res,'api',RATE.api,60e3)) return;
    /* ---- Waitlist: fan/artist signup -> record + welcome email ---- */
    if (req.method === 'POST' && url.pathname === '/v1/waitlist') {
      if (!rate(req,res,'waitlist',20,3600e3)) return;
      return readJsonBody(req, async (body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        let b; try { b=JSON.parse(body||'{}'); } catch { return json(res,422,{error:'invalid json'},req); }
        if (b.website) return json(res,201,{ok:true,recorded:false,emailSent:false},req); // honeypot
        const out = await handleSignup(waitlistStore, b);
        log('info','waitlist_signup',{kind:b.kind==='artist'?'artist':'fan',emailSent:out.body.emailSent===true});
        return json(res,out.status,out.body,req); });
    }
    if (req.method === 'GET' && url.pathname === '/v1/admin/waitlist') {
      if (!isAdmin(req)) return json(res,401,{error:'unauthorized'},req);
      return json(res,200,{signups:waitlistStore.list()},req);
    }
    /* ---- Phase A auth: one-time codes + opaque sessions ---- */
    if (req.method === 'POST' && url.pathname === '/v1/admin/code-batches') {
      if (!isAdmin(req)) return json(res,401,{error:'unauthorized'},req);
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}'); if(!safe(b.showId)) return json(res,422,{error:'showId required'},req);
          const codes=authStore.createCodeBatch({showId:b.showId,count:b.count,role:['viewer','attendee','organizer'].includes(b.role)?b.role:'viewer',expiresAt:b.expiresAt??null,batchLabel:b.batchLabel??null});
          log('info','code_batch_created',{showId:b.showId,count:codes.length});
          return json(res,201,{showId:b.showId,count:codes.length,codes,note:'plaintext shown once; store securely'},req);
        } catch { return json(res,422,{error:'invalid json'},req); } });
    }
    if (req.method === 'POST' && url.pathname === '/v1/admin/tokens') {
      if (!isAdmin(req)) return json(res,401,{error:'unauthorized'},req);
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}'); if(!safe(b.showId)) return json(res,422,{error:'showId required'},req);
          const out=authStore.issueDirectToken({showId:b.showId,role:['viewer','attendee','organizer'].includes(b.role)?b.role:'attendee',deviceId:b.deviceId??null});
          return json(res,201,{sessionToken:out.sessionToken,expiresAt:out.expiresAt,entitlementId:out.entitlement.id,showId:b.showId,role:out.entitlement.role},req);
        } catch { return json(res,422,{error:'invalid json'},req); } });
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='admin' && seg[2]==='entitlements' && seg[4]==='revoke') {
      if (!isAdmin(req)) return json(res,401,{error:'unauthorized'},req);
      return json(res, authStore.revokeEntitlement(seg[3])?200:404, {ok:true}, req);
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='admin' && seg[2]==='shows' && seg[4]==='revoke-all') {
      if (!isAdmin(req)) return json(res,401,{error:'unauthorized'},req);
      return json(res,200,{ok:true,epoch:authStore.bumpShowEpoch(seg[3])},req);
    }
    if (req.method === 'POST' && url.pathname === '/v1/entitlements/redeem') {
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        let b; try { b=JSON.parse(body||'{}'); } catch { return json(res,422,{error:'invalid_or_used'},req); }
        const out=authStore.redeem(b.code, b.deviceId??null);
        if (!out) { // failure-only limiting: venue NAT successes unaffected
          if (!rate(req,res,'redeem-fail',RATE.redeemFail,15*60e3)) return;
          log('warn','redeem_failed',{ip:logHash(clientIp(req),process.env.LOG_SALT??'')});
          return json(res,422,{error:'invalid_or_used'},req); }
        log('info','redeem_ok',{showId:out.entitlement.showId,role:out.entitlement.role});
        return json(res,201,{sessionToken:out.sessionToken,expiresAt:out.expiresAt,entitlementId:out.entitlement.id,showId:out.entitlement.showId,role:out.entitlement.role},req); });
    }
    if (req.method === 'GET' && url.pathname === '/v1/me') {
      const auth=authStore.authenticate(bearer(req)??'');
      return auth ? json(res,200,auth,req) : json(res,401,{error:'unauthorized'},req);
    }
    if (req.method === 'POST' && url.pathname === '/v1/admin/group-passes') {
      if (!isAdmin(req)) return json(res,401,{error:'unauthorized'},req);
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}'); if(!safe(b.showId)) return json(res,422,{error:'showId required'},req);
          const out=authStore.createGroupPass({showId:b.showId,seats:b.seats,role:['viewer','attendee'].includes(b.role)?b.role:'viewer',ownerDeviceId:b.deviceId??null});
          return json(res,201,{groupPass:out.groupPass,inviteToken:out.inviteToken,sessionToken:out.sessionToken,expiresAt:out.expiresAt,entitlementId:out.entitlement.id},req);
        } catch { return json(res,422,{error:'invalid json'},req); } });
    }
    if (req.method === 'POST' && url.pathname === '/v1/group-invites/claim') {
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        let b; try { b=JSON.parse(body||'{}'); } catch { return json(res,422,{error:'invalid_or_used'},req); }
        const out=authStore.claimGroupSeat(b.inviteToken, b.deviceId??null);
        if (!out) { if (!rate(req,res,'redeem-fail',RATE.redeemFail,15*60e3)) return;
          return json(res,422,{error:'invalid_or_used'},req); }
        if (out.error) return json(res,409,{error:out.error},req);
        return json(res,201,{sessionToken:out.sessionToken,expiresAt:out.expiresAt,entitlementId:out.entitlement.id,showId:out.entitlement.showId,role:out.entitlement.role,groupPass:out.groupPass,seatId:out.seatId},req); });
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='group-passes' && seg[3]==='rotate-invite') {
      const auth=authStore.authenticate(bearer(req)??''); if(!auth) return json(res,401,{error:'unauthorized'},req);
      const out=authStore.rotateGroupInvite(seg[2], auth.entitlementId);
      return out ? json(res,200,out,req) : json(res,404,{error:'not_found'},req);
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='group-passes' && seg[3]==='seats' && seg[5]==='release') {
      const auth=authStore.authenticate(bearer(req)??''); if(!auth) return json(res,401,{error:'unauthorized'},req);
      const out=authStore.releaseGroupSeat(seg[2], seg[4], auth.entitlementId);
      return out ? json(res,200,out,req) : json(res,404,{error:'not_found'},req);
    }
    /* ---- Join spine (Claude P0 Dec 16): QR code -> consent -> token -> resumable upload ---- */
    if (req.method === 'POST' && url.pathname === '/v1/admin/shows') {
      if (!isAdmin(req)) return json(res,401,{error:'unauthorized'},req);
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}'); const show=showStore.createShow(b);
          log('info','show_created',{showId:show.showId});
          return json(res,201,{show:showStore.publicShow(show),joinCode:show.joinCode,joinPath:show.joinPath},req);
        } catch(e) { return json(res,422,{error:String(e.message??e)},req); } });
    }
    if (req.method === 'GET' && seg[0] === 'j' && seg.length === 2) {
      const show = showStore.showByCode(seg[1]);
      if (!show) return json(res,404,{error:'show_not_found'},req);
      const html = joinPageHtml(showStore.publicShow(show), seg[1]);
      res.writeHead(200,{...securityHeaders(req),'Content-Type':'text/html; charset=utf-8',
        'Content-Security-Policy':"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'none'"}).end(html);
      return;
    }
    if (req.method === 'GET' && seg[0] === 'v1' && seg[1] === 'join' && seg.length === 3) {
      const show = showStore.showByCode(seg[2]);
      return show ? json(res,200,{show:showStore.publicShow(show)},req) : json(res,404,{error:'show_not_found'},req);
    }
    if (req.method === 'POST' && url.pathname === '/v1/join') {
      if (!rate(req,res,'join',RATE.redeemFail*4,15*60e3)) return;
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        let b; try { b=JSON.parse(body||'{}'); } catch { return json(res,422,{error:'invalid'},req); }
        const show = showStore.showByCode(b.code);
        if (!show) return json(res,404,{error:'show_not_found'},req);
        if (b.consent !== true || b.age18 !== true || b.consentVersion !== CONSENT_VERSION)
          return json(res,422,{error:'consent_required',consentVersion:CONSENT_VERSION},req);
        const out = authStore.issueDirectToken({showId:show.showId,role:'attendee',
          deviceId:b.deviceId??null,ttlMs:showStore.tokenTtlMs(show)});
        log('info','join_ok',{showId:show.showId});
        return json(res,201,{sessionToken:out.sessionToken,expiresAt:out.expiresAt,
          show:showStore.publicShow(show),role:'attendee',contributorFilmFree:true},req); });
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='uploads' && seg.length===4) {
      if (!authorize(req,res,seg[2],'attendee')) return;
      if (!rate(req,res,'upload-init',RATE.upload,3600e3,seg[2])) return;
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}');
          if (Number(b.totalBytes) > MAX_CLIP_BYTES) return json(res,413,{error:'clip too large'},req);
          const deviceKey = deviceKeyOf(b.deviceId, req.auth?.entitlementId);
          // Resume: same clip already complete or partially uploaded returns existing state.
          const existing = Object.values(showStore.db.uploads).find((u)=>u.showId===seg[2]&&u.clipId===safe(b.clipId)&&u.deviceKey===deviceKey&&u.status!=='failed');
          if (existing) return json(res,200,{uploadId:existing.uploadId,received:existing.received,totalBytes:existing.totalBytes,status:existing.status},req);
          const segment = b.segment ? normalizeSegment({ ...b.segment, clipId: b.clipId,
            capturedStartMs: b.segment.capturedStartMs ?? b.capturedAtMs, role: b.segment.role ?? b.role }) : null;
          const u = showStore.createUpload({showId:seg[2],clipId:b.clipId,totalBytes:b.totalBytes,
            capturedAtMs:b.capturedAtMs,role:b.role,deviceKey,entitlementId:req.auth?.entitlementId??null,segment});
          return json(res,201,{uploadId:u.uploadId,received:0,totalBytes:u.totalBytes,chunkBytes:4*1024*1024},req);
        } catch(e) { return json(res,e.code??422,{error:String(e.message??e)},req); } });
    }
    if (seg[0]==='v1' && seg[1]==='uploads' && seg.length>=3) {
      const u = showStore.upload(seg[2]);
      if (!u) return json(res,404,{error:'upload_not_found'},req);
      if (!authorize(req,res,u.showId,'attendee')) return;
      const partPath = join(DATA, safe(u.showId), `${safe(u.clipId)}.upload.part`);
      if (req.method === 'GET' && seg.length === 3)
        return json(res,200,{uploadId:u.uploadId,received:u.received,totalBytes:u.totalBytes,status:u.status},req);
      if (req.method === 'PUT' && seg[3] === 'chunks' && seg.length === 5) {
        if (u.status === 'complete') return json(res,200,{received:u.received,status:'complete'},req);
        const offset = Number(seg[4]);
        if (!Number.isInteger(offset) || offset !== u.received)
          return json(res,409,{error:'offset_mismatch',received:u.received},req);
        if (Number(req.headers['content-length']) > LIMITS.maxChunkBytes) return json(res,413,{error:'chunk too large'},req);
        mkdirSync(join(DATA, safe(u.showId)), { recursive: true });
        let bytes = 0, settled = false;
        const out = createWriteStream(partPath, { flags: offset === 0 ? 'w' : 'a' });
        const fail = (code,error) => { if (settled) return; settled = true;
          try { out.destroy(); } catch {}
          if (!res.destroyed && !res.writableEnded) json(res,code,{error,received:u.received},req); };
        req.on('data',(c)=>{ bytes += c.length;
          if (bytes > LIMITS.maxChunkBytes || offset + bytes > u.totalBytes) { fail(413,'chunk exceeds total'); req.destroy(); } });
        req.on('aborted',()=>fail(499,'aborted')); req.on('error',(e)=>fail(500,String(e)));
        out.on('error',(e)=>fail(500,String(e)));
        out.on('finish',()=>{ if (settled) return; settled = true;
          showStore.setReceived(u.uploadId, offset + bytes);
          json(res,200,{uploadId:u.uploadId,received:offset+bytes,totalBytes:u.totalBytes},req); });
        req.pipe(out); return;
      }
      if (req.method === 'POST' && seg[3] === 'complete' && seg.length === 4) {
        if (u.status === 'complete') return json(res,200,{ok:true,clipId:u.clipId,bytes:u.received},req);
        if (u.received !== u.totalBytes || !existsSync(partPath) || statSync(partPath).size !== u.totalBytes)
          return json(res,409,{error:'incomplete',received:u.received,totalBytes:u.totalBytes},req);
        if (!isMp4Family(partPath)) { showStore.setReceived(u.uploadId,u.received,'failed');
          return json(res,415,{error:'unsupported media container'},req); }
        renameSync(partPath, clipPath(u.showId,u.clipId));
        showStore.completeUpload(u.uploadId, u.totalBytes);
        // Streaming segment: register + render completed song ranges NOW,
        // while the show is still recording (Diego Dec 16).
        if (u.segment) { // await: segment must be visible when client sees complete
          registerStreamSegment(u.showId, u.segment, { deviceKey: u.deviceKey, bytes: u.totalBytes, base })
            .catch((e) => log('warn','segment_register_failed',{showId:u.showId,error:String(e.message??e)}))
            .finally(() => { log('info','chunk_upload_complete',{showId:u.showId,clipId:u.clipId,bytes:u.totalBytes,role:u.role});
              json(res,200,{ok:true,clipId:u.clipId,bytes:u.totalBytes,segment:true},req); });
          return;
        }
        // Sync-on-arrival: backend renders per-song as clips land, so
        // rendering proceeds even if the phone later dies/locks.
        try { const cat=songCatalog.load(u.showId); const plan=loadMeta(u.showId)?.plan;
          if (cat.songs.length && plan?.segments?.length) {
            for (const song of splitPlanBySongs(plan, cat.songs)) {
              mkdirSync(join(DATA,safe(song.showId)),{recursive:true});
              for (const segm of song.plan.segments) { const src=clipPath(u.showId,segm.clipId), dst=clipPath(song.showId,segm.clipId);
                if (existsSync(src) && !existsSync(dst)) writeFileSync(dst, readFileSync(src)); }
              const fakeRes={headersSent:false,writeHead(){return this},end(){}};
              startRender(song.showId, song.plan, base, fakeRes); } }
        } catch (e) { log('warn','sync_on_arrival_failed',{showId:u.showId,error:String(e.message??e)}); }
        log('info','chunk_upload_complete',{showId:u.showId,clipId:u.clipId,bytes:u.totalBytes,role:u.role});
        return json(res,200,{ok:true,clipId:u.clipId,bytes:u.totalBytes},req);
      }
    }
    if (req.method === 'GET' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='clips' && seg.length===4) {
      if (!authorize(req,res,seg[2],'organizer')) return;
      return json(res,200,{showId:seg[2],clips:showStore.clipsForShow(seg[2])},req);
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='songs' && seg.length===4) {
      if (!authorize(req,res,seg[2],'organizer')) return;
      if (!rate(req,res,'render',RATE.render,3600e3,seg[2])) return;
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}');
          const plan = Array.isArray(b.segments) && b.segments.length ? {...b,showId:seg[2]} : loadMeta(seg[2])?.plan;
          if (!plan?.segments?.length) return json(res,422,{error:'segments required (or finalize first)'},req);
          const catalogSongs = normalizeSongs(b.songs, { source: b.source ?? 'setlist' });
          if (catalogSongs.length) songCatalog.save(seg[2], catalogSongs);
          const songs = splitPlanBySongs(plan, catalogSongs.length ? catalogSongs : b.songs);
          if (!songs.length) return json(res,422,{error:'no song windows with coverage'},req);
          // Copy clip files into each song sub-show so render isolation holds.
          for (const s of songs) { mkdirSync(join(DATA,safe(s.showId)),{recursive:true});
            for (const segm of s.plan.segments) { const src=clipPath(seg[2],segm.clipId), dst=clipPath(s.showId,segm.clipId);
              if (existsSync(src) && !existsSync(dst)) writeFileSync(dst, readFileSync(src)); } }
          const started = songs.map((s)=>{ let code=202;
            const fakeRes={headersSent:false,writeHead(c){code=c;return this},end(){}};
            startRender(s.showId, s.plan, base, fakeRes);
            return {title:s.title,showId:s.showId,segments:s.plan.segments.length,status:code}; });
          return json(res,202,{songs:started},req);
        } catch(e) { return json(res,422,{error:String(e.message??e)},req); } });
    }

    /* ---- Streaming segments (Diego Dec 16): render while recording ---- */
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='segments' && seg.length===4) {
      if (!authorize(req,res,seg[2],'attendee')) return;
      if (!rate(req,res,'segment',RATE.upload*20,3600e3,seg[2])) return;
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        (async () => { try { const b=JSON.parse(body||'{}');
          const segIn = normalizeSegment(b);
          if (!b.clipId) segIn.clipId = segmentClipId(segIn.sessionId, segIn.seq);
          const out = await registerStreamSegment(seg[2], segIn,
            { deviceKey: deviceKeyOf(b.deviceId, req.auth?.entitlementId), base });
          return json(res, out.duplicate ? 200 : 201,
            { ok: true, duplicate: out.duplicate, conflict: out.conflict, segment: out.segment,
              stream: streamStatus(seg[2], base) }, req);
        } catch(e) { return json(res,e.code??422,{error:String(e.message??e)},req); } })(); });
    }
    if (req.method === 'GET' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='stream' && seg.length===4) {
      if (!authorize(req,res,seg[2],'viewer')) return;
      stitchStreamFilm(seg[2], base).catch(() => {}); // opportunistic final stitch
      return json(res,200,streamStatus(seg[2], base),req);
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='stream' && seg[4]==='session-end' && seg.length===5) {
      if (!authorize(req,res,seg[2],'attendee')) return;
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}');
          if (!b.sessionId) return json(res,422,{error:'sessionId required'},req);
          segmentStore.endSession(seg[2], b.sessionId);
          triggerStreamRenders(seg[2], base);
          return json(res,200,{ok:true,stream:streamStatus(seg[2], base)},req);
        } catch(e) { return json(res,422,{error:String(e.message??e)},req); } });
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='stream' && seg[4]==='end' && seg.length===5) {
      if (!authorize(req,res,seg[2],'organizer')) return;
      segmentStore.endShow(seg[2]);
      triggerStreamRenders(seg[2], base); // render remaining units + watch stitch
      log('info','stream_show_ended',{showId:seg[2]});
      return json(res,202,{ok:true,stream:streamStatus(seg[2], base)},req);
    }

    /* ---- Per-song catalog (Diego Dec 16): show organized by song ---- */
    const catalogPayload = (showId) => {
      const doc = songCatalog.load(showId);
      return { showId, fullFilm: filmStatus(showId, base),
        recognition: { configured: !!recognitionConfigured(), provider: recognitionConfigured() },
        songs: doc.songs.map((song) => { const sid = songShowId(showId, song.index);
          const st = filmStatus(sid, base);
          return { ...song, songShowId: sid, status: st.status,
            filmUrl: st.status === 'ready' ? st.filmUrl : null,
            durationSec: st.durationSec ?? song.durationSec,
            posterUrl: st.status === 'ready' ? `${base}/v1/shows/${safe(showId)}/songs/${song.index}/poster.jpg` : null }; }) };
    };
    if (req.method === 'GET' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='catalog' && seg.length===4) {
      if (!authorize(req,res,seg[2],'viewer')) return; // same entitlement as full film
      return json(res,200,catalogPayload(seg[2]),req);
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='setlist' && seg.length===4) {
      if (!authorize(req,res,seg[2],'organizer')) return;
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}');
          const songs = normalizeSongs(b.songs, { showEndMs: b.showEndMs ?? null,
            source: ['setlist','log','manual'].includes(b.source) ? b.source : 'setlist' });
          if (!songs.length) return json(res,422,{error:'songs required with startMs/startSec/atMs'},req);
          songCatalog.save(seg[2], songs);
          triggerStreamRenders(seg[2], base);
          log('info','setlist_saved',{showId:seg[2],songs:songs.length});
          return json(res,200,catalogPayload(seg[2]),req);
        } catch(e) { return json(res,422,{error:String(e.message??e)},req); } });
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='songs' && seg[5]==='title' && seg.length===6) {
      if (!authorize(req,res,seg[2],'organizer')) return; // manual naming (admin)
      return readJsonBody(req,(body,err)=>{ if(err) return json(res,413,{error:'body too large'},req);
        try { const b=JSON.parse(body||'{}'); const doc=songCatalog.load(seg[2]);
          const song=doc.songs[Number(seg[4])];
          if (!song || !String(b.title??'').trim()) return json(res,422,{error:'song index + title required'},req);
          song.title=String(b.title).trim(); if (b.artist) song.artist=String(b.artist).trim();
          song.source='manual'; songCatalog.save(seg[2],doc.songs);
          return json(res,200,catalogPayload(seg[2]),req);
        } catch(e) { return json(res,422,{error:String(e.message??e)},req); } });
    }
    if (req.method === 'POST' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='songs' && seg[4]==='recognize' && seg.length===5) {
      if (!authorize(req,res,seg[2],'organizer')) return;
      if (!recognitionConfigured()) return json(res,501,{error:'recognition_not_configured',
        providers:RECOGNITION_PROVIDERS,
        note:'Set AUDD_API_TOKEN (recommended) or ACRCloud env vars. Setlist/manual naming works without it.'},req);
      (async () => { try {
        const doc=songCatalog.load(seg[2]); const results=[];
        // Sample source: board clip (cleanest) else full film.
        const board = showStore.clipsForShow(seg[2]).find((c)=>c.role==='board');
        const srcFile = board ? clipPath(seg[2],board.clipId) : filmFileOf(seg[2],loadMeta(seg[2]));
        const meta = loadMeta(seg[2]); const originMs = meta?.analysis?.masterTimelineStartMs ?? null;
        for (const song of doc.songs) {
          if (!needsRecognition(song)) { results.push({index:song.index,skipped:'setlist/manual title is truth'}); continue; }
          const offsetSec = board && board.capturedAtMs ? Math.max(0,(song.startMs-board.capturedAtMs)/1000)+20
            : originMs ? Math.max(0,(song.startMs-originMs)/1000)+20 : 20;
          const sample = join(DATA,safe(seg[2]),`recognize-${song.index}.wav`);
          await ffmpeg(['-y','-v','error','-ss',String(offsetSec),'-i',srcFile,'-t','12',
            '-vn','-ac','1','-ar','44100',sample]);
          const { result } = await recognizeSample(sample);
          rmSync(sample,{force:true});
          const updated = applyRecognition(song,result);
          doc.songs[song.index]=updated;
          results.push({index:song.index,matched:!!result,title:updated.title,artist:updated.artist});
        }
        songCatalog.save(seg[2],doc.songs);
        return json(res,200,{results,catalog:catalogPayload(seg[2])},req);
      } catch(e) { return json(res,502,{error:String(e.message??e)},req); } })();
      return;
    }
    if (req.method === 'GET' && seg[0]==='v1' && seg[1]==='shows' && seg[3]==='songs' && seg[5]==='poster.jpg' && seg.length===6) {
      if (!authorize(req,res,seg[2],'viewer')) return;
      const sid=songShowId(seg[2],Number(seg[4])); const meta=loadMeta(sid);
      const file=filmFileOf(sid,meta); if (!existsSync(file)) { res.writeHead(404,securityHeaders(req)).end(); return; }
      const poster=join(DATA,safe(sid),'poster.jpg');
      const serve=()=>{ const b=readFileSync(poster);
        res.writeHead(200,{...securityHeaders(req),'Content-Type':'image/jpeg','Cache-Control':'private, max-age=86400','Content-Length':b.length}).end(b); };
      if (existsSync(poster)) return serve();
      ffmpeg(['-y','-v','error','-ss','2','-i',file,'-frames:v','1','-vf','scale=540:-2','-q:v','3',poster])
        .then(serve).catch(()=>{ if(!res.headersSent) res.writeHead(500,securityHeaders(req)).end(); });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/health')
      return json(res, 200, { ok: true, service: 'concertit-film-pipeline', pipelineVersion: PIPELINE_VERSION, width: FILM_W, height: FILM_H, authMode: AUTH_MODE }, req);
    if (req.method === 'GET' && seg[0] === 'jobs' && seg[2] === 'clips' && seg.length === 4) {
      if (!authorize(req,res,seg[1],'attendee')) return;
      // Resume check: app skips re-uploading angles the worker already has.
      const f = clipPath(seg[1], seg[3]);
      if (!existsSync(f)) return json(res, 404, { ok: false, bytes: 0 });
      return json(res, 200, { ok: true, clipId: seg[3], bytes: statSync(f).size });
    }
    if (req.method === 'PUT' && seg[0] === 'jobs' && seg[2] === 'clips' && seg.length === 4) {
      if (!authorize(req,res,seg[1],'attendee')) return;
      if (!rate(req,res,'upload',RATE.upload,3600e3,seg[1])) return;
      if (Number(req.headers['content-length']) > MAX_CLIP_BYTES) return json(res,413,{error:'clip too large'},req);
      if (!safe(seg[1]) || !safe(seg[3])) return json(res, 422, { error: 'invalid show/clip id' });
      const dest = clipPath(seg[1], seg[3]); mkdirSync(join(DATA, safe(seg[1])), { recursive: true });
      // Atomic upload (Dec 14 Mario): write to .part, rename only on
      // complete receipt. Previously bytes went straight to the final
      // .mp4, so an aborted/stalled upload left a partial file that
      // the resume check (bytes>0, size unknown for recovered clips)
      // counted as a complete angle. Track live bytes for film status.
      const part = `${dest}.part`;
      const totalBytes = Number(req.headers['content-length']) || null;
      const key = `${seg[1]}/${seg[3]}`;
      const rec = { showId: seg[1], clipId: seg[3], bytes: 0, totalBytes, startedAt: new Date().toISOString() };
      activeUploads.set(key, rec);
      let bytes = 0, settled = false;
      const out = createWriteStream(part);
      const fail = (code, error) => {
        if (settled) return; settled = true;
        activeUploads.delete(key);
        try { out.destroy(); } catch { /* already closed */ }
        try { rmSync(part, { force: true }); } catch { /* partial cleanup */ }
        if (!res.destroyed && !res.writableEnded) json(res, code, { error });
      };
      req.on('data', (c) => {
        bytes += c.length; rec.bytes = bytes;
        if (bytes > MAX_CLIP_BYTES) { fail(413, 'clip too large'); req.destroy(); }
      });
      req.on('aborted', () => fail(499, 'upload aborted by client'));
      req.on('error', (e) => fail(500, String(e)));
      out.on('error', (e) => fail(500, String(e)));
      out.on('finish', () => {
        if (settled) return;
        if (totalBytes != null && bytes !== totalBytes)
          return fail(422, `incomplete upload: ${bytes}/${totalBytes} bytes`);
        if (!isMp4Family(part)) return fail(415, 'unsupported media container');
        settled = true; activeUploads.delete(key);
        try { renameSync(part, dest); } catch (e) { return json(res, 500, { error: String(e) }); }
        log('info','upload_complete',{showId:seg[1],clipId:seg[3],bytes});
        json(res, 200, { ok: true, clipId: seg[3], bytes });
      });
      req.pipe(out);
      return;
    }
    if (req.method === 'GET' && seg[0] === 'shows' && seg[2] === 'film' && seg.length === 3) {
      if (!authorize(req,res,seg[1],'viewer')) return;
      return json(res, 200, filmStatus(seg[1], base)); // tap-to-play: read only, never renders
    }
    if (req.method === 'POST' && seg[0] === 'shows' && seg.length === 3 && seg[2] === 'finalize') {
      if (!authorize(req,res,seg[1],'organizer')) return; // admin/organizer renders only
      if (!rate(req,res,'render',RATE.render,3600e3,seg[1])) return;
      readJsonBody(req, (body) => { try {
        const plan = JSON.parse(body || '{}'); if(!body && body!=='' ) return json(res,413,{error:'body too large'},req); plan.showId = seg[1];
        if (!safe(plan.showId) || !Array.isArray(plan.segments) || !plan.segments.length)
          return json(res, 422, { error: 'segments required' });
        startRender(plan.showId, plan, base, res);
      } catch (e) { json(res, 422, { error: String(e.message ?? e) }); } });
      return;
    }
    if (req.method === 'POST' && seg[0] === 'shows' && seg.length === 4 && seg[2] === 'film' && seg[3] === 'retry') {
      if (!authorize(req,res,seg[1],'organizer')) return;
      if (!rate(req,res,'render',RATE.render,3600e3,seg[1])) return;
      readJsonBody(req, (body) => { try {
        let plan = body ? JSON.parse(body) : {};
        if (!Array.isArray(plan.segments) || !plan.segments.length) plan = loadMeta(seg[1])?.plan ?? {};
        plan.showId = seg[1];
        if (!Array.isArray(plan.segments) || !plan.segments.length)
          return json(res, 422, { error: 'no stored plan to retry; finalize with segments' });
        startRender(seg[1], plan, base, res, { retryOnly: true });
      } catch (e) { json(res, 422, { error: String(e.message ?? e) }); } });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/render') { // legacy alias = finalize (auth enforced, Claude P0)
      readJsonBody(req, (body) => { try {
        const plan = JSON.parse(body);
        if (!authorize(req,res,plan.showId,'organizer')) return;
        if (!safe(plan.showId) || !Array.isArray(plan.segments) || !plan.segments.length)
          return json(res, 422, { error: 'showId + segments required' });
        startRender(plan.showId, plan, base, res);
      } catch (e) { json(res, 422, { error: String(e.message ?? e) }); } });
      return;
    }
    if (req.method === 'GET' && seg[0] === 'jobs' && seg.length === 2) {
      if (!authorize(req,res,seg[1],'viewer')) return;
      const m = loadMeta(seg[1]); if (!m) return json(res, 404, { stage: 'unknown' });
      return json(res, 200, m.stage === 'ready' ? { ...m, status:'ready', jobHash:m.hash, clipCount:m.clipIds?.length??m.fanAngles, filmUrl: `${base}/films/${safe(seg[1])}/${safe(m.hash)}.mp4` } : m);
    }
    if (req.method === 'GET' && seg[0] === 'films' && (seg.length === 2 || seg.length === 3)) {
      if (!authorize(req,res,seg[1].replace(/\.mp4$/,''),'viewer')) return;
      if (!rate(req,res,'download',RATE.download,3600e3,seg[1])) return;
      const showId = seg[1].replace(/\.mp4$/, '');
      const meta = loadMeta(showId);
      const file = seg.length === 3 ? filmPath(showId, seg[2].replace(/\.mp4$/, '')) : filmFileOf(showId, meta);
      if (!existsSync(file)) { res.writeHead(404,securityHeaders(req)).end(); return; }
      const size = statSync(file).size; const range = req.headers.range;
      if (range) {
        const m = /^bytes=(\d*)-(\d*)$/.exec(range.trim());
        if (!m || (m[1]==='' && m[2]==='')) { res.writeHead(416,{...securityHeaders(req),'Content-Range':`bytes */${size}`}).end(); return; }
        const start = m[1]==='' ? Math.max(0,size-Number(m[2])) : Number(m[1]);
        const end = m[1]==='' ? size-1 : (m[2] ? Math.min(Number(m[2]), size - 1) : size - 1);
        if (start > end || start >= size) { res.writeHead(416,{...securityHeaders(req),'Content-Range':`bytes */${size}`}).end(); return; }
        res.writeHead(206, { ...securityHeaders(req), 'Cache-Control':'private, max-age=3600', 'Content-Type': 'video/mp4', 'Content-Range': `bytes ${start}-${end}/${size}`, 'Accept-Ranges': 'bytes', 'Content-Length': end - start + 1 });
        createReadStream(file, { start, end }).pipe(res);
      } else {
        res.writeHead(200, { ...securityHeaders(req), 'Cache-Control':'private, max-age=3600', 'Content-Type': 'video/mp4', 'Accept-Ranges': 'bytes', 'Content-Length': size });
        createReadStream(file).pipe(res);
      }
      return;
    }
    res.writeHead(404,securityHeaders(req)).end();
  });
  server.requestTimeout = 0; // large clip uploads legitimately take minutes; JSON bodies capped separately server.headersTimeout = 15e3; server.keepAliveTimeout = 5e3;
  return server;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  createFilmServer().listen(PORT, () => log('info','listen',{version:PIPELINE_VERSION,port:PORT,width:FILM_W,height:FILM_H,authMode:AUTH_MODE}));
}
