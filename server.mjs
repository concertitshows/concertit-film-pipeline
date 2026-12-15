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
 *   2. Audio sync refinement: mono PCM onset envelope (100 Hz) cross-correlated
 *      against the best anchor angle, searching +/-3 s around the timestamp
 *      prediction. Applied only when the correlation peak is confident;
 *      syncOffsetMs + syncConfidence are recorded per clip.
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
import { createReadStream, createWriteStream, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { pathToFileURL } from 'node:url';

const exec = promisify(execFile);
export const PIPELINE_VERSION = '3.2.1-upload-progress'; // 3.2.0 cinematic cutting + atomic .part uploads, live upload bytes in film status, abort cleanup
const PORT = Number(process.env.PORT ?? 8787);
const DATA = process.env.DATA_DIR ?? join(process.cwd(), 'data');
const MAX_CLIP_BYTES = 2 * 1024 * 1024 * 1024;
const FILM_W = clampInt(process.env.FILM_WIDTH, 720, 144, 2160);
const FILM_H = clampInt(process.env.FILM_HEIGHT, 1280, 144, 3840);
const FILM_CRF = clampInt(process.env.FILM_CRF, 21, 16, 32);
const FILM_PRESET = ['ultrafast', 'superfast', 'veryfast', 'faster', 'fast', 'medium'].includes(process.env.FILM_PRESET)
  ? process.env.FILM_PRESET : 'veryfast';
const MIN_SHOT_SEC = 2.5;
const EDGE_TRIM_SEC = 0.15;
const XFADE_SEC = 0.08;
const SYNC_SEARCH_MS = 3000;
const ENVELOPE_HZ = 100; // 10 ms onset-envelope hop

mkdirSync(DATA, { recursive: true });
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
const json = (res, code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' }).end(JSON.stringify(obj)); };

/** Run ffmpeg, streaming stdout chunks to onChunk. Bounded memory. */
function ffmpegStream(args, onChunk) {
  return new Promise((resolve, reject) => {
    const p = spawn('ffmpeg', args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let err = '';
    p.stdout.on('data', onChunk);
    p.stderr.on('data', (c) => { err = (err + c).slice(-4000); });
    p.on('error', reject);
    p.on('close', (code) => (code === 0 ? resolve() : reject(new Error(`ffmpeg exited ${code}: ${err.slice(-600)}`))));
  });
}
async function ffmpeg(args) {
  try { return await exec('ffmpeg', args, { maxBuffer: 16 * 1024 * 1024 }); }
  catch (e) { throw new Error(`ffmpeg failed: ${String(e.stderr ?? e.message).slice(-600)}`); }
}

/* ------------------------------------------------------------------ probe */
async function probe(file) {
  const { stdout } = await exec('ffprobe', ['-v', 'error', '-show_streams', '-show_format', '-of', 'json', file],
    { maxBuffer: 4 * 1024 * 1024 });
  const data = JSON.parse(stdout);
  const v = (data.streams ?? []).find((s) => s.codec_type === 'video');
  const a = (data.streams ?? []).find((s) => s.codec_type === 'audio');
  if (!v) throw new Error('no video stream');
  const fpsOf = (r) => { const [n, d] = String(r ?? '').split('/').map(Number); return d ? n / d : (Number(r) || 0); };
  const durationSec = Number(data.format?.duration ?? v.duration ?? 0);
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
  await ffmpegStream(['-v', 'error', '-ss', String(startSec), '-i', file, '-t', String(dur),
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
/** Decode mono PCM, keep only a 100 Hz RMS/peak/clip envelope + onset curve. */
async function analyzeAudio(file, startSec, endSec, hasAudio) {
  const dur = Math.max(0.1, endSec - startSec);
  const hops = Math.max(1, Math.ceil(dur * ENVELOPE_HZ));
  const rms = new Float32Array(hops), peak = new Float32Array(hops), clip = new Float32Array(hops);
  if (!hasAudio) return { rms, peak, clip, onset: new Float32Array(hops), silent: true };
  const SR = 16000, hopSamples = SR / ENVELOPE_HZ;
  let hop = 0, inHop = 0, sumSq = 0, pk = 0, clipped = 0, carry = Buffer.alloc(0);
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
  return { rms, peak, clip, onset: smooth, silent: maxRms < 0.0005 };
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
/** Pearson cross-correlation of onset envelopes over delta in +/-3 s.
 *  Returns best correction to B's nominal timeline start, or null. */
function correlateOffset(anchor, cand, allowGlobalAudioSync = false) {
  if (anchor.audio.silent || cand.audio.silent) return null;
  const prefix = (arr) => {
    const s = new Float64Array(arr.length + 1), sq = new Float64Array(arr.length + 1);
    for (let i = 0; i < arr.length; i++) { s[i + 1] = s[i] + arr[i]; sq[i + 1] = sq[i] + arr[i] * arr[i]; }
    return { s, sq };
  };
  const pA = anchor.audio._prefix ??= prefix(anchor.audio.onset);
  const pB = cand.audio._prefix ??= prefix(cand.audio.onset);
  const results = [];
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
  const stepMs = globalSearch ? 50 : 10;
  for (let deltaMs = loDelta; deltaMs <= hiDelta; deltaMs += stepMs) {
    const bStart = cand.nominalStartMs + deltaMs;
    const ovStart = Math.max(anchor.adjStartMs, bStart);
    const ovEnd = Math.min(anchor.adjEndMs, bStart + cand.durSec * 1000);
    const ovSec = (ovEnd - ovStart) / 1000;
    if (ovSec < (globalSearch ? 5 : 2)) continue;
    // Anchor envelope index range for the overlap (cap 120 s, take the middle).
    let a0 = Math.round((anchor.startSec + (ovStart - anchor.adjStartMs) / 1000 - anchor.analysisStartSec) * ENVELOPE_HZ);
    let a1 = Math.round((anchor.startSec + (ovEnd - anchor.adjStartMs) / 1000 - anchor.analysisStartSec) * ENVELOPE_HZ);
    if (a1 - a0 > 12000) { const mid = (a0 + a1) >> 1; a0 = mid - 6000; a1 = mid + 6000; }
    // Envelope index shift: sourceB - sourceA is constant across the overlap.
    const shift = Math.round((((cand.startSec - anchor.startSec)
      - (bStart - anchor.adjStartMs) / 1000)
      - (cand.analysisStartSec - anchor.analysisStartSec)) * ENVELOPE_HZ);
    const b0 = a0 + shift, b1 = a1 + shift;
    if (a0 < 0 || b0 < 0 || a1 > anchor.audio.onset.length || b1 > cand.audio.onset.length) continue;
    const n = a1 - a0;
    if (n < 200) continue;
    const sumA = pA.s[a1] - pA.s[a0], sumB = pB.s[b1] - pB.s[b0];
    const varA = (pA.sq[a1] - pA.sq[a0]) - (sumA * sumA) / n;
    const varB = (pB.sq[b1] - pB.sq[b0]) - (sumB * sumB) / n;
    if (varA <= 1e-9 || varB <= 1e-9) continue;
    let sumAB = 0;
    const oA = anchor.audio.onset, oB = cand.audio.onset;
    for (let i = 0; i < n; i++) sumAB += oA[a0 + i] * oB[b0 + i];
    const r = (sumAB - (sumA * sumB) / n) / Math.sqrt(varA * varB);
    results.push({ deltaMs, r, ovSec });
  }
  if (!results.length) return null;
  results.sort((x, y) => y.r - x.r);
  const best = results[0];
  const second = results.find((x) => Math.abs(x.deltaMs - best.deltaMs) > 200)?.r ?? 0;
  // Parabolic sub-hop refinement around the peak.
  const at = (d) => results.find((x) => x.deltaMs === d)?.r;
  const rm = at(best.deltaMs - 10), rp = at(best.deltaMs + 10);
  let refined = best.deltaMs;
  if (rm != null && rp != null) {
    const denom = rm - 2 * best.r + rp;
    if (denom < 0) refined = best.deltaMs + clamp((0.5 * (rm - rp) / denom) * 10, -10, 10);
  }
  const atBoundary = !globalSearch && Math.abs(best.deltaMs) >= SYNC_SEARCH_MS - 10;
  const confident = globalSearch
    ? best.r >= 0.6 && (best.r - second >= 0.08 || best.r >= 0.85)
    : best.r >= 0.5 && (best.r - second >= 0.05 || best.r >= 0.8) && !atBoundary;
  return { deltaMs: Math.round(refined), confidence: round(clamp(best.r, 0, 1)), secondPeak: round(second), overlapSec: round(best.ovSec, 1), confident };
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
    const sorted = [...onset].sort((a, b) => a - b);
    const p90 = sorted[Math.floor(sorted.length * 0.985)] || sorted[sorted.length-1] || 1;
    for (let h = 15; h < onset.length - 15; h++) {
      const masterMs = ref.adjStartMs + ((ref.analysisStartSec ?? ref.startSec) + h / ENVELOPE_HZ - ref.startSec) * 1000;
      if (masterMs <= minStart || masterMs >= maxEnd) continue;
      let isPeak = onset[h] > 0.35 * p90;
      for (let k = -12; k <= 12 && isPeak; k++) if (onset[h + k] > onset[h]) isPeak = false;
      // Phrase boundary: sustained energy drop/rise over ~0.8 s.
      const before = mean([...rms.slice(Math.max(0, h - 80), h)]), after = mean([...rms.slice(h, h + 80)]);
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
  for (let t = minStart; t < maxEnd; t += 500) eMax = Math.max(eMax, energyAt(usable, t));
  const energyNorm = (t) => clamp(energyAt(usable, t) / eMax, 0, 1);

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
    for (let step = 0; step < 400 && beam.length; step++) {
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
      for (let rank = 0; kept.length < 420; rank++) {
        let added = false;
        for (const list of byPos.values()) {
          const st = list[rank]; if (!st) continue;
          const key = `${st.idx}:${st.last?.clipId}`;
          if ((perKey.get(key) ?? 0) >= 8) continue;
          perKey.set(key, (perKey.get(key) ?? 0) + 1); kept.push(st); added = true;
          if (kept.length >= 420) break;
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
async function renderPartVideo(src, startSec, durSec, out) {
  const vf = `scale=${FILM_W}:${FILM_H}:force_original_aspect_ratio=increase,crop=${FILM_W}:${FILM_H},fps=30,setsar=1,format=yuv420p`;
  await ffmpeg(['-y', '-v', 'error', '-ss', String(startSec), '-i', src, '-t', String(durSec),
    '-vf', vf, '-map', '0:v:0', '-an', '-c:v', 'libx264', '-preset', FILM_PRESET, '-crf', String(FILM_CRF),
    '-threads', '2', '-g', '60', '-video_track_timescale', '30000', '-r', '30', out]);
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
    await ffmpeg(['-y', '-v', 'error', '-ss', String(inStart), '-i', src, '-t', String(total - padLeft),
      '-map', '0:a:0', '-af', filter, '-c:a', 'aac', '-b:a', '192k', '-ar', '48000', '-ac', '2', out]);
  } else {
    await ffmpeg(['-y', '-v', 'error', '-f', 'lavfi', '-i', 'anullsrc=channel_layout=stereo:sample_rate=48000',
      '-t', String(total), '-af', filter, '-c:a', 'aac', '-b:a', '192k', '-ar', '48000', '-ac', '2', out]);
  }
}

/** Two-pass loudnorm; falls back to dynaudnorm + limiter. */
async function loudnormAudio(mixed, out) {
  let measured = null;
  try {
    const { stderr } = await exec('ffmpeg', ['-v', 'info', '-i', mixed,
      '-af', 'loudnorm=I=-14:TP=-1.5:LRA=11:print_format=json', '-f', 'null', '-'],
      { maxBuffer: 4 * 1024 * 1024 }).catch((e) => ({ stderr: String(e.stderr ?? '') }));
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
    for (const [clipId, info] of clipInfo) {
      info.probe = await probe(info.file).catch((e) => { throw new Error(`clip ${clipId} unusable: ${e.message}`); });
      const starts = info.ranges.map((s) => Math.max(0, Number(s.startSec) || 0));
      const ends = info.ranges.map((s) => {
        const end = Number(s.endSec) > 0 ? Number(s.endSec) : (Number(s.durationSec) > 0 ? Number(s.durationSec) : info.probe.durationSec);
        return Math.min(end, info.probe.durationSec || end);
      });
      info.analysisStartSec = Math.min(...starts);
      info.analysisEndSec = Math.max(...ends);
      if (info.analysisEndSec - info.analysisStartSec < 0.2) throw new Error(`clip ${clipId} has no usable range`);
      const frames = await analyzeFrames(info.file, info.analysisStartSec, info.analysisEndSec);
      if (!frames.length) throw new Error(`clip ${clipId} decoded no frames`);
      info.audio = await analyzeAudio(info.file, info.analysisStartSec, info.analysisEndSec, info.probe.hasAudio);
      info.windows = buildWindows(frames, info.audio, info.analysisStartSec, info.analysisEndSec);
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
        clipId: s.clipId, file: info.file, probe: info.probe, windows: info.windows, audio: info.audio,
        analysisStartSec: info.analysisStartSec, breakdown: info.breakdown,
        startSec: round(startSec), endSec: round(endSec), durSec: round(durSec),
        nominalStartMs: Math.round(nominalStartMs), hasTimestamp: captureMs != null,
        appScore, clipScore, mediaScore: info.mediaScore, usable,
        rejectedReason: usable ? null : (durSec < 0.3 ? 'segment shorter than 0.3s' : 'black video'),
        syncOffsetMs: 0, syncConfidence: 0, syncMethod: 'timestamp',
        adjStartMs: Math.round(nominalStartMs), adjEndMs: Math.round(nominalStartMs + durSec * 1000),
      });
    }
    if (!cands.some((c) => c.usable)) {
      throw new Error(`no usable clips (${cands.map((c) => `${c.clipId}: ${c.rejectedReason}`).join('; ')})`);
    }

    /* ---- audio sync refinement, propagated from the best anchor ---- */
    const syncCache = new Map();
    const correlateCached = (ref, cand) => {
      const key = `${cands.indexOf(ref)}>${cands.indexOf(cand)}`;
      const allowGlobal = plan.allowGlobalAudioSync === true || String(showId).startsWith('demo-');
      if (!syncCache.has(key)) syncCache.set(key, correlateOffset(ref, cand, allowGlobal));
      return syncCache.get(key);
    };
    const anchor = cands.filter((c) => c.usable && c.hasTimestamp && !c.audio.silent)
      .sort((a, b) => b.mediaScore * Math.sqrt(Math.min(b.durSec, 30)) - a.mediaScore * Math.sqrt(Math.min(a.durSec, 30)))[0];
    if (anchor) {
      anchor.syncMethod = 'anchor'; anchor.syncConfidence = 1;
      const synced = new Set([anchor]);
      for (let guard = 0; guard < cands.length; guard++) {
        let bestPair = null;
        for (const cand of cands) {
          if (synced.has(cand) || !cand.usable || !cand.hasTimestamp || cand.audio.silent) continue;
          for (const ref of synced) {
            const res = correlateCached(ref, cand);
            if (res && (!bestPair || res.confidence > bestPair.res.confidence)) bestPair = { cand, ref, res };
          }
        }
        if (!bestPair || !bestPair.res.confident) {
          // Record best observed confidence for the rest, keep timestamps.
          for (const cand of cands) {
            if (synced.has(cand) || !cand.hasTimestamp) continue;
            let obs = 0;
            for (const ref of synced) obs = Math.max(obs, correlateCached(ref, cand)?.confidence ?? 0);
            cand.syncConfidence = obs; cand.syncMethod = 'timestamp';
          }
          break;
        }
        const { cand, res } = bestPair;
        cand.syncOffsetMs = res.deltaMs;
        cand.syncConfidence = res.confidence;
        cand.syncMethod = 'audio-xcorr';
        cand.adjStartMs = cand.nominalStartMs + res.deltaMs;
        cand.adjEndMs = cand.adjStartMs + Math.round(cand.durSec * 1000);
        synced.add(cand);
      }
      // If the anchor's own clock was the outlier, every synced clip inherits
      // its error; with >=3 synced angles the median correction is the
      // consensus, so re-centre the master timeline on it.
      const syncedUsable = cands.filter((c) => c.usable && (c.syncMethod === 'anchor' || c.syncMethod === 'audio-xcorr'));
      if (syncedUsable.length >= 3) {
        const offsets = syncedUsable.map((c) => c.syncOffsetMs).sort((a, b) => a - b);
        const median = offsets[Math.floor(offsets.length / 2)];
        if (Math.abs(median) >= 50) {
          for (const c of syncedUsable) {
            c.syncOffsetMs -= median; c.adjStartMs -= median; c.adjEndMs -= median;
          }
        }
      }
    }

    /* ---- partition + edge trims ---- */
    const { shots, coveredSec, spanSec, gaps, minStartMs } = partitionTimeline(cands);
    if (!shots.length) throw new Error('no covered timeline to render');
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
    const useXfade = chosen.length > 1 && chosen.length <= 24;
    const videoParts = [], audioParts = [];
    for (const [i, shot] of chosen.entries()) {
      const vPart = join(dir, `vpart${i}.mp4`), aPart = join(dir, `apart${i}.m4a`);
      scratch.push(vPart, aPart);
      await renderPartVideo(shot.cand.file, shot.sourceStartSec, shot.durationSec, vPart);
      const midMs = (shot.timelineStartMs + shot.timelineEndMs) / 2;
      const backbone = cands.filter((c) => c.usable && !c.audio.silent && midMs >= c.adjStartMs && midMs < c.adjEndMs)
        .sort((a,b) => (b.breakdown?.audio ?? 0) - (a.breakdown?.audio ?? 0))[0] ?? shot.cand;
      shot.audioClipId = backbone.clipId;
      const audioSrcStart = backbone.startSec + (shot.timelineStartMs - backbone.adjStartMs) / 1000;
      await renderPartAudio(backbone.file, backbone, audioSrcStart, shot.durationSec,
        useXfade ? XFADE_SEC / 2 : 0, !useXfade && chosen.length > 1, aPart);
      videoParts.push(vPart); audioParts.push(aPart);
    }
    const vList = join(dir, 'vlist.txt'); scratch.push(vList);
    writeFileSync(vList, videoParts.map((p) => `file '${p}'`).join('\n'));
    const videoOnly = join(dir, 'video-only.mp4'); scratch.push(videoOnly);
    await ffmpeg(['-y', '-v', 'error', '-f', 'concat', '-safe', '0', '-i', vList, '-map', '0:v:0', '-c', 'copy', videoOnly]);

    const mixed = join(dir, 'mixed.m4a'); scratch.push(mixed);
    if (useXfade) {
      const inputs = audioParts.flatMap((p) => ['-i', p]);
      let graph = '', prev = '0:a';
      for (let i = 1; i < audioParts.length; i++) {
        const out = i === audioParts.length - 1 ? 'ax' : `a${i}`;
        graph += `[${prev}][${i}:a]acrossfade=d=${XFADE_SEC}:c1=tri:c2=tri[${out}];`;
        prev = out;
      }
      graph += `[ax]atrim=start=${XFADE_SEC / 2}:duration=${totalDurSec},asetpts=N/SR/TB,apad,atrim=0:${totalDurSec}[aout]`;
      await ffmpeg(['-y', '-v', 'error', ...inputs, '-filter_complex', graph, '-map', '[aout]',
        '-c:a', 'aac', '-b:a', '192k', '-ar', '48000', '-ac', '2', mixed]);
    } else if (audioParts.length === 1) {
      await ffmpeg(['-y', '-v', 'error', '-i', audioParts[0], '-af', `apad,atrim=0:${totalDurSec}`,
        '-c:a', 'aac', '-b:a', '192k', '-ar', '48000', '-ac', '2', mixed]);
    } else {
      const aList = join(dir, 'alist.txt'); scratch.push(aList);
      writeFileSync(aList, audioParts.map((p) => `file '${p}'`).join('\n'));
      await ffmpeg(['-y', '-v', 'error', '-f', 'concat', '-safe', '0', '-i', aList, '-map', '0:a:0', '-c', 'copy', mixed]);
    }
    const finalAudio = join(dir, 'final-audio.m4a'); scratch.push(finalAudio);
    const audioProcessing = await loudnormAudio(mixed, finalAudio);
    await ffmpeg(['-y', '-v', 'error', '-i', videoOnly, '-i', finalAudio,
      '-map', '0:v:0', '-map', '1:a:0', '-t', String(totalDurSec), '-c', 'copy',
      '-movflags', '+faststart', filmPath(showId, hash)]);

    const fmt = JSON.parse((await exec('ffprobe', ['-v', 'error', '-show_entries', 'format=duration,size', '-of', 'json', filmPath(showId, hash)])).stdout).format;
    const analysis = {
      pipelineVersion: PIPELINE_VERSION,
      masterTimelineStartMs: minStartMs, coveredDurationSec: coveredSec, masterSpanSec: spanSec,
      gapCount: gaps.length, totalGapSec: round(gaps.reduce((s, g) => s + (g.endMs - g.startMs) / 1000, 0)),
      gaps: gaps.map((g) => ({ startMs: g.startMs, endMs: g.endMs, durationSec: round((g.endMs - g.startMs) / 1000) })),
      audioCrossfadeSec: useXfade ? XFADE_SEC : 0, audioProcessing,
      maxSimultaneousAngles: Math.max(0, ...chosen.map((sh) => cands.filter((c)=>c.usable && sh.timelineStartMs>=c.adjStartMs && sh.timelineStartMs<c.adjEndMs).length)),
      multiAngleCoverageSec: round(chosen.filter((sh)=>cands.filter((c)=>c.usable && sh.timelineStartMs>=c.adjStartMs && sh.timelineStartMs<c.adjEndMs).length>1).reduce((a,sh)=>a+sh.durationSec,0)),
      clips: cands.map((c) => ({
        clipId: c.clipId, usable: c.usable, rejectedReason: c.rejectedReason,
        probe: c.probe, score: c.clipScore, appScore: c.appScore, scoreBreakdown: c.breakdown,
        sourceStartSec: c.startSec, sourceEndSec: c.endSec,
        nominalTimelineStartMs: c.nominalStartMs, adjustedTimelineStartMs: c.adjStartMs,
        syncOffsetMs: c.syncOffsetMs, syncConfidence: c.syncConfidence, syncMethod: c.syncMethod,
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
    v: PIPELINE_VERSION, artist: plan.artist ?? null, cut: plan.cut ?? 'directors',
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
const readJsonBody = (req, cb) => { let body=''; req.on('data',(c)=>{body+=c; if(body.length>2*1024*1024) req.destroy();}); req.on('end',()=>cb(body)); };

export function createFilmServer() {
  return createServer((req, res) => {
    const url = new URL(req.url, 'http://x');
    const base = `${req.headers['x-forwarded-proto'] ?? 'http'}://${req.headers.host}`;
    const seg = url.pathname.split('/').filter(Boolean);
    if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET,PUT,POST', 'Access-Control-Allow-Headers': 'Content-Type,Range' }).end(); return; }
    if (req.method === 'GET' && url.pathname === '/health')
      return json(res, 200, { ok: true, service: 'concertit-film-pipeline', pipelineVersion: PIPELINE_VERSION, width: FILM_W, height: FILM_H });
    if (req.method === 'GET' && seg[0] === 'jobs' && seg[2] === 'clips' && seg.length === 4) {
      // Resume check: app skips re-uploading angles the worker already has.
      const f = clipPath(seg[1], seg[3]);
      if (!existsSync(f)) return json(res, 404, { ok: false, bytes: 0 });
      return json(res, 200, { ok: true, clipId: seg[3], bytes: statSync(f).size });
    }
    if (req.method === 'PUT' && seg[0] === 'jobs' && seg[2] === 'clips' && seg.length === 4) {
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
        settled = true; activeUploads.delete(key);
        try { renameSync(part, dest); } catch (e) { return json(res, 500, { error: String(e) }); }
        console.log(`upload complete ${key} ${bytes} bytes`);
        json(res, 200, { ok: true, clipId: seg[3], bytes });
      });
      req.pipe(out);
      return;
    }
    if (req.method === 'GET' && seg[0] === 'shows' && seg[2] === 'film' && seg.length === 3) {
      return json(res, 200, filmStatus(seg[1], base)); // tap-to-play: read only, never renders
    }
    if (req.method === 'POST' && seg[0] === 'shows' && seg.length === 3 && seg[2] === 'finalize') {
      readJsonBody(req, (body) => { try {
        const plan = JSON.parse(body || '{}'); plan.showId = seg[1];
        if (!safe(plan.showId) || !Array.isArray(plan.segments) || !plan.segments.length)
          return json(res, 422, { error: 'segments required' });
        startRender(plan.showId, plan, base, res);
      } catch (e) { json(res, 422, { error: String(e.message ?? e) }); } });
      return;
    }
    if (req.method === 'POST' && seg[0] === 'shows' && seg.length === 4 && seg[2] === 'film' && seg[3] === 'retry') {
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
    if (req.method === 'POST' && url.pathname === '/render') { // legacy alias = finalize
      readJsonBody(req, (body) => { try {
        const plan = JSON.parse(body);
        if (!safe(plan.showId) || !Array.isArray(plan.segments) || !plan.segments.length)
          return json(res, 422, { error: 'showId + segments required' });
        startRender(plan.showId, plan, base, res);
      } catch (e) { json(res, 422, { error: String(e.message ?? e) }); } });
      return;
    }
    if (req.method === 'GET' && seg[0] === 'jobs' && seg.length === 2) {
      const m = loadMeta(seg[1]); if (!m) return json(res, 404, { stage: 'unknown' });
      return json(res, 200, m.stage === 'ready' ? { ...m, status:'ready', jobHash:m.hash, clipCount:m.clipIds?.length??m.fanAngles, filmUrl: `${base}/films/${safe(seg[1])}/${safe(m.hash)}.mp4` } : m);
    }
    if (req.method === 'GET' && seg[0] === 'films' && (seg.length === 2 || seg.length === 3)) {
      const showId = seg[1].replace(/\.mp4$/, '');
      const meta = loadMeta(showId);
      const file = seg.length === 3 ? filmPath(showId, seg[2].replace(/\.mp4$/, '')) : filmFileOf(showId, meta);
      if (!existsSync(file)) { res.writeHead(404).end(); return; }
      const size = statSync(file).size; const range = req.headers.range;
      if (range) {
        const [a, b] = range.replace('bytes=', '').split('-');
        const start = Number(a) || 0; const end = b ? Math.min(Number(b), size - 1) : size - 1;
        res.writeHead(206, { 'Content-Type': 'video/mp4', 'Content-Range': `bytes ${start}-${end}/${size}`, 'Accept-Ranges': 'bytes', 'Content-Length': end - start + 1 });
        createReadStream(file, { start, end }).pipe(res);
      } else {
        res.writeHead(200, { 'Content-Type': 'video/mp4', 'Accept-Ranges': 'bytes', 'Content-Length': size });
        createReadStream(file).pipe(res);
      }
      return;
    }
    res.writeHead(404).end();
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  createFilmServer().listen(PORT, () => console.log(`concertit film-pipeline ${PIPELINE_VERSION} on :${PORT}, data ${DATA}, ${FILM_W}x${FILM_H}`));
}
