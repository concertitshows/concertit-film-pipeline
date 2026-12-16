/** ConcertIt streaming segments (Diego Dec 16 2026): render WHILE
 * recording, from the moment record is pressed. A 90-minute show must
 * never be one 90-minute file that only starts uploading/rendering at
 * stop. Phones record 15-30s segments; each finished segment uploads
 * immediately (persistent background queue) while recording continues;
 * the backend assembles per-device timelines, syncs/renders each song
 * as soon as its range is complete, and the final film is a stitch of
 * pre-rendered song films — ready minutes after the last song.
 *
 * Segment math at app 1080p (~90 MB/min planning estimate, ~12 Mb/s):
 * 30s segment ~= 45 MB; 90 min = 180 segments ~= 8.1 GB per phone.
 * Recording bitrate exceeds typical shared venue uplink, so the queue
 * may lag live and drain after; rendering still starts on segment 1.
 */
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export const SEGMENT_TARGET_SEC = 30;
const safeId = (s) => String(s ?? '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 80);
export const segmentClipId = (sessionId, seq) => `seg-${safeId(sessionId)}-${seq}`;

/** Validate/normalize one segment registration. Pure. */
export function normalizeSegment(input) {
  const sessionId = safeId(input?.sessionId);
  const seq = Number(input?.seq);
  const capturedStartMs = Number(input?.capturedStartMs);
  const durationSec = Number(input?.durationSec);
  if (!sessionId) throw new Error('sessionId required');
  if (!Number.isInteger(seq) || seq < 0 || seq > 100000) throw new Error('seq required (integer >= 0)');
  if (!Number.isFinite(capturedStartMs) || capturedStartMs <= 0) throw new Error('capturedStartMs required');
  if (!Number.isFinite(durationSec) || durationSec <= 0 || durationSec > 3600) throw new Error('durationSec required');
  return {
    sessionId, seq,
    clipId: safeId(input?.clipId) || segmentClipId(sessionId, seq),
    capturedStartMs: Math.round(capturedStartMs),
    durationSec: Math.round(durationSec * 1000) / 1000,
    role: ['board', 'anchor', 'fan'].includes(input?.role) ? input.role : 'fan',
    gapBeforeMs: Math.max(0, Math.round(Number(input?.gapBeforeMs) || 0)),
  };
}

/** Dedupe by (sessionId, seq): first complete copy wins; a duplicate
 * with a different clipId is a conflict (kept out, flagged), never a
 * silent overwrite. Pure + tested. */
export function dedupeSegments(segments) {
  const byKey = new Map(); const conflicts = [];
  for (const s of segments ?? []) {
    const key = `${s.sessionId}/${s.seq}`;
    const prev = byKey.get(key);
    if (!prev) { byKey.set(key, s); continue; }
    if (prev.clipId !== s.clipId) conflicts.push({ key, kept: prev.clipId, rejected: s.clipId });
  }
  return { segments: [...byKey.values()], conflicts };
}

/** Per-device/session timeline: ordered segments, coverage intervals,
 * missing seqs, time gaps, contiguous prefix from seq 0. Pure. */
export function assembleTimeline(segments) {
  const { segments: deduped, conflicts } = dedupeSegments(segments);
  const bySession = new Map();
  for (const s of deduped) {
    if (!bySession.has(s.sessionId)) bySession.set(s.sessionId, []);
    bySession.get(s.sessionId).push(s);
  }
  const sessions = [...bySession.entries()].map(([sessionId, rows]) => {
    const ordered = rows.sort((a, b) => a.seq - b.seq);
    const present = new Set(ordered.map((s) => s.seq));
    const maxSeq = ordered.length ? ordered[ordered.length - 1].seq : -1;
    const missingSeqs = [];
    for (let i = 0; i <= maxSeq; i++) if (!present.has(i)) missingSeqs.push(i);
    let prefix = 0; while (present.has(prefix)) prefix++;
    const gaps = [];
    for (let i = 1; i < ordered.length; i++) {
      const prevEnd = ordered[i - 1].capturedStartMs + ordered[i - 1].durationSec * 1000;
      const gapMs = ordered[i].capturedStartMs - prevEnd;
      if (gapMs > 250) gaps.push({ afterSeq: ordered[i - 1].seq, gapMs: Math.round(gapMs) });
    }
    return {
      sessionId, role: ordered[0]?.role ?? 'fan', deviceKey: ordered[0]?.deviceKey ?? null,
      segmentCount: ordered.length, maxSeq, missingSeqs, gaps, conflicts:
        conflicts.filter((c) => c.key.startsWith(`${sessionId}/`)),
      contiguousPrefixSegments: prefix,
      startMs: ordered.length ? Math.min(...ordered.map((s) => s.capturedStartMs)) : null,
      endMs: ordered.length ? Math.max(...ordered.map((s) => s.capturedStartMs + s.durationSec * 1000)) : null,
      coveredSec: Math.round(ordered.reduce((sum, s) => sum + s.durationSec, 0) * 10) / 10,
      segments: ordered,
    };
  }).sort((a, b) => (a.startMs ?? 0) - (b.startMs ?? 0));
  return { sessions, conflicts };
}

/** Union coverage (ms) of segment intervals inside [startMs, endMs]. */
export function coverageMs(segments, startMs, endMs) {
  const iv = (segments ?? []).map((s) => [Math.max(startMs, s.capturedStartMs),
    Math.min(endMs, s.capturedStartMs + s.durationSec * 1000)])
    .filter(([a, b]) => b > a).sort((x, y) => x[0] - y[0]);
  let total = 0, curA = null, curB = null;
  for (const [a, b] of iv) {
    if (curA == null) { curA = a; curB = b; }
    else if (a <= curB) curB = Math.max(curB, b);
    else { total += curB - curA; curA = a; curB = b; }
  }
  if (curA != null) total += curB - curA;
  return total;
}

/** Is a song range complete enough to render NOW (before show end)?
 * Complete when board/anchor covers >=95% of it, or union coverage
 * >=90% and recording has provably moved past the song end, or the
 * show-end signal arrived (render what's covered). Pure + tested. */
export function songCompleteness(song, segments, { showEnded = false } = {}) {
  const durMs = Math.max(1, song.endMs - song.startMs);
  const backbone = (segments ?? []).filter((s) => s.role === 'board' || s.role === 'anchor');
  const backboneFrac = coverageMs(backbone, song.startMs, song.endMs) / durMs;
  const unionFrac = coverageMs(segments, song.startMs, song.endMs) / durMs;
  const maxEndMs = (segments ?? []).reduce((m, s) => Math.max(m, s.capturedStartMs + s.durationSec * 1000), 0);
  const pastEnd = maxEndMs > song.endMs + 5000;
  const complete = backboneFrac >= 0.95 || (unionFrac >= 0.9 && pastEnd) || (showEnded && unionFrac > 0.05);
  return { complete, backboneFrac: Math.round(backboneFrac * 1000) / 1000,
    unionFrac: Math.round(unionFrac * 1000) / 1000, pastEnd, showEnded };
}

/** Segments -> render-plan segments (existing render() input shape).
 * Each segment is its own clip file; audio-graph sync in render()
 * aligns them against board/anchor at song-render time. Pure. */
export function segmentsToPlanSegments(segments) {
  return dedupeSegments(segments).segments
    .sort((a, b) => a.capturedStartMs - b.capturedStartMs || a.seq - b.seq)
    .map((s) => ({ clipId: s.clipId, startSec: 0, endSec: s.durationSec,
      durationSec: s.durationSec, timelineStartMs: s.capturedStartMs,
      capturedAtMs: s.capturedStartMs, role: s.role, score: null,
      sessionId: s.sessionId, seq: s.seq }));
}

export class SegmentStore {
  constructor(dataDir) { this.dataDir = dataDir; }
  file(showId) { return join(this.dataDir, safeId(showId), 'stream.json'); }
  load(showId) {
    try { return JSON.parse(readFileSync(this.file(showId), 'utf8')); }
    catch { return { showId: safeId(showId), sessions: {}, segments: [], songRenders: {},
      showEndedAt: null, updatedAt: null }; }
  }
  save(showId, doc) {
    const dir = join(this.dataDir, safeId(showId)); mkdirSync(dir, { recursive: true });
    doc.updatedAt = new Date().toISOString();
    const t = `${this.file(showId)}.tmp`;
    writeFileSync(t, JSON.stringify(doc, null, 2), { mode: 0o600 }); renameSync(t, this.file(showId));
    return doc;
  }
  /** Idempotent register: duplicate (session,seq,clipId) = no-op. */
  register(showId, seg, { deviceKey = null, bytes = null } = {}) {
    const doc = this.load(showId);
    const existing = doc.segments.find((s) => s.sessionId === seg.sessionId && s.seq === seg.seq);
    if (existing) return { doc, segment: existing, duplicate: true,
      conflict: existing.clipId !== seg.clipId };
    const row = { ...seg, deviceKey, bytes, receivedAt: new Date().toISOString() };
    doc.segments.push(row);
    const sess = doc.sessions[seg.sessionId] ??= { sessionId: seg.sessionId, role: seg.role,
      deviceKey, startedAtMs: seg.capturedStartMs, endedAt: null };
    sess.startedAtMs = Math.min(sess.startedAtMs ?? seg.capturedStartMs, seg.capturedStartMs);
    this.save(showId, doc);
    return { doc, segment: row, duplicate: false, conflict: false };
  }
  endSession(showId, sessionId) {
    const doc = this.load(showId);
    const sess = doc.sessions[safeId(sessionId)];
    if (sess && !sess.endedAt) { sess.endedAt = new Date().toISOString(); this.save(showId, doc); }
    return doc;
  }
  endShow(showId) {
    const doc = this.load(showId);
    if (!doc.showEndedAt) { doc.showEndedAt = new Date().toISOString(); this.save(showId, doc); }
    return doc;
  }
  markSongRender(showId, index, info) {
    const doc = this.load(showId);
    doc.songRenders[index] = { ...(doc.songRenders[index] ?? {}), ...info };
    this.save(showId, doc);
    return doc;
  }
}
export const streamFileExists = (p) => existsSync(p);
