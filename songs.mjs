/** ConcertIt per-song catalog + recognition (Diego Dec 16 2026):
 * show organized by song — each song named, tappable, plays its own
 * multi-angle video at the same premium quality as the full film.
 * Naming truth order: artist setlist / Diego timestamped log / manual
 * admin naming > recognition. Covers + unreleased songs will not
 * recognize; recognition only fills gaps, never overwrites setlist.
 *
 * Recognition providers (researched Dec 16 2026, no signup done):
 * - AudD (server API, recommended): free trial 300 req/14d no card;
 *   Indie $5/mo incl 1,000 req, then $5.00/1,000 ($0.005/recognition).
 *   Env: AUDD_API_TOKEN. One 12s sample per song = ~$0.005/song.
 * - ACRCloud: 14-day free trial no card; pricing not published,
 *   console/sales only. Env: ACRCLOUD_HOST/ACCESS_KEY/ACCESS_SECRET.
 * - ShazamKit: client SDK only (iOS/Android), no server REST API;
 *   catalog needs Apple Developer $99/yr (membership currently
 *   blocked). Not usable for backend naming; future in-app extra.
 * - Google "Now Playing"/Hum to Search: no public developer API.
 */
import { createHmac } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export const RECOGNITION_PROVIDERS = {
  audd: { env: ['AUDD_API_TOKEN'], cost: 'Indie $5/mo incl 1,000 requests, then $5.00/1,000; free trial 300 requests/14 days, no card' },
  acrcloud: { env: ['ACRCLOUD_HOST', 'ACRCLOUD_ACCESS_KEY', 'ACRCLOUD_ACCESS_SECRET'], cost: '14-day free trial, no card; paid pricing not published (console/sales quote)' },
  shazamkit: { env: [], cost: 'No usage fee published; requires Apple Developer Program $99/yr; client SDK only, no server API' },
};
export const recognitionConfigured = (env = process.env) =>
  RECOGNITION_PROVIDERS.audd.env.every((k) => env[k]) ? 'audd'
  : RECOGNITION_PROVIDERS.acrcloud.env.every((k) => env[k]) ? 'acrcloud' : null;

const safeId = (s) => String(s ?? '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 80);
export const songShowId = (showId, index) => `${safeId(showId)}--song${index + 1}`;
export const parentShowId = (id) => String(id ?? '').replace(/--(song|win)\d+$/, '');

/** Normalize a setlist / timestamped song log into catalog entries.
 * Accepts {title, artist?, startMs, endMs} or {title, startSec, endSec}
 * or {title, atMs} (end = next song start / show end). Pure + tested. */
export function normalizeSongs(input, { showEndMs = null, source = 'setlist' } = {}) {
  if (!Array.isArray(input)) return [];
  const rows = input.map((s, i) => ({
    title: String(s?.title ?? '').trim() || `Song ${i + 1}`,
    artist: s?.artist ? String(s.artist).trim() : null,
    startMs: Number.isFinite(Number(s?.startMs)) ? Number(s.startMs)
      : Number.isFinite(Number(s?.startSec)) ? Number(s.startSec) * 1000
      : Number.isFinite(Number(s?.atMs)) ? Number(s.atMs) : NaN,
    endMs: Number.isFinite(Number(s?.endMs)) ? Number(s.endMs)
      : Number.isFinite(Number(s?.endSec)) ? Number(s.endSec) * 1000 : NaN,
    source: ['setlist', 'log', 'manual', 'recognition'].includes(s?.source) ? s.source : source,
    recognition: s?.recognition ?? null,
  })).filter((s) => Number.isFinite(s.startMs)).sort((a, b) => a.startMs - b.startMs);
  return rows.map((s, i) => {
    const endMs = Number.isFinite(s.endMs) && s.endMs > s.startMs ? s.endMs
      : (rows[i + 1]?.startMs ?? (Number.isFinite(showEndMs) ? showEndMs : s.startMs + 240000));
    return { index: i, title: s.title, artist: s.artist, startMs: Math.round(s.startMs),
      endMs: Math.round(endMs), durationSec: Math.round((endMs - s.startMs) / 100) / 10,
      source: s.source, recognition: s.recognition };
  }).filter((s) => s.endMs - s.startMs >= 10000);
}

/** Recognition fills only unnamed/generic titles; setlist/log/manual
 * titles are truth and are never overwritten. Pure + tested. */
export const needsRecognition = (song) =>
  !song || song.source === 'recognition' || /^Song \d+$/.test(song.title ?? '');
export function applyRecognition(song, result) {
  if (!result?.title || !needsRecognition(song)) return song;
  return { ...song, title: result.title, artist: result.artist ?? song.artist,
    source: 'recognition',
    recognition: { provider: result.provider, confidence: result.confidence ?? null,
      isrc: result.isrc ?? null, at: new Date().toISOString() } };
}

export class SongCatalog {
  constructor(dataDir) { this.dataDir = dataDir; }
  file(showId) { return join(this.dataDir, safeId(showId), 'songs.json'); }
  load(showId) {
    try { return JSON.parse(readFileSync(this.file(showId), 'utf8')); }
    catch { return { showId: safeId(showId), songs: [], updatedAt: null }; }
  }
  save(showId, songs) {
    const dir = join(this.dataDir, safeId(showId)); mkdirSync(dir, { recursive: true });
    const doc = { showId: safeId(showId), songs, updatedAt: new Date().toISOString() };
    const t = `${this.file(showId)}.tmp`;
    writeFileSync(t, JSON.stringify(doc, null, 2), { mode: 0o600 }); renameSync(t, this.file(showId));
    return doc;
  }
}

/** AudD standard recognition: one short sample, one best match.
 * fetchImpl injectable for tests. Returns null on no match. */
export async function recognizeAudD(samplePath, { token, fetchImpl = fetch } = {}) {
  const form = new FormData();
  form.append('api_token', token);
  form.append('return', 'apple_music,spotify');
  form.append('file', new Blob([readFileSync(samplePath)]), 'sample.wav');
  const r = await fetchImpl('https://api.audd.io/', { method: 'POST', body: form });
  const d = await r.json().catch(() => null);
  if (!r.ok || d?.status !== 'success') throw new Error(`audd ${r.status}: ${d?.error?.error_message ?? 'request failed'}`);
  if (!d.result) return null;
  return { provider: 'audd', title: d.result.title, artist: d.result.artist,
    isrc: d.result.isrc ?? null, confidence: null,
    album: d.result.album ?? null, releaseDate: d.result.release_date ?? null };
}

/** ACRCloud Identification API (HMAC-SHA1 signed). */
export async function recognizeACRCloud(samplePath, { host, accessKey, accessSecret, fetchImpl = fetch } = {}) {
  const timestamp = Math.floor(Date.now() / 1000);
  const stringToSign = ['POST', '/v1/identify', accessKey, 'audio', '1', timestamp].join('\n');
  const signature = createHmac('sha1', accessSecret).update(stringToSign).digest('base64');
  const bytes = readFileSync(samplePath);
  const form = new FormData();
  form.append('sample', new Blob([bytes]), 'sample.wav');
  form.append('sample_bytes', String(bytes.length));
  form.append('access_key', accessKey);
  form.append('data_type', 'audio');
  form.append('signature_version', '1');
  form.append('signature', signature);
  form.append('timestamp', String(timestamp));
  const r = await fetchImpl(`https://${host}/v1/identify`, { method: 'POST', body: form });
  const d = await r.json().catch(() => null);
  if (!r.ok) throw new Error(`acrcloud ${r.status}`);
  const m = d?.metadata?.music?.[0];
  if (!m) return null;
  return { provider: 'acrcloud', title: m.title,
    artist: m.artists?.map((a) => a.name).join(', ') ?? null,
    isrc: m.external_ids?.isrc ?? null, confidence: m.score ?? null,
    album: m.album?.name ?? null, releaseDate: m.release_date ?? null };
}

export async function recognizeSample(samplePath, env = process.env, fetchImpl = fetch) {
  const provider = recognitionConfigured(env);
  if (!provider) return { configured: false, provider: null, result: null };
  const result = provider === 'audd'
    ? await recognizeAudD(samplePath, { token: env.AUDD_API_TOKEN, fetchImpl })
    : await recognizeACRCloud(samplePath, { host: env.ACRCLOUD_HOST,
        accessKey: env.ACRCLOUD_ACCESS_KEY, accessSecret: env.ACRCLOUD_ACCESS_SECRET, fetchImpl });
  return { configured: true, provider, result };
}
export const posterExists = (p) => existsSync(p);
