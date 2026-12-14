#!/usr/bin/env node
/** ConcertIt film-pipeline worker: clip upload storage + automatic ffmpeg splice.
 *  PUT  /jobs/:showId/clips/:clipId   raw video bytes (streamed to disk)
 *  POST /render {showId, artist, cut, segments:[{clipId,startSec,endSec}]}
 *  GET  /jobs/:showId                 {stage, filmUrl, fanAngles, error}
 *  GET  /films/:showId.mp4            finished film (Range supported)
 *  GET  /health
 *  Storage: DATA_DIR (default ./data). On ephemeral hosts the film lives
 *  until spin-down; the app re-runs the pipeline on launch and the worker
 *  re-renders from re-uploaded angles, so nothing is lost permanently.
 */
import { createServer } from 'node:http';
import { createReadStream, createWriteStream, existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { join } from 'node:path';
import { createHash } from 'node:crypto';

const exec = promisify(execFile);
const PORT = Number(process.env.PORT ?? 8787);
const DATA = process.env.DATA_DIR ?? join(process.cwd(), 'data');
const MAX_CLIP_BYTES = 2 * 1024 * 1024 * 1024;
mkdirSync(DATA, { recursive: true });
const safe = (s) => String(s).replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 80);
const clipPath = (show, clip) => join(DATA, safe(show), `${safe(clip)}.mp4`);
const filmPath = (show) => join(DATA, safe(show), 'directors-cut.mp4');
const metaPath = (show) => join(DATA, safe(show), 'job.json');
const jobs = new Map();
function loadMeta(show) {
  if (jobs.has(show)) return jobs.get(show);
  try { const m = JSON.parse(readFileSync(metaPath(show), 'utf8')); jobs.set(show, m); return m; }
  catch { return null; }
}
function saveMeta(show, m) { mkdirSync(join(DATA, safe(show)), { recursive: true }); jobs.set(show, m); writeFileSync(metaPath(show), JSON.stringify(m, null, 2)); }
const json = (res, code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' }).end(JSON.stringify(obj)); };

async function hasAudio(file) {
  try { const { stdout } = await exec('ffprobe', ['-v', 'error', '-select_streams', 'a', '-show_entries', 'stream=index', '-of', 'csv=p=0', file]); return stdout.trim().length > 0; }
  catch { return false; }
}

async function render(showId, plan, base) {
  const dir = join(DATA, safe(showId)); mkdirSync(dir, { recursive: true });
  const parts = [];
  for (const [i, s] of plan.segments.entries()) {
    const src = clipPath(showId, s.clipId);
    if (!existsSync(src)) throw new Error(`missing uploaded clip ${s.clipId}`);
    const part = join(dir, `part${i}.mp4`);
    const dur = Math.max(0.1, (s.endSec ?? 0) - (s.startSec ?? 0));
    const W = process.env.FILM_WIDTH ?? 1080, H = process.env.FILM_HEIGHT ?? 1920;
    const vf = `scale=${W}:${H}:force_original_aspect_ratio=increase,crop=${W}:${H},fps=30,format=yuv420p`;
    const args = ['-y', '-ss', String(s.startSec ?? 0), '-i', src];
    if (await hasAudio(src)) args.push('-t', String(dur), '-vf', vf, '-map', '0:v:0', '-map', '0:a:0');
    else args.push('-f', 'lavfi', '-i', 'anullsrc=channel_layout=stereo:sample_rate=48000', '-t', String(dur), '-vf', vf, '-map', '0:v:0', '-map', '1:a:0');
    args.push('-c:v', 'libx264', '-preset', 'ultrafast', '-crf', '23', '-c:a', 'aac', '-ar', '48000', '-ac', '2', '-shortest', part);
    await exec('ffmpeg', args, { maxBuffer: 64 * 1024 * 1024 });
    parts.push(part);
  }
  const list = join(dir, 'list.txt');
  writeFileSync(list, parts.map((p) => `file '${p}'`).join('\n'));
  await exec('ffmpeg', ['-y', '-f', 'concat', '-safe', '0', '-i', list, '-c', 'copy', '-movflags', '+faststart', filmPath(showId)], { maxBuffer: 64 * 1024 * 1024 });
  const { stdout } = await exec('ffprobe', ['-v', 'error', '-show_entries', 'format=duration,size', '-of', 'json', filmPath(showId)]);
  const fmt = JSON.parse(stdout).format;
  return { stage: 'ready', showId, artist: plan.artist, cut: plan.cut ?? 'directors', fanAngles: plan.segments.length,
    clipIds: plan.segments.map((s) => s.clipId), filmUrl: `${base}/films/${safe(showId)}.mp4`,
    durationSec: Number(fmt.duration), sizeBytes: Number(fmt.size), renderedAt: new Date().toISOString() };
}

createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  const base = `${req.headers['x-forwarded-proto'] ?? 'http'}://${req.headers.host}`;
  const seg = url.pathname.split('/').filter(Boolean);
  if (req.method === 'GET' && url.pathname === '/health') return json(res, 200, { ok: true, service: 'concertit-film-pipeline' });
  if (req.method === 'PUT' && seg[0] === 'jobs' && seg[2] === 'clips' && seg.length === 4) {
    const dest = clipPath(seg[1], seg[3]); mkdirSync(join(DATA, safe(seg[1])), { recursive: true });
    let bytes = 0; const out = createWriteStream(dest);
    req.on('data', (c) => { bytes += c.length; if (bytes > MAX_CLIP_BYTES) req.destroy(); });
    req.pipe(out);
    out.on('finish', () => json(res, 200, { ok: true, clipId: seg[3], bytes }));
    out.on('error', (e) => json(res, 500, { error: String(e) }));
    return;
  }
  if (req.method === 'POST' && url.pathname === '/render') {
    let body = ''; req.on('data', (c) => body += c); req.on('end', async () => {
      try {
        const plan = JSON.parse(body);
        if (!plan.showId || !Array.isArray(plan.segments) || !plan.segments.length) return json(res, 422, { error: 'showId + segments required' });
        const hash = createHash('sha256').update(JSON.stringify(plan.segments.map((s) => s.clipId))).digest('hex').slice(0, 16);
        const existing = loadMeta(plan.showId);
        if (existing?.stage === 'ready' && existing.hash === hash && existsSync(filmPath(plan.showId)))
          return json(res, 200, { ...existing, filmUrl: `${base}/films/${safe(plan.showId)}.mp4` });
        if (existing?.stage === 'splicing' && existing.hash === hash) return json(res, 202, existing);
        const job = { stage: 'splicing', showId: plan.showId, hash, fanAngles: plan.segments.length, startedAt: new Date().toISOString() };
        saveMeta(plan.showId, job); json(res, 202, job);
        render(plan.showId, plan, base)
          .then((done) => saveMeta(plan.showId, { ...done, hash }))
          .catch((e) => saveMeta(plan.showId, { stage: 'failed', showId: plan.showId, hash, error: String(e.message ?? e) }));
      } catch (e) { json(res, 422, { error: String(e.message ?? e) }); }
    });
    return;
  }
  if (req.method === 'GET' && seg[0] === 'jobs' && seg.length === 2) {
    const m = loadMeta(seg[1]); if (!m) return json(res, 404, { stage: 'unknown' });
    return json(res, 200, m.stage === 'ready' ? { ...m, filmUrl: `${base}/films/${safe(seg[1])}.mp4` } : m);
  }
  if (req.method === 'GET' && seg[0] === 'films' && seg.length === 2) {
    const file = filmPath(seg[1].replace(/\.mp4$/, ''));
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
}).listen(PORT, () => console.log(`concertit film-pipeline on :${PORT}, data ${DATA}`));
