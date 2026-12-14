#!/usr/bin/env node
/**
 * ConcertIt automatic AI splice worker.
 * Input: edit-plan JSON {showId, artist, cut, segments:[{clipId,uri|path,startSec,endSec,score}]}
 * Output: one portrait 1080x1920 Director's Cut MP4 + manifest JSON.
 * Every segment is normalized (scale/crop portrait, 30fps, AAC 48k) then
 * concatenated in timeline order — the same flow for every show, no manual edit.
 * Usage: node render.mjs plan.json out.mp4
 * HTTP mode (app posts here): node render.mjs --serve 8787  (POST /render)
 */
import { execFileSync } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtempSync, readFileSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export function renderPlan(plan, outPath) {
  const segments = (plan.segments ?? []).filter((s) => s.path || (s.uri && existsSync(s.uri)));
  if (!segments.length) throw new Error('no renderable segments (clip files must be uploaded to the worker first)');
  const dir = mkdtempSync(join(tmpdir(), 'concertit-'));
  const parts = segments.map((s, i) => {
    const src = s.path ?? s.uri; const part = join(dir, `part${i}.mp4`);
    const dur = Math.max(0.1, (s.endSec ?? 0) - (s.startSec ?? 0));
    execFileSync('ffmpeg', ['-y', '-ss', String(s.startSec ?? 0), '-i', src, '-t', String(dur),
      '-vf', 'scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,fps=30,format=yuv420p',
      '-c:v', 'libx264', '-preset', 'veryfast', '-c:a', 'aac', '-ar', '48000', '-ac', '2', part],
      { stdio: 'pipe' });
    return part;
  });
  const list = join(dir, 'list.txt');
  writeFileSync(list, parts.map((p) => `file '${p}'`).join('\n'));
  execFileSync('ffmpeg', ['-y', '-f', 'concat', '-safe', '0', '-i', list, '-c', 'copy',
    '-movflags', '+faststart', outPath], { stdio: 'pipe' });
  const manifest = { showId: plan.showId, artist: plan.artist, cut: plan.cut ?? 'directors',
    fanAngles: segments.length, clipIds: segments.map((s) => s.clipId), film: outPath, renderedAt: new Date().toISOString() };
  writeFileSync(outPath.replace(/\.mp4$/, '.json'), JSON.stringify(manifest, null, 2));
  return manifest;
}

if (process.argv[2] === '--serve') {
  const port = Number(process.argv[3] ?? 8787);
  createServer((req, res) => {
    if (req.method !== 'POST' || req.url !== '/render') { res.writeHead(404).end(); return; }
    let body = ''; req.on('data', (c) => body += c); req.on('end', () => {
      try {
        const plan = JSON.parse(body);
        const out = join(process.cwd(), `${plan.showId}-directors-cut.mp4`);
        const m = renderPlan(plan, out);
        res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify({ ...m, filmUrl: out }));
      } catch (e) { res.writeHead(422, { 'Content-Type': 'application/json' }).end(JSON.stringify({ error: String(e.message ?? e) })); }
    });
  }).listen(port, () => console.log(`film-pipeline worker on :${port}`));
} else if (process.argv[2]) {
  const plan = JSON.parse(readFileSync(process.argv[2], 'utf8'));
  console.log(JSON.stringify(renderPlan(plan, process.argv[3] ?? 'directors-cut.mp4'), null, 2));
}
