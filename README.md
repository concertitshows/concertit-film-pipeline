# ConcertIt automatic AI film pipeline

The final splice is always automatic — never a manual one-off edit.

1. Show ends (`endsAtMs` passed, or status `processing`).
2. App auto-runs `runAllFilmPipelines` on launch and on every new clip
   (`concertit-app/src/lib/filmPipeline.ts`): selects verified fan angles
   only, AI-scores them (subject/stability/audio/duration), collapses
   near-duplicate moments, caps the demo film at the best 6 angles
   (Mario Show: 6 of ~50 uploads), builds the Director's Cut edit plan.
3. App POSTs the plan to `EXPO_PUBLIC_FILM_PIPELINE_URL/render`. Segments:
   `{clipId, startSec, endSec, score, timelineStartMs, capturedAtMs,
   durationSec}` where **`timelineStartMs` is the epoch ms of source time 0**
   (capture start), so a segment's master start is
   `timelineStartMs + startSec*1000` (`capturedAtMs` = fallback capture start).
4. This worker (`server.mjs`, ffmpeg) builds the film professionally:
   - **Best-shot scoring from the actual media** per clip and per ~1s window:
     sampled-frame sharpness (Laplacian variance), exposure, contrast,
     saturation, motion/stability, black/frozen rejection, audio
     RMS/clipping/silence, resolution/fps (app `score` is only a 15% prior).
   - **Audio sync refinement**: 100Hz mono onset-envelope cross-correlation
     vs the best anchor angle, ±3s around the timestamp prediction, applied
     only on a confident peak; `syncOffsetMs`/`syncConfidence` per clip.
   - **Master-timeline partition**: overlapping angles never replay a moment;
     best covering angle per interval (1s grid + angle boundaries, incumbent
     hysteresis), adjacent wins merged, shots <2.5s absorbed by a covering
     neighbour, gaps spliced out (film = covered moments, no black gaps).
   - **Render**: portrait `FILM_WIDTH`×`FILM_HEIGHT` (default 720×1280),
     30fps H.264 crf21 veryfast, AAC 48k, 80ms audio crossfades at cuts,
     two-pass loudnorm (-14 LUFS) + limiter, 0.15s film head/tail trim,
     faststart, sequential ffmpeg (512MB-safe). <1 usable clip fails the job;
     never a placeholder.
   - Job JSON exposes `analysis` (per-clip probe, score breakdown, windows,
     sync) and `chosenSegments` (timeline/source ranges + score). Idempotency
     hash includes pipeline version + full timeline metadata + clip sizes, so
     old cached films re-render after a pipeline upgrade.
5. Job state persists on-device; My Shows (Past) shows fan-angle count +
   film stage, then the finished film player when `ready`.

## Remaining to go live
- Host this worker + clip upload storage, set
  `EXPO_PUBLIC_FILM_PIPELINE_URL` in the app build. Until then jobs advance
  to `splicing` with the final edit plan stored and auto-retry on launch.
- Diego's 6 Mario clips live only on his Samsung (no backend upload yet),
  so no real Mario film exists until the worker/upload endpoint is hosted
  and the app uploads the selected angles automatically.

## Worker (server.mjs) + hosting — Dec 14, 2026
- `server.mjs`: PUT clip bytes → POST /render → poll GET /jobs/:showId →
  GET /films/:showId.mp4 (Range). App uploads selected angles automatically
  (`filmPipeline.ts`), idempotent per angle set. Dockerfile + render.yaml included.
- Verified end-to-end locally Dec 14: 6 synthetic angles (mixed portrait/
  landscape, one silent) uploaded over HTTP → ready in ~5s → 12.02s film,
  1080x1920/30 H.264 + AAC 48k, segment order frame-checked, Range 206,
  repeat render returned cached ready job.
- Sync/best-shot verified Dec 14 (pipeline `2.0.0-sync-bestshot`): synthetic
  sharp (master 0–8s) + blurred (true 2–10s, clock +700ms wrong) + black
  (4–12s) + shaky (1–9s) angles sharing one audio pattern over HTTP →
  9.73s film (10s covered − 0.3s edge trim, not the 32s sum), sharp won the
  overlap, blurred only its unique tail, sync offset recovered exactly
  −700ms (confidence 0.96), black rejected, shaky stability penalised;
  sequential clips with a 2s gap → 5.73s film with the gap recorded;
  timeline-metadata change busts the cache and re-syncs; missing/black-only
  jobs fail. Output 720×1280/30 H.264 + AAC 48k, faststart, Range 206.
- Existing accounts cannot host this: Expo EAS Hosting = Cloudflare Workers
  (no fs/ffmpeg), Netlify site is manual-zip static (functions: 6MB payload,
  no deploy access here), Vercel/Cloudflare not connected, GitHub Actions has
  no unauthenticated ingress for phone uploads.
- Free path: Render free web service ($0, no card, 512MB, sleeps 15min idle,
  5GB/mo bandwidth, ephemeral disk) via Dockerfile/render.yaml at 720x1280.
  Needs: free Render account (concertitshows@gmail.com) + repo/image source,
  then set EXPO_PUBLIC_FILM_PIPELINE_URL in EAS preview env and rebuild APK.
  Production: paid container + object storage (R2/S3) before pilot scale.

## Backend-first film (v3.0.0, Diego Dec 14)
Rendering triggers on upload-complete/finalize in the background, never by
opening My Shows. Tap = `GET /shows/:showId/film`
`{status:none|pending|running|ready|failed, filmUrl, jobHash, clipCount, clipIds, durationSec}`
and play `filmUrl` (Range/206; same URL for Download/Share/Email).
`POST /shows/:showId/finalize {artist,cut,segments}` is idempotent on
jobHash = show + sorted segments (clip ids + clip bytes + timeline) +
render version: same clip set returns the stored film, no re-render.
`POST /shows/:showId/film/retry` re-renders only failed/changed (stored
plan reused when body empty). Film file is hash-versioned
`/films/:showId/:jobHash.mp4`.
LIMIT: free Render disk is ephemeral — clips/film/metadata survive only
until spin-down/redeploy/restart; after that status reports failed and
the app re-uploads missing clips + re-finalizes once in background.
Durable object storage (e.g. Cloudflare R2) is the next step and needs
Diego's itemized yes before any signup/spend. Never store user films in
the public GitHub repo.

## Phase A security (v3.6.0, local — not deployed)
- `AUTH_MODE=optional` (default, Mario-safe) | `enforce` (token required except `demo-*`) | `off`.
  Present-but-invalid tokens always rejected. Roles viewer < attendee < organizer, show-scoped.
- One-time codes: `POST /v1/admin/code-batches` (Bearer `ADMIN_TOKEN`) returns plaintext once;
  only HMAC hashes stored. `POST /v1/entitlements/redeem {code,deviceId}` burns the code forever
  and returns a 256-bit opaque session token (SHA-256 stored). `GET /v1/me`.
  Admin: `POST /v1/admin/tokens`, `/v1/admin/entitlements/:id/revoke`, `/v1/admin/shows/:id/revoke-all` (epoch bump).
- Env: `ADMIN_TOKEN`, `CODE_PEPPER`, `CORS_ORIGINS` (comma list; unset = no CORS grant),
  `MAX_CLIP_BYTES` (default 1 GiB), `RATE_*`, `FFMPEG_TIMEOUT_MS`, `LOG_SALT`.
- Rate limits/quotas, security headers, structured JSON logs (hashed IPs), 256 KB JSON cap,
  mp4-family upload check, ffprobe container/codec/stream allowlist, ffmpeg protocol whitelist
  + timeouts, metadata stripped on final mux. Target Postgres model: `schema.sql`.
- Tests: `node --test security.test.mjs`.
- Before pilot deploy: set `AUTH_MODE=enforce`, `ADMIN_TOKEN`, `CODE_PEPPER`, `CORS_ORIGINS`;
  app must send `Authorization: Bearer <sessionToken>`.
