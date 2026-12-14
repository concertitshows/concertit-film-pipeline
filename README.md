# ConcertIt automatic AI film pipeline

The final splice is always automatic — never a manual one-off edit.

1. Show ends (`endsAtMs` passed, or status `processing`).
2. App auto-runs `runAllFilmPipelines` on launch and on every new clip
   (`concertit-app/src/lib/filmPipeline.ts`): selects verified fan angles
   only, AI-scores them (subject/stability/audio/duration), collapses
   near-duplicate moments, caps the demo film at the best 6 angles
   (Mario Show: 6 of ~50 uploads), builds the Director's Cut edit plan.
3. App POSTs the plan to `EXPO_PUBLIC_FILM_PIPELINE_URL/render`.
4. This worker (`render.mjs`, ffmpeg) normalizes every angle to portrait
   1080×1920/30fps/AAC and splices them in timeline order into one MP4 +
   manifest. Verified Dec 14, 2026 on 6 generated clips → 12.0s film.
5. Job state persists on-device; My Shows (Past) shows fan-angle count +
   film stage, then the finished film player when `ready`. Idempotent:
   a ready film re-renders only if the selected angles change.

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
- Existing accounts cannot host this: Expo EAS Hosting = Cloudflare Workers
  (no fs/ffmpeg), Netlify site is manual-zip static (functions: 6MB payload,
  no deploy access here), Vercel/Cloudflare not connected, GitHub Actions has
  no unauthenticated ingress for phone uploads.
- Free path: Render free web service ($0, no card, 512MB, sleeps 15min idle,
  5GB/mo bandwidth, ephemeral disk) via Dockerfile/render.yaml at 720x1280.
  Needs: free Render account (concertitshows@gmail.com) + repo/image source,
  then set EXPO_PUBLIC_FILM_PIPELINE_URL in EAS preview env and rebuild APK.
  Production: paid container + object storage (R2/S3) before pilot scale.
