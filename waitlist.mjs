// ConcertIt waitlist signups: record + instant welcome email via Resend.
// Env: RESEND_API_KEY (required to send), WAITLIST_FROM (default
// "ConcertIt <hello@concertitshows.com>"), WAITLIST_NOTIFY (default
// concertitshows@gmail.com). Without a key, signups still record and the
// endpoint returns emailSent:false so the site can fall back to mailto.
import { appendFileSync, existsSync, mkdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/;
const clean = (v, max = 200) => String(v ?? '').replace(/[\r\n<>]/g, ' ').trim().slice(0, max);

export function normalizeSignup(b = {}) {
  const kind = b.kind === 'artist' ? 'artist' : 'fan';
  const email = clean(b.email, 254).toLowerCase();
  if (!EMAIL_RE.test(email)) return { error: 'valid email required' };
  return {
    kind,
    email,
    name: clean(b.name || b.artist, 120),
    wants: clean(b.wants, 300),
    shows: clean(b.shows, 300),
    at: new Date().toISOString(),
  };
}

export function welcomeEmail(s) {
  // Never reflect user-supplied text into a DKIM-signed email: an attacker
  // could otherwise use the form to send arbitrary text from our domain.
  if (s.kind === 'artist') {
    return {
      subject: "You're in — ConcertIt artist early access",
      text: `Hi there,

You're in. Thanks for requesting ConcertIt artist early access.

ConcertIt turns your fans' phones into one multi-angle concert film — artist-authorized, synced automatically, and you keep 60% of every $9.99 film while receiving the film free.

What happens next: our first pilots run in January 2027. We'll reach out before then to talk through your next shows, authorization, and how the door QR works. Nothing is posted or sold without your approval.

Reply to this email any time — a real person reads it.

Film a moment. Live the night. Relive it all.

— Diego, ConcertIt
concertitshows.com`,
    };
  }
  return {
    subject: "You're in — welcome to ConcertIt",
    text: `Hi there,

You're in — welcome to the ConcertIt waitlist.

ConcertIt lets everyone at an artist-authorized show film in the app, then syncs every angle into one multi-angle concert film you can relive after the night ends.

What happens next: our first pilots run in January 2027. We'll email you when the first shows are announced.

Reply to this email any time — a real person reads it.

Film a moment. Live the night. Relive it all.

— Diego, ConcertIt
concertitshows.com`,
  };
}

export function notifyEmail(s) {
  return {
    subject: `ConcertIt ${s.kind} waitlist signup: ${s.email}`,
    text: `New ${s.kind} signup\n\nName: ${s.name || '(none)'}\nEmail: ${s.email}\n${s.kind === 'artist' ? `Next shows: ${s.shows || '(none)'}` : `Want ConcertIt at: ${s.wants || '(none)'}`}\nAt: ${s.at}\n`,
  };
}

export class WaitlistStore {
  constructor(dataDir) {
    this.file = join(dataDir, 'waitlist.jsonl');
    mkdirSync(dataDir, { recursive: true });
  }
  record(s) {
    appendFileSync(this.file, JSON.stringify(s) + '\n');
  }
  list() {
    if (!existsSync(this.file)) return [];
    return readFileSync(this.file, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l));
  }
}

async function sendResend(apiKey, msg) {
  const r = await fetch('https://api.resend.com/emails', {
    method: 'POST',
    headers: { Authorization: `Bearer ${apiKey}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(msg),
    signal: AbortSignal.timeout(8000),
  });
  if (!r.ok) throw new Error(`resend ${r.status}: ${(await r.text()).slice(0, 200)}`);
  return r.json();
}

export async function handleSignup(store, body, env = process.env, sender = sendResend) {
  const s = normalizeSignup(body);
  if (s.error) return { status: 422, body: { error: s.error } };
  // Dedupe: a repeat signup for the same email+kind gets no second
  // welcome email, so the form can't be used to bomb an inbox.
  if (store.list().some((r) => r.email === s.email && r.kind === s.kind)) {
    return { status: 201, body: { ok: true, recorded: true, duplicate: true, emailSent: false } };
  }
  store.record(s);
  const from = env.WAITLIST_FROM || 'ConcertIt <hello@concertitshows.com>';
  const notify = env.WAITLIST_NOTIFY || 'concertitshows@gmail.com';
  if (!env.RESEND_API_KEY) return { status: 201, body: { ok: true, recorded: true, emailSent: false, reason: 'sender_not_configured' } };
  const w = welcomeEmail(s);
  const n = notifyEmail(s);
  let emailSent = false;
  try {
    await sender(env.RESEND_API_KEY, { from, to: [s.email], reply_to: 'hello@concertitshows.com', subject: w.subject, text: w.text });
    emailSent = true;
  } catch { /* fall through: recorded, generic reason only */ }
  let notifySent = false;
  try {
    await sender(env.RESEND_API_KEY, { from, to: [notify], reply_to: s.email, subject: n.subject, text: n.text });
    notifySent = true;
  } catch { /* a failed notification must not mask a sent welcome */ }
  return { status: 201, body: { ok: true, recorded: true, emailSent, notifySent, ...(emailSent ? {} : { reason: 'send_failed' }) } };
}
