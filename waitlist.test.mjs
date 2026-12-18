import assert from 'node:assert';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { WaitlistStore, handleSignup, welcomeEmail } from './waitlist.mjs';

const store = new WaitlistStore(mkdtempSync(join(tmpdir(), 'wl-')));
const sent = [];
const sender = async (key, msg) => { sent.push(msg); return { id: 'test' }; };

// fan signup sends welcome + notify
let out = await handleSignup(store, { kind: 'fan', name: 'Matt Bouck', email: 'MBouck17@gmail.com', wants: 'Shakedown' }, { RESEND_API_KEY: 'test' }, sender);
assert.equal(out.status, 201); assert.equal(out.body.emailSent, true);
assert.equal(sent.length, 2);
assert.deepEqual(sent[0].to, ['mbouck17@gmail.com']);
assert.match(sent[0].subject, /You're in/);
assert.match(sent[0].text, /Film a moment\. Live the night\. Relive it all\./);
assert.match(sent[0].text, /January 2027/);
assert.deepEqual(sent[1].to, ['concertitshows@gmail.com']);

// artist copy tailored
assert.match(welcomeEmail({ kind: 'artist', name: 'Cass', email: 'c@x.com' }).text, /60%/);

// invalid email rejected, not recorded
out = await handleSignup(store, { email: 'nope' }, { RESEND_API_KEY: 'test' }, sender);
assert.equal(out.status, 422);

// no key: recorded, emailSent false (site falls back to mailto)
out = await handleSignup(store, { kind: 'fan', email: 'a@b.com' }, {}, sender);
assert.equal(out.body.recorded, true); assert.equal(out.body.emailSent, false);
assert.equal(store.list().length, 2);

// duplicate signup: no second welcome, not re-recorded
const before = sent.length;
out = await handleSignup(store, { kind: 'fan', name: 'Matt', email: 'mbouck17@gmail.com' }, { RESEND_API_KEY: 'test' }, sender);
assert.equal(out.body.duplicate, true); assert.equal(sent.length, before);
assert.equal(store.list().length, 2);

// user text is never reflected into the welcome email
assert.ok(!welcomeEmail({ kind: 'fan', name: 'SPAMTEXT', wants: 'SPAMTEXT' }).text.includes('SPAMTEXT'));

// notify failure does not mask a sent welcome or leak error details
const flaky = async (key, msg) => { if (msg.to[0] === 'concertitshows@gmail.com') throw new Error('secret provider detail'); return { id: 'x' }; };
out = await handleSignup(store, { kind: 'fan', email: 'new@b.com' }, { RESEND_API_KEY: 'test' }, flaky);
assert.equal(out.body.emailSent, true); assert.equal(out.body.notifySent, false);
assert.ok(!JSON.stringify(out.body).includes('secret'));
console.log('waitlist tests pass');
