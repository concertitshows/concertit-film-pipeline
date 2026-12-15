import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn } from 'node:child_process';
import { AuthStore, RateLimiter, generateCode, isWellFormedCode, normalizeCode } from './security.mjs';

test('codes: format, check char, normalization', () => {
  for (let i = 0; i < 200; i++) assert.ok(isWellFormedCode(generateCode()));
  assert.equal(normalizeCode('k7qx-9m2d'), 'K7QX9M2D');
  assert.equal(isWellFormedCode('AAAA-AAAA-AAAA-A'), false);
  assert.equal(isWellFormedCode('garbage'), false);
});

test('redeem is one-time; failures identical; session scoped + revocable', () => {
  const store = new AuthStore(mkdtempSync(join(tmpdir(), 'ci-auth-')), 'test-pepper');
  const [code] = store.createCodeBatch({ showId: 'show1', count: 1, role: 'viewer' });
  const out = store.redeem(code.toLowerCase(), 'dev1');
  assert.ok(out.sessionToken.length >= 40);
  assert.equal(store.redeem(code), null);            // burned forever
  assert.equal(store.redeem(generateCode()), null);  // unknown: same null
  const auth = store.authenticate(out.sessionToken);
  assert.deepEqual([auth.showId, auth.role], ['show1', 'viewer']);
  store.bumpShowEpoch('show1');
  assert.equal(store.authenticate(out.sessionToken), null); // revoke-all
  const t = store.issueDirectToken({ showId: 'show1', role: 'organizer' });
  assert.equal(store.authenticate(t.sessionToken).role, 'organizer');
  store.revokeEntitlement(t.entitlement.id);
  assert.equal(store.authenticate(t.sessionToken), null);
});

test('rate limiter windows', () => {
  let now = 0; const rl = new RateLimiter(() => now);
  assert.ok(rl.check('k', 2, 1000).ok); assert.ok(rl.check('k', 2, 1000).ok);
  assert.equal(rl.check('k', 2, 1000).ok, false);
  now = 1001; assert.ok(rl.check('k', 2, 1000).ok);
});

test('server: enforce mode, code flow, headers, Mario demo exempt', async () => {
  const data = mkdtempSync(join(tmpdir(), 'ci-srv-'));
  const port = 18787 + Math.floor(Math.random() * 500);
  const env = { ...process.env, PORT: String(port), DATA_DIR: data, AUTH_MODE: 'enforce',
    ADMIN_TOKEN: 'test-admin', CODE_PEPPER: 'test-pepper' };
  const child = spawn('node', [new URL('./server.mjs', import.meta.url).pathname], { env, stdio: 'pipe' });
  const base = `http://127.0.0.1:${port}`;
  try {
    for (let i = 0; i < 50; i++) { try { if ((await fetch(`${base}/health`)).ok) break; } catch {} await new Promise(r => setTimeout(r, 100)); }
    const health = await fetch(`${base}/health`);
    assert.equal(health.headers.get('x-content-type-options'), 'nosniff');
    assert.ok(health.headers.get('x-request-id'));
    // unauthenticated non-demo upload blocked; demo (Mario) allowed through auth
    const mp4 = Buffer.concat([Buffer.from([0,0,0,24]), Buffer.from('ftypisom'), Buffer.alloc(32)]);
    assert.equal((await fetch(`${base}/jobs/show1/clips/c1`, { method: 'PUT', body: mp4 })).status, 401);
    assert.equal((await fetch(`${base}/jobs/demo-mario/clips/c1`, { method: 'PUT', body: mp4 })).status, 200);
    // non-mp4 rejected
    assert.equal((await fetch(`${base}/jobs/demo-mario/clips/c2`, { method: 'PUT', body: Buffer.from('not a video at all......') })).status, 415);
    // admin creates codes; no admin token -> 401
    assert.equal((await fetch(`${base}/v1/admin/code-batches`, { method: 'POST', body: '{}' })).status, 401);
    const batch = await (await fetch(`${base}/v1/admin/code-batches`, { method: 'POST',
      headers: { Authorization: 'Bearer test-admin', 'Content-Type': 'application/json' },
      body: JSON.stringify({ showId: 'show1', count: 2, role: 'attendee' }) })).json();
    assert.equal(batch.codes.length, 2);
    const redeem = () => fetch(`${base}/v1/entitlements/redeem`, { method: 'POST',
      headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ code: batch.codes[0], deviceId: 'd1' }) });
    const ok = await redeem(); assert.equal(ok.status, 201);
    const { sessionToken } = await ok.json();
    assert.equal((await redeem()).status, 422); // one-time
    // token unlocks its show, not another
    assert.equal((await fetch(`${base}/jobs/show1/clips/c1`, { method: 'PUT', body: mp4, headers: { Authorization: `Bearer ${sessionToken}` } })).status, 200);
    assert.equal((await fetch(`${base}/jobs/other/clips/c1`, { method: 'PUT', body: mp4, headers: { Authorization: `Bearer ${sessionToken}` } })).status, 401);
    const me = await (await fetch(`${base}/v1/me`, { headers: { Authorization: `Bearer ${sessionToken}` } })).json();
    assert.equal(me.showId, 'show1');
  } finally { child.kill('SIGKILL'); }
});

test('group pass: seats atomic, full, rotate, release', () => {
  const store = new AuthStore(mkdtempSync(join(tmpdir(), 'ci-grp-')), 'test-pepper');
  const out = store.createGroupPass({ showId: 'show1', seats: 3 });
  assert.equal(out.groupPass.seatsClaimed, 1); // owner seat
  const a = store.claimGroupSeat(out.inviteToken, 'd2'); assert.ok(a.sessionToken);
  const b = store.claimGroupSeat(out.inviteToken, 'd3'); assert.ok(b.sessionToken);
  assert.equal(store.claimGroupSeat(out.inviteToken, 'd4').error, 'group_full');
  assert.equal(store.claimGroupSeat('bogus-token'), null);
  // rotate: old invite dead, new works after release
  const rot = store.rotateGroupInvite(out.groupPass.id, out.entitlement.id);
  assert.ok(rot.inviteToken !== out.inviteToken);
  assert.equal(store.claimGroupSeat(out.inviteToken, 'd5'), null);
  const seat = rot.groupPass.seats.find(s => s.status === 'claimed' && s.id !== rot.groupPass.seats[0].id);
  assert.ok(store.releaseGroupSeat(out.groupPass.id, seat.id, out.entitlement.id));
  assert.ok(store.claimGroupSeat(rot.inviteToken, 'd5').sessionToken);
  // non-owner cannot rotate/release
  assert.equal(store.rotateGroupInvite(out.groupPass.id, a.entitlement.id), null);
});
