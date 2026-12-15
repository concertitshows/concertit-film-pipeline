-- ConcertIt Phase A target schema (Postgres). The pilot server uses the
-- equivalent single-instance JSON store in security.mjs; migrate to this
-- when >1 instance. Constraints are the invariants.
create table if not exists shows (
  id text primary key,               -- 128-bit random, never sequential
  status text not null check (status in ('draft','scheduled','live','ended','upload_window','finalized','archived')),
  token_epoch int not null default 0, -- bump = revoke all attendee sessions
  access_until timestamptz,
  created_at timestamptz not null default now()
);
create table if not exists one_time_codes (
  id text primary key,
  code_hash text not null unique,     -- HMAC-SHA256(normalized code, pepper); plaintext never stored
  hint text not null,                 -- first 3 chars, support only
  show_id text not null references shows(id),
  role text not null check (role in ('organizer','attendee','viewer')),
  batch_label text,
  status text not null default 'active' check (status in ('active','redeemed','revoked','expired')),
  expires_at timestamptz,
  redeemed_at timestamptz,
  created_at timestamptz not null default now()
);
create table if not exists entitlements (
  id text primary key,
  show_id text not null references shows(id),
  role text not null check (role in ('organizer','attendee','viewer')),
  device_id text,
  status text not null default 'active' check (status in ('active','revoked')),
  expires_at timestamptz not null,
  created_at timestamptz not null default now()
);
create table if not exists sessions (
  token_hash text primary key,        -- SHA-256 of 256-bit opaque token
  entitlement_id text not null references entitlements(id),
  show_id text not null references shows(id),
  role text not null,
  device_id text,
  epoch int not null,
  expires_at timestamptz not null
);
create table if not exists group_passes (
  id text primary key, show_id text not null references shows(id),
  seats int not null check (seats between 2 and 50),
  invite_hash text not null unique,   -- hashed 128-bit invite token
  created_at timestamptz not null default now()
);
create table if not exists group_seats (  -- pre-created N rows: row count IS the limit
  pass_id text not null references group_passes(id),
  seat_no int not null,
  entitlement_id text references entitlements(id),
  primary key (pass_id, seat_no)
);
create table if not exists audit_log (
  id bigint generated always as identity primary key,
  ts timestamptz not null default now(),
  event text not null, show_id text, actor_hash text, detail jsonb
);
-- Atomic redemption (exactly one winner under concurrency):
--   update one_time_codes set status='redeemed', redeemed_at=now()
--    where code_hash=$1 and status='active'
--      and (expires_at is null or expires_at>now()) returning *;
--   -- 0 rows => identical 'invalid_or_used' response (no oracle)
-- Atomic seat claim:
--   update group_seats set entitlement_id=$2 where pass_id=$1 and entitlement_id is null
--     and seat_no=(select min(seat_no) from group_seats
--                   where pass_id=$1 and entitlement_id is null for update skip locked);
