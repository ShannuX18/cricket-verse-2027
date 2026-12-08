create table if not exists public.cv_rooms (
  room_code text primary key check (room_code ~ '^[a-z0-9]{4}$'),
  room_kind text not null check (room_kind in ('ipl', 'trn')),
  -- Current server versions store the SHA-256 digest of a browser-held host credential here.
  host_id text not null,
  host_name text not null default 'Host',
  state jsonb,
  presence jsonb not null default '{}'::jsonb,
  is_open boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  last_host_seen_at timestamptz
);

create index if not exists cv_rooms_open_updated_idx
  on public.cv_rooms (is_open, updated_at desc);

alter table public.cv_rooms enable row level security;
-- The backend uses the Supabase service-role key. Do not expose that key in the browser.
-- No public table policies are required for this server-mediated design.
