-- Cricket Verse 2027: Google Auth profiles, auction history, saved squads, and leaderboard
-- Note: Keeps existing public.cv_rooms table and its RLS/RPC design untouched.

create table if not exists public.profiles (
  id uuid primary key references auth.users (id) on delete cascade,
  email text,
  display_name text not null default 'Player' check (char_length(display_name) between 1 and 24),
  avatar_url text check (avatar_url is null or avatar_url ~ '^https://'),
  total_auctions integer not null default 0 check (total_auctions >= 0),
  total_wins integer not null default 0 check (total_wins >= 0),
  best_auction_points integer not null default 0 check (best_auction_points >= 0),
  best_team_rating numeric(5, 1) not null default 0 check (best_team_rating >= 0 and best_team_rating <= 100),
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists profiles_leaderboard_idx
  on public.profiles (total_wins desc, best_auction_points desc, best_team_rating desc);

create table if not exists public.auction_history (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.profiles (id) on delete cascade,
  room_code text check (room_code is null or room_code ~ '^[a-z0-9]{4}$'),
  mode text not null default 'mini' check (mode in ('mini', 'mega', 'real', 'solo')),
  franchise_code text not null check (char_length(franchise_code) between 2 and 6),
  franchise_name text not null check (char_length(franchise_name) between 1 and 60),
  finish_rank integer not null check (finish_rank between 1 and 10),
  total_players integer not null check (total_players between 1 and 10),
  won boolean not null default false,
  total_points integer not null default 0 check (total_points between 0 and 50000),
  base_points integer not null default 0 check (base_points between 0 and 50000),
  bonus_points integer not null default 0 check (bonus_points between 0 and 1000),
  team_rating numeric(5, 1) check (team_rating is null or (team_rating >= 0 and team_rating <= 100)),
  spent_lakhs integer not null default 0 check (spent_lakhs >= 0),
  squad_count integer not null default 0 check (squad_count between 0 and 40),
  squad jsonb not null default '[]'::jsonb
    check (jsonb_typeof(squad) = 'array' and jsonb_array_length(squad) <= 40),
  completed_at timestamptz not null default now()
);

create index if not exists auction_history_user_completed_idx
  on public.auction_history (user_id, completed_at desc);

create unique index if not exists auction_history_user_room_franchise_uidx
  on public.auction_history (user_id, room_code, franchise_code)
  where room_code is not null;

create table if not exists public.saved_squads (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.profiles (id) on delete cascade,
  name text not null check (char_length(name) between 1 and 40),
  franchise_code text check (franchise_code is null or char_length(franchise_code) between 2 and 6),
  franchise_name text not null check (char_length(franchise_name) between 1 and 60),
  total_points integer not null default 0 check (total_points between 0 and 50000),
  finish_rank integer check (finish_rank is null or finish_rank between 1 and 10),
  total_players integer check (total_players is null or total_players between 1 and 10),
  players jsonb not null default '[]'::jsonb
    check (jsonb_typeof(players) = 'array' and jsonb_array_length(players) <= 40),
  source_room_code text check (source_room_code is null or source_room_code ~ '^[a-z0-9]{4}$'),
  saved_date text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists saved_squads_user_created_idx
  on public.saved_squads (user_id, created_at desc);

-- Helper: safely extract display name and https avatar from auth.users row
create or replace function public.extract_profile_fields(u auth.users)
returns table (display_name text, avatar_url text)
language sql
immutable
set search_path = pg_catalog, public, pg_temp
as $$
  select
    left(
      coalesce(
        nullif(btrim(u.raw_user_meta_data->>'full_name'), ''),
        nullif(btrim(u.raw_user_meta_data->>'name'), ''),
        nullif(btrim(split_part(coalesce(u.email, ''), '@', 1)), ''),
        'Player'
      ),
      24
    ) as display_name,
    case
      when coalesce(u.raw_user_meta_data->>'avatar_url', '') ~ '^https://'
        then u.raw_user_meta_data->>'avatar_url'
      when coalesce(u.raw_user_meta_data->>'picture', '') ~ '^https://'
        then u.raw_user_meta_data->>'picture'
      else null
    end as avatar_url;
$$;

-- Trigger: auto-create profile row on new auth user (prevents duplicate creation)
create or replace function public.handle_new_user()
returns trigger
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $$
declare
  extracted record;
begin
  select * into extracted from public.extract_profile_fields(new);
  insert into public.profiles (id, email, display_name, avatar_url)
  values (new.id, new.email, extracted.display_name, extracted.avatar_url)
  on conflict (id) do nothing;
  return new;
end;
$$;

drop trigger if exists on_auth_user_created on auth.users;
create trigger on_auth_user_created
  after insert on auth.users
  for each row execute function public.handle_new_user();

-- Backfill any existing auth.users who signed in before this migration
insert into public.profiles (id, email, display_name, avatar_url)
select
  u.id,
  u.email,
  left(
    coalesce(
      nullif(btrim(u.raw_user_meta_data->>'full_name'), ''),
      nullif(btrim(u.raw_user_meta_data->>'name'), ''),
      nullif(btrim(split_part(coalesce(u.email, ''), '@', 1)), ''),
      'Player'
    ),
    24
  ),
  case
    when coalesce(u.raw_user_meta_data->>'avatar_url', '') ~ '^https://'
      then u.raw_user_meta_data->>'avatar_url'
    when coalesce(u.raw_user_meta_data->>'picture', '') ~ '^https://'
      then u.raw_user_meta_data->>'picture'
    else null
  end
from auth.users u
on conflict (id) do nothing;

-- Recompute aggregate profile stats strictly from auction_history
create or replace function public.recompute_profile_stats(p_user_id uuid)
returns void
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $$
begin
  update public.profiles p
  set
    total_auctions = s.total_auctions,
    total_wins = s.total_wins,
    best_auction_points = s.best_auction_points,
    best_team_rating = s.best_team_rating,
    updated_at = now()
  from (
    select
      count(*)::integer as total_auctions,
      count(*) filter (where won)::integer as total_wins,
      coalesce(max(total_points), 0)::integer as best_auction_points,
      coalesce(max(team_rating), 0)::numeric(5, 1) as best_team_rating
    from public.auction_history
    where user_id = p_user_id
  ) s
  where p.id = p_user_id;
end;
$$;

revoke all on function public.recompute_profile_stats(uuid) from public, anon, authenticated;

create or replace function public.on_auction_history_changed()
returns trigger
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $$
begin
  if tg_op = 'DELETE' then
    perform public.recompute_profile_stats(old.user_id);
    return old;
  end if;
  perform public.recompute_profile_stats(new.user_id);
  return new;
end;
$$;

drop trigger if exists trg_auction_history_stats on public.auction_history;
create trigger trg_auction_history_stats
  after insert or update or delete on public.auction_history
  for each row execute function public.on_auction_history_changed();

-- RPC: ensure current authenticated user has a profile row and sync missing avatar/email
create or replace function public.ensure_my_profile()
returns public.profiles
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $$
declare
  uid uuid := auth.uid();
  u auth.users;
  extracted record;
  result public.profiles;
begin
  if uid is null then
    raise exception 'Authentication required';
  end if;

  select * into u from auth.users where id = uid;
  if not found then
    raise exception 'User not found';
  end if;

  select * into extracted from public.extract_profile_fields(u);

  insert into public.profiles (id, email, display_name, avatar_url)
  values (uid, u.email, extracted.display_name, extracted.avatar_url)
  on conflict (id) do update
    set email = coalesce(excluded.email, public.profiles.email),
        avatar_url = coalesce(excluded.avatar_url, public.profiles.avatar_url),
        updated_at = now()
  returning * into result;

  return result;
end;
$$;

revoke all on function public.ensure_my_profile() from public, anon;
grant execute on function public.ensure_my_profile() to authenticated;

-- RPC: idempotently record or update a completed auction result for the signed-in user
create or replace function public.record_auction_result(
  p_room_code text,
  p_mode text,
  p_franchise_code text,
  p_franchise_name text,
  p_finish_rank integer,
  p_total_players integer,
  p_total_points integer,
  p_base_points integer,
  p_bonus_points integer,
  p_team_rating numeric,
  p_spent_lakhs integer,
  p_squad jsonb
)
returns public.auction_history
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $$
declare
  uid uuid := auth.uid();
  v_room text := nullif(lower(btrim(coalesce(p_room_code, ''))), '');
  v_mode text := case when p_mode in ('mini', 'mega', 'real', 'solo') then p_mode else 'mini' end;
  v_code text := upper(left(btrim(coalesce(p_franchise_code, '')), 6));
  v_name text := left(btrim(coalesce(p_franchise_name, '')), 60);
  v_rank integer := greatest(1, least(10, coalesce(p_finish_rank, 1)));
  v_total integer := greatest(v_rank, least(10, coalesce(p_total_players, 1)));
  v_squad jsonb := case when jsonb_typeof(p_squad) = 'array' then p_squad else '[]'::jsonb end;
  saved_row public.auction_history;
begin
  if uid is null then
    raise exception 'Authentication required';
  end if;
  if v_room is not null and v_room !~ '^[a-z0-9]{4}$' then
    v_room := null;
  end if;
  if v_code = '' or v_name = '' then
    raise exception 'Invalid franchise details';
  end if;
  if jsonb_array_length(v_squad) > 40 then
    raise exception 'Squad exceeds maximum allowed size';
  end if;

  perform public.ensure_my_profile();

  if v_room is not null then
    insert into public.auction_history (
      user_id, room_code, mode, franchise_code, franchise_name,
      finish_rank, total_players, won,
      total_points, base_points, bonus_points, team_rating,
      spent_lakhs, squad_count, squad, completed_at
    )
    values (
      uid, v_room, v_mode, v_code, v_name,
      v_rank, v_total, (v_rank = 1),
      greatest(0, least(50000, coalesce(p_total_points, 0))),
      greatest(0, least(50000, coalesce(p_base_points, 0))),
      greatest(0, least(1000, coalesce(p_bonus_points, 0))),
      case when p_team_rating is null then null else greatest(0, least(100, p_team_rating)) end,
      greatest(0, coalesce(p_spent_lakhs, 0)),
      jsonb_array_length(v_squad),
      v_squad,
      now()
    )
    on conflict (user_id, room_code, franchise_code) where room_code is not null
    do update set
      finish_rank = excluded.finish_rank,
      total_players = excluded.total_players,
      won = excluded.won,
      total_points = excluded.total_points,
      base_points = excluded.base_points,
      bonus_points = excluded.bonus_points,
      team_rating = excluded.team_rating,
      spent_lakhs = excluded.spent_lakhs,
      squad_count = excluded.squad_count,
      squad = excluded.squad
    returning * into saved_row;
  else
    insert into public.auction_history (
      user_id, room_code, mode, franchise_code, franchise_name,
      finish_rank, total_players, won,
      total_points, base_points, bonus_points, team_rating,
      spent_lakhs, squad_count, squad, completed_at
    )
    values (
      uid, null, v_mode, v_code, v_name,
      v_rank, v_total, (v_rank = 1),
      greatest(0, least(50000, coalesce(p_total_points, 0))),
      greatest(0, least(50000, coalesce(p_base_points, 0))),
      greatest(0, least(1000, coalesce(p_bonus_points, 0))),
      case when p_team_rating is null then null else greatest(0, least(100, p_team_rating)) end,
      greatest(0, coalesce(p_spent_lakhs, 0)),
      jsonb_array_length(v_squad),
      v_squad,
      now()
    )
    returning * into saved_row;
  end if;

  return saved_row;
end;
$$;

revoke all on function public.record_auction_result(
  text, text, text, text, integer, integer, integer, integer, integer, numeric, integer, jsonb
) from public, anon;
grant execute on function public.record_auction_result(
  text, text, text, text, integer, integer, integer, integer, integer, numeric, integer, jsonb
) to authenticated;

-- Public-safe leaderboard RPC (never exposes email addresses)
create or replace function public.get_leaderboard(p_limit integer default 50)
returns table (
  user_id uuid,
  display_name text,
  avatar_url text,
  total_auctions integer,
  total_wins integer,
  best_auction_points integer,
  best_team_rating numeric(5, 1)
)
language sql
stable
security definer
set search_path = pg_catalog, public, pg_temp
as $$
  select
    p.id as user_id,
    p.display_name,
    p.avatar_url,
    p.total_auctions,
    p.total_wins,
    p.best_auction_points,
    p.best_team_rating
  from public.profiles p
  where p.total_auctions > 0 or p.best_auction_points > 0
  order by
    p.total_wins desc,
    p.best_auction_points desc,
    p.best_team_rating desc,
    p.created_at asc
  limit greatest(1, least(100, coalesce(p_limit, 50)));
$$;

revoke all on function public.get_leaderboard(integer) from public;
grant execute on function public.get_leaderboard(integer) to anon, authenticated;

-- Updated-at maintenance for profiles and saved_squads
create or replace function public.touch_updated_at()
returns trigger
language plpgsql
as $$
begin
  new.updated_at := now();
  return new;
end;
$$;

drop trigger if exists trg_profiles_updated_at on public.profiles;
create trigger trg_profiles_updated_at
  before update on public.profiles
  for each row execute function public.touch_updated_at();

drop trigger if exists trg_saved_squads_updated_at on public.saved_squads;
create trigger trg_saved_squads_updated_at
  before update on public.saved_squads
  for each row execute function public.touch_updated_at();

-- Row Level Security
alter table public.profiles enable row level security;
alter table public.auction_history enable row level security;
alter table public.saved_squads enable row level security;

-- Lock down profiles privileges: authenticated users can read own row and update display_name ONLY
revoke all on table public.profiles from anon, authenticated;
grant select on table public.profiles to authenticated;
grant update (display_name) on table public.profiles to authenticated;

drop policy if exists profiles_select_own on public.profiles;
create policy profiles_select_own on public.profiles
  for select to authenticated
  using (auth.uid() = id);

drop policy if exists profiles_update_own on public.profiles;
create policy profiles_update_own on public.profiles
  for update to authenticated
  using (auth.uid() = id)
  with check (auth.uid() = id);

-- Lock down auction_history: users can only read/delete their own records; inserts go through RPC
revoke all on table public.auction_history from anon, authenticated;
grant select, delete on table public.auction_history to authenticated;

drop policy if exists auction_history_select_own on public.auction_history;
create policy auction_history_select_own on public.auction_history
  for select to authenticated
  using (auth.uid() = user_id);

drop policy if exists auction_history_delete_own on public.auction_history;
create policy auction_history_delete_own on public.auction_history
  for delete to authenticated
  using (auth.uid() = user_id);

-- Lock down saved_squads: full CRUD strictly scoped to auth.uid() = user_id
revoke all on table public.saved_squads from anon, authenticated;
grant select, insert, update, delete on table public.saved_squads to authenticated;

drop policy if exists saved_squads_select_own on public.saved_squads;
create policy saved_squads_select_own on public.saved_squads
  for select to authenticated
  using (auth.uid() = user_id);

drop policy if exists saved_squads_insert_own on public.saved_squads;
create policy saved_squads_insert_own on public.saved_squads
  for insert to authenticated
  with check (auth.uid() = user_id);

drop policy if exists saved_squads_update_own on public.saved_squads;
create policy saved_squads_update_own on public.saved_squads
  for update to authenticated
  using (auth.uid() = user_id)
  with check (auth.uid() = user_id);

drop policy if exists saved_squads_delete_own on public.saved_squads;
create policy saved_squads_delete_own on public.saved_squads
  for delete to authenticated
  using (auth.uid() = user_id);
