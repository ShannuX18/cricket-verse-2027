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

create or replace function public.claim_auction_franchise(
  p_room_code text,
  p_team_index integer,
  p_franchise_index integer,
  p_player_id text,
  p_state jsonb,
  p_presence jsonb,
  p_host_name text,
  p_updated_at timestamptz
)
returns boolean
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $$
declare
  current_state jsonb;
  current_engine jsonb;
  proposed_engine jsonb;
  team_entry record;
  owner_entry jsonb;
  team_owners jsonb;
  team_base integer;
begin
  select state into current_state
  from public.cv_rooms
  where room_code = p_room_code and room_kind = 'ipl' and is_open
  for update;

  if not found then
    return false;
  end if;

  current_engine := coalesce(current_state->'engine', current_state->'client', current_state);
  if coalesce(current_engine->>'phase', '') <> 'wait'
    and not coalesce(current_engine->'gone' @> to_jsonb(p_team_index), false) then
    return false;
  end if;

  if not exists (
    select 1
    from jsonb_array_elements(coalesce(current_engine->'teams', '[]'::jsonb))
      with ordinality as teams(team, team_position)
    where team_position = p_team_index + 1
      and coalesce(nullif(team->>'bs', '')::integer, (team_position - 1)::integer) = p_franchise_index
  ) then
    return false;
  end if;

  for team_entry in
    select team, team_position
    from jsonb_array_elements(coalesce(current_engine->'teams', '[]'::jsonb))
      with ordinality as teams(team, team_position)
  loop
    team_base := coalesce(nullif(team_entry.team->>'bs', '')::integer,
      (team_entry.team_position - 1)::integer);
    if team_base <> p_franchise_index then
      continue;
    end if;

    if jsonb_typeof(team_entry.team->'ns') = 'array'
      and jsonb_array_length(team_entry.team->'ns') > 0 then
      team_owners := team_entry.team->'ns';
    elsif nullif(team_entry.team->>'pk', '') is not null then
      team_owners := jsonb_build_array(jsonb_build_object('pk', team_entry.team->>'pk'));
    else
      team_owners := '[]'::jsonb;
    end if;

    for owner_entry in select value from jsonb_array_elements(team_owners)
    loop
      if owner_entry->>'pk' is distinct from p_player_id then
        return false;
      end if;
    end loop;
  end loop;

  proposed_engine := coalesce(p_state->'engine', p_state->'client', p_state);
  if not exists (
    select 1
    from jsonb_array_elements(coalesce(proposed_engine->'teams', '[]'::jsonb))
      with ordinality as teams(team, team_position)
    where coalesce(nullif(team->>'bs', '')::integer, (team_position - 1)::integer) = p_franchise_index
      and (
        (jsonb_typeof(team->'ns') = 'array'
          and exists (
            select 1
            from jsonb_array_elements(team->'ns') as owners(owner)
            where owner->>'pk' = p_player_id
          ))
        or team->>'pk' = p_player_id
      )
  ) then
    return false;
  end if;

  update public.cv_rooms
  set state = p_state,
      presence = p_presence,
      host_name = p_host_name,
      is_open = coalesce(proposed_engine->>'phase', '') <> 'done',
      updated_at = p_updated_at
  where room_code = p_room_code and room_kind = 'ipl';

  return found;
end;
$$;

revoke all on function public.claim_auction_franchise(
  text, integer, integer, text, jsonb, jsonb, text, timestamptz
) from public, anon, authenticated;
grant execute on function public.claim_auction_franchise(
  text, integer, integer, text, jsonb, jsonb, text, timestamptz
) to service_role;

alter table public.cv_rooms enable row level security;
-- The backend uses the Supabase service-role key. Do not expose that key in the browser.
-- No public table policies are required for this server-mediated design.
