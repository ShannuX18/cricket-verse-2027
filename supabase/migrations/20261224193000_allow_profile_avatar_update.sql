-- Allow signed-in users to update their own https avatar_url alongside display_name.
-- Existing check constraint on public.profiles already restricts avatar_url to NULL or '^https://'.
grant update (display_name, avatar_url) on table public.profiles to authenticated;
