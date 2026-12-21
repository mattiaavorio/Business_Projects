-- Obiettivi della pagina Target: per anno e categoria (Risparmio, Investimenti, Debito)
-- amount  = obiettivo annuo (accantonamento o rimborso)
-- opening = saldo a inizio anno (liquidità, portfolio versato, debito residuo)
-- Da eseguire una volta nel SQL Editor di Supabase.

create table if not exists public.goals (
  user_id uuid not null default auth.uid() references auth.users on delete cascade,
  year    int  not null check (year between 2000 and 2100),
  code    text not null,
  amount  numeric(12,2),
  opening numeric(12,2),
  primary key (user_id, year, code),
  foreign key (user_id, code) references public.categories (user_id, code) on update cascade
);

alter table public.goals enable row level security;
drop policy if exists own_rows on public.goals;
create policy own_rows on public.goals for all to authenticated
  using (user_id = auth.uid()) with check (user_id = auth.uid());
