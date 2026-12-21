-- Schema Budget APP (Supabase / Postgres)
-- Ogni riga appartiene a un utente (user_id = auth.uid()); RLS impedisce a chiunque altro di leggerla.
-- Importi sempre POSITIVI: il segno lo dà la categoria (kind = 'Entrate' | 'Uscite').

create table public.categories (
  user_id    uuid not null default auth.uid() references auth.users on delete cascade,
  code       text not null,                     -- es. '100-008'
  kind       text not null check (kind in ('Entrate', 'Uscite')),   -- Layer_1
  grp        text not null,                     -- Layer_2: Costi Fissi, Costi Variabili, Entrate Fisse...
  account    text not null,                     -- Casa, Tempo Libero...
  sub        text not null,                     -- Alimenti, Bar...
  sort       int  not null default 0,
  active     boolean not null default true,     -- disattiva invece di cancellare se ha storico
  primary key (user_id, code)
);

-- Budget: una riga per anno/mese/categoria
create table public.budgets (
  user_id uuid not null default auth.uid() references auth.users on delete cascade,
  year    int  not null check (year between 2000 and 2100),
  month   int  not null check (month between 1 and 12),
  code    text not null,
  amount  numeric(12,2) not null default 0,
  primary key (user_id, year, month, code),
  foreign key (user_id, code) references public.categories (user_id, code) on update cascade
);

-- Actuals: le transazioni inserite giorno per giorno
create table public.transactions (
  id         uuid primary key default gen_random_uuid(),
  user_id    uuid not null default auth.uid() references auth.users on delete cascade,
  date       date not null,
  code       text not null,
  amount     numeric(12,2) not null check (amount >= 0),
  note       text not null default '',
  created_at timestamptz not null default now(),
  foreign key (user_id, code) references public.categories (user_id, code) on update cascade
);
create index transactions_user_date on public.transactions (user_id, date);

-- Forecast = budget + rettifiche (one-off). amount può essere negativo (riduce).
create table public.forecast_adjustments (
  id         uuid primary key default gen_random_uuid(),
  user_id    uuid not null default auth.uid() references auth.users on delete cascade,
  year       int  not null,
  month      int  not null check (month between 1 and 12),
  code       text not null,
  amount     numeric(12,2) not null,
  note       text not null default '',
  created_at timestamptz not null default now(),
  foreign key (user_id, code) references public.categories (user_id, code) on update cascade
);

-- Obiettivi annuali (es. saldo a fine anno)
create table public.targets (
  user_id uuid not null default auth.uid() references auth.users on delete cascade,
  year    int  not null,
  saldo   numeric(12,2),
  primary key (user_id, year)
);

-- Row Level Security: ognuno vede e scrive solo le proprie righe
do $$
declare t text;
begin
  foreach t in array array['categories','budgets','transactions','forecast_adjustments','targets'] loop
    execute format('alter table public.%I enable row level security', t);
    execute format('create policy own_rows on public.%I for all to authenticated using (user_id = auth.uid()) with check (user_id = auth.uid())', t);
  end loop;
end $$;
