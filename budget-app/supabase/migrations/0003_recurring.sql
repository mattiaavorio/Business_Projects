-- Spese/entrate ricorrenti che si registrano da sole alla scadenza (affitto, palestra, bonus…).
-- L'app, a ogni apertura, crea le transazioni scadute fino a oggi e aggiorna generated_until.
-- transactions.rule_id + unique(rule_id, date): anche con iPhone e PC aperti insieme la stessa scadenza
-- non viene mai registrata due volte (le spese inserite a mano hanno rule_id null e non sono toccate).
-- Da eseguire una volta nel SQL Editor di Supabase.

create table if not exists public.recurring_rules (
  id              uuid primary key default gen_random_uuid(),
  user_id         uuid not null default auth.uid() references auth.users on delete cascade,
  code            text not null,
  amount          numeric(12,2) not null check (amount >= 0),
  note            text not null default '',
  cadence         text not null check (cadence in ('monthly', 'quarterly', 'yearly')),
  day             int  not null check (day between 1 and 31),
  start_date      date not null,
  end_date        date,
  generated_until date,
  active          boolean not null default true,
  created_at      timestamptz not null default now(),
  foreign key (user_id, code) references public.categories (user_id, code) on update cascade
);

alter table public.recurring_rules enable row level security;
drop policy if exists own_rows on public.recurring_rules;
create policy own_rows on public.recurring_rules for all to authenticated
  using (user_id = auth.uid()) with check (user_id = auth.uid());

alter table public.transactions add column if not exists rule_id uuid references public.recurring_rules (id) on delete set null;
alter table public.transactions drop constraint if exists transactions_rule_date;
alter table public.transactions add constraint transactions_rule_date unique (rule_id, date);
