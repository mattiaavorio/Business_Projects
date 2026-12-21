-- Rendimento annuo stimato (%) per gli obiettivi Target (es. Investimenti): stima la crescita del saldo nell'anno.
-- Da eseguire una volta nel SQL Editor di Supabase. Senza, Target funziona ma il campo rendimento non si salva.
alter table public.goals add column if not exists rate numeric(6,3);
