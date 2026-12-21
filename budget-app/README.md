# Budget App

Web app per il budget personale, nata per sostituire un file Excel usato per anni. Si installa sulla Home dell'iPhone come un'app, si usa anche dal PC, e risponde a tre domande: **quanto ho speso oggi, come sta andando il mese rispetto al budget, dove arrivo a fine anno con risparmi e debiti.**

<p align="center">
  <img src="docs/screenshots/home-iphone.png" width="24%" alt="Home su iPhone">
  <img src="docs/screenshots/spesa-rapida-iphone.png" width="24%" alt="Spesa rapida">
  <img src="docs/screenshots/per-voce-iphone.png" width="24%" alt="Spese per voce">
</p>

> Tutte le immagini usano dati inventati (`src/preview.tsx`).

## Il problema

L'Excel funzionava per pianificare, non per registrare: le spese si accumulavano sul telefono e venivano inserite a fine mese, quando ormai non servivano più a decidere nulla. Serviva uno strumento che rendesse l'inserimento immediato e il confronto con il budget sempre visibile, **mantenendo il modello di pianificazione dell'Excel** (stesse categorie, stessi conti, import ed export compatibili).

## Cosa fa

| Area | Funzioni |
|---|---|
| **Home** | Speso oggi vs budget giornaliero, "avanzo che cresce" nel mese con proiezione, daily log settimanale, obiettivi in evidenza, analisi per periodo (mese, trimestre, da inizio anno, anno, personalizzato) |
| **Spese** | Inserimento in due tocchi (importo → categoria recente), movimenti per giorno, scorri per eliminare con annulla, vista **Per voce** con residuo e "da sistemare", spese **ricorrenti** che si registrano da sole |
| **Budget** | Griglia anno × mese × voce, nuove categorie, copia da anno precedente, valori negativi ammessi (conguagli) |
| **Target** | Risparmio, investimenti e debiti: saldo di partenza, versamenti, rendimento capitalizzato mese per mese, stima a fine anno vs obiettivo |
| **Dati** | Import/export Excel (formato verticale proprio + formato storico), backup JSON e ripristino idempotente, reset con conferma |
| **Offline** | Copia locale dei dati e coda delle spese inserite senza rete, inviate al ritorno della connessione senza doppioni |

<p align="center">
  <img src="docs/screenshots/target-desktop.png" width="48%" alt="Target">
  <img src="docs/screenshots/budget-desktop.png" width="48%" alt="Budget">
</p>

## Scelte di progetto

- **Logica separata e testata.** Tutto ciò che è un calcolo (matrici budget/actual/forecast, scostamenti, saldo, proiezioni, ricorrenze, coda offline, import Excel) sta in `src/domain/`, funzioni pure con 84 test. Le schermate formattano e basta. Lo stesso codice alimenta il [server MCP](../budget-mcp/).
- **Regole di business esplicite.** Gli importi sono sempre positivi e il segno lo dà la categoria. Risparmio e Investimenti non sono entrate ma *accantonamenti*: escono dallo stipendio, quindi il saldo è `entrate reali − accantonato − uscite`. Dettagli in [docs/architettura.md](docs/architettura.md).
- **Sicurezza nel database.** Ogni riga ha `user_id = auth.uid()` e la Row Level Security di Postgres filtra tutto lato server: la chiave nel client è pubblica per design, e le registrazioni sono chiuse.
- **Costo zero.** Supabase (Postgres + Auth) e Cloudflare Workers sul piano gratuito; nessuna libreria di grafici (SVG scritti a mano), nessun backend proprio.
- **Inserimento come priorità.** La spesa rapida è raggiungibile da ogni schermata e dalla scorciatoia dell'icona (`?add=1`); le categorie usate di recente vengono prima.
- **Idempotenza ovunque serva.** Ricorrenze con vincolo `unique(rule_id, date)`, coda offline con id generato sul telefono e upsert, ripristino del backup con upsert: due dispositivi aperti insieme non creano doppioni.

## Stack

Vite · React 19 · TypeScript · Tailwind CSS 4 · shadcn/ui · Supabase (Postgres, Auth, RLS) · Cloudflare Workers (static assets) · Vitest · SheetJS · PWA con service worker.

## Struttura

```
src/domain/        logica pura e testata (budget, daily, recurring, offline, backup, excel, report)
src/data/          unico accesso a Supabase (repo.ts, load.ts), cache locale e coda offline
src/pages/         schermate: Home, Spese, Budget, Target, Dati, Login
src/components/    grafici SVG, spesa rapida, vista per voce, movimento
supabase/migrations/  schema SQL con Row Level Security
mcp/               server MCP per l'analisi di fine mese (vedi ../budget-mcp)
public/            manifest PWA, service worker, icone e splash iPhone
```

## Avvio in locale

```bash
cp .env.example .env.local      # URL del progetto Supabase + publishable key
npm install
npm run dev                     # app: http://localhost:5173
                                # anteprima con dati finti, senza login: /preview.html
npm test                        # 84 test sulla logica
```

Database: eseguire in ordine i file di `supabase/migrations/` nel SQL Editor di Supabase, creare l'utente e chiudere le registrazioni.

Deploy: Cloudflare Workers collegato alla repo, build `npm test && npm run build`, deploy `npx wrangler deploy` (`wrangler.jsonc`); le variabili `VITE_SUPABASE_URL` e `VITE_SUPABASE_ANON_KEY` vanno tra quelle di build.
