# Architettura e regole di calcolo

## Flusso

```mermaid
flowchart LR
  subgraph Client["Web app (PWA)"]
    UI["pages/ + components/"] --> Hook["useAppData"]
    Hook --> Repo["data/repo.ts"]
    Hook --> Local["data/local.ts<br/>cache + coda offline"]
    UI --> Domain["domain/<br/>logica pura"]
  end
  Repo --> Load["data/load.ts"]
  Load --> SB[("Supabase<br/>Postgres + RLS")]
  MCP["mcp/server.ts"] --> Load
  MCP --> Domain
  Claude["Claude"] -->|MCP stdio| MCP
```

- `src/domain/` non conosce né React né Supabase: riceve righe, restituisce numeri. È l'unica parte con regole di business, ed è quella testata.
- `src/data/repo.ts` è l'unico punto che scrive su Supabase; `load.ts` legge tutto e riceve il client da fuori, così lo usano sia l'app sia il server MCP.

## Modello dei dati

| Tabella | Contenuto |
|---|---|
| `categories` | Tipo (Entrate/Uscite) › Gruppo › Categoria › Voce, chiave = codice (`100-008`; quelle create nell'app `900-xxx`) |
| `budgets` | Un importo per anno × mese × voce |
| `transactions` | Data, voce, importo (sempre ≥ 0), nota, eventuale regola ricorrente che l'ha generata |
| `recurring_rules` | Cadenza (mensile, trimestrale, annuale), giorno, inizio/fine, `generated_until` |
| `forecast_adjustments` | Rettifiche one-off al budget |
| `goals` | Per voce e anno: saldo iniziale, obiettivo di fine anno, rendimento annuo % |

Ogni tabella ha `user_id default auth.uid()` e policy RLS `user_id = auth.uid()` per lettura e scrittura.

## Regole

**Segno.** Gli importi sono positivi; il segno lo dà il tipo della categoria. Unica eccezione: il budget può essere negativo (un conguaglio che riporta soldi dai risparmi).

**Entrate reali e accantonato.** Le voci del gruppo "Entrate Invisibili" (Risparmio, Investimenti) non sono entrate: sono soldi messi da parte dallo stipendio.

```
saldo = entrate reali − accantonato − uscite
```

Nelle viste generali compaiono con il segno di un'uscita; solo Target li mostra come accumulo.

**Forecast e outlook.** Forecast = budget + rettifiche one-off. Outlook (stima di chiusura) = actual nei mesi chiusi, nel mese in corso il maggiore tra forecast e già speso, forecast nei mesi futuri.

**Mese attivo.** Il mese "a oggi" di un anno è quello di calendario, ma se esistono movimenti più avanti (un anno pianificato in anticipo) conta l'ultimo mese con movimenti.

**Budget giornaliero e avanzo.** Budget giornaliero = budget delle uscite del mese / giorni del mese. Avanzo al giorno *d* = budget giornaliero × *d* − uscite fino a *d*; dopo oggi è una proiezione senza altre spese.

**Per voce.** Per ogni voce del periodo, residuo = budget − actual: per le uscite "spendibile" o "sforato", per gli accantonamenti "da mettere da parte", per le entrate "da incassare". Il riepilogo somma l'avanzo delle voci sotto budget e lo sforato delle altre: quanto c'è da spostare.

**Target.** Saldo che parte dal saldo iniziale e cumula i versamenti (actual fino all'ultimo mese registrato, poi budget). Per gli investimenti il rendimento annuo è capitalizzato mese per mese; per i debiti il residuo scende con le rate. Avanzamento = (saldo ora − inizio) / (obiettivo − inizio).

**Ricorrenti.** All'apertura l'app crea le occorrenze scadute fino a oggi. `generated_until` evita che una spesa generata e poi cancellata ricompaia; `unique(rule_id, date)` evita doppioni tra due dispositivi.

**Offline.** Le spese inserite senza rete ricevono un uuid sul telefono e finiscono in una coda locale; al ritorno della rete partono con upsert sull'id, quindi un invio ripetuto non duplica nulla.

## Test

`npm test`: 84 test su `src/domain/`, tutti con dati inventati: matrici e totali, scostamenti, per voce, target e obiettivi, giornaliero, ricorrenze, coda offline, backup, import/export Excel (round-trip), report di fine mese.
