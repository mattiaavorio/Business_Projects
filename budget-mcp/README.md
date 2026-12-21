# Budget MCP · analisi di fine mese con Claude

Server [Model Context Protocol](https://modelcontextprotocol.io) che collega la [Budget App](../budget-app/) a Claude. A fine mese basta chiedere "analisi di fine mese": Claude legge i numeri dal server e pubblica un report con giudizio, scostamenti, grafici e suggerimenti per il mese dopo.

Il codice sta nella cartella dell'app, perché riusa la stessa logica:
[`budget-app/mcp/server.ts`](../budget-app/mcp/server.ts) (server) · [`budget-app/src/domain/report.ts`](../budget-app/src/domain/report.ts) (calcoli, testati) · [`budget-app/src/data/load.ts`](../budget-app/src/data/load.ts) (lettura dati, condivisa con l'app).

## Perché un server MCP

Un modello linguistico che riceve le transazioni grezze tende a sommare male, a confondere i segni e a reinventare le regole. Qui i ruoli sono divisi:

- **Il server calcola.** Budget vs actual, scostamenti per voce, saldo, proiezioni e obiettivi escono dalle stesse funzioni testate che usa l'app, con le stesse regole (accantonamenti fuori dalle entrate, segno dato dalla categoria, mese chiuso o in corso).
- **Claude interpreta e racconta.** Sceglie cosa mettere in evidenza, spiega le anomalie andando a vedere i movimenti, propone azioni e costruisce la pagina.

```mermaid
sequenceDiagram
  actor U as Utente
  participant C as Claude
  participant S as budget-app MCP
  participant DB as Supabase (RLS)
  U->>C: "analisi di fine mese"
  C->>S: coverage()
  S->>DB: login come utente, lettura
  S-->>C: oggi, ultimo mese chiuso, mesi con dati
  C->>S: month_report(2026, 11)
  S-->>C: report calcolato (JSON)
  C->>S: transactions(...) per spiegare uno sforamento
  C-->>U: report pubblicato come pagina (artifact)
```

## Strumenti

| Strumento | Input | Restituisce |
|---|---|---|
| `coverage` | — | data di oggi, ultimo mese chiuso, anni con budget, mesi con movimenti |
| `month_report` | `year?`, `month?` (default: ultimo mese chiuso) | il report del mese, vedi sotto |
| `transactions` | `from`, `to`, `search?` | movimenti leggibili (tipo, gruppo, categoria, voce, importo con segno, nota, ricorrente) |
| `categories` | — | piano dei conti |

Tutti dichiarati `readOnlyHint`: il server non scrive nulla.

### Cosa contiene `month_report`

- mese e da inizio anno: entrate, uscite, accantonato, saldo — budget, actual e scarto;
- confronto con il mese prima (dicembre dell'anno prima per gennaio) e con lo stesso mese dell'anno prima;
- categorie e voci con stato (spendibile, sforato, da accantonare…), voci **da sistemare** e quanto avanza per coprirle;
- uscite fisse e variabili, spesa giorno per giorno e per giorno della settimana, le spese variabili più grandi;
- serie mensili dell'anno (actual fino al mese, budget), uscite per categoria, chiusura stimata vs budget dell'anno;
- obiettivi di risparmio, investimento e debito: saldo a fine mese, stima a fine anno, scarto dall'obiettivo;
- controlli sui dati (codici sconosciuti, movimenti futuri).

Esempio completo, generato con dati inventati: [docs/month_report.example.json](docs/month_report.example.json). Un estratto:

```json
{
  "monthLabel": "Nov", "closed": true, "movements": 21,
  "month_": {
    "budget": { "entrate": 2800, "uscite": 1630, "saldo": 470, "accantonato": 700 },
    "actual": { "entrate": 2800, "uscite": 1569.81, "saldo": 530.19, "accantonato": 700 }
  },
  "actions": [
    { "label": "Ristorante", "account": "Tempo Libero", "budget": 160, "actual": 346.31, "status": "sforato", "amount": 186.31 }
  ],
  "move": { "avanzo": 246.5, "sforato": 186.31 }
}
```

Letto da Claude: *uscite sotto budget di 60 €, ma la voce Ristorante è sforata di 186 €; le altre voci lasciano 246 € di avanzo, quindi lo sforamento è coperto senza toccare i risparmi.*

## Il report di fine mese

Le istruzioni per Claude sono in due forme, con lo stesso contenuto:

- comando di Claude Code [`/fine-mese [anno] [mese]`](../budget-app/.claude/commands/fine-mese.md);
- skill per Claude Desktop / Cowork [`fine-mese`](../budget-app/mcp/skill/fine-mese/SKILL.md), da caricare come zip.

Sezioni del report: in breve · numeri del mese · da sistemare · dove sono andati i soldi · ritmo · anno · obiettivi · per il mese prossimo. Regola fissa: Claude usa solo i numeri del report, senza ricalcolarli.

## Sicurezza

- **Sola lettura**, nessuno strumento di scrittura.
- **Entra come l'utente**, con email e password in un file locale ignorato da git: la Row Level Security del database resta attiva, quindi il server vede esattamente ciò che vede l'utente nell'app.
- **Locale**: trasporto stdio, avviato da Claude sul proprio computer; nessuna porta aperta.
- Log solo su stderr (stdout è riservato al protocollo).

## Installazione

```bash
cd budget-app
npm install
cp .env.example .env.local                  # URL Supabase + publishable key
cp .env.mcp.local.example .env.mcp.local    # email e password dell'app
node mcp/smoke.mjs                          # prova: elenca gli strumenti e chiama coverage
```

**Claude Code** — il server è già dichiarato in `budget-app/.mcp.json`: aprendo la cartella basta approvarlo (`/mcp` per lo stato).

**Claude Desktop / Cowork** — in Impostazioni → Sviluppatore → *Modifica configurazione*, aggiungere con percorsi assoluti:

```json
{
  "mcpServers": {
    "budget-app": {
      "command": "C:\\Program Files\\nodejs\\node.exe",
      "args": ["<percorso>\\budget-app\\node_modules\\tsx\\dist\\cli.mjs", "<percorso>\\budget-app\\mcp\\server.ts"]
    }
  }
}
```

poi riavviare Desktop e caricare la skill (Impostazioni → Capabilities → Skills).

## Scelte tecniche

- **SDK ufficiale** `@modelcontextprotocol/sdk`, `McpServer` + `StdioServerTransport`, schemi di input con zod.
- **TypeScript senza build**: avvio con `tsx`, così il server importa direttamente i moduli di `src/domain/` dell'app.
- **Cache di 60 secondi** sui dati: un report chiama più strumenti di fila, una sola lettura dal database.
- **Tollerante allo schema**: se una migrazione non è stata eseguita (obiettivi, ricorrenti, rendimento), legge senza quelle colonne invece di fallire.
- **Test**: `src/domain/report.test.ts` copre mese chiuso e in corso, mese precedente a cavallo d'anno, voci da sistemare, fisse/variabili, serie dell'anno e obiettivi.

## Prossimo passo

Pubblicare il server come **connettore remoto** (Streamable HTTP su Cloudflare Workers, login OAuth) per usarlo anche da claude.ai e dall'app iPhone, senza installare nulla sul computer.
