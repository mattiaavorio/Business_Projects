# Server MCP · analisi di fine mese

Server MCP locale (stdio) e **solo lettura**: entra su Supabase come l'utente dell'app (la RLS resta attiva)
e restituisce i numeri già calcolati da `src/domain/report.ts` (testato), così l'analisi usa le stesse regole dell'app.

## Configurazione (una volta)
1. `.env.local` c'è già (URL + publishable key).
2. Copia `.env.mcp.local.example` in `.env.mcp.local` e scrivi email e password dell'app. Il file è ignorato da git (`*.local`).
3. Riapri Claude Code nella cartella del progetto e approva il server `budget-app` (è in `.mcp.json`). `/mcp` mostra se è connesso.

Prova senza Claude: `node mcp/smoke.mjs` (elenca gli strumenti e chiama `coverage`).

## Strumenti
| Nome | Cosa restituisce |
|---|---|
| `coverage` | oggi, ultimo mese chiuso, anni con budget e mesi con movimenti |
| `month_report` | analisi del mese (default: ultimo chiuso): budget vs actual mese e YTD, mese prima / anno prima, scostamenti per voce, da sistemare, fisse/variabili, spese per giorno, top spese, serie dell'anno, chiusura stimata, obiettivi |
| `transactions` | movimenti di un periodo, con ricerca |
| `categories` | piano dei conti |

## Uso
`/fine-mese` (oppure `/fine-mese 2027 1`) in Claude Code: legge il report e pubblica un artifact privato con l'analisi.

## Claude Desktop (anche Cowork)
- Server: in `claude_desktop_config.json`, quello che apre Impostazioni → Sviluppatore → "Modifica configurazione"
  , voce `budget-app` con percorsi assoluti:
  `"command": "C:\\Program Files\\nodejs\\node.exe"`, `"args": ["C:\\dev\\Budget-APP\\node_modules\\tsx\\dist\\cli.mjs", "C:\\dev\\Budget-APP\\mcp\\server.ts"]`.
  Dopo una modifica: chiudere Claude Desktop dalla tray (non solo la finestra) e riaprirlo.
- Skill: sorgente in `mcp/skill/fine-mese/SKILL.md`. Pacchetto da caricare (Impostazioni → Capabilities → Skills → Upload):
  `mcp/fine-mese.zip`, si rigenera con
  `python -c "import zipfile; zipfile.ZipFile('mcp/fine-mese.zip','w').write('mcp/skill/fine-mese/SKILL.md','fine-mese/SKILL.md')"`.
- In Desktop/Cowork basta scrivere "analisi di fine mese" (o "fine mese di gennaio 2027").
