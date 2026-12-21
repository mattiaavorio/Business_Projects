# MCP server · month-end analysis

Local (stdio), **read-only** MCP server: it signs in to Supabase as the app's user (RLS stays on)
and returns numbers already computed by `src/domain/report.ts` (tested), so the analysis follows the app's own rules.
Overview and design notes: [../../budget-mcp](../../budget-mcp/).

## Setup (once)
1. Create `.env.local` from `.env.example` (Supabase URL + publishable key).
2. Copy `.env.mcp.local.example` to `.env.mcp.local` and fill in the app's email and password. The file is ignored by git (`*.local`).
3. Open Claude Code in the project folder and approve the `budget-app` server (declared in `.mcp.json`). `/mcp` shows whether it is connected.

Check without Claude: `node mcp/smoke.mjs` (lists the tools and calls `coverage`).
Example output from made-up data: `node node_modules/tsx/dist/cli.mjs mcp/example.ts`.

## Tools
| Name | Returns |
|---|---|
| `coverage` | today, last closed month, years with a budget and months with transactions |
| `month_report` | the month's analysis (default: last closed month): budget vs actual for the month and YTD, previous month / prior year, variance by line item, items to fix, fixed vs variable, spending by day, top expenses, the year's series, year-end estimate, goals |
| `transactions` | transactions in a period, with search |
| `categories` | chart of accounts |

## Usage
`/fine-mese` (or `/fine-mese 2027 1`) in Claude Code: reads the report and publishes a private artifact with the analysis.

## Claude Desktop (including Cowork)
- Server: in `claude_desktop_config.json`, the file opened by Settings → Developer → "Edit config",
  add a `budget-app` entry with absolute paths:
  `"command": "C:\\Program Files\\nodejs\\node.exe"`, `"args": ["<path>\\budget-app\\node_modules\\tsx\\dist\\cli.mjs", "<path>\\budget-app\\mcp\\server.ts"]`.
  After a change, quit Claude Desktop from the system tray (not just the window) and reopen it.
- Skill: source in `mcp/skill/fine-mese/SKILL.md`. Package to upload (Settings → Capabilities → Skills → Upload):
  `mcp/fine-mese.zip`, rebuilt with
  `python -c "import zipfile; zipfile.ZipFile('mcp/fine-mese.zip','w').write('mcp/skill/fine-mese/SKILL.md','fine-mese/SKILL.md')"`.
- In Desktop/Cowork just write "analisi di fine mese" (or "fine mese di gennaio 2027").
