# Budget MCP · month-end analysis with Claude

A [Model Context Protocol](https://modelcontextprotocol.io) server that connects the [Budget App](../budget-app/) to Claude. At month end you just ask for the "month-end analysis": Claude reads the numbers from the server and publishes a report with an assessment, variances, charts and suggestions for the next month.

The code lives in the app folder because it reuses the same logic:
[`budget-app/mcp/server.ts`](../budget-app/mcp/server.ts) (server) · [`budget-app/src/domain/report.ts`](../budget-app/src/domain/report.ts) (calculations, tested) · [`budget-app/src/data/load.ts`](../budget-app/src/data/load.ts) (data loading, shared with the app).

## Why an MCP server

A language model handed raw transactions tends to add up badly, mix up signs and reinvent the rules. Here the roles are split:

- **The server calculates.** Budget vs actual, variance by line item, balance, projections and goals come from the same tested functions the app uses, with the same rules (set-asides excluded from income, sign given by the category, closed vs current month).
- **Claude interprets and explains.** It picks what to highlight, explains anomalies by looking at the underlying transactions, suggests actions and builds the page.

```mermaid
sequenceDiagram
  actor U as User
  participant C as Claude
  participant S as budget-app MCP
  participant DB as Supabase (RLS)
  U->>C: "month-end analysis"
  C->>S: coverage()
  S->>DB: sign in as the user, read
  S-->>C: today, last closed month, months with data
  C->>S: month_report(2026, 11)
  S-->>C: computed report (JSON)
  C->>S: transactions(...) to explain an overspend
  C-->>U: report published as a page (artifact)
```

## Tools

| Tool | Input | Returns |
|---|---|---|
| `coverage` | — | today's date, last closed month, years with a budget, months with transactions |
| `month_report` | `year?`, `month?` (default: last closed month) | the month's report, see below |
| `transactions` | `from`, `to`, `search?` | readable transactions (type, group, category, line item, signed amount, note, recurring flag) |
| `categories` | — | chart of accounts |

All declared with `readOnlyHint`: the server never writes.

### What `month_report` contains

- month and year to date: income, expenses, set-asides, balance — budget, actual and variance;
- comparison with the previous month (December of the prior year for January) and with the same month of the prior year;
- categories and line items with a status (spendable, over budget, to set aside…), the line items **to fix**, and how much surplus is available to cover them;
- fixed vs variable expenses, spending by day and by weekday, the largest variable expenses;
- monthly series for the year (actuals up to the month, budget), expenses by category, year-end estimate vs annual budget;
- savings, investment and debt goals: balance at month end, year-end estimate, gap to goal;
- data checks (unknown codes, future-dated transactions).

Full example generated from made-up data: [docs/month_report.example.json](docs/month_report.example.json). Field names and labels are in Italian, like the app. An excerpt:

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

As Claude reads it: *expenses came in 60 € under budget, but Restaurants is 186 € over; the other line items leave 246 € of surplus, so the overspend is covered without touching savings.*

## The month-end report

The instructions for Claude come in two forms with the same content:

- Claude Code command [`/fine-mese [year] [month]`](../budget-app/.claude/commands/fine-mese.md);
- Claude Desktop / Cowork skill [`fine-mese`](../budget-app/mcp/skill/fine-mese/SKILL.md), uploaded as a zip.

Report sections: summary · the month in numbers · to fix · where the money went · pace · the year · goals · next month. One fixed rule: Claude uses only the report's numbers and never recalculates them. The report is written in Italian, like the app.

## Security

- **Read-only**, no write tools.
- **Signs in as the user**, with email and password in a local file ignored by git: the database's Row Level Security stays on, so the server sees exactly what the user sees in the app.
- **Local**: stdio transport, launched by Claude on the user's own machine; no open ports.
- Logs go to stderr only (stdout is reserved for the protocol).

## Installation

```bash
cd budget-app
npm install
cp .env.example .env.local                  # Supabase URL + publishable key
cp .env.mcp.local.example .env.mcp.local    # the app's email and password
node mcp/smoke.mjs                          # check: lists the tools and calls coverage
```

**Claude Code** — the server is already declared in `budget-app/.mcp.json`: open the folder and approve it (`/mcp` shows its status).

**Claude Desktop / Cowork** — in Settings → Developer → *Edit config*, add it with absolute paths:

```json
{
  "mcpServers": {
    "budget-app": {
      "command": "C:\\Program Files\\nodejs\\node.exe",
      "args": ["<path>\\budget-app\\node_modules\\tsx\\dist\\cli.mjs", "<path>\\budget-app\\mcp\\server.ts"]
    }
  }
}
```

then restart Desktop and upload the skill (Settings → Capabilities → Skills).

## Technical choices

- **Official SDK** `@modelcontextprotocol/sdk`, `McpServer` + `StdioServerTransport`, input schemas with zod.
- **TypeScript without a build step**: started with `tsx`, so the server imports the app's `src/domain/` modules directly.
- **60-second data cache**: a report calls several tools in a row, with a single database read.
- **Schema-tolerant**: if a migration has not been run (goals, recurring rules, return rate), it reads without those columns instead of failing.
- **Tests**: `src/domain/report.test.ts` covers closed and current months, the previous month across a year boundary, line items to fix, fixed vs variable, the year's series and goals.

## Next step

Publish the server as a **remote connector** (Streamable HTTP on Cloudflare Workers, OAuth sign-in) so it can be used from claude.ai and the iPhone app as well, with nothing to install on the computer.
