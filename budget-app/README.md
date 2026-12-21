# Budget App

Personal budgeting web app, built to replace a spreadsheet used for years. It installs on the iPhone home screen like a native app, works from a desktop browser too, and answers three questions: **how much did I spend today, how is the month going against the budget, and where will my savings and debts be at year end.**

<p align="center">
  <img src="docs/screenshots/home-iphone.png" width="24%" alt="Home on iPhone">
  <img src="docs/screenshots/spesa-rapida-iphone.png" width="24%" alt="Quick expense">
  <img src="docs/screenshots/per-voce-iphone.png" width="24%" alt="Expenses by line item">
</p>

> All screenshots use made-up data (`src/preview.tsx`). The interface is in Italian, the app's working language.

## The problem

The spreadsheet worked for planning, not for tracking: expenses piled up on the phone and were entered at month end, when they could no longer inform any decision. The goal was a tool that makes logging instant and keeps the comparison with the budget always in sight, **while keeping the spreadsheet's planning model** (same categories, same accounts, compatible import and export).

## What it does

| Area | Features |
|---|---|
| **Home** | Spent today vs daily budget, month-to-date "growing surplus" with projection, weekly daily log, goals at a glance, period analysis (month, quarter, year to date, full year, custom) |
| **Expenses** | Two-tap entry (amount → recent category), movements grouped by day, swipe to delete with undo, **by line item** view with remaining budget and "to fix" list, **recurring** expenses that post themselves |
| **Budget** | Year × month × line item grid, new categories, copy from the previous year, negative values allowed (true-ups) |
| **Targets** | Savings, investments and debts: opening balance, contributions, monthly compounded return, year-end estimate vs goal |
| **Data** | Excel import/export (own long format + legacy format), JSON backup with idempotent restore, reset with confirmation |
| **Offline** | Local copy of the data and a queue for expenses entered without a connection, sent when back online with no duplicates |

<p align="center">
  <img src="docs/screenshots/target-desktop.png" width="48%" alt="Targets">
  <img src="docs/screenshots/budget-desktop.png" width="48%" alt="Budget">
</p>

## Design decisions

- **Logic separated and tested.** Everything that is a calculation (budget/actual/forecast matrices, variance, balance, projections, recurrences, offline queue, Excel import) lives in `src/domain/` as pure functions covered by 84 tests. Screens only format. The same code powers the [MCP server](../budget-mcp/).
- **Explicit business rules.** Amounts are always positive; the category gives the sign. Savings and investments are not income but *set-asides*: they come out of the salary, so the balance is `real income − set-asides − expenses`. Details in [docs/architecture.md](docs/architecture.md).
- **Security in the database.** Every row has `user_id = auth.uid()` and Postgres Row Level Security filters everything server-side: the client key is public by design, and sign-ups are closed.
- **Zero cost.** Supabase (Postgres + Auth) and Cloudflare Workers on free tiers; no charting library (hand-written SVG), no custom backend.
- **Entry speed first.** Quick add is one tap away from every screen and from the home-screen icon shortcut (`?add=1`); recently used categories come first.
- **Idempotent where it matters.** Recurrences with a `unique(rule_id, date)` constraint, offline queue with ids generated on the phone and upserts, backup restore with upserts: two devices open at the same time never create duplicates.

## Stack

Vite · React 19 · TypeScript · Tailwind CSS 4 · shadcn/ui · Supabase (Postgres, Auth, RLS) · Cloudflare Workers (static assets) · Vitest · SheetJS · PWA with service worker.

## Structure

```
src/domain/           pure, tested logic (budget, daily, recurring, offline, backup, excel, report)
src/data/             single access point to Supabase (repo.ts, load.ts), local cache and offline queue
src/pages/            screens: Home, Expenses, Budget, Targets, Data, Login
src/components/       SVG charts, quick add, by-line-item view, motion
supabase/migrations/  SQL schema with Row Level Security
mcp/                  MCP server for the month-end analysis (see ../budget-mcp)
public/               PWA manifest, service worker, iPhone icons and splash screens
```

## Running locally

```bash
cp .env.example .env.local      # Supabase project URL + publishable key
npm install
npm run dev                     # app: http://localhost:5173
                                # preview with made-up data, no login: /preview.html
npm test                        # 84 tests on the logic
```

Database: run the files in `supabase/migrations/` in order in the Supabase SQL Editor, create the user and close sign-ups.

Deploy: Cloudflare Workers connected to the repository, build `npm test && npm run build`, deploy `npx wrangler deploy` (`wrangler.jsonc`); `VITE_SUPABASE_URL` and `VITE_SUPABASE_ANON_KEY` must be build-time variables.
