# Architecture and calculation rules

## Flow

```mermaid
flowchart LR
  subgraph Client["Web app (PWA)"]
    UI["pages/ + components/"] --> Hook["useAppData"]
    Hook --> Repo["data/repo.ts"]
    Hook --> Local["data/local.ts<br/>cache + offline queue"]
    UI --> Domain["domain/<br/>pure logic"]
  end
  Repo --> Load["data/load.ts"]
  Load --> SB[("Supabase<br/>Postgres + RLS")]
  MCP["mcp/server.ts"] --> Load
  MCP --> Domain
  Claude["Claude"] -->|MCP stdio| MCP
```

- `src/domain/` knows nothing about React or Supabase: it takes rows and returns numbers. It is the only place with business rules, and the part that is tested.
- `src/data/repo.ts` is the only module that writes to Supabase; `load.ts` reads everything and receives the client from outside, so both the app and the MCP server use it.

## Data model

| Table | Content |
|---|---|
| `categories` | Type (Entrate = income / Uscite = expenses) › Group › Category › Line item; key = code (`100-008`; categories created in the app get `900-xxx`) |
| `budgets` | One amount per year × month × line item |
| `transactions` | Date, line item, amount (always ≥ 0), note, recurring rule that generated it (if any) |
| `recurring_rules` | Cadence (monthly, quarterly, yearly), day, start/end, `generated_until` |
| `forecast_adjustments` | One-off adjustments to the budget |
| `goals` | Per line item and year: opening balance, year-end goal, annual return % |

Every table has `user_id default auth.uid()` and RLS policies `user_id = auth.uid()` for reads and writes.

## Rules

**Sign.** Amounts are positive; the category type gives the sign. The only exception: the budget can be negative (a true-up that brings money back from savings).

**Real income and set-asides.** Line items in the "Entrate Invisibili" group (savings, investments) are not income: they are money set aside from the salary.

```
balance = real income − set-asides − expenses
```

In the general views they carry the sign of an expense; only Targets shows them as accumulation.

**Forecast and outlook.** Forecast = budget + one-off adjustments. Outlook (year-end estimate) = actuals for closed months, the higher of forecast and actual for the current month, forecast for future months.

**Active month.** The "as of today" month of a year is the calendar month, but if there are later movements (a year planned ahead) it is the last month with movements.

**Daily budget and surplus.** Daily budget = month's expense budget / days in the month. Surplus on day *d* = daily budget × *d* − expenses up to *d*; after today it is a projection with no further spending.

**By line item.** For each line item in the period, remainder = budget − actual: for expenses "still spendable" or "over budget", for set-asides "still to set aside", for income "still to collect". The summary adds up the surplus on items under budget and the overspend on the others: how much needs to be moved.

**Targets.** A balance that starts from the opening balance and accumulates contributions (actuals up to the last recorded month, then budget). For investments the annual return is compounded monthly; for debts the outstanding balance drops with each instalment. Progress = (balance now − opening) / (goal − opening).

**Recurring.** On open, the app creates the occurrences due up to today. `generated_until` prevents a generated and then deleted expense from reappearing; `unique(rule_id, date)` prevents duplicates across two devices.

**Offline.** Expenses entered without a connection get a uuid on the phone and go into a local queue; when the connection returns they are sent with an upsert on the id, so a repeated send never duplicates anything.

## Tests

`npm test`: 84 tests on `src/domain/`, all with made-up data: matrices and totals, variance, by line item, targets and goals, daily view, recurrences, offline queue, backup, Excel import/export (round trip), month-end report.
