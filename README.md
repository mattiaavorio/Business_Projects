# Business Projects

Personal projects at the intersection of finance, data and product: tools built for a real problem, used every day, together with the code and the decisions behind them.

| Project | What it solves | Stack |
|---|---|---|
| [**Budget App**](budget-app/) | Replaces a personal budgeting spreadsheet: expenses logged from the phone in seconds, yearly budget, variance by line item, savings and debt goals. Installable web app that also works offline. | React · TypeScript · Supabase · Cloudflare |
| [**Budget MCP**](budget-mcp/) | Brings the app's data into Claude: a read-only MCP server returns the month's analysis already computed, and Claude turns it into a report with charts at every month end. | Model Context Protocol · Node · TypeScript |

<p align="center">
  <img src="budget-app/docs/screenshots/home-desktop.png" width="62%" alt="Budget App, desktop home">
  <img src="budget-app/docs/screenshots/spesa-rapida-iphone.png" width="22%" alt="Budget App, quick expense on iPhone">
</p>

## Common thread

- **Numbers first, interface second.** Calculation rules live in pure, tested modules; the screens and the MCP server use them instead of re-implementing them.
- **Zero cost.** Free tiers of Supabase and Cloudflare, no paid services.
- **Personal data stays out of the code.** Screenshots and examples use made-up data; access to real data goes through the database's Row Level Security.
