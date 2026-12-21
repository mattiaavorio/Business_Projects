// Genera un esempio di month_report con dati FINTI (gli stessi dell'anteprima): `node node_modules/tsx/dist/cli.mjs mcp/example.ts`
import { monthReport } from '../src/domain/report'
import type { BudgetRow, Category, Transaction } from '../src/domain/types'

const c = (code: string, kind: Category['kind'], grp: string, account: string, sub: string): Category => ({ code, kind, grp, account, sub, sort: 0, active: true })
const categories = [
  c('100-001', 'Entrate', 'Entrate Fisse', 'Stipendio', 'Stipendio'),
  c('100-003', 'Entrate', 'Entrate Invisibili', 'Risparmio', 'Risparmio'),
  c('100-004', 'Entrate', 'Entrate Invisibili', 'Investimenti', 'ETF'),
  c('100-010', 'Uscite', 'Costi Fissi', 'Casa', 'Affitto'),
  c('100-011', 'Uscite', 'Costi Fissi', 'Casa', 'Bollette'),
  c('100-012', 'Uscite', 'Costi Variabili', 'Casa', 'Alimenti'),
  c('100-013', 'Uscite', 'Costi Variabili', 'Trasporti', 'Carburante'),
  c('100-014', 'Uscite', 'Costi Variabili', 'Tempo Libero', 'Ristorante'),
]
const B: Record<string, number> = { '100-001': 2800, '100-003': 400, '100-004': 300, '100-010': 850, '100-011': 120, '100-012': 380, '100-013': 120, '100-014': 160 }
const Y = 2026
const budgets: BudgetRow[] = Object.entries(B).flatMap(([code, amount]) => Array.from({ length: 12 }, (_, i) => ({ year: Y, month: i + 1, code, amount })))
let seed = 7
const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647
const transactions: Transaction[] = []
for (let d = new Date(Date.UTC(Y, 0, 1)); d <= new Date(Date.UTC(Y, 10, 30)); d.setUTCDate(d.getUTCDate() + 1)) {
  const day = d.getUTCDate(), s = d.toISOString().slice(0, 10)
  const add = (code: string, amount: number, note = '') => transactions.push({ id: `${s}-${transactions.length}`, date: s, code, amount: Math.round(amount * 100) / 100, note })
  if (day === 1) add('100-010', 850)
  if (day === 10) { add('100-001', 2800); add('100-003', 400); add('100-004', 300) }
  if (day === 15) add('100-011', 95 + rnd() * 50)
  if (rnd() < 0.45) add('100-012', 8 + rnd() * 45, 'Spesa')
  if (rnd() < 0.12) add('100-013', 40 + rnd() * 30)
  if (rnd() < 0.15) add('100-014', 18 + rnd() * 50, 'Cena')
}
const goals = [{ year: Y, code: '100-003', amount: 9000, opening: 4000 }, { year: Y, code: '100-004', amount: 6000, opening: 2500, rate: 5 }]
console.log(JSON.stringify(monthReport({ categories, budgets, transactions, adjustments: [], goals }, Y, 11, '2026-12-05'), null, 2))
