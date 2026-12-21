// Solo sviluppo (npm run dev → /preview.html): l'app con dati FINTI, senza login, per gli screenshot.
// Non entra nella build (Vite costruisce solo index.html).
import { createRoot } from 'react-dom/client'
import './index.css'
import { Shell } from './App'
import type { AppData } from './data/repo'
import type { BudgetRow, Category, Transaction } from './domain/types'

const q = new URLSearchParams(location.search)
const theme = q.get('theme') === 'dark' ? 'dark' : 'light'
localStorage.setItem('theme', theme)
document.documentElement.dataset.theme = theme

const c = (code: string, kind: Category['kind'], grp: string, account: string, sub: string): Category => ({ code, kind, grp, account, sub, sort: 0, active: true })
const categories = [
  c('100-001', 'Entrate', 'Entrate Fisse', 'Stipendio', 'Stipendio'),
  c('100-002', 'Entrate', 'Entrate Variabili', 'Varie entrate', 'Varie entrate'),
  c('100-003', 'Entrate', 'Entrate Invisibili', 'Risparmio', 'Risparmio'),
  c('100-004', 'Entrate', 'Entrate Invisibili', 'Investimenti', 'ETF'),
  c('100-010', 'Uscite', 'Costi Fissi', 'Casa', 'Affitto'),
  c('100-011', 'Uscite', 'Costi Fissi', 'Casa', 'Bollette'),
  c('100-012', 'Uscite', 'Costi Variabili', 'Casa', 'Alimenti'),
  c('100-013', 'Uscite', 'Costi Variabili', 'Trasporti', 'Carburante'),
  c('100-014', 'Uscite', 'Costi Variabili', 'Tempo Libero', 'Ristorante'),
  c('100-015', 'Uscite', 'Costi Variabili', 'Tempo Libero', 'Abbonamenti'),
  c('100-016', 'Uscite', 'Costi Fissi', 'Debito', 'Rata auto'),
]
const B: Record<string, number> = { '100-001': 2800, '100-002': 100, '100-003': 400, '100-004': 300, '100-010': 850, '100-011': 120, '100-012': 380, '100-013': 120, '100-014': 160, '100-015': 40, '100-016': 250 }
const now = new Date(), Y = now.getFullYear()
const budgets: BudgetRow[] = Object.entries(B).flatMap(([code, amount]) => Array.from({ length: 12 }, (_, i) => ({ year: Y, month: i + 1, code, amount })))
let seed = 7
const rnd = () => ((seed = (seed * 16807) % 2147483647) / 2147483647)
const transactions: Transaction[] = []
const iso = (d: Date) => d.toISOString().slice(0, 10)
for (let d = new Date(Y, 0, 1, 12); d <= now; d.setDate(d.getDate() + 1)) {
  const day = d.getDate(), s = iso(d), add = (code: string, amount: number, note = '') => transactions.push({ id: `${s}-${transactions.length}`, date: s, code, amount: Math.round(amount * 100) / 100, note })
  if (day === 1) { add('100-010', 850); add('100-016', 250) }
  if (day === 10) { add('100-001', 2800); add('100-003', 400); add('100-004', 300) }
  if (day === 15) add('100-011', 95 + rnd() * 50)
  if (rnd() < 0.45) add('100-012', 8 + rnd() * 45, 'Spesa')
  if (rnd() < 0.12) add('100-013', 40 + rnd() * 30)
  if (rnd() < 0.15) add('100-014', 18 + rnd() * 50, 'Cena')
  if (day === 5) add('100-015', 12.99, 'Streaming')
}
const data: AppData = { categories, budgets, transactions, adjustments: [], targets: [], goals: [{ year: Y, code: '100-003', amount: 9000, opening: 4000, rate: null }, { year: Y, code: '100-004', amount: 6000, opening: 2500, rate: 5 }], goalsReady: true, rateReady: true, rules: [], rulesReady: true }

const app = { data, loading: false, error: null, reload: async () => {}, mutate: async () => {}, addTx: async () => 'ok', offline: false, pending: 0 } as unknown as Parameters<typeof Shell>[0]['app']
createRoot(document.getElementById('root')!).render(<Shell app={app} onSignOut={() => {}} />)
