import { describe, expect, it } from 'vitest'
import { dataCoverage, monthReport, readableTransactions } from './report'
import type { BudgetRow, Category, Transaction } from './types'

const cat = (code: string, kind: 'Entrate' | 'Uscite', grp: string, account: string, sub = account): Category =>
  ({ code, kind, grp, account, sub, sort: 0, active: true })
const categories = [
  cat('S', 'Entrate', 'Entrate Fisse', 'Stipendio'),
  cat('R', 'Entrate', 'Entrate Invisibili', 'Risparmio'),
  cat('F', 'Uscite', 'Costi Fissi', 'Casa', 'Affitto'),
  cat('A', 'Uscite', 'Costi Variabili', 'Spesa', 'Alimenti'),
  cat('C', 'Uscite', 'Costi Variabili', 'Svago', 'Cene'),
]
const every = (code: string, amount: number): BudgetRow[] => Array.from({ length: 12 }, (_, i) => ({ year: 2027, month: i + 1, code, amount }))
const budgets = [...every('S', 2000), ...every('R', 300), ...every('F', 800), ...every('A', 400), ...every('C', 100)]
const tx = (id: string, date: string, code: string, amount: number, note = ''): Transaction => ({ id, date, code, amount, note })
const transactions = [
  tx('1', '2027-01-27', 'S', 2000),
  tx('2', '2027-01-01', 'F', 800),
  tx('3', '2027-01-04', 'A', 120), // lunedì
  tx('4', '2027-01-09', 'C', 150, 'compleanno'), // sabato
  tx('5', '2027-01-30', 'R', 300),
  tx('6', '2027-02-02', 'A', 50),
  tx('7', '2026-12-20', 'A', 90),
]
const data = { categories, budgets, transactions, adjustments: [], goals: [{ year: 2027, code: 'R', amount: 5000, opening: 1000 }] }

describe('report di fine mese', () => {
  const r = monthReport(data, 2027, 1, '2027-02-03')

  it('mese chiuso: budget vs actual e saldo dopo i risparmi', () => {
    expect(r.closed).toBe(true)
    expect(r.elapsed).toBe(31)
    expect(r.month_.actual).toEqual({ entrate: 2000, uscite: 1070, accantonato: 300, saldo: 630 })
    expect(r.month_.budget.uscite).toBe(1300)
    expect(r.month_.delta.uscite).toBe(-230)
  })

  it('mese prima = dicembre dell’anno prima', () => {
    expect(r.previous.month.uscite).toBe(90)
    expect(r.previous.sameMonthLastYear).toBeNull()
  })

  it('da sistemare: la voce sforata, e quanto avanza dalle altre', () => {
    expect(r.actions).toEqual([{ label: 'Cene', account: 'Svago', section: 'Uscite', budget: 100, actual: 150, status: 'sforato', amount: 50 }])
    expect(r.move).toEqual({ avanzo: 280, sforato: 50 })
  })

  it('uscite fisse separate dalle variabili; le più grandi sono solo variabili', () => {
    expect(r.spending.fixed).toBe(800)
    expect(r.spending.variable).toBe(270)
    expect(r.spending.top.map((t) => t.label)).toEqual(['Cene', 'Alimenti'])
    expect(r.spending.byWeekday.find((d) => d.day === 'Sab')?.total).toBe(150)
    expect(r.spending.daily[0]).toBe(800)
  })

  it('anno: actual fino al mese, chiusura stimata = actual + budget dei mesi dopo', () => {
    expect(r.year_.actual.uscite[1]).toBeNull()
    expect(r.year_.outlook.uscite).toBe(1070 + 11 * 1300)
    expect(r.year_.usciteByAccount.map((a) => a.account)).toEqual(['Casa', 'Spesa', 'Svago'])
  })

  it('obiettivi: saldo a fine mese dal saldo iniziale', () => {
    expect(r.goals).toEqual([expect.objectContaining({ label: 'Risparmio', balance: 1300, done: 300, target: 4000 })])
  })

  it('mese in corso: numeri parziali', () => {
    const p = monthReport(data, 2027, 2, '2027-02-03')
    expect(p.closed).toBe(false)
    expect(p.elapsed).toBe(3)
    expect(p.spending.perDay).toBe(16.67)
  })
})

describe('supporto all’analisi', () => {
  it('movimenti leggibili col segno delle viste generali', () => {
    const rows = readableTransactions(data, '2027-01-27', '2027-01-31')
    expect(rows.map((r) => [r.voce, r.importo])).toEqual([['Stipendio', 2000], ['Risparmio', -300]])
  })
  it('anni e mesi con dati', () => {
    expect(dataCoverage(data)).toEqual([
      { year: 2026, hasBudget: false, monthsWithMovements: [12] },
      { year: 2027, hasBudget: true, monthsWithMovements: [1, 2] },
    ])
  })
})
