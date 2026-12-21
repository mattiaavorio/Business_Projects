import { describe, expect, it } from 'vitest'
import { budgetMatrix } from './budget'
import { addDays, avanzoSeries, checkinGrid, dailyBudget, dayBreakdown, daysInMonth, recent, spentOn, weekOf, weekday } from './daily'
import type { BudgetRow, Category, Transaction } from './types'

const cat = (code: string, kind: 'Entrate' | 'Uscite', grp: string, account: string): Category =>
  ({ code, kind, grp, account, sub: account, sort: 0, active: true })
const cats = [
  cat('S', 'Entrate', 'Entrate Fisse', 'Stipendio'),
  cat('R', 'Entrate', 'Entrate Invisibili', 'Risparmio'),
  cat('F', 'Uscite', 'Costi Fissi', 'Affitto'),
  cat('A', 'Uscite', 'Costi Variabili', 'Alimenti'),
]
// novembre 2027: 30 giorni, uscite a budget 750 + 300 = 1050 → 35 €/giorno
const rows: BudgetRow[] = [
  { year: 2027, month: 11, code: 'F', amount: 750 },
  { year: 2027, month: 11, code: 'A', amount: 300 },
  { year: 2027, month: 11, code: 'S', amount: 2800 },
]
const B = budgetMatrix(cats, rows, 2027)
let id = 0
const tx = (date: string, code: string, amount: number, rule_id: string | null = null): Transaction => ({ id: String(++id), date, code, amount, note: '', rule_id })
const txs = [
  tx('2027-11-01', 'F', 750, 'rule1'),
  tx('2027-11-03', 'A', 40),
  tx('2027-11-03', 'A', 10),
  tx('2027-11-03', 'S', 2800),
  tx('2027-11-03', 'R', 500), // accantonamento: fuori da speso e daily log
  tx('2027-10-31', 'A', 99), // mese precedente
]

describe('date', () => {
  it('giorni del mese, giorno della settimana, somma giorni', () => {
    expect(daysInMonth(2027, 10)).toBe(30)
    expect(daysInMonth(2028, 1)).toBe(29)
    expect(weekday('2027-11-15')).toBe(0) // lunedì
    expect(weekday('2027-11-14')).toBe(6) // domenica
    expect(addDays('2027-12-31', 1)).toBe('2028-01-01')
    expect(addDays('2027-03-28', 1)).toBe('2027-03-29') // cambio ora legale
  })
  it('settimana da lunedì a domenica', () => {
    const w = weekOf('2027-11-12')
    expect(w[0]).toBe('2027-11-08')
    expect(w[6]).toBe('2027-11-14')
    expect(weekOf('2027-11-14')[0]).toBe('2027-11-08')
  })
})

describe('budget giornaliero e avanzo', () => {
  it('budget flat = uscite del mese / giorni', () => {
    expect(dailyBudget(B, cats, 2027, 10)).toBe(35)
  })
  it('speso del giorno = solo uscite', () => {
    expect(spentOn(txs, cats, '2027-11-03')).toBe(50)
    expect(spentOn(txs, cats, '2027-11-02')).toBe(0)
  })
  it('avanzo: storico fino a oggi, poi cresce del budget giornaliero', () => {
    const a = avanzoSeries(txs, cats, B, 2027, 10, 3)
    expect(a).toHaveLength(30)
    expect(a[0]).toBe(35 - 750)
    expect(a[2]).toBe(105 - 800)
    expect(a[3]).toBe(140 - 800) // proiezione: nessuna altra spesa
    expect(a[29]).toBe(1050 - 800)
  })
})

describe('daily log', () => {
  it('fissi (Layer_2 o regola), spese, entrate reali, netto', () => {
    expect(dayBreakdown(txs, cats, '2027-11-01')).toEqual({ fixed: { n: 1, total: 750 }, spese: { n: 0, total: 0 }, entrate: { n: 0, total: 0 }, net: -750 })
    const d = dayBreakdown(txs, cats, '2027-11-03')
    expect(d.spese).toEqual({ n: 2, total: 50 })
    expect(d.entrate).toEqual({ n: 1, total: 2800 })
    expect(d.net).toBe(2750)
  })
  it('una spesa variabile generata da regola conta come costo fisso', () => {
    expect(dayBreakdown([tx('2027-11-05', 'A', 20, 'r2')], cats, '2027-11-05').fixed).toEqual({ n: 1, total: 20 })
  })
})

describe('check-in e recenti', () => {
  it('griglia di settimane lun→dom, giorni futuri e giorni registrati', () => {
    const g = checkinGrid(txs, '2027-11-03', 2)
    expect(g).toHaveLength(2)
    expect(g[0][0].date).toBe('2027-10-25')
    expect(g[1][6].date).toBe('2027-11-07')
    expect(g[0].find((c) => c.date === '2027-10-31')?.on).toBe(true)
    expect(g[1].find((c) => c.date === '2027-11-02')?.on).toBe(false)
    expect(g[1].find((c) => c.date === '2027-11-04')?.future).toBe(true)
  })
  it('ultimi movimenti, niente futuri', () => {
    const r = recent([...txs, tx('2027-12-01', 'A', 1)], '2027-11-30', 2)
    expect(r.map((t) => t.date)).toEqual(['2027-11-03', '2027-11-03'])
  })
})
