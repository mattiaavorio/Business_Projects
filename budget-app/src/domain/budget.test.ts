import { describe, expect, it } from 'vitest'
import {
  activeMonth, actualMatrix, budgetMatrix, copyBudget, cumulativeSaldo, currentMonthIndex, forecastMatrix,
  lastActualMonth, outlookMatrix, presetRange, sumRange, totals, variance,
} from './budget'
import type { Adjustment, BudgetRow, Category, Transaction } from './types'

const cat = (code: string, kind: 'Entrate' | 'Uscite', account: string, sub = account): Category =>
  ({ code, kind, grp: '', account, sub, sort: 0, active: true })
const cats = [cat('S', 'Entrate', 'Stipendio'), cat('A', 'Uscite', 'Casa', 'Alimenti'), cat('B', 'Uscite', 'Casa', 'Bollette'), cat('R', 'Uscite', 'Tempo Libero', 'Ristorante')]
const budget: BudgetRow[] = [
  ...Array.from({ length: 12 }, (_, i) => ({ year: 2027, month: i + 1, code: 'S', amount: 2000 })),
  ...Array.from({ length: 12 }, (_, i) => ({ year: 2027, month: i + 1, code: 'A', amount: 300 })),
  { year: 2027, month: 1, code: 'R', amount: 100 },
  { year: 2026, month: 1, code: 'A', amount: 999 }, // altro anno: ignorato
]
const tx: Transaction[] = [
  { id: '1', date: '2027-01-03', code: 'A', amount: 120.5, note: '' },
  { id: '2', date: '2027-01-20', code: 'A', amount: 200, note: '' },
  { id: '3', date: '2027-01-27', code: 'S', amount: 2100, note: '' },
  { id: '4', date: '2027-02-02', code: 'R', amount: 45, note: '' },
  { id: '5', date: '2026-12-31', code: 'A', amount: 50, note: '' }, // altro anno
  { id: '6', date: '2027-01-05', code: 'ZZZ', amount: 10, note: '' }, // codice ignoto: ignorato
]
const adj: Adjustment[] = [{ id: 'x', year: 2027, month: 3, code: 'R', amount: 500, note: 'viaggio' }]

describe('matrici', () => {
  it('budget filtra per anno e somma per mese', () => {
    const B = budgetMatrix(cats, budget, 2027)
    expect(B.A[0]).toBe(300)
    expect(B.R).toEqual([100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
    expect(sumRange(B, cats.slice(1))).toBe(3700)
  })
  it('actual aggrega le transazioni per mese, senza errori di virgola mobile', () => {
    const A = actualMatrix(cats, tx, 2027)
    expect(A.A[0]).toBe(320.5)
    expect(A.R[1]).toBe(45)
    expect(A.A[11]).toBe(0)
  })
  it('forecast = budget + rettifiche', () => {
    const F = forecastMatrix(cats, budget, adj, 2027)
    expect(F.R[2]).toBe(500)
    expect(totals(F, cats).uscite).toBe(3600 + 100 + 500)
  })
})

describe('totali e scostamenti', () => {
  it('saldo = entrate - uscite', () => {
    const A = actualMatrix(cats, tx, 2027)
    expect(totals(A, cats, { from: 0, to: 0 })).toEqual({ entrate: 2100, uscite: 320.5, saldo: 1779.5, accantonato: 0 })
  })
  it('variance raggruppa per account e segnala gli sforamenti', () => {
    const B = budgetMatrix(cats, budget, 2027), A = actualMatrix(cats, tx, 2027), F = forecastMatrix(cats, budget, adj, 2027)
    const v = variance(cats, B, A, F, { from: 0, to: 0 })
    const casa = v.find((l) => l.label === 'Casa')!
    expect(casa).toMatchObject({ budget: 300, actual: 320.5, delta: 20.5, unfavorable: true })
    expect(casa.subs.map((s) => s.label)).toEqual(['Alimenti', 'Bollette'])
    const stip = v.find((l) => l.label === 'Stipendio')!
    expect(stip.unfavorable).toBe(false) // entrata sopra budget = favorevole
  })
  it('saldo cumulato', () => {
    const B = budgetMatrix(cats, budget, 2027)
    expect(cumulativeSaldo(B, cats).slice(0, 2)).toEqual([1600, 3300])
  })
})

describe('outlook e range', () => {
  it('mese corrente: indice relativo a oggi', () => {
    const d = new Date(2027, 1, 15)
    expect(currentMonthIndex(2027, d)).toBe(1)
    expect(currentMonthIndex(2026, d)).toBe(12)
    expect(currentMonthIndex(2028, d)).toBe(-1)
  })
  it('outlook: actual per i mesi chiusi, max(forecast, actual) nel mese in corso, forecast dopo', () => {
    const A = actualMatrix(cats, tx, 2027), F = forecastMatrix(cats, budget, adj, 2027)
    const O = outlookMatrix(A, F, 1) // oggi = febbraio
    expect(O.A[0]).toBe(320.5) // gennaio chiuso → actual
    expect(O.R[0]).toBe(0) // budget 100 ma speso 0 → actual 0
    expect(O.R[1]).toBe(45) // febbraio: forecast 0, speso 45 → 45
    expect(O.A[1]).toBe(300) // febbraio: forecast 300, speso 0 → 300
    expect(O.R[2]).toBe(500) // marzo futuro → forecast
  })
  it('preset di range', () => {
    const d = new Date(2027, 4, 10) // maggio
    const p = (k: Parameters<typeof presetRange>[0], y: number) => presetRange(k, currentMonthIndex(y, d))
    expect(p('month', 2027)).toEqual({ from: 4, to: 4 })
    expect(p('quarter', 2027)).toEqual({ from: 3, to: 5 })
    expect(p('ytd', 2027)).toEqual({ from: 0, to: 4 })
    expect(p('ytd', 2026)).toEqual({ from: 0, to: 11 })
    expect(p('ytd', 2028)).toEqual({ from: 0, to: 0 })
  })
  it('anno futuro con movimenti già registrati: conta fino all\'ultimo mese con movimenti', () => {
    const today = new Date(2026, 10, 15) // novembre 2026
    const t = (date: string): Transaction => ({ id: date, date, code: 'A', amount: 5000, note: '' })
    expect(lastActualMonth([t('2027-01-10'), t('2027-03-02'), t('2026-12-01')], 2027)).toBe(2)
    expect(activeMonth(2027, today, [t('2027-01-10')])).toBe(0) // gennaio 2027 visibile anche se è nel futuro
    expect(activeMonth(2027, today, [])).toBe(-1)
    expect(activeMonth(2026, today, [t('2026-12-20')])).toBe(11)
    expect(activeMonth(2025, today, [])).toBe(12)
  })
  it('copia budget su un nuovo anno', () => {
    const rows = copyBudget(budget, 2027, 2028)
    expect(rows).toHaveLength(25)
    expect(rows.every((r) => r.year === 2028)).toBe(true)
  })
})
