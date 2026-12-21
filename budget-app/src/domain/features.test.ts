import { describe, expect, it } from 'vitest'
import {
  budgetMatrix, actualMatrix, cumulative, defaultYear, deleteBlock, flowKind, homeGoals, isShortDebt, isTracked, moveSummary, needsAction, parseEuro, quickCategories, toDo, groupByDay, isInvisible, monthlySaldo, nextAppCode, pctChange,
  shiftRange, targetLines, totals, variance, yearOptions,
} from './budget'
import type { BudgetRow, Category, Transaction } from './types'

const cat = (code: string, kind: 'Entrate' | 'Uscite', grp: string, account: string, sub = account): Category =>
  ({ code, kind, grp, account, sub, sort: 0, active: true })
// stessa struttura del file reale (nomi), importi inventati
const cats = [
  cat('S', 'Entrate', 'Entrate Fisse', 'Stipendio'),
  cat('V', 'Entrate', 'Entrate Variabili', 'Varie entrate'),
  cat('R', 'Entrate', 'Entrate Invisibili', 'Risparmio'),
  cat('I', 'Entrate', 'Entrate Invisibili', 'Investimenti'),
  cat('D', 'Uscite', 'Costi Fissi', 'Debito'),
  cat('A', 'Uscite', 'Costi Variabili', 'Casa', 'Alimenti'),
]
const every = (code: string, amount: number): BudgetRow[] => Array.from({ length: 12 }, (_, i) => ({ year: 2027, month: i + 1, code, amount }))
const budget = [...every('S', 2800), ...every('V', 100), ...every('R', 450), ...every('I', 350), ...every('D', 300), ...every('A', 300)]
const tx: Transaction[] = [
  { id: '1', date: '2027-01-10', code: 'S', amount: 2800, note: '' },
  { id: '2', date: '2027-01-10', code: 'R', amount: 500, note: '' },
  { id: '3', date: '2027-01-12', code: 'A', amount: 40, note: '' },
  { id: '4', date: '2027-01-12', code: 'A', amount: 10.5, note: '' },
  { id: '5', date: '2027-02-01', code: 'D', amount: 300, note: '' },
  { id: '6', date: '2027-02-03', code: 'R', amount: 400, note: '' },
]
const B = budgetMatrix(cats, budget, 2027)
const A = actualMatrix(cats, tx, 2027)

describe('cosa resta da fare per voce', () => {
  it('uscite: spendibile o sforato; accantonato: da mettere da parte; entrate: da incassare', () => {
    expect(toDo('Uscite', 300, 120)).toEqual({ status: 'spendibile', amount: 180 })
    expect(toDo('Uscite', 300, 345.5)).toEqual({ status: 'sforato', amount: 45.5 })
    expect(toDo('Accantonato', 450, 0)).toEqual({ status: 'da-accantonare', amount: 450 })
    expect(toDo('Accantonato', 450, 500)).toEqual({ status: 'accantonato-in-piu', amount: 50 })
    expect(toDo('Entrate', 2800, 0)).toEqual({ status: 'da-incassare', amount: 2800 })
    expect(toDo('Uscite', 100, 100.2)).toEqual({ status: 'in-linea', amount: 0 })
  })
  it('da sistemare: uscite sforate e accantonamenti mancanti, dalla cifra più grande', () => {
    const over = variance(cats, B, { ...A, A: A.A.map((x, m) => (m === 0 ? 400 : x)) }, B, { from: 0, to: 0 })
    // gennaio: Alimenti 400 su 300 (+100), Risparmio 500 su 450 (in più: no), Investimenti 0 su 350 (da accantonare)
    expect(needsAction(over).map((x) => [x.key, x.todo.status, x.todo.amount])).toEqual([
      ['I', 'da-accantonare', 350],
      ['A', 'sforato', 100],
    ])
  })
  it('avanzo e sforato sulle uscite, voce per voce (non per categoria)', () => {
    // gennaio: Alimenti budget 300, speso 50,5 → avanzo 249,5; Debito 300, speso 0 → avanzo 300
    const v = variance(cats, B, A, B, { from: 0, to: 0 })
    expect(moveSummary(v)).toEqual({ avanzo: 549.5, sforato: 0 })
    const over = variance(cats, B, { ...A, A: A.A.map((x, m) => (m === 0 ? 400 : x)) }, B, { from: 0, to: 0 })
    expect(moveSummary(over)).toEqual({ avanzo: 300, sforato: 100 })
  })
})

describe('inserimento rapido', () => {
  it('importo scritto da iPhone o da PC', () => {
    expect(parseEuro('12,50')).toBe(12.5)
    expect(parseEuro('12.50')).toBe(12.5)
    expect(parseEuro('1.234,5')).toBe(1234.5)
    expect(parseEuro('1.234.567')).toBe(1234567)
    expect(parseEuro(' 8 € ')).toBe(8)
    expect(parseEuro('')).toBeNaN()
    expect(parseEuro('abc')).toBeNaN()
  })
  it('prima le ultime usate (senza doppioni né ricorrenti), poi le uscite in ordine', () => {
    const recent: Transaction[] = [
      { id: 'a', date: '2027-03-01', code: 'A', amount: 1, note: '' },
      { id: 'b', date: '2027-03-05', code: 'S', amount: 1, note: '' },
      { id: 'c', date: '2027-03-04', code: 'A', amount: 1, note: '' },
      { id: 'd', date: '2027-03-09', code: 'D', amount: 1, note: '', rule_id: 'r' },
    ]
    expect(quickCategories(recent, cats, 4).map((c) => c.code)).toEqual(['S', 'A', 'D'])
    expect(quickCategories([], cats, 2).map((c) => c.code)).toEqual(['D', 'A'])
  })
})

describe('cancellare una categoria', () => {
  const t = (code: string): Transaction => ({ id: code, date: '2027-01-01', code, amount: 1, note: '' })
  it('libera se non ha movimenti né ricorrenti', () => {
    expect(deleteBlock('X', [t('A')], [{ code: 'B' }])).toBeNull()
  })
  it('bloccata con il motivo se ha movimenti o regole', () => {
    expect(deleteBlock('A', [t('A'), t('A')], [])).toBe('Ha 2 movimenti: cancella o sposta prima quelli.')
    expect(deleteBlock('A', [t('A')], [{ code: 'A' }])).toBe('Ha 1 movimento e 1 regola ricorrente: cancella o sposta prima quelli.')
  })
})

describe('entrate reali e accantonato', () => {
  it('Risparmio e Investimenti sono invisibili, Stipendio e Varie no', () => {
    expect(cats.filter(isInvisible).map((c) => c.code)).toEqual(['R', 'I'])
  })
  it('nelle viste generali gli accantonamenti hanno il segno delle uscite', () => {
    expect(cats.map((c) => flowKind(c))).toEqual(['Entrate', 'Entrate', 'Uscite', 'Uscite', 'Uscite', 'Uscite'])
    const days = groupByDay(tx.filter((t) => t.date === '2027-01-10'), (code) => flowKind(cats.find((c) => c.code === code)))
    expect(days[0]).toMatchObject({ entrate: 2800, uscite: 500 })
  })
  it('le entrate contano solo stipendio e varie; il saldo sottrae accantonamenti e uscite', () => {
    const t = totals(B, cats, { from: 0, to: 0 })
    expect(t).toEqual({ entrate: 2900, uscite: 600, saldo: 1500, accantonato: 800 })
    expect(monthlySaldo(B, cats)[0]).toBe(1500)
  })
  it('un prelievo dai risparmi (accantonato negativo) aumenta il saldo', () => {
    const W = { ...B, R: B.R.map((v, m) => (m === 0 ? -300 : v)) }
    const t = totals(W, cats, { from: 0, to: 0 })
    expect(t.accantonato).toBe(B.I[0] - 300)
    expect(t.saldo).toBe(2900 - t.accantonato - 600)
  })
  it('variance mette gli accantonamenti nella loro sezione', () => {
    const sections = Object.fromEntries(variance(cats, B, A, B, { from: 0, to: 11 }).map((l) => [l.label, l.section]))
    expect(sections).toEqual({ Stipendio: 'Entrate', 'Varie entrate': 'Entrate', Risparmio: 'Accantonato', Investimenti: 'Accantonato', Debito: 'Uscite', Casa: 'Uscite' })
  })
})

describe('target: budget vs actual vs obiettivi', () => {
  const goals = [
    { year: 2027, code: 'R', amount: 15000, opening: 8000 }, // obiettivo = saldo a fine anno
    { year: 2027, code: 'I', amount: null, opening: 10000, rate: 6 },
    { year: 2027, code: 'D', amount: 5000, opening: 9000 }, // obiettivo = residuo a fine anno
    { year: 2026, code: 'S', amount: 1, opening: 1 }, // altro anno: ignorato
  ]
  // ultimo mese con actual = febbraio (indice 1)
  const lines = targetLines(cats, B, A, goals, 2027, 1)
  const byCode = Object.fromEntries(lines.map((l) => [l.code, l]))

  it('include risparmio, investimenti e debito, e niente altro', () => {
    expect(lines.map((l) => l.code)).toEqual(['R', 'I', 'D'])
    expect(byCode.D.type).toBe('rimborso')
    expect(byCode.R.type).toBe('accumulo')
  })
  it('il saldo parte dal saldo a inizio anno e cumula: actual fino all\'ultimo mese registrato, poi budget', () => {
    const r = byCode.R
    expect(r.fy).toBe(5400)
    expect(r.ytd).toBe(900) // 500 + 400
    expect(r.balanceActual.slice(0, 3)).toEqual([8500, 8900, null])
    expect(r.balancePlan[0]).toBe(8450)
    expect(r.endBalance).toBe(8000 + 900 + 450 * 10)
    expect(r.gap).toBe(r.endBalance - 15000)
    expect(r.progress).toEqual({ done: 900, target: 7000 }) // 7000 da mettere da parte per arrivare a 15000
  })
  it('debito: il residuo scende con le rate; obiettivo = residuo voluto', () => {
    const d = byCode.D
    expect(d.endBalance).toBe(9000 - 300 - 300 * 10) // gen 0, feb 300, poi budget
    expect(d.gap).toBe(5000 - d.endBalance)
    expect(d.progress).toEqual({ done: 300, target: 4000 })
  })
  it('investimenti: rendimento annuo capitalizzato ogni mese', () => {
    const i = byCode.I
    expect(i.rate).toBe(6)
    // gen e feb: nessun versamento actual, poi 350 al mese di budget, interesse 0,5% al mese sul saldo
    let b = 10000, ret = 0
    for (let m = 0; m < 12; m++) {
      const int = b * 0.005
      ret += int
      b += int + (m <= 1 ? 0 : 350)
    }
    expect(i.endBalance).toBeCloseTo(b, 1)
    expect(i.returns).toBeCloseTo(ret, 1)
    expect(i.progress.target).toBe(i.fy) // senza obiettivo: verso il budget dell'anno
  })
  it('negli obiettivi: debito solo con residuo o obiettivo; accumuli se hanno qualcosa nell\'anno', () => {
    expect(isTracked(byCode.D)).toBe(true)
    const noGoals = Object.fromEntries(targetLines(cats, B, A, [], 2027, 1).map((l) => [l.code, isTracked(l)]))
    expect(noGoals).toEqual({ R: true, I: true, D: false }) // rata del debito senza residuo: fuori
  })
  it('senza movimenti: saldo stimato = saldo iniziale + budget', () => {
    const r = targetLines(cats, B, A, goals, 2027, -1).find((l) => l.code === 'R')!
    expect(r.ytd).toBe(0)
    expect(r.balanceActual.every((v) => v == null)).toBe(true)
    expect(r.endBalance).toBe(8000 + 5400)
  })
})

describe('spese per giorno', () => {
  it('raggruppa per data (più recente prima) con totali entrate/uscite', () => {
    const kind = (code: string) => cats.find((c) => c.code === code)?.kind
    const g = groupByDay(tx.filter((t) => t.date < '2027-02-01'), kind)
    expect(g.map((d) => d.date)).toEqual(['2027-01-12', '2027-01-10'])
    expect(g[0]).toMatchObject({ uscite: 50.5, entrate: 0 })
    expect(g[0].items).toHaveLength(2)
    expect(g[1]).toMatchObject({ entrate: 3300, uscite: 0 })
  })
})

describe('periodi, anni, codici', () => {
  it('variazione percentuale', () => {
    expect(pctChange(110, 100)).toBeCloseTo(0.1)
    expect(pctChange(-50, -100)).toBeCloseTo(0.5)
    expect(pctChange(10, 0)).toBeNull()
  })
  it('sposta il range della sua lunghezza e si ferma ai bordi', () => {
    expect(shiftRange({ from: 3, to: 5 }, 1)).toEqual({ from: 6, to: 8 })
    expect(shiftRange({ from: 0, to: 0 }, -1)).toBeNull()
    expect(shiftRange({ from: 9, to: 11 }, 1)).toBeNull()
  })
  it('cumulato con mesi futuri a null', () => {
    expect(cumulative([1, 2, 3, 4], 1)).toEqual([1, 3, null, null])
    expect(cumulative([0.1, 0.2])).toEqual([0.1, 0.3])
  })
  it('anni dal 2026 in poi', () => {
    const y = yearOptions([2027], 2026)
    expect(y[0]).toBe(2026)
    expect(y.at(-1)).toBe(2036)
    expect(yearOptions([2041], 2026).at(-1)).toBe(2041)
  })
  it('anno di apertura: corrente se ha dati, altrimenti l’ultimo con dati', () => {
    expect(defaultYear([2027], 2026)).toBe(2027)
    expect(defaultYear([2026, 2027], 2026)).toBe(2026)
    expect(defaultYear([], 2026)).toBe(2026)
  })
  it('codici delle categorie create dall’app', () => {
    expect(nextAppCode(cats)).toBe('900-001')
    expect(nextAppCode([...cats, cat('900-007', 'Entrate', 'Entrate Variabili', 'Bonus')])).toBe('900-008')
  })
})

describe('obiettivi in Home e debiti brevi', () => {
  const cs = [
    cat('R', 'Entrate', 'Entrate Invisibili', 'Risparmio'),
    cat('I1', 'Entrate', 'Entrate Invisibili', 'Investimenti', 'ETF'),
    cat('I2', 'Entrate', 'Entrate Invisibili', 'Investimenti', 'Fondo pensione'),
    cat('D', 'Uscite', 'Costi Fissi', 'Debito', 'Mutuo'),
    cat('C', 'Uscite', 'Costi Fissi', 'Debito', 'Prestito'),
    cat('X', 'Entrate', 'Entrate Invisibili', 'Vacanze'),
  ]
  const bud = [...every('R', 100), ...every('I1', 50), ...every('I2', 50), ...every('D', 300), ...every('X', 20), { year: 2027, month: 1, code: 'C', amount: 80 }]
  const Bm = budgetMatrix(cs, bud, 2027), Am = actualMatrix(cs, [], 2027)
  const goals = [{ year: 2027, code: 'D', amount: 0, opening: 3600 }, { year: 2027, code: 'C', amount: 0, opening: 80 }]
  const ls = targetLines(cs, Bm, Am, goals, 2027, 0)
  it('debito con rate solo a gennaio = breve; gli altri no', () => {
    expect(ls.filter(isShortDebt).map((l) => l.code)).toEqual(['C'])
  })
  it('Home: Risparmio, Investimenti (sotto-voci sommate), Debito; niente Vacanze né debito breve', () => {
    const h = homeGoals(ls, cs)
    expect(h.map((g) => g.label)).toEqual(['Risparmio', 'Investimenti', 'Debito'])
    const inv = h[1], i1 = ls.find((l) => l.code === 'I1')!, i2 = ls.find((l) => l.code === 'I2')!
    expect(inv.target).toBeCloseTo(i1.progress.target + i2.progress.target)
  })
})
