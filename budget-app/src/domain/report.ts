// Analisi di fine mese: tutto quello che serve per il report (server MCP → artifact). Logica pura.
import {
  actualMatrix, budgetMatrix, byKind, flowKind, forecastMatrix, isShortDebt, isTracked, MONTHS, moveSummary,
  needsAction, pctChange, targetLines, toDo, totals, type Totals, variance,
} from './budget'
import { daysInMonth, isFixed, isoOf, weekday } from './daily'
import type { Adjustment, BudgetRow, Category, Goal, Matrix, Transaction } from './types'

const round2 = (n: number) => Math.round(n * 100) / 100
const WEEKDAYS = ['Lun', 'Mar', 'Mer', 'Gio', 'Ven', 'Sab', 'Dom']

export interface ReportInput {
  categories: Category[]
  budgets: BudgetRow[]
  transactions: Transaction[]
  adjustments: Adjustment[]
  goals: Goal[]
}

/** Budget e actual dello stesso periodo, con scarto (actual − budget) */
export interface Compare {
  budget: Totals
  actual: Totals
  delta: Totals
}

const diff = (a: Totals, b: Totals): Totals => ({
  entrate: round2(a.entrate - b.entrate),
  uscite: round2(a.uscite - b.uscite),
  saldo: round2(a.saldo - b.saldo),
  accantonato: round2(a.accantonato - b.accantonato),
})

function compare(B: Matrix, A: Matrix, cats: Category[], from: number, to: number): Compare {
  const budget = totals(B, cats, { from, to }), actual = totals(A, cats, { from, to })
  return { budget, actual, delta: diff(actual, budget) }
}

export interface MonthReport {
  year: number
  /** 1-12 */
  month: number
  monthLabel: string
  days: number
  /** false = mese non ancora finito rispetto a `today`: i numeri sono parziali */
  closed: boolean
  /** giorni del mese trascorsi (tutti se chiuso) */
  elapsed: number
  movements: number
  /** mese: budget vs actual */
  month_: Compare
  /** da inizio anno fino al mese compreso */
  ytd: Compare
  /** actual del mese prima (dicembre dell'anno prima per gennaio) e del mese dell'anno prima */
  previous: { month: Totals; sameMonthLastYear: Totals | null }
  /** uscite per account, con sotto-voci e residuo; dal più grande */
  accounts: {
    account: string
    section: 'Entrate' | 'Uscite' | 'Accantonato'
    budget: number
    actual: number
    delta: number
    pct: number | null
    status: string
    subs: { code: string; label: string; budget: number; actual: number; delta: number; status: string }[]
  }[]
  /** da sistemare: uscite sforate e accantonamenti mancanti */
  actions: { label: string; account: string; section: string; budget: number; actual: number; status: string; amount: number }[]
  /** avanzo sulle voci sotto budget e sforato su quelle sopra (uscite del mese) */
  move: { avanzo: number; sforato: number }
  /** uscite: fisse (Costi Fissi o generate da regola) e variabili */
  spending: {
    fixed: number
    variable: number
    /** uscite variabili per giorno trascorso */
    perDay: number
    /** uscite giorno per giorno (indice 0 = giorno 1) */
    daily: number[]
    byWeekday: { day: string; total: number }[]
    top: { date: string; label: string; account: string; amount: number; note: string }[]
  }
  /** anno: serie mensili actual (fino al mese) e budget, per i grafici */
  year_: {
    months: string[]
    budget: { entrate: number[]; uscite: number[]; accantonato: number[]; saldo: number[] }
    actual: { entrate: (number | null)[]; uscite: (number | null)[]; accantonato: (number | null)[]; saldo: (number | null)[] }
    /** uscite per account mese per mese (actual fino al mese) */
    usciteByAccount: { account: string; actual: (number | null)[]; budget: number[] }[]
    /** stima di chiusura anno: actual fino al mese, poi forecast (budget + rettifiche) */
    outlook: Totals
    budgetFY: Totals
  }
  /** Risparmio, Investimenti, Debito seguiti */
  goals: {
    label: string
    type: 'accumulo' | 'rimborso'
    opening: number | null
    goal: number | null
    /** saldo (o residuo) a fine mese */
    balance: number
    endBalance: number
    gap: number | null
    done: number
    target: number
  }[]
  /** controlli sui dati */
  checks: { unknownCodes: string[]; futureMovements: number }
}

function seriesOf(M: Matrix, cats: Category[], upto: number | null) {
  const pick = (m: number) => totals(M, cats, { from: m, to: m })
  const cut = <T>(v: T, m: number) => (upto == null || m <= upto ? v : null)
  const rows = MONTHS.map((_, m) => pick(m))
  return {
    entrate: rows.map((r, m) => cut(r.entrate, m)),
    uscite: rows.map((r, m) => cut(r.uscite, m)),
    accantonato: rows.map((r, m) => cut(r.accantonato, m)),
    saldo: rows.map((r, m) => cut(r.saldo, m)),
  }
}

/**
 * Report del mese `month` (1-12) dell'anno. `today` (ISO) dice se il mese è chiuso e quanti giorni sono passati.
 */
export function monthReport(d: ReportInput, year: number, month: number, today: string): MonthReport {
  const m0 = month - 1
  const cats = d.categories
  const cm = new Map(cats.map((c) => [c.code, c]))
  const B = budgetMatrix(cats, d.budgets, year)
  const A = actualMatrix(cats, d.transactions, year)
  const F = forecastMatrix(cats, d.budgets, d.adjustments, year)
  const days = daysInMonth(year, m0)
  const first = isoOf(year, m0, 1), last = isoOf(year, m0, days)
  const closed = today > last
  const elapsed = closed ? days : today < first ? 0 : Number(today.slice(8, 10))
  const inMonth = d.transactions.filter((t) => t.date >= first && t.date <= last)

  // mese prima e stesso mese dell'anno prima
  const pY = m0 === 0 ? year - 1 : year, pM = m0 === 0 ? 11 : m0 - 1
  const Aprev = pY === year ? A : actualMatrix(cats, d.transactions, pY)
  const Aly = actualMatrix(cats, d.transactions, year - 1)
  const hasLastYear = d.transactions.some((t) => t.date.startsWith(`${year - 1}-${String(month).padStart(2, '0')}`))

  // scostamenti per account
  const lines = variance(cats, B, A, F, { from: m0, to: m0 })
  const accounts = lines
    .filter((l) => l.budget || l.actual)
    .map((l) => ({
      account: l.label,
      section: l.section,
      budget: l.budget,
      actual: l.actual,
      delta: l.delta,
      pct: pctChange(l.actual, l.budget),
      status: toDo(l.section, l.budget, l.actual).status,
      subs: l.subs
        .filter((s) => s.budget || s.actual)
        .map((s) => ({ code: s.key, label: s.label, budget: s.budget, actual: s.actual, delta: s.delta, status: toDo(l.section, s.budget, s.actual).status })),
    }))
    .sort((a, b) => b.actual - a.actual)

  // uscite del mese
  const usc = new Set(byKind(cats, 'Uscite').map((c) => c.code))
  const spentTx = inMonth.filter((t) => usc.has(t.code))
  let fixed = 0, variable = 0
  const daily = Array<number>(days).fill(0)
  const byWd = Array<number>(7).fill(0)
  for (const t of spentTx) {
    const c = cm.get(t.code)
    if (isFixed(t, c)) fixed += t.amount
    else {
      variable += t.amount
      byWd[weekday(t.date)] += t.amount
    }
    daily[Number(t.date.slice(8, 10)) - 1] += t.amount
  }
  const top = [...spentTx]
    .filter((t) => !isFixed(t, cm.get(t.code)))
    .sort((a, b) => b.amount - a.amount)
    .slice(0, 10)
    .map((t) => {
      const c = cm.get(t.code)
      return { date: t.date, label: c?.sub ?? t.code, account: c?.account ?? '', amount: t.amount, note: t.note }
    })

  // anno
  const outlookM: Matrix = Object.fromEntries(Object.keys(F).map((k) => [k, F[k].map((f, m) => (m <= m0 ? A[k][m] : f))]))
  const accountsU = new Map<string, Category[]>()
  for (const c of byKind(cats, 'Uscite')) accountsU.set(c.account, [...(accountsU.get(c.account) ?? []), c])
  const usciteByAccount = [...accountsU.entries()]
    .map(([account, cs]) => ({
      account,
      actual: MONTHS.map((_, m) => (m <= m0 ? round2(cs.reduce((s, c) => s + A[c.code][m], 0)) : null)),
      budget: MONTHS.map((_, m) => round2(cs.reduce((s, c) => s + B[c.code][m], 0))),
    }))
    .filter((r) => r.actual.some((v) => v) || r.budget.some((v) => v))

  // obiettivi a fine mese
  const goals = targetLines(cats, B, A, d.goals, year, m0)
    .filter((l) => isTracked(l) && !isShortDebt(l))
    .map((l) => ({
      label: l.label,
      type: l.type,
      opening: l.opening,
      goal: l.goal,
      balance: l.balanceProjected[m0],
      endBalance: l.endBalance,
      gap: l.gap,
      done: l.progress.done,
      target: l.progress.target,
    }))

  return {
    year,
    month,
    monthLabel: MONTHS[m0],
    days,
    closed,
    elapsed,
    movements: inMonth.length,
    month_: compare(B, A, cats, m0, m0),
    ytd: compare(B, A, cats, 0, m0),
    previous: {
      month: totals(Aprev, cats, { from: pM, to: pM }),
      sameMonthLastYear: hasLastYear ? totals(Aly, cats, { from: m0, to: m0 }) : null,
    },
    accounts,
    actions: needsAction(lines).map((a) => ({ label: a.label, account: a.account, section: a.section, budget: a.budget, actual: a.actual, status: a.todo.status, amount: a.todo.amount })),
    move: moveSummary(lines),
    spending: {
      fixed: round2(fixed),
      variable: round2(variable),
      perDay: elapsed ? round2(variable / elapsed) : 0,
      daily: daily.map(round2),
      byWeekday: WEEKDAYS.map((day, i) => ({ day, total: round2(byWd[i]) })),
      top,
    },
    year_: {
      months: MONTHS,
      budget: seriesOf(B, cats, null) as MonthReport['year_']['budget'],
      actual: seriesOf(A, cats, m0),
      usciteByAccount,
      outlook: totals(outlookM, cats),
      budgetFY: totals(B, cats),
    },
    goals,
    checks: {
      unknownCodes: [...new Set(d.transactions.filter((t) => !cm.has(t.code)).map((t) => t.code))],
      futureMovements: d.transactions.filter((t) => t.date > today).length,
    },
  }
}

/** Movimenti di un periodo con nomi leggibili (segno: + entrata, − uscita/accantonamento, come nelle viste generali) */
export function readableTransactions(d: Pick<ReportInput, 'categories' | 'transactions'>, from: string, to: string) {
  const cm = new Map(d.categories.map((c) => [c.code, c]))
  return d.transactions
    .filter((t) => t.date >= from && t.date <= to)
    .map((t) => {
      const c = cm.get(t.code)
      const sign = flowKind(c) === 'Entrate' ? 1 : -1
      return { date: t.date, tipo: c?.kind ?? '?', gruppo: c?.grp ?? '', categoria: c?.account ?? '', voce: c?.sub ?? t.code, importo: round2(sign * t.amount), note: t.note, ricorrente: !!t.rule_id }
    })
}

/** Anni e mesi che hanno movimenti o budget: serve a scegliere cosa analizzare */
export function dataCoverage(d: Pick<ReportInput, 'budgets' | 'transactions'>) {
  const years = new Map<number, { budget: boolean; months: Set<number> }>()
  const get = (y: number) => years.get(y) ?? (years.set(y, { budget: false, months: new Set() }), years.get(y)!)
  for (const b of d.budgets) get(b.year).budget = true
  for (const t of d.transactions) get(Number(t.date.slice(0, 4))).months.add(Number(t.date.slice(5, 7)))
  return [...years.entries()].sort((a, b) => a[0] - b[0]).map(([year, v]) => ({ year, hasBudget: v.budget, monthsWithMovements: [...v.months].sort((a, b) => a - b) }))
}

