// Vista "giorno per giorno" della Dashboard: budget giornaliero, avanzo, daily log, check-in. Logica pura.
import { byKind, incomeCats, isInvisible } from './budget'
import type { Category, Matrix, Transaction } from './types'

const round2 = (n: number) => Math.round(n * 100) / 100

// --- Date ISO 'YYYY-MM-DD' (aritmetica in UTC: niente sorprese con l'ora legale) ---
const toUTC = (iso: string) => Date.UTC(Number(iso.slice(0, 4)), Number(iso.slice(5, 7)) - 1, Number(iso.slice(8, 10)))
const fromUTC = (ms: number) => new Date(ms).toISOString().slice(0, 10)
export const addDays = (iso: string, n: number) => fromUTC(toUTC(iso) + n * 864e5)
/** 0 = lunedì … 6 = domenica */
export const weekday = (iso: string) => (new Date(toUTC(iso)).getUTCDay() + 6) % 7
export const isoOf = (year: number, month0: number, day: number) =>
  `${year}-${String(month0 + 1).padStart(2, '0')}-${String(day).padStart(2, '0')}`

export const daysInMonth = (year: number, month0: number) => new Date(Date.UTC(year, month0 + 1, 0)).getUTCDate()

/** Budget giornaliero flat: budget del mese di tutte le uscite diviso per i giorni del mese */
export function dailyBudget(B: Matrix, cats: Category[], year: number, month0: number): number {
  const total = byKind(cats, 'Uscite').reduce((s, c) => s + (B[c.code]?.[month0] ?? 0), 0)
  return round2(total / daysInMonth(year, month0))
}

const usciteCodes = (cats: Category[]) => new Set(byKind(cats, 'Uscite').map((c) => c.code))

/** Uscite di un giorno */
export function spentOn(txs: Transaction[], cats: Category[], date: string): number {
  const u = usciteCodes(cats)
  return round2(txs.reduce((s, t) => (t.date === date && u.has(t.code) ? s + t.amount : s), 0))
}

/**
 * Avanzo che cresce: per ogni giorno d del mese, budget giornaliero × d − uscite dal giorno 1 al giorno d.
 * Dopo `today` (giorno del mese, 1-based) è una proiezione senza altre spese: cresce del budget giornaliero.
 */
export function avanzoSeries(txs: Transaction[], cats: Category[], B: Matrix, year: number, month0: number, today: number): number[] {
  const n = daysInMonth(year, month0), daily = dailyBudget(B, cats, year, month0), u = usciteCodes(cats)
  const prefix = isoOf(year, month0, 1).slice(0, 8)
  const perDay = Array<number>(n + 1).fill(0)
  for (const t of txs) if (t.date.startsWith(prefix) && u.has(t.code)) perDay[Number(t.date.slice(8, 10))] += t.amount
  const out: number[] = []
  let spent = 0
  for (let d = 1; d <= n; d++) {
    if (d <= today) spent += perDay[d]
    out.push(round2(daily * d - spent))
  }
  return out
}

/** I 7 giorni (lunedì → domenica) della settimana che contiene la data */
export function weekOf(iso: string): string[] {
  const mon = addDays(iso, -weekday(iso))
  return Array.from({ length: 7 }, (_, i) => addDays(mon, i))
}

export interface DayPart {
  n: number
  total: number
}
export interface DayBreakdown {
  /** uscite con Layer_2 "Costi Fissi" o generate da una regola ricorrente */
  fixed: DayPart
  /** tutte le altre uscite */
  spese: DayPart
  /** entrate reali (niente Risparmio/Investimenti) */
  entrate: DayPart
  net: number
}

export const isFixed = (t: Transaction, c: Category | undefined) => c?.kind === 'Uscite' && (!!t.rule_id || /fiss/i.test(c.grp))

/** Daily log: costi fissi, spese, entrate e netto di un giorno. Gli accantonamenti restano fuori. */
export function dayBreakdown(txs: Transaction[], cats: Category[], date: string): DayBreakdown {
  const cm = new Map(cats.map((c) => [c.code, c]))
  const income = new Set(incomeCats(cats).map((c) => c.code))
  const part = (): DayPart => ({ n: 0, total: 0 })
  const r = { fixed: part(), spese: part(), entrate: part() }
  for (const t of txs) {
    if (t.date !== date) continue
    const c = cm.get(t.code)
    if (!c || isInvisible(c)) continue
    const p = income.has(t.code) ? r.entrate : c.kind === 'Uscite' ? (isFixed(t, c) ? r.fixed : r.spese) : null
    if (!p) continue
    p.n++
    p.total = round2(p.total + t.amount)
  }
  return { ...r, net: round2(r.entrate.total - r.fixed.total - r.spese.total) }
}

export interface CheckinCell {
  date: string
  /** almeno un movimento registrato quel giorno */
  on: boolean
  future: boolean
}

/** Quadratini stile Check-in: `weeks` colonne da lunedì a domenica, l'ultima contiene `today` */
export function checkinGrid(txs: Transaction[], today: string, weeks: number): CheckinCell[][] {
  const days = new Set(txs.map((t) => t.date))
  const start = addDays(weekOf(today)[0], -(weeks - 1) * 7)
  return Array.from({ length: weeks }, (_, w) =>
    Array.from({ length: 7 }, (_, d) => {
      const date = addDays(start, w * 7 + d)
      return { date, on: days.has(date), future: date > today }
    }),
  )
}

/** Ultimi n movimenti (data più recente prima), esclusi quelli futuri */
export function recent(txs: Transaction[], today: string, n: number): Transaction[] {
  return txs.filter((t) => t.date <= today).sort((a, b) => b.date.localeCompare(a.date)).slice(0, n)
}
