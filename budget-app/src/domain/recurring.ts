// Spese/entrate ricorrenti: calcolo delle scadenze e delle transazioni da creare. Logica pura.
import { addDays, daysInMonth, isoOf } from './daily'
import type { Cadence, RecurringRule, Transaction } from './types'

export const CADENCES: [Cadence, string][] = [['monthly', 'Mensile'], ['quarterly', 'Trimestrale'], ['yearly', 'Annuale']]
export const cadenceLabel = (c: Cadence) => CADENCES.find(([k]) => k === c)?.[1] ?? c
const STEP: Record<Cadence, number> = { monthly: 1, quarterly: 3, yearly: 12 }

/** Scadenze della regola tra from e to (inclusi). Il giorno 31 diventa l'ultimo giorno nei mesi più corti. */
export function occurrences(rule: Pick<RecurringRule, 'cadence' | 'day' | 'start_date' | 'end_date'>, from: string, to: string): string[] {
  const out: string[] = []
  const last = rule.end_date && rule.end_date < to ? rule.end_date : to
  let y = Number(rule.start_date.slice(0, 4)), m = Number(rule.start_date.slice(5, 7)) - 1
  for (let guard = 0; guard < 2000; guard++) {
    const date = isoOf(y, m, Math.min(Math.max(1, rule.day), daysInMonth(y, m)))
    if (date > last) break
    if (date >= rule.start_date && date >= from) out.push(date)
    m += STEP[rule.cadence]
    y += Math.floor(m / 12)
    m %= 12
  }
  return out
}

/** Prima scadenza dopo oggi (null se la regola è finita) */
export function nextOccurrence(rule: RecurringRule, today: string): string | null {
  return occurrences(rule, addDays(today, 1), addDays(today, 400))[0] ?? null
}

export type DueRow = Omit<Transaction, 'id'> & { rule_id: string }

/**
 * Transazioni da creare fino a oggi per le regole attive, a partire dal giorno dopo `generated_until`
 * (o dalla data di inizio). `advanced` = regole da aggiornare con generated_until = oggi.
 */
export function dueTransactions(rules: RecurringRule[], today: string): { rows: DueRow[]; advanced: string[] } {
  const rows: DueRow[] = [], advanced: string[] = []
  for (const r of rules) {
    if (!r.active) continue
    const from = r.generated_until ? addDays(r.generated_until, 1) : r.start_date
    const dates = occurrences(r, from, today)
    if (!dates.length) continue
    advanced.push(r.id)
    for (const date of dates) rows.push({ date, code: r.code, amount: r.amount, note: r.note || 'ricorrente', rule_id: r.id })
  }
  return { rows, advanced }
}
