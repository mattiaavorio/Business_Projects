// Backup completo in JSON: serializzazione e validazione (pura, niente rete).
import type { Adjustment, BudgetRow, Category, Goal, RecurringRule, Target, Transaction } from './types'

export interface BackupData {
  categories: Category[]
  budgets: BudgetRow[]
  transactions: Transaction[]
  adjustments: Adjustment[]
  targets: Target[]
  /** obiettivi Target (facoltativo: i backup precedenti non li hanno) */
  goals: Goal[]
  /** regole ricorrenti (facoltativo: i backup precedenti non le hanno) */
  rules: RecurringRule[]
}

export const BACKUP_VERSION = 1

const KEYS = ['categories', 'budgets', 'transactions', 'adjustments', 'targets'] as const

export function buildBackup(data: BackupData, now: Date = new Date()): string {
  return JSON.stringify({ app: 'budget-app', version: BACKUP_VERSION, exportedAt: now.toISOString(), ...pick(data) }, null, 2)
}

function pick(d: BackupData): BackupData {
  return { categories: d.categories, budgets: d.budgets, transactions: d.transactions, adjustments: d.adjustments, targets: d.targets, goals: d.goals ?? [], rules: d.rules ?? [] }
}

/** Legge un backup; lancia un errore leggibile se il file non è valido. */
export function parseBackup(text: string): BackupData {
  let raw: unknown
  try {
    raw = JSON.parse(text)
  } catch {
    throw new Error('Il file non è un JSON valido')
  }
  const o = raw as Record<string, unknown> | null
  if (!o || o.app !== 'budget-app') throw new Error('Non è un backup di Budget APP')
  if (o.version !== BACKUP_VERSION) throw new Error(`Versione backup non supportata (${String(o.version)})`)
  for (const k of KEYS) if (!Array.isArray(o[k])) throw new Error(`Backup incompleto: manca "${k}"`)
  for (const k of ['goals', 'rules']) if (o[k] != null && !Array.isArray(o[k])) throw new Error(`Backup non valido: "${k}" deve essere una lista`)
  const data = pick(o as unknown as BackupData)
  const codes = new Set(data.categories.map((c) => c.code))
  const orphan = [...data.budgets, ...data.transactions, ...data.adjustments, ...data.goals, ...data.rules].find((r) => !codes.has(r.code))
  if (orphan) throw new Error(`Backup incoerente: categoria "${orphan.code}" non presente`)
  return data
}
