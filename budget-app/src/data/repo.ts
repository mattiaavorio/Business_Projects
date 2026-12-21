// Accesso ai dati: unico punto che parla con Supabase. La UI usa solo queste funzioni.
import type { Adjustment, BudgetRow, Category, Goal, RecurringRule, Transaction } from '@/domain/types'
import type { BackupData } from '@/domain/backup'
import { type DueRow, dueTransactions } from '@/domain/recurring'
import { check, loadAllFrom, numify, optional, TX_COLS } from './load'
import { supabase } from './supabase'

export type { AppData } from './load'

export const loadAll = () => loadAllFrom(supabase)

// --- Transazioni ---
export async function addTransaction(t: Omit<Transaction, 'id'> & { id?: string }): Promise<Transaction> {
  return numify(check(await supabase.from('transactions').insert(t).select(TX_COLS).single()) as Transaction)
}
/** Invia le spese rimaste in coda senza rete. Upsert sull'id: ripetere l'invio non crea doppioni. Restituisce gli id confermati. */
export async function sendPending(rows: Transaction[]): Promise<string[]> {
  if (!rows.length) return []
  const clean = rows.map(({ id, date, code, amount, note }) => ({ id, date, code, amount, note }))
  check(await supabase.from('transactions').upsert(clean, { onConflict: 'id', ignoreDuplicates: true }))
  return rows.map((r) => r.id)
}
/** Reinserisce una transazione appena cancellata (stesso id e stessa regola): serve per "Annulla" */
export async function restoreTransaction(t: Transaction) {
  const { rule_id, ...rest } = t
  check(await supabase.from('transactions').upsert(rule_id === undefined ? rest : t, { onConflict: 'id' }))
}
export async function updateTransaction(id: string, t: Partial<Omit<Transaction, 'id'>>) {
  check(await supabase.from('transactions').update(t).eq('id', id))
}
export async function deleteTransaction(id: string) {
  check(await supabase.from('transactions').delete().eq('id', id))
}
export async function insertTransactions(rows: Omit<Transaction, 'id'>[]) {
  for (let i = 0; i < rows.length; i += 500) check(await supabase.from('transactions').insert(rows.slice(i, i + 500)))
}

// --- Categorie ---
export async function upsertCategories(rows: Category[]) {
  if (rows.length) check(await supabase.from('categories').upsert(rows, { onConflict: 'user_id,code' }))
}

// --- Budget ---
/** Sostituisce interamente il budget di un anno */
export async function replaceBudget(year: number, rows: BudgetRow[]) {
  check(await supabase.from('budgets').delete().eq('year', year))
  for (let i = 0; i < rows.length; i += 500) check(await supabase.from('budgets').insert(rows.slice(i, i + 500)))
}
export async function setBudgetCell(r: BudgetRow) {
  check(await supabase.from('budgets').upsert(r, { onConflict: 'user_id,year,month,code' }))
}

// --- Forecast ---
export async function addAdjustment(a: Omit<Adjustment, 'id'>) {
  check(await supabase.from('forecast_adjustments').insert(a))
}
export async function deleteAdjustment(id: string) {
  check(await supabase.from('forecast_adjustments').delete().eq('id', id))
}

// --- Ricorrenti ---
export async function addRule(r: Omit<RecurringRule, 'id'>) {
  check(await supabase.from('recurring_rules').insert(r))
}
/** Cancella una categoria con budget, rettifiche e obiettivi (la UI la permette solo senza movimenti né regole: deleteBlock) */
export async function deleteCategory(code: string) {
  check(await supabase.from('budgets').delete().eq('code', code))
  check(await supabase.from('forecast_adjustments').delete().eq('code', code))
  await optional(async () => check(await supabase.from('goals').delete().eq('code', code)))
  check(await supabase.from('categories').delete().eq('code', code))
}

export async function deleteRule(id: string) {
  // le spese già create restano (rule_id → null)
  check(await supabase.from('recurring_rules').delete().eq('id', id))
}

/**
 * Crea le transazioni scadute fino a oggi. Idempotente: unique(rule_id, date) + ignoreDuplicates,
 * quindi due dispositivi aperti insieme non registrano due volte la stessa scadenza.
 * Restituisce quante righe aveva da creare (0 = niente da fare).
 */
export async function generateDue(rules: RecurringRule[], today: string): Promise<number> {
  const { rows, advanced } = dueTransactions(rules, today)
  if (!rows.length) return 0
  for (let i = 0; i < rows.length; i += 500) {
    check(await supabase.from('transactions').upsert(rows.slice(i, i + 500) as DueRow[], { onConflict: 'rule_id,date', ignoreDuplicates: true }))
  }
  check(await supabase.from('recurring_rules').update({ generated_until: today }).in('id', advanced))
  return rows.length
}

// --- Backup ---
/** Ripristina un backup con upsert (idempotente: rilanciarlo non crea duplicati). Non cancella nulla. */
export async function restoreBackup(b: BackupData) {
  await upsertCategories(b.categories)
  const chunks = <T>(rows: T[]) => Array.from({ length: Math.ceil(rows.length / 500) }, (_, i) => rows.slice(i * 500, i * 500 + 500))
  for (const c of chunks(b.budgets)) check(await supabase.from('budgets').upsert(c, { onConflict: 'user_id,year,month,code' }))
  // le regole prima delle transazioni (rule_id le richiama)
  if (b.rules.length) check(await supabase.from('recurring_rules').upsert(b.rules, { onConflict: 'id' }))
  for (const c of chunks(b.transactions)) check(await supabase.from('transactions').upsert(c, { onConflict: 'id' }))
  for (const c of chunks(b.adjustments)) check(await supabase.from('forecast_adjustments').upsert(c, { onConflict: 'id' }))
  if (b.targets.length) check(await supabase.from('targets').upsert(b.targets, { onConflict: 'user_id,year' }))
  if (b.goals.length) check(await supabase.from('goals').upsert(b.goals, { onConflict: 'user_id,year,code' }))
}

// --- Reset ---
/** Cancella budget, spese, rettifiche, obiettivi e saldo target di un anno. Categorie e ricorrenti restano. */
export async function resetYear(year: number) {
  check(await supabase.from('transactions').delete().gte('date', `${year}-01-01`).lte('date', `${year}-12-31`))
  check(await supabase.from('budgets').delete().eq('year', year))
  check(await supabase.from('forecast_adjustments').delete().eq('year', year))
  check(await supabase.from('targets').delete().eq('year', year))
  await optional(async () => check(await supabase.from('goals').delete().eq('year', year)))
}

/** Cancella tutti i dati dell'utente (le categorie per ultime, per i vincoli). Il login resta. */
export async function resetAll() {
  check(await supabase.from('transactions').delete().not('id', 'is', null))
  await optional(async () => check(await supabase.from('recurring_rules').delete().not('id', 'is', null)))
  check(await supabase.from('budgets').delete().gte('year', 0))
  check(await supabase.from('forecast_adjustments').delete().not('id', 'is', null))
  check(await supabase.from('targets').delete().gte('year', 0))
  await optional(async () => check(await supabase.from('goals').delete().gte('year', 0)))
  check(await supabase.from('categories').delete().not('code', 'is', null))
}

// --- Target: obiettivi e saldi iniziali ---
/** withRate = false se la colonna rate non esiste ancora (migrazione 0004) */
export async function setGoal(g: Goal, withRate = true) {
  const { rate, ...rest } = g
  const row: Goal = withRate ? { ...rest, rate: rate ?? null } : rest
  check(await supabase.from('goals').upsert(row, { onConflict: 'user_id,year,code' }))
}

export async function setTarget(year: number, saldo: number | null) {
  check(await supabase.from('targets').upsert({ year, saldo }, { onConflict: 'user_id,year' }))
}
