// Lettura di tutti i dati dell'utente. Il client si passa da fuori: l'app usa il suo (browser),
// il server MCP (mcp/server.ts) uno creato in Node. Import relativi: lo carica anche tsx fuori da Vite.
import type { SupabaseClient } from '@supabase/supabase-js'
import type { Adjustment, BudgetRow, Category, Goal, RecurringRule, Target, Transaction } from '../domain/types'

export interface AppData {
  categories: Category[]
  budgets: BudgetRow[]
  transactions: Transaction[]
  adjustments: Adjustment[]
  targets: Target[]
  goals: Goal[]
  /** false se la tabella goals non esiste ancora su Supabase (migrazione 0002 da eseguire) */
  goalsReady: boolean
  /** false se goals.rate non esiste ancora (migrazione 0004 da eseguire) */
  rateReady: boolean
  rules: RecurringRule[]
  /** false se recurring_rules / transactions.rule_id non esistono ancora (migrazione 0003 da eseguire) */
  rulesReady: boolean
}

const PAGE = 1000 // limite righe per richiesta di PostgREST

export function check<T>(res: { data: T | null; error: { message: string } | null }): T {
  if (res.error) throw new Error(res.error.message)
  return res.data as T
}

export const numify = <T extends { amount: number | string }>(r: T) => ({ ...r, amount: Number(r.amount) })

const numOrNull = (v: number | string | null) => (v == null ? null : Number(v))

/** Tabelle arrivate con migrazioni successive: se mancano l'app funziona lo stesso (null = non disponibile) */
export async function optional<T>(fn: () => Promise<T>): Promise<T | null> {
  try {
    return await fn()
  } catch {
    return null
  }
}

export const TX_COLS = 'id,date,code,amount,note'
const RULE_COLS = 'id,code,amount,note,cadence,day,start_date,end_date,generated_until,active'

export async function loadAllFrom(db: SupabaseClient): Promise<AppData> {
  async function fetchAll<T>(table: string, columns: string, order: string): Promise<T[]> {
    const out: T[] = []
    for (let from = 0; ; from += PAGE) {
      const rows = check(await db.from(table).select(columns).order(order).range(from, from + PAGE - 1)) as T[]
      out.push(...rows)
      if (rows.length < PAGE) return out
    }
  }
  const [categories, budgets, txWithRule, adjustments, targets, goals, rules] = await Promise.all([
    fetchAll<Category>('categories', 'code,kind,grp,account,sub,sort,active', 'sort'),
    fetchAll<BudgetRow>('budgets', 'year,month,code,amount', 'year'),
    optional(() => fetchAll<Transaction>('transactions', `${TX_COLS},rule_id`, 'date')),
    fetchAll<Adjustment>('forecast_adjustments', 'id,year,month,code,amount,note', 'year'),
    fetchAll<Target>('targets', 'year,saldo', 'year'),
    optional(() => fetchAll<Goal>('goals', 'year,code,amount,opening,rate', 'year')),
    optional(() => fetchAll<RecurringRule>('recurring_rules', RULE_COLS, 'created_at')),
  ])
  // senza la migrazione 0003 la colonna rule_id non c'è: rileggo senza
  const transactions = txWithRule ?? (await fetchAll<Transaction>('transactions', TX_COLS, 'date'))
  // senza la migrazione 0004 la colonna rate non c'è: rileggo senza
  const goalRows = goals ?? (await optional(() => fetchAll<Goal>('goals', 'year,code,amount,opening', 'year')))
  return {
    categories,
    budgets: budgets.map(numify),
    transactions: transactions.map(numify),
    adjustments: adjustments.map(numify),
    targets: targets.map((t) => ({ ...t, saldo: t.saldo == null ? null : Number(t.saldo) })),
    goals: (goalRows ?? []).map((g) => ({ ...g, amount: numOrNull(g.amount), opening: numOrNull(g.opening), rate: numOrNull(g.rate ?? null) })),
    goalsReady: goalRows !== null,
    rateReady: goals !== null,
    rules: (rules ?? []).map(numify),
    rulesReady: rules !== null && txWithRule !== null,
  }
}
