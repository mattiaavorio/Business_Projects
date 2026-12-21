// Tipi di dominio: specchiano le tabelle Supabase (vedi supabase/migrations).

export type Kind = 'Entrate' | 'Uscite'

export interface Category {
  code: string // '100-008'
  kind: Kind // Layer_1
  grp: string // Layer_2
  account: string
  sub: string
  sort: number
  active: boolean
}

export interface BudgetRow {
  year: number
  month: number // 1-12
  code: string
  amount: number
}

export interface Transaction {
  id: string
  date: string // 'YYYY-MM-DD'
  code: string
  amount: number // sempre >= 0, il segno lo dà la categoria
  note: string
  /** regola ricorrente che l'ha generata (null = inserita a mano) */
  rule_id?: string | null
}

export type Cadence = 'monthly' | 'quarterly' | 'yearly'

/** Spesa/entrata ricorrente che si registra da sola alla scadenza (tabella recurring_rules) */
export interface RecurringRule {
  id: string
  code: string
  amount: number
  note: string
  cadence: Cadence
  /** giorno del mese (31 = ultimo giorno nei mesi più corti) */
  day: number
  start_date: string
  end_date: string | null
  /** fin qui le occorrenze sono già state create: cancellare una spesa generata non la fa ricomparire */
  generated_until: string | null
  active: boolean
}

export interface Adjustment {
  id: string
  year: number
  month: number // 1-12
  code: string
  amount: number // +/- rispetto al budget
  note: string
}

/** Obiettivo annuo e saldo iniziale per una categoria Target (Risparmio, Investimenti, Debito) */
export interface Goal {
  year: number
  code: string
  /** saldo (o debito residuo) voluto a fine anno */
  amount: number | null
  opening: number | null
  /** rendimento annuo stimato in % (investimenti); manca se la migrazione 0004 non è stata eseguita */
  rate?: number | null
}

export interface Target {
  year: number
  saldo: number | null
}

/** Valori per categoria e mese: matrix[code][0..11] */
export type Matrix = Record<string, number[]>

/** Range di mesi inclusivo, indici 0-11 */
export interface MonthRange {
  from: number
  to: number
}
