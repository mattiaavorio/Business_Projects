// Vista "Per voce" del mese (in Spese): quanto resta da spendere, accantonare o spostare per ogni sotto-categoria.
// Compatta: in cima le voci da sistemare, sotto le categorie chiuse con il totale (si aprono con un tocco).
import { useMemo } from 'react'
import { ChevronRight } from 'lucide-react'
import { type Section, type ToDoStatus, type VarianceLine, actualMatrix, budgetMatrix, moveSummary, needsAction, toDo, variance } from '@/domain/budget'
import type { Category, BudgetRow, Transaction } from '@/domain/types'
import { eur } from '@/lib/format'
import { CardHead, card } from '@/pages/shared'

/** parola breve e colore del residuo */
const TODO: Record<ToDoStatus, [string, string]> = {
  spendibile: ['resta', 'text-income'],
  sforato: ['oltre', 'text-expense'],
  'da-accantonare': ['da accantonare', 'text-primary-text'],
  'accantonato-in-piu': ['in più', 'text-income'],
  'da-incassare': ['da incassare', 'text-muted-foreground'],
  'incassato-in-piu': ['in più', 'text-income'],
  'in-linea': ['in linea', 'text-muted-foreground'],
}

function Row({ label, section, budget, actual, strong = false }: { label: string; section: Section; budget: number; actual: number; strong?: boolean }) {
  const t = toDo(section, budget, actual)
  const [what, tone] = TODO[t.status]
  return (
    <div className="flex min-h-12 items-center gap-3 py-1.5">
      <div className="min-w-0 flex-1">
        <div className={`truncate ${strong ? 'font-semibold' : 'text-[15px]'}`}>{label}</div>
        <div className="text-muted-foreground text-xs tabular-nums">{eur(actual)} di {eur(budget)}</div>
      </div>
      <div className={`shrink-0 text-right tabular-nums ${tone}`}>
        {t.amount > 0 && <div className="text-[15px] font-semibold">{eur(t.amount)}</div>}
        <div className={t.amount > 0 ? 'text-xs' : 'text-sm'}>{what}</div>
      </div>
    </div>
  )
}

function Group({ l }: { l: VarianceLine }) {
  const subs = l.subs.filter((s) => s.budget || s.actual)
  if (subs.length === 1 && subs[0].label === l.label) {
    return <div className="border-t first:border-0"><Row label={l.label} section={l.section} budget={l.budget} actual={l.actual} strong /></div>
  }
  return (
    <details className="group border-t first:border-0">
      <summary className="flex cursor-pointer list-none items-center gap-2 [&::-webkit-details-marker]:hidden">
        <ChevronRight className="text-muted-foreground size-4 flex-none transition-transform duration-150 group-open:rotate-90" aria-hidden="true" />
        <div className="min-w-0 flex-1"><Row label={`${l.label} · ${subs.length}`} section={l.section} budget={l.budget} actual={l.actual} strong /></div>
      </summary>
      <div className="mb-2 ml-6 border-l pl-3">
        {subs.map((s) => <Row key={s.key} label={s.label} section={l.section} budget={s.budget} actual={s.actual} />)}
      </div>
    </details>
  )
}

export function ByVoce({ categories, budgets, transactions, year, month }: { categories: Category[]; budgets: BudgetRow[]; transactions: Transaction[]; year: number; month: number }) {
  const lines = useMemo(() => {
    const B = budgetMatrix(categories, budgets, year), A = actualMatrix(categories, transactions, year)
    return variance(categories, B, A, B, { from: month, to: month }).filter((l) => l.budget || l.actual)
  }, [categories, budgets, transactions, year, month])

  if (!lines.length) return <div className={`${card} text-muted-foreground py-10! text-center`}>Nessun budget né movimento in questo mese.</div>

  const move = moveSummary(lines)
  const todo = needsAction(lines)
  const section = (s: Section, title: string) => {
    const ls = lines.filter((l) => l.section === s)
    return ls.length ? (
      <div className={card}>
        <CardHead title={title} note="speso di budget" />
        {ls.map((l) => <Group key={l.key} l={l} />)}
      </div>
    ) : null
  }

  return (
    <>
      <div className={card}>
        <p className="text-[15px]">
          Avanzano <b className="text-income tabular-nums">{eur(move.avanzo)}</b> sulle uscite sotto budget
          {move.sforato > 0 ? <>; <b className="text-expense tabular-nums">{eur(move.sforato)}</b> da coprire spostandoli lì.</> : '; nessuna voce sforata.'}
        </p>
        {todo.length > 0 && (
          <div className="mt-3 border-t pt-2">
            <h2 className="text-muted-foreground mb-0.5 text-sm font-semibold">Da sistemare</h2>
            {todo.map((x) => <Row key={x.key} label={x.label === x.account ? x.label : `${x.label} · ${x.account}`} section={x.section} budget={x.budget} actual={x.actual} />)}
          </div>
        )}
      </div>
      {section('Uscite', 'Uscite')}
      {section('Accantonato', 'Accantonato')}
      {section('Entrate', 'Entrate')}
    </>
  )
}
