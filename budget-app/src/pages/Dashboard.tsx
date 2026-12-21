import { useMemo, useState } from 'react'
import { ChevronLeft, ChevronRight } from 'lucide-react'
import { BarChart, Legend, LineChart } from '@/components/charts'
import { CountUp } from '@/components/motion'
import { Button } from '@/components/ui/button'
import {
  MONTHS, type RangePreset, actualMatrix, breakdown, budgetMatrix, byKind, cumulative, activeMonth,
  incomeCats, monthlySaldo, monthlySeries, moveSummary, needsAction, presetRange, shiftRange, sumRange, totals, variance,
} from '@/domain/budget'
import type { Category, MonthRange } from '@/domain/types'
import { MONTHS_LONG, eur, signed } from '@/lib/format'
import { DashboardToday } from './DashboardToday'
import { CardHead, NoData, type PageProps, Segmented, YearSelect, card, filter as filterField, lined, meta } from './shared'

type Preset = RangePreset | 'custom'
const PRESETS = [['month', 'Mese'], ['quarter', 'Trimestre'], ['ytd', 'Anno a oggi'], ['year', 'Anno'], ['custom', 'Scegli']] as const satisfies readonly (readonly [Preset, string])[]

export function Dashboard(p: PageProps) {
  const { data, year } = p
  const [today] = useState(() => new Date())
  const [preset, setPreset] = useState<Preset>('month')
  const [offset, setOffset] = useState(0) // spostamento con le frecce per Mese/Trimestre
  const [custom, setCustom] = useState<MonthRange>({ from: 0, to: 11 })
  const [filter, setFilter] = useState('U') // U | E | acc:<kind>|<account>

  // mese 'a oggi': calendario, o l'ultimo mese con movimenti se l'anno è avanti (es. 2027 visto da novembre 2026)
  const cur = useMemo(() => activeMonth(year, today, data.transactions), [year, today, data.transactions])
  const range = useMemo(() => {
    if (preset === 'custom') return custom
    let r = presetRange(preset, cur)
    for (let i = 0; i < Math.abs(offset); i++) r = shiftRange(r, offset > 0 ? 1 : -1) ?? r
    return r
  }, [preset, custom, offset, cur])

  const { B, A } = useMemo(() => ({
    B: budgetMatrix(data.categories, data.budgets, year),
    A: actualMatrix(data.categories, data.transactions, year),
  }), [data, year])

  if (!data.categories.length) return <NoData />
  const cats = data.categories

  const choose = (k: Preset) => {
    if (k === 'custom') setCustom(range)
    setPreset(k)
    setOffset(0)
  }
  const step = (dir: 1 | -1) => {
    const next = shiftRange(range, dir)
    if (!next) return
    if (preset === 'month' || preset === 'quarter') setOffset((o) => o + dir)
    else { setPreset('custom'); setCustom(next) }
  }
  const rangeText = range.from === range.to ? `${MONTHS_LONG[range.from]} ${year}` : `${MONTHS[range.from]} – ${MONTHS[range.to]} ${year}`

  // KPI: entrate reali (stipendio, varie…), uscite, saldo = entrate − accantonato − uscite
  const ta = totals(A, cats, range), tb = totals(B, cats, range)
  const kpi = (label: string, a: number, b: number, higherIsBetter: boolean, note?: string) => (
    <div className="py-4 first:pt-0 last:pb-0 sm:px-6 sm:py-0 sm:first:pl-0 sm:last:pr-0">
      <div className={meta}>{label}</div>
      <div className="text-foreground mt-1.5 text-[clamp(34px,4vw,44px)] leading-none font-semibold tracking-[-0.04em] tabular-nums"><CountUp value={a} format={eur} /></div>
      <div className="mt-2 text-[14px] tabular-nums">
        <span className={`font-semibold ${Math.abs(a - b) < 0.5 ? 'text-muted-foreground' : (higherIsBetter ? a >= b : a <= b) ? 'text-income' : 'text-expense'}`}>{signed(a - b)}</span>
        <span className="text-muted-foreground"> rispetto al budget di {eur(b)}</span>
      </div>
      {note && <div className="text-muted-foreground mt-0.5 text-[13px]">{note}</div>}
    </div>
  )

  // Filtro categoria per grafico a barre e classifica
  const accounts = (pred: (c: Category) => boolean) => [...new Set(cats.filter(pred).map((c) => c.account))]
  const incomes = incomeCats(cats)
  const filtered = filter === 'U' ? byKind(cats, 'Uscite') : filter === 'E' ? incomes : (() => {
    const [kind, account] = filter.slice(4).split('|')
    return cats.filter((c) => c.kind === kind && c.account === account)
  })()
  const filterLabel = filter === 'U' ? 'Tutte le uscite' : filter === 'E' ? 'Tutte le entrate' : filter.slice(4).split('|')[1]
  const byAccount = filter === 'U' || filter === 'E'
  const isIncomeView = filter === 'E' || filter.startsWith('acc:Entrate')

  const groups = new Map<string, Category[]>()
  for (const c of filtered) {
    const k = byAccount ? c.account : c.sub
    groups.set(k, [...(groups.get(k) ?? []), c])
  }
  const rank = breakdown([...groups].map(([label, cs]) => ({ label, value: sumRange(A, cs, range) })), 99)
  const rankTotal = rank.reduce((s, x) => s + x.value, 0)
  const rankMax = rank[0]?.value || 1

  // Saldo cumulato: entrate reali − accantonato − uscite, mese per mese
  const net = (M: typeof A) => monthlySaldo(M, cats)
  const lines = variance(cats, B, A, B, range).filter((l) => l.budget || l.actual)

  const len = range.to - range.from + 1
  return (
    <div className="flex flex-col gap-4">
      <DashboardToday {...p} />
      {/* Filtri: anno e periodo in alto, poi il tipo di periodo e la categoria */}
      <div className="flex flex-col gap-3" role="group" aria-label="Filtri">
        <div className="flex flex-wrap items-center gap-2.5">
          <YearSelect {...p} />
          <div className="flat flex min-w-0 flex-1 items-center rounded-xl sm:flex-none">
            <Button variant="ghost" size="icon" aria-label="Periodo precedente" disabled={range.from - len < 0} onClick={() => step(-1)}><ChevronLeft /></Button>
            <span className="min-w-0 flex-1 truncate text-center text-[15px] font-semibold sm:min-w-44">{rangeText}</span>
            <Button variant="ghost" size="icon" aria-label="Periodo successivo" disabled={range.to + len > 11} onClick={() => step(1)}><ChevronRight /></Button>
          </div>
          <select aria-label="Categoria" className={`${filterField} w-full sm:ml-auto sm:w-auto`} value={filter} onChange={(e) => setFilter(e.target.value)}>
            <option value="U">Tutte le uscite</option>
            <option value="E">Tutte le entrate</option>
            <optgroup label="Uscite per account">{accounts((c) => c.kind === 'Uscite').map((a) => <option key={a} value={`acc:Uscite|${a}`}>{a}</option>)}</optgroup>
            <optgroup label="Entrate per account">{accounts((c) => incomes.includes(c)).map((a) => <option key={a} value={`acc:Entrate|${a}`}>{a}</option>)}</optgroup>
          </select>
        </div>
        <div className="-mx-1 overflow-x-auto px-1">
          <div className="min-w-[440px]">
            <Segmented label="Periodo" value={preset} onChange={choose} options={PRESETS} />
          </div>
        </div>
        {preset === 'custom' && (
          <div className="flex items-center gap-2">
            <select aria-label="Da" className={`${filterField} w-full`} value={range.from} onChange={(e) => { const f = Number(e.target.value); setCustom({ from: f, to: Math.max(f, range.to) }) }}>
              {MONTHS.map((m, i) => <option key={m} value={i}>{m}</option>)}
            </select>
            <span className="text-muted-foreground">→</span>
            <select aria-label="A" className={`${filterField} w-full`} value={range.to} onChange={(e) => { const t = Number(e.target.value); setCustom({ from: Math.min(t, range.from), to: t }) }}>
              {MONTHS.map((m, i) => <option key={m} value={i}>{m}</option>)}
            </select>
          </div>
        )}
      </div>

      <div className={`${lined} divide-foreground/10 grid divide-y sm:grid-cols-3 sm:divide-x sm:divide-y-0`}>
        {kpi('Entrate', ta.entrate, tb.entrate, true)}
        {kpi('Uscite', ta.uscite, tb.uscite, false)}
        {kpi('Saldo', ta.saldo, tb.saldo, true, `Dopo ${eur(ta.accantonato)} accantonati`)}
      </div>

      <div className={card}>
        <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
          <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">{filterLabel}, mese per mese</h2>
          <Legend items={[{ label: 'Actual', kind: 'actual', shape: 'bar' }, { label: 'Budget', kind: 'budget', shape: 'bar' }]} />
        </div>
        <BarChart budget={monthlySeries(B, filtered)} actual={monthlySeries(A, filtered)} range={range} year={year} label={`${filterLabel}: budget e actual per mese`} />
      </div>

      <div className="grid gap-4 md:grid-cols-2">
        <div className={card}>
          <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
            <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">Saldo da inizio anno</h2>
            <Legend items={[{ label: 'Actual', kind: 'actual' }, { label: 'Budget', kind: 'budget' }]} />
          </div>
          <LineChart year={year} label="Saldo cumulato actual e budget"
            series={[
              { name: 'Actual', kind: 'actual', values: cur < 0 ? Array(12).fill(null) : cumulative(net(A), Math.min(11, cur)) },
              { name: 'Budget', kind: 'budget', values: cumulative(net(B)) },
            ]} />
        </div>
        <div className={card}>
          <div className="mb-3 flex flex-wrap items-baseline justify-between gap-2">
            <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">{isIncomeView ? 'Da dove arrivano' : 'Dove vanno i soldi'}</h2>
            <span className="text-muted-foreground text-[13px] tabular-nums">Totale {eur(rankTotal)}</span>
          </div>
          <div className="flex flex-col gap-2.5">
            {rank.map((r) => (
              <div key={r.label}>
                <div className="flex justify-between gap-3 text-sm">
                  <span>{r.label}</span>
                  <span className="tabular-nums">{eur(r.value)} <span className="text-muted-foreground">{Math.round(r.pct * 100)}%</span></span>
                </div>
                <div className="bg-muted mt-1 h-2 overflow-hidden rounded-full" aria-hidden="true">
                  <div className="bar-grow bg-series-actual h-full rounded-full" style={{ width: `${(r.value / rankMax) * 100}%` }} />
                </div>
              </div>
            ))}
            {!rank.length && <p className="text-muted-foreground text-sm">Nessun movimento nel periodo.</p>}
          </div>
        </div>
      </div>

      {(() => {
        const move = moveSummary(lines), todo = needsAction(lines)
        return (
          <section className={lined}>
            <CardHead title="Per voce" note={rangeText} />
            <p className="text-[15px]">
              Avanzano <b className="text-income tabular-nums">{eur(move.avanzo)}</b> sulle uscite sotto budget
              {move.sforato > 0 ? <>; <b className="text-expense tabular-nums">{eur(move.sforato)}</b> da spostare sulle voci sforate</> : ''}
              {todo.length ? <>. {todo.length} {todo.length === 1 ? 'voce' : 'voci'} da sistemare.</> : '. Niente da sistemare.'}
            </p>
            <Button variant="outline" className="mt-3" onClick={() => { location.hash = 'voce' }}>Vedi per voce in Spese <ChevronRight /></Button>
          </section>
        )
      })()}
    </div>
  )
}
