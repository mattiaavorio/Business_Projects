import { useMemo, useState } from 'react'
import { Legend, LineChart } from '@/components/charts'
import { setGoal } from '@/data/repo'
import { MONTHS, type TargetLine, activeMonth, actualMatrix, budgetMatrix, isShortDebt, isTracked, parseEuro, targetLines } from '@/domain/budget'
import type { Goal } from '@/domain/types'
import { ChevronDown } from 'lucide-react'
import { eur, signed } from '@/lib/format'
import { NoData, type PageProps, YearSelect, card, field, label, Notice } from './shared'

function NumberInput({ label: text, value, disabled, onSave, hint }: { label: string; value: number | null; disabled: boolean; onSave: (v: number | null) => void; hint?: string }) {
  return (
    <label className={label}>
      {text}
      <input
        key={String(value)}
        defaultValue={value == null ? '' : String(value).replace('.', ',')}
        inputMode="decimal"
        placeholder="—"
        disabled={disabled}
        className={`${field} tabular-nums`}
        onBlur={(e) => {
          const v = e.target.value.trim() ? parseEuro(e.target.value.replace('%', '')) : null
          if (v !== null && !Number.isFinite(v)) return
          if (v !== undefined && v !== value) onSave(v)
        }}
      />
      {hint && <span className="text-xs font-normal">{hint}</span>}
    </label>
  )
}

function Status({ l }: { l: TargetLine }) {
  if (l.gap == null) return <span className="bg-muted text-muted-foreground rounded-full px-2.5 py-0.5 text-xs font-semibold">nessun obiettivo</span>
  if (l.gap >= -0.5) return <span className="bg-income/15 text-income rounded-full px-2.5 py-0.5 text-xs font-semibold tabular-nums">in linea · {signed(l.gap)}</span>
  return <span className="bg-expense/15 text-expense rounded-full px-2.5 py-0.5 text-xs font-semibold tabular-nums">mancano {eur(-l.gap)} all'obiettivo</span>
}

/**
 * Una voce da seguire: fuori il riepilogo (stima di fine anno, barra verso l'obiettivo, quattro numeri in griglia,
 * niente tabella da scorrere di lato); toccandola si apre con i tuoi campi, il grafico e il mese per mese.
 */
function TargetCard({ l, i, year, goalsReady, rateReady, save }: { l: TargetLine; i: number; year: number; goalsReady: boolean; rateReady: boolean; save: (l: TargetLine, patch: Partial<Goal>) => void }) {
  const [open, setOpen] = useState(false)
  const acc = l.type === 'accumulo'
  const noResidual = !acc && l.opening == null // debito senza residuo iniziale: niente saldo da disegnare
  const { done, target } = l.progress
  const pct = target > 0 ? Math.max(0, Math.min(1, done / target)) : 0
  const body = `target-${l.code}`
  const stats: [string, string, string?][] = [
    [acc ? 'Inizio anno' : 'Residuo iniziale', l.opening == null ? '—' : eur(l.opening)],
    [acc ? 'Versato a oggi' : 'Rimborsato a oggi', acc ? signed(l.ytd) : eur(l.ytd)],
    ['Budget anno', eur(l.fy)],
    acc && l.rate ? ['Rendimento', `${eur(l.returns)}`, `${String(l.rate).replace('.', ',')}% annuo`] : ['Obiettivo', l.goal == null ? '—' : eur(l.goal)],
  ]
  return (
    <section className={`pane m-rise overflow-hidden rounded-[24px] transition-shadow duration-300 ${open ? 'shadow-[0_30px_60px_-30px_rgb(52_31_77/.55)]' : ''}`} style={{ animationDelay: `${i * 70}ms` }}>
      <button type="button" aria-expanded={open} aria-controls={body} onClick={() => setOpen((o) => !o)}
        className="hover:bg-foreground/[.025] flex w-full flex-col gap-4 p-4 text-left transition-colors sm:p-6">
        <div className="flex w-full items-start gap-3">
          <div className="min-w-0 flex-1">
            <h2 className="text-foreground text-[22px] leading-tight font-semibold tracking-[-0.02em]">{l.label}</h2>
            <div className="mt-1.5"><Status l={l} /></div>
          </div>
          <ChevronDown className={`text-muted-foreground mt-1 size-6 flex-none transition-transform duration-300 ${open ? 'rotate-180' : ''}`} aria-hidden="true" />
        </div>
        <div>
          <div className="text-muted-foreground text-xs font-semibold tracking-[.08em] uppercase">{acc ? 'Saldo stimato a fine anno' : 'Debito residuo a fine anno'}</div>
          <div className="text-foreground mt-1 text-[clamp(34px,5vw,44px)] leading-none font-semibold tracking-[-0.04em] tabular-nums">{noResidual ? '—' : eur(l.endBalance)}</div>
          {l.goal != null && <div className="text-muted-foreground mt-1.5 text-sm tabular-nums">obiettivo {eur(l.goal)}</div>}
        </div>
        {target > 0 && (
          <div className="w-full">
            <div className="bg-foreground/10 relative h-2.5 overflow-hidden rounded-full" aria-hidden="true">
              <div className="bar-grow bg-primary h-full rounded-full" style={{ width: `${pct * 100}%` }} />
            </div>
            <div className="text-muted-foreground mt-1.5 flex justify-between text-[13px] tabular-nums">
              <span><b className="text-foreground font-semibold">{Math.round(pct * 100)}%</b> a oggi</span>
              <span>{eur(done)} di {eur(target)}</span>
            </div>
          </div>
        )}
        <dl className="grid w-full grid-cols-2 gap-x-4 gap-y-3 sm:grid-cols-4">
          {stats.map(([k, v, n]) => (
            <div key={k} className="border-foreground/10 min-w-0 border-l pl-3">
              <dt className="text-muted-foreground truncate text-[12px] font-semibold tracking-[.06em] uppercase">{k}</dt>
              <dd className="text-foreground mt-0.5 truncate text-[17px] font-semibold tabular-nums">{v}</dd>
              {n && <dd className="text-muted-foreground text-xs">{n}</dd>}
            </div>
          ))}
        </dl>
      </button>

      {/* si apre con un'animazione dell'altezza (griglia 0fr → 1fr) */}
      <div id={body} className={`grid transition-[grid-template-rows] duration-400 ease-[cubic-bezier(.22,1,.36,1)] ${open ? 'grid-rows-[1fr]' : 'grid-rows-[0fr]'}`}>
        <div className="min-h-0 overflow-hidden" inert={!open}>
          <div className="border-foreground/10 flex flex-col gap-4 border-t p-4 sm:p-6">
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
              <NumberInput label={acc ? 'Saldo a inizio anno' : 'Debito residuo a inizio anno'} value={l.opening} disabled={!goalsReady} onSave={(v) => save(l, { opening: v })} />
              <NumberInput label={acc ? 'Obiettivo: saldo a fine anno' : 'Obiettivo: debito residuo a fine anno'} value={l.goal} disabled={!goalsReady} onSave={(v) => save(l, { amount: v })} />
              {acc && (
                <NumberInput label="Rendimento annuo stimato (%)" value={l.rate} disabled={!goalsReady || !rateReady} onSave={(v) => save(l, { rate: v })}
                  hint="es. 5 = 5% l'anno, capitalizzato ogni mese" />
              )}
            </div>
            {noResidual ? (
              <p className="text-muted-foreground text-sm">Inserisci il debito residuo a inizio anno per vedere come scende mese per mese.</p>
            ) : open && (<div>
              <Legend items={[
                { label: acc ? 'Saldo reale' : 'Residuo reale', kind: 'actual' },
                { label: 'Previsto da budget', kind: 'budget' },
                ...(l.goal != null ? [{ label: 'Obiettivo', kind: 'goal' as const }] : []),
              ]} />
              <LineChart year={year} label={`${l.label}: saldo mese per mese, reale e previsto, e obiettivo`}
                goal={l.goal != null ? { value: l.goal, label: `Obiettivo ${eur(l.goal)}` } : null}
                series={[
                  { name: acc ? 'Saldo reale' : 'Residuo reale', kind: 'actual', values: l.balanceActual },
                  { name: 'Previsto da budget', kind: 'budget', values: l.balancePlan },
                ]} />
            </div>)}
            <div>
              <h3 className="text-foreground mb-2 text-[15px] font-semibold">Mese per mese</h3>
              <div className="flex flex-col">
                <div className="text-muted-foreground grid grid-cols-[3rem_1fr_1fr_1fr] gap-2 pb-1 text-xs font-semibold tracking-[.06em] uppercase"><span /><span className="text-right">Budget</span><span className="text-right">Actual</span><span className="text-right">Saldo</span></div>
                {MONTHS.map((m, k) => (
                  <div key={m} className="border-foreground/10 grid grid-cols-[3rem_1fr_1fr_1fr] items-baseline gap-2 border-t py-1.5 text-sm tabular-nums">
                    <span className="text-muted-foreground">{m}</span>
                    <span className="text-right">{eur(l.budget[k])}</span>
                    <span className="text-right">{l.balanceActual[k] == null ? '—' : eur(l.actual[k])}</span>
                    <span className="text-foreground text-right font-semibold">{eur(l.balanceProjected[k])}</span>
                  </div>
                ))}
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  )
}

export function TargetPage(p: PageProps) {
  const { data, year, mutate } = p
  const [today] = useState(() => new Date())
  const cur = activeMonth(year, today, data.transactions)
  const all = useMemo(() => {
    const B = budgetMatrix(data.categories, data.budgets, year)
    const A = actualMatrix(data.categories, data.transactions, year)
    return targetLines(data.categories, B, A, data.goals, year, cur)
  }, [data, year, cur])
  // le rate che finiscono a gennaio (es. un prestito che si chiude) non si seguono
  const lines = all.filter((l) => isTracked(l) && !isShortDebt(l))
  // debiti non seguiti (senza residuo né obiettivo) ma con rate nell'anno: si possono attivare inserendo il residuo
  const untracked = all.filter((l) => !isTracked(l) && !isShortDebt(l) && (l.fy || l.ytd))

  if (!data.categories.length) return <NoData />
  const save = (l: TargetLine, patch: Partial<Goal>) =>
    void mutate(() => setGoal({ year, code: l.code, amount: l.goal, opening: l.opening, rate: l.rate, ...patch }, data.rateReady))

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center gap-3">
        <YearSelect {...p} />
        <span className="text-muted-foreground text-sm">Tocca una voce per inserire saldo iniziale e obiettivo e vedere il grafico.</span>
      </div>

      {!data.goalsReady && (
        <Notice>
          Per salvare obiettivi e saldi iniziali esegui una volta lo script <code>supabase/migrations/0002_goals.sql</code> nel SQL Editor di Supabase.
        </Notice>
      )}
      {data.goalsReady && !data.rateReady && (
        <Notice>
          Per salvare il rendimento degli investimenti esegui una volta <code>supabase/migrations/0004_goal_rate.sql</code> nel SQL Editor di Supabase.
        </Notice>
      )}

      {!lines.length ? (
        <p className={`${card} text-sm`}>Nessuna voce da seguire nel {year}: servono categorie in <b>Entrate Invisibili</b> (Risparmio, Investimenti) o un account <b>Debito</b> con budget o movimenti.</p>
      ) : (
        <div className="flex flex-col gap-3">
          {lines.map((l, i) => <TargetCard key={l.code} l={l} i={i} year={year} goalsReady={data.goalsReady} rateReady={data.rateReady} save={save} />)}
        </div>
      )}

      {untracked.length > 0 && (
        <details className={card}>
          <summary className="text-muted-foreground cursor-pointer text-sm">Debiti non seguiti negli obiettivi ({untracked.map((l) => l.label).join(', ')})</summary>
          <p className="text-muted-foreground mt-2 mb-3 text-sm">Restano tra le uscite. Per seguirne uno qui e in Dashboard, inserisci il debito residuo a inizio anno.</p>
          {untracked.map((l) => (
            <div key={l.code} className="grid items-end gap-3 border-t py-3 sm:grid-cols-[1fr_16rem]">
              <div><b>{l.label}</b><div className="text-muted-foreground text-xs tabular-nums">rate nell'anno: budget {eur(l.fy)} · pagate {eur(l.ytd)}</div></div>
              <NumberInput label="Debito residuo a inizio anno" value={null} disabled={!data.goalsReady} onSave={(v) => save(l, { opening: v })} />
            </div>
          ))}
        </details>
      )}
    </div>
  )
}
