// Parte alta della Dashboard: la giornata di oggi (sempre la data reale, non l'anno selezionato).
import { useEffect, useMemo, useRef, useState } from 'react'
import { Banknote, ChevronLeft, ChevronRight, Receipt, Repeat } from 'lucide-react'
import { CategoryIcon } from '@/components/CategoryIcon'
import { CheckinGrid, DayChart, GoalTile } from '@/components/charts'
import { Aurora, CountUp, useCountUp } from '@/components/motion'
import { activeMonth, actualMatrix, budgetMatrix, flowKind, homeGoals, targetLines, totals } from '@/domain/budget'
import { addDays, avanzoSeries, checkinGrid, dailyBudget, dayBreakdown, recent, spentOn, weekOf } from '@/domain/daily'
import { MONTHS_LONG, eur, eurCents, todayISO } from '@/lib/format'
import { type PageProps, SectionHead, amountPill, card, lined, meta } from './shared'

const DN = ['Lun', 'Mar', 'Mer', 'Gio', 'Ven', 'Sab', 'Dom']
const weekdayShort = new Intl.DateTimeFormat('it-IT', { weekday: 'short' })
const dayMonth = (iso: string) => `${Number(iso.slice(8, 10))} ${MONTHS_LONG[Number(iso.slice(5, 7)) - 1].slice(0, 3).toLowerCase()}`
const cap = (s: string) => s.charAt(0).toUpperCase() + s.slice(1)

export function DashboardToday({ data, year }: PageProps) {
  const [today] = useState(() => todayISO())
  const [sel, setSel] = useState(today)
  const [pill, setPill] = useState(false)
  const hero = useRef<HTMLDivElement>(null)
  const cats = data.categories
  const ty = Number(today.slice(0, 4)), tm = Number(today.slice(5, 7)) - 1, td = Number(today.slice(8, 10))

  // pillola in alto quando la card del giorno esce dallo schermo
  useEffect(() => {
    const el = hero.current
    if (!el || !('IntersectionObserver' in window)) return
    const io = new IntersectionObserver(([e]) => setPill(!e.isIntersecting && e.boundingClientRect.top < 0), { threshold: 0 })
    io.observe(el)
    return () => io.disconnect()
  }, [])

  const m = useMemo(() => {
    const B = budgetMatrix(cats, data.budgets, ty)
    const A = actualMatrix(cats, data.transactions, ty)
    const daily = dailyBudget(B, cats, ty, tm)
    const spent = spentOn(data.transactions, cats, today)
    const avanzo = avanzoSeries(data.transactions, cats, B, ty, tm, td)
    const month = totals(A, cats, { from: tm, to: tm })
    return { daily, spent, avanzo, month }
  }, [cats, data.budgets, data.transactions, ty, tm, td, today])

  const goals = useMemo(() => {
    const B = budgetMatrix(cats, data.budgets, year), A = actualMatrix(cats, data.transactions, year)
    return homeGoals(targetLines(cats, B, A, data.goals, year, activeMonth(year, new Date(`${today}T12:00:00`), data.transactions)), cats)
  }, [cats, data.budgets, data.transactions, data.goals, year, today])

  const cm = useMemo(() => new Map(cats.map((c) => [c.code, c])), [cats])
  const week = weekOf(sel)
  const log = dayBreakdown(data.transactions, cats, sel)
  const grid = useMemo(() => checkinGrid(data.transactions, today, 26), [data.transactions, today])

  const { daily, spent, avanzo, month } = m
  const shownSpent = useCountUp(spent)
  const over = spent > daily
  const pct = daily > 0 ? spent / daily : 0
  const pills: [number, string][] = [[td, 'Oggi'], [td + 1, cap(weekdayShort.format(new Date(`${addDays(today, 1)}T12:00:00`)))], [td + 2, cap(weekdayShort.format(new Date(`${addDays(today, 2)}T12:00:00`)))]]

  const logRow = (Icon: typeof Receipt, label: string, p: { n: number; total: number }, sign: 1 | -1) => (
    <div className="flex items-center gap-3 border-t py-3 text-[15px]">
      <CategoryIcon icon={Icon} />
      <span>{label} <span className="text-muted-foreground">({p.n})</span></span>
      <span className={`ml-auto tabular-nums ${sign > 0 && p.n ? 'text-income' : ''}`}>{p.n ? `${sign > 0 ? '+' : '−'}${eurCents(p.total)}` : '—'}</span>
    </div>
  )

  return (
    <>
      <div aria-hidden={!pill} className={`bg-primary text-primary-foreground pointer-events-none fixed top-[calc(8px+env(safe-area-inset-top))] left-1/2 z-40 -translate-x-1/2 rounded-full px-4 py-2 text-sm font-semibold whitespace-nowrap shadow-lg motion-safe:transition-transform md:top-[96px] ${pill ? 'translate-y-0' : '-translate-y-[220%] md:-translate-y-[400%]'}`}>
        Oggi {spent ? `−${eurCents(spent)}` : eurCents(0)} su {eur(daily)}
      </div>

      {/* L'unico momento forte della pagina: pannello quasi nero, alone viola, cifre che cadono a destra */}
      <section ref={hero} aria-label="Speso oggi" className="panel-dark rounded-[28px] p-6 sm:rounded-[32px] sm:p-8">
        <Aurora />
        <div className="flex flex-wrap items-end justify-between gap-x-8 gap-y-6">
          <div className="w-full min-w-0 sm:w-auto sm:flex-1">
            <div className="text-[13px] font-semibold tracking-[.1em] text-[#c9a6ff] uppercase">Speso oggi</div>
            <div className="mt-2 text-[clamp(44px,8vw,76px)] leading-[1.03] font-semibold tracking-[-0.04em] tabular-nums">{eurCents(shownSpent)}</div>
            <p className="mt-3 text-[15px] text-white/80">
              {daily > 0
                ? over ? <><b className="font-semibold text-[#ff8a75]">{eur(spent - daily)} oltre</b> il budget di oggi</> : <><b className="font-semibold text-white">{eur(daily - spent)}</b> ancora disponibili oggi</>
                : <>Nessun budget per {MONTHS_LONG[tm].toLowerCase()} {ty}: impostalo in Budget</>}
            </p>
            {daily > 0 && (
              <div className="relative mt-4 h-1.5 max-w-sm rounded-full bg-white/15" aria-hidden="true">
                <div className={`bar-grow h-full rounded-full ${over ? 'bg-[#ff6a52]' : 'bg-[#9d65ec]'}`} style={{ width: `${Math.min(100, pct * 100)}%` }} />
                {/* arancio solo accanto al viola: segna dove sei arrivato oggi */}
                {!over && <span className="absolute top-1/2 size-2.5 -translate-x-1/2 -translate-y-1/2 rounded-full bg-[#ffa666]" style={{ left: `${Math.min(100, pct * 100)}%` }} />}
              </div>
            )}
          </div>
          <div className="flex gap-8 sm:flex-col sm:gap-4 sm:text-right">
            <div>
              <div className="text-[13px] text-white/60">Budget di oggi</div>
              <div className="text-xl font-semibold tabular-nums">{eurCents(daily)}</div>
            </div>
            <div>
              <div className="text-[13px] text-white/60">Avanzo del mese</div>
              <div className="text-xl font-semibold tabular-nums">{eur(avanzo[td - 1] ?? 0)}</div>
            </div>
          </div>
        </div>
      </section>

      {daily > 0 && (
        <div className={card}>
          <div className="mb-1 flex flex-wrap items-baseline justify-between gap-2">
            <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">Avanzo che cresce</h2>
            <span className="text-muted-foreground text-[13px]">Tratteggio: se da oggi non spendi altro</span>
          </div>
          <DayChart values={avanzo} until={td} monthLabel={MONTHS_LONG[tm]} daily={daily} pills={pills} />
        </div>
      )}

      <div className={card}>
        <div className="mb-2 flex items-center justify-between gap-2">
          <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">Daily log</h2>
          <div className="flex items-center gap-1">
            <button type="button" aria-label="Settimana precedente" onClick={() => setSel(addDays(sel, -7))} className="hover:bg-muted grid size-9 place-items-center rounded-full"><ChevronLeft className="size-4" /></button>
            <span className="min-w-32 text-center text-sm font-semibold">{dayMonth(week[0])} – {dayMonth(week[6])}</span>
            <button type="button" aria-label="Settimana successiva" disabled={week[6] >= today} onClick={() => setSel(addDays(sel, 7) > today ? today : addDays(sel, 7))} className="hover:bg-muted grid size-9 place-items-center rounded-full disabled:opacity-35"><ChevronRight className="size-4" /></button>
          </div>
        </div>
        <div className="mb-1.5 grid grid-cols-7 gap-0.5 text-center">
          {week.map((d, i) => (
            <button key={d} type="button" aria-pressed={d === sel} disabled={d > today} onClick={() => setSel(d)} className="rounded-xl py-1 disabled:opacity-45">
              <div className="text-muted-foreground text-xs">{DN[i]}</div>
              <div className={`mx-auto mt-1 grid size-10 place-items-center rounded-full text-[17px] tabular-nums ${d === sel ? 'bg-primary text-primary-foreground font-semibold' : d === today ? 'text-primary-text font-semibold' : ''}`}>{Number(d.slice(8, 10))}</div>
            </button>
          ))}
        </div>
        {logRow(Repeat, 'Costi fissi', log.fixed, -1)}
        {logRow(Receipt, 'Spese', log.spese, -1)}
        {logRow(Banknote, 'Entrate', log.entrate, 1)}
        <div className="flex items-center border-t py-3 text-[15px] font-semibold">
          <span>Netto del giorno</span>
          <span className={`ml-auto tabular-nums ${log.net >= 0 ? 'text-income' : 'text-expense'}`}>{log.net >= 0 ? '+' : '−'}{eurCents(Math.abs(log.net))}</span>
        </div>
      </div>

      {/* Elenchi senza riquadro: si aprono con una linea scura */}
      <div className="mt-2 grid gap-x-10 gap-y-8 md:grid-cols-2">
        <section className={lined}>
          <h2 className="mb-1 text-[19px] font-semibold tracking-[-0.015em] text-foreground">Attività recenti</h2>
          {recent(data.transactions, today, 5).map((t, i) => {
            const c = cm.get(t.code), inc = flowKind(c) === 'Entrate'
            return (
              <div key={t.id} className="m-rise border-foreground/10 flex items-center gap-3 border-t py-3 first-of-type:border-0" style={{ animationDelay: `${i * 45}ms` }}>
                <CategoryIcon category={c} />
                <div className="min-w-0 flex-1">
                  <div className="text-foreground truncate text-[16px] font-semibold">{c?.sub ?? t.code}</div>
                  <div className="text-muted-foreground truncate text-[13px]">{dayMonth(t.date)} · {c?.account}</div>
                </div>
                <span className={amountPill(inc)}>{inc ? '+' : '−'}{eurCents(t.amount)}</span>
              </div>
            )
          })}
          {!data.transactions.length && <p className="text-muted-foreground text-sm">Ancora nessun movimento.</p>}
        </section>
        <section className={lined}>
          <h2 className="mb-3 text-[19px] font-semibold tracking-[-0.015em] text-foreground">Riepilogo di {MONTHS_LONG[tm].toLowerCase()}</h2>
          <div className={meta}>Avanzo del mese</div>
          <div className={`mt-1 text-[40px] leading-none font-semibold tracking-[-0.035em] tabular-nums ${month.saldo < 0 ? 'text-expense' : 'text-foreground'}`}><CountUp value={month.saldo} format={eurCents} /></div>
          <div className="text-muted-foreground mt-2 text-[13px]">Entrate meno accantonato e uscite</div>
          <div className="mt-5 grid grid-cols-3 gap-3">
            {[
              ['Entrate', eur(month.entrate), 'text-income'],
              ['Uscite', month.uscite ? `−${eur(month.uscite)}` : eur(0), 'text-foreground'],
              ['Accantonato', month.accantonato ? `${month.accantonato < 0 ? '+' : '−'}${eur(Math.abs(month.accantonato))}` : eur(0), 'text-foreground'],
            ].map(([l, v, cls]) => (
              <div key={l} className="border-foreground/10 min-w-0 border-l pl-3 first:border-0 first:pl-0">
                <div className={`${meta} text-[11px] tracking-[.05em] sm:text-xs sm:tracking-[.08em]`}>{l}</div>
                <div className={`mt-1 truncate text-[19px] font-semibold tracking-[-0.02em] tabular-nums ${cls}`}>{v}</div>
              </div>
            ))}
          </div>
        </section>
      </div>

      {/* Obiettivi: secondo pannello scuro, in viola profondo, con tessere in rilievo che si inclinano verso il puntatore */}
      {goals.length > 0 && (
        <section aria-label={`Obiettivi ${year}`} className="panel-deep reveal mt-2 rounded-[28px] p-5 sm:rounded-[32px] sm:p-8">
          <Aurora tone="deep" />
          <span className="text-[12px] font-semibold tracking-[.1em] text-[#ffa666] uppercase">Obiettivi {year}</span>
          <h2 className="mt-1 text-[clamp(24px,2.6vw,32px)] leading-tight font-semibold tracking-[-0.03em] text-white">Dove sei arrivato</h2>
          <p className="mt-1 text-[15px] text-white/70">Quanto hai messo da parte (o rimborsato) rispetto al saldo che vuoi a fine anno.</p>
          <div className="mt-6 grid grid-cols-[repeat(auto-fit,minmax(min(100%,220px),1fr))] gap-4 [perspective:900px]">
            {goals.map((g) => <GoalTile key={g.key} label={g.label} done={g.done} target={g.target} />)}
          </div>
        </section>
      )}

      <section className={`${lined} mt-2`}>
        <div className="mb-3 flex flex-wrap items-baseline justify-between gap-2">
          <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">Check-in</h2>
          <span className="text-muted-foreground text-[13px]">Giorni con almeno un movimento, ultime 26 settimane</span>
        </div>
        <CheckinGrid weeks={grid} />
      </section>

      <SectionHead eyebrow="Analisi" title="Budget e actual" sub="Scegli periodo e categoria: totali, andamento e dove vanno i soldi." />
    </>
  )
}
