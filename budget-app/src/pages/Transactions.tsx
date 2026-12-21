import { useEffect, useMemo, useRef, useState } from 'react'
import { ChevronLeft, ChevronRight, Plus, X } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { ByVoce } from '@/components/ByVoce'
import { CategoryIcon } from '@/components/CategoryIcon'
import { addRule, deleteRule, deleteTransaction, restoreTransaction } from '@/data/repo'
import { flowKind, groupByDay, lastActualMonth } from '@/domain/budget'
import { addDays } from '@/domain/daily'
import { type RecurringProposal, parseRecurring } from '@/domain/excel'
import { CADENCES, cadenceLabel, nextOccurrence } from '@/domain/recurring'
import type { Cadence, Category, Transaction } from '@/domain/types'
import { MONTHS_LONG, eurCents, itDate, todayISO } from '@/lib/format'
import { CategorySelect, NoData, Notice, type PageProps, Segmented, amountPill, card, field, label } from './shared'

const dayFmt = new Intl.DateTimeFormat('it-IT', { weekday: 'long', day: 'numeric', month: 'long' })
const dayLabel = (iso: string) => dayFmt.format(new Date(`${iso}T00:00:00`))
const shortDate = (iso: string) => `${Number(iso.slice(8, 10))} ${MONTHS_LONG[Number(iso.slice(5, 7)) - 1].slice(0, 3).toLowerCase()} ${iso.slice(0, 4)}`

/** Riga che si elimina scorrendo verso sinistra (oltre il 35% della larghezza). Il tasto ✕ resta per mouse e tastiera. */
function SwipeRow({ children, onDelete, label, i = 0 }: { children: React.ReactNode; onDelete: () => void; label: string; i?: number }) {
  const [dx, setDx] = useState(0)
  const [drag, setDrag] = useState(false)
  const start = useRef<{ x: number; y: number; locked: boolean | null } | null>(null)
  const row = useRef<HTMLDivElement>(null)

  const down = (e: React.PointerEvent) => {
    if ((e.target as HTMLElement).closest('button')) return
    start.current = { x: e.clientX, y: e.clientY, locked: null }
  }
  const move = (e: React.PointerEvent) => {
    const s = start.current
    if (!s) return
    const mx = e.clientX - s.x, my = e.clientY - s.y
    if (s.locked === null && Math.abs(mx) + Math.abs(my) > 8) {
      s.locked = Math.abs(mx) > Math.abs(my) // orizzontale = swipe, verticale = scroll della pagina
      if (s.locked) { setDrag(true); row.current?.setPointerCapture(e.pointerId) } else start.current = null
    }
    if (s.locked) setDx(Math.min(0, mx))
  }
  const end = () => {
    const s = start.current
    start.current = null
    setDrag(false)
    if (!s?.locked) return
    if (dx < -(row.current?.offsetWidth ?? 300) * 0.35) {
      setDx(-(row.current?.offsetWidth ?? 300) * 1.1)
      setTimeout(onDelete, 180)
    } else setDx(0)
  }

  return (
    <li className="m-rise relative overflow-hidden border-b last:border-0" style={{ animationDelay: `${Math.min(i, 12) * 35}ms` }}>
      {/* il rosso compare solo mentre si trascina: la riga a riposo è trasparente sopra la scheda di vetro */}
      {dx !== 0 && <div className="bg-expense absolute inset-0 flex items-center justify-end pr-5 text-sm font-semibold text-white" aria-hidden="true">Elimina</div>}
      <div ref={row} onPointerDown={down} onPointerMove={move} onPointerUp={end} onPointerCancel={end}
        style={{ transform: dx ? `translateX(${dx}px)` : undefined }}
        className={`${dx !== 0 ? 'bg-card' : ''} relative flex touch-pan-y items-center gap-3 py-2.5 pl-0.5 select-none ${drag ? '' : 'motion-safe:transition-transform'}`}>
        {children}
        <Button variant="ghost" size="icon-sm" aria-label={`Elimina ${label}`} onClick={onDelete}><X /></Button>
      </div>
    </li>
  )
}

export function Transactions(p: PageProps & { onAdd: () => void }) {
  const { data, mutate, year, setYear, onAdd } = p
  // #voce (dal riepilogo in Dashboard) apre direttamente la vista per voce
  const [view, setView] = useState<'mov' | 'voce' | 'ric'>(() => (location.hash === '#voce' ? 'voce' : 'mov'))
  // mese scelto per anno; di default il mese corrente, o l'ultimo con movimenti se l'anno non è quello in corso
  const [now] = useState(() => new Date())
  const [picked, setPicked] = useState<{ year: number; month: number } | null>(null)
  const month = picked?.year === year ? picked.month : year === now.getFullYear() ? now.getMonth() : Math.max(0, lastActualMonth(data.transactions, year))
  const [undo, setUndo] = useState<Transaction | null>(null)
  const cats = useMemo(() => new Map(data.categories.map((c) => [c.code, c])), [data.categories])

  // il toast "Annulla" sparisce dopo 5 secondi
  useEffect(() => {
    if (!undo) return
    const t = setTimeout(() => setUndo(null), 5000)
    return () => clearTimeout(t)
  }, [undo])

  const list = data.transactions
    .filter((t) => Number(t.date.slice(0, 4)) === year && Number(t.date.slice(5, 7)) - 1 === month)
    .sort((a, b) => b.date.localeCompare(a.date))
  const days = groupByDay(list, (code) => flowKind(cats.get(code)))
  const totU = days.reduce((s, d) => s + d.uscite, 0), totE = days.reduce((s, d) => s + d.entrate, 0)

  if (!data.categories.length) return <NoData />

  /** ‹ › tra i mesi, anche a cavallo d'anno */
  function step(dir: 1 | -1) {
    const m = month + dir
    const y = m < 0 ? year - 1 : m > 11 ? year + 1 : year
    const mm = (m + 12) % 12
    if (y !== year) setYear(y)
    setPicked({ year: y, month: mm })
  }

  function remove(t: Transaction) {
    setUndo(t)
    void mutate(() => deleteTransaction(t.id))
  }
  function restore() {
    const t = undo
    setUndo(null)
    if (t) void mutate(() => restoreTransaction(t))
  }

  return (
    <div className="flex flex-col gap-4">
      <div className="md:max-w-md">
        <Segmented label="Vista" value={view} onChange={setView} options={[['mov', 'Movimenti'], ['voce', 'Per voce'], ['ric', 'Ricorrenti']] as const} />
      </div>

      {view === 'ric' ? <Recurring {...p} /> : (
        <>
          <div className="flat flex items-center gap-2 rounded-[20px] p-1.5">
            <Button variant="ghost" size="icon" onClick={() => step(-1)} aria-label="Mese precedente"><ChevronLeft /></Button>
            <div className="min-w-0 flex-1 text-center">
              <div className="text-foreground text-[19px] font-semibold tracking-[-0.015em]">{MONTHS_LONG[month]} {year}</div>
              <div className="mt-1 flex flex-wrap justify-center gap-1.5">
                {totU > 0 && <span className={`${amountPill(false)} px-2.5 py-0.5 text-[13px]`}>−{eurCents(totU)}</span>}
                {totE > 0 && <span className={`${amountPill(true)} px-2.5 py-0.5 text-[13px]`}>+{eurCents(totE)}</span>}
                {!list.length && <span className="text-muted-foreground text-[13px]">nessun movimento</span>}
              </div>
            </div>
            <Button variant="ghost" size="icon" onClick={() => step(1)} aria-label="Mese successivo"><ChevronRight /></Button>
          </div>

          {view === 'voce' ? (
            <ByVoce categories={data.categories} budgets={data.budgets} transactions={data.transactions} year={year} month={month} />
          ) : list.length > 0 ? (
            <div className={`${card} py-1! sm:py-2!`}>
              {days.map((d, di) => (
                <section key={d.date} aria-label={dayLabel(d.date)}>
                  <div className="text-muted-foreground flex items-baseline justify-between gap-3 border-b pt-5 pb-2 text-[13px]">
                    <b className="text-foreground font-semibold tracking-[.06em] uppercase">{dayLabel(d.date)}</b>
                    <span className="tabular-nums">
                      {d.uscite > 0 && <span>−{eurCents(d.uscite)}</span>}
                      {d.entrate > 0 && <span className="text-income ml-2">+{eurCents(d.entrate)}</span>}
                    </span>
                  </div>
                  <ul>
                    {d.items.map((t, ii) => {
                      const c = cats.get(t.code)
                      const inc = flowKind(c) === 'Entrate'
                      const sub = [c?.account, t.note || (t.rule_id ? 'ricorrente' : '')].filter(Boolean).join(' · ')
                      return (
                        <SwipeRow key={t.id} i={di * 2 + ii} label={c?.sub ?? t.code} onDelete={() => remove(t)}>
                          <CategoryIcon category={c} />
                          <div className="min-w-0 flex-1">
                            <div className="text-foreground truncate text-[16px] font-semibold">{c?.sub ?? t.code}</div>
                            {sub && <div className="text-muted-foreground truncate text-xs">{sub}</div>}
                          </div>
                          <span className={amountPill(inc)}>{inc ? '+' : '−'}{eurCents(t.amount)}</span>
                        </SwipeRow>
                      )
                    })}
                  </ul>
                </section>
              ))}
            </div>
          ) : (
            <div className={`${card} flex flex-col items-center gap-3 py-10! text-center`}>
              <p className="text-muted-foreground">Nessun movimento a {MONTHS_LONG[month].toLowerCase()} {year}.</p>
              <Button onClick={onAdd}><Plus /> Nuova spesa</Button>
            </div>
          )}
          {view === 'mov' && list.length > 0 && <p className="text-muted-foreground text-[13px]">Scorri un movimento verso sinistra (o usa la X) per eliminarlo. Hai 5 secondi per annullare.</p>}
        </>
      )}

      {undo && (
        <div role="status" className="m-sheet glass-dark fixed bottom-[calc(6rem+env(safe-area-inset-bottom))] left-1/2 z-40 flex -translate-x-1/2 items-center gap-4 rounded-2xl px-4 py-2 text-[15px] whitespace-nowrap md:bottom-6">
          <span>{cats.get(undo.code)?.sub ?? 'Movimento'} eliminato</span>
          <button type="button" onClick={restore} className="min-h-11 font-semibold underline underline-offset-4">Annulla</button>
        </div>
      )}
    </div>
  )
}

/** Regole ricorrenti: elenco, proposte dal foglio "Eventi ricorrenti" dell'Excel, nuova regola */
function Recurring({ data, mutate }: PageProps) {
  const [today] = useState(() => todayISO())
  const [proposals, setProposals] = useState<RecurringProposal[] | null>(null)
  const [draft, setDraft] = useState<{ code?: string; amount?: string; cadence: Cadence; day: string; start: string }>({ cadence: 'monthly', day: '1', start: today })
  const [msg, setMsg] = useState('')
  const formRef = useRef<HTMLFormElement>(null)
  const cats = useMemo(() => new Map(data.categories.map((c) => [c.code, c])), [data.categories])
  const nameOf = (c?: Category) => (c ? (c.sub && c.sub !== c.account ? `${c.sub} · ${c.account}` : c.account) : '?')

  if (!data.rulesReady) {
    return (
      <Notice><b>Manca un passaggio su Supabase.</b> Per le spese ricorrenti esegui una volta <code>supabase/migrations/0003_recurring.sql</code> nel SQL Editor, poi ricarica la pagina.</Notice>
    )
  }

  async function onExcel(e: React.ChangeEvent<HTMLInputElement>) {
    const f = e.target.files?.[0]
    e.target.value = ''
    if (!f) return
    try {
      setProposals(parseRecurring(await f.arrayBuffer(), data.categories))
    } catch (err) {
      setMsg('File non leggibile: ' + (err as Error).message)
    }
  }

  function complete(p: RecurringProposal) {
    const start = p.start ?? today
    setDraft({ code: p.code ?? undefined, amount: p.amount != null ? String(p.amount).replace('.', ',') : '', cadence: p.cadence, day: String(Number(start.slice(8, 10))), start })
    setMsg(`Controlla importo, giorno e data di inizio per ${p.label}, poi "Aggiungi regola".`)
    formRef.current?.scrollIntoView({ behavior: 'smooth', block: 'center' })
  }

  async function submit(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    const f = new FormData(e.currentTarget)
    const amount = Math.abs(Number(String(f.get('amount')).replace(',', '.')))
    const day = Math.min(31, Math.max(1, Math.round(Number(f.get('day')) || 1)))
    const start_date = String(f.get('start'))
    if (!amount || !start_date) return
    const rule = { code: String(f.get('code')), amount, note: String(f.get('note') ?? ''), cadence: f.get('cadence') as Cadence, day, start_date, end_date: null, generated_until: null, active: true }
    await mutate(() => addRule(rule))
    const first = nextOccurrence({ ...rule, id: '' }, addDays(start_date, -1))
    setMsg(start_date <= today ? 'Regola aggiunta: le scadenze già passate sono state registrate.' : `Regola aggiunta: dal ${shortDate(first ?? start_date)} la spesa si registra da sola.`)
    setDraft({ cadence: 'monthly', day: '1', start: today })
  }

  return (
    <>
      <div className={card}>
        <div className="mb-1 flex flex-wrap items-baseline justify-between gap-2">
          <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">Regole attive</h2>
          <span className="text-muted-foreground text-[13px]">Si registrano da sole alla scadenza, quando apri l'app</span>
        </div>
        {data.rules.map((r) => {
          const c = cats.get(r.code), inc = flowKind(c) === 'Entrate', next = nextOccurrence(r, today)
          return (
            <div key={r.id} className="flex items-center gap-3 border-t py-2.5 first-of-type:border-0">
              <CategoryIcon category={c} />
              <div className="min-w-0 flex-1">
                <div className="truncate font-semibold">{nameOf(c)}</div>
                <div className="text-muted-foreground text-xs">{cadenceLabel(r.cadence)} · giorno {r.day} · {next ? `prossima ${shortDate(next)}` : 'conclusa'}</div>
              </div>
              <span className={amountPill(inc)}>{inc ? '+' : '−'}{eurCents(r.amount)}</span>
              <Button variant="ghost" size="icon-sm" aria-label={`Elimina regola ${nameOf(c)}`}
                onClick={() => confirm('Eliminare la regola? Le spese già registrate restano.') && mutate(() => deleteRule(r.id))}><X /></Button>
            </div>
          )
        })}
        {!data.rules.length && <p className="text-muted-foreground text-sm">Nessuna regola: aggiungine una qui sotto o dalle proposte dell'Excel.</p>}
      </div>

      <div className={card}>
        <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
          <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">Proposte dal tuo Excel</h2>
          <span className="text-muted-foreground text-xs">foglio "Eventi ricorrenti"</span>
        </div>
        {!proposals && <label className={label}>File Excel con il foglio "Eventi ricorrenti"<input type="file" accept=".xlsx,.xls" onChange={onExcel} /></label>}
        {proposals?.map((p) => {
          const active = p.code && data.rules.some((r) => r.code === p.code)
          const what = `${p.kind === 'Entrate' ? 'entrata' : 'spesa'} ${cadenceLabel(p.cadence).toLowerCase()}`
          const detail = !p.code ? `serve una categoria "${p.label}": creala in Budget`
            : p.amount == null ? 'importo e data da completare ("TBD" nell\'Excel)'
            : p.start ? `${eurCents(p.amount)} · dal ${itDate(p.start)}` : `${eurCents(p.amount)} · giorno da scegliere`
          return (
            <div key={p.label + p.cadence} className="flex items-center gap-3 border-t py-2.5 first-of-type:border-0">
              <CategoryIcon category={p.code ? cats.get(p.code) : undefined} />
              <div className="min-w-0 flex-1">
                <div className="font-semibold">{p.label}</div>
                <div className="text-muted-foreground text-xs">{what} · {active ? 'già attiva' : detail}</div>
              </div>
              {active ? <span className="bg-income/15 text-income rounded-full px-2.5 py-0.5 text-xs font-semibold">attiva</span>
                : p.code ? <Button variant="outline" size="sm" onClick={() => complete(p)}>Completa</Button>
                : <span className="bg-accent text-accent-foreground rounded-full px-2.5 py-0.5 text-xs font-semibold whitespace-nowrap">manca categoria</span>}
            </div>
          )
        })}
        {proposals && !proposals.length && <p className="text-muted-foreground text-sm">Nessun foglio "Eventi ricorrenti" in questo file.</p>}
      </div>

      <form ref={formRef} key={JSON.stringify(draft)} onSubmit={submit} className={`${card} grid gap-3 sm:grid-cols-2`}>
        <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground sm:col-span-2">Nuova regola</h2>
        <label className={label}>Categoria<CategorySelect name="code" categories={data.categories} defaultValue={draft.code} /></label>
        <label className={label}>Importo €<input name="amount" inputMode="decimal" placeholder="0,00" defaultValue={draft.amount} className={field} required autoComplete="off" /></label>
        <label className={label}>Cadenza
          <select name="cadence" defaultValue={draft.cadence} className={field}>{CADENCES.map(([k, l]) => <option key={k} value={k}>{l}</option>)}</select>
        </label>
        <label className={label}>Giorno del mese (31 = ultimo)<input name="day" inputMode="numeric" defaultValue={draft.day} className={field} required autoComplete="off" /></label>
        <label className={label}>A partire da<input name="start" type="date" defaultValue={draft.start} className={field} required /></label>
        <label className={label}>Nota<input name="note" placeholder="facoltativa" className={field} autoComplete="off" /></label>
        <p className="text-muted-foreground text-xs sm:col-span-2">Se la data di inizio è nel passato, le scadenze già passate vengono registrate subito: attenzione a non duplicare spese già importate.</p>
        <Button type="submit" className="sm:col-span-2">Aggiungi regola</Button>
        {msg && <p className="text-sm sm:col-span-2" role="status">{msg}</p>}
      </form>
    </>
  )
}
