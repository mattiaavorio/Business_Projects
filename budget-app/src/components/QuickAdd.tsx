// Spesa rapida: importo → categoria (ultime usate in cima) → Salva. Pannello dal basso su iPhone, finestra al centro su PC.
import { useEffect, useMemo, useRef, useState } from 'react'
import { X } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { CategoryIcon } from '@/components/CategoryIcon'
import { parseEuro, quickCategories } from '@/domain/budget'
import { addDays } from '@/domain/daily'
import type { Category, Transaction } from '@/domain/types'
import { eurCents, todayISO } from '@/lib/format'
import { Segmented, field, label } from '@/pages/shared'

interface Props {
  categories: Category[]
  transactions: Transaction[]
  /** salva (o mette in coda senza rete) */
  onAdd: (t: Omit<Transaction, 'id'>) => Promise<'saved' | 'queued' | 'error'>
  onClose: () => void
  onSaved: (msg: string, date: string) => void
}

export function QuickAdd({ categories, transactions, onAdd, onClose, onSaved }: Props) {
  const quick = useMemo(() => quickCategories(transactions, categories, 6), [transactions, categories])
  // recenti, poi tutte le categorie per gruppo
  const groups = useMemo(() => {
    const m = new Map<string, Category[]>()
    if (quick.length) m.set('Recenti', quick)
    // prima le uscite (le più usate), poi le entrate; gruppi del budget (Costi fissi, Costi variabili…)
    const act = categories.filter((c) => c.active)
    for (const c of [...act.filter((c) => c.kind === 'Uscite'), ...act.filter((c) => c.kind !== 'Uscite')]) {
      const g = c.grp || c.account
      m.set(g, [...(m.get(g) ?? []), c])
    }
    return [...m]
  }, [quick, categories])
  const [code, setCode] = useState(quick[0]?.code ?? categories[0]?.code ?? '')
  const [amount, setAmount] = useState('')
  const [when, setWhen] = useState<'oggi' | 'ieri' | 'altro'>('oggi')
  const [today] = useState(() => todayISO())
  const [other, setOther] = useState(today)
  const [note, setNote] = useState('')
  const [busy, setBusy] = useState(false)
  const amountRef = useRef<HTMLInputElement>(null)

  const cat = categories.find((c) => c.code === code)
  const parsed = parseEuro(amount)
  const value = Number.isFinite(parsed) ? Math.round(Math.abs(parsed) * 100) / 100 : 0
  const date = when === 'oggi' ? today : when === 'ieri' ? addDays(today, -1) : other
  const noun = cat?.kind === 'Entrate' ? 'entrata' : 'spesa'

  // Esc chiude; la pagina sotto non scorre mentre il pannello è aperto
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && onClose()
    window.addEventListener('keydown', onKey)
    const prev = document.body.style.overflow
    document.body.style.overflow = 'hidden'
    amountRef.current?.focus()
    return () => {
      window.removeEventListener('keydown', onKey)
      document.body.style.overflow = prev
    }
  }, [onClose])

  async function save(e: React.FormEvent) {
    e.preventDefault()
    if (!value || !code || busy) return
    setBusy(true)
    const res = await onAdd({ date, code, amount: value, note: note.trim() })
    if (res === 'error') return setBusy(false)
    const what = `${cat?.sub ?? 'Movimento'} · ${eurCents(value)}`
    onSaved(res === 'queued' ? `${what} in coda: parte quando torni online` : `${what} salvato`, date)
  }

  return (
    <div className="fixed inset-0 z-50 flex items-end justify-center sm:items-center" role="dialog" aria-modal="true" aria-labelledby="quick-title">
      <button type="button" aria-label="Chiudi" className="m-fade absolute inset-0 bg-[rgb(25_24_26/.3)]" onClick={onClose} />
      {/* Un solo elemento che scorre (il corpo): su iPhone uno scorrimento dentro un altro non partiva.
          Pannello pieno (niente vetro): più contrasto e scorrimento affidabile. Salva resta sempre in basso. */}
      <form onSubmit={save}
        className="bg-background m-sheet relative flex max-h-[92dvh] w-full flex-col overflow-hidden rounded-t-[32px] border shadow-[0_-18px_50px_-20px_rgb(52_31_77/.45)] sm:max-h-[88dvh] sm:max-w-2xl sm:rounded-[32px]">
        <div className="flex items-center justify-between px-5 pt-5 pb-2 sm:px-7 sm:pt-6">
          <h2 id="quick-title" className="text-foreground text-[22px] font-semibold tracking-[-0.02em]">Nuova {noun}</h2>
          <Button type="button" variant="ghost" size="icon-sm" onClick={onClose} aria-label="Chiudi"><X /></Button>
        </div>

        <div className="min-h-0 flex-1 touch-pan-y overflow-y-auto overscroll-contain px-5 pb-4 sm:px-7">
          <label className="border-foreground/15 flex items-baseline gap-2 border-b pb-2">
            <span className="text-muted-foreground text-3xl font-semibold">€</span>
            <input ref={amountRef} value={amount} onChange={(e) => setAmount(e.target.value.replace(/[^\d.,]/g, ''))}
              inputMode="decimal" placeholder="0,00" aria-label="Importo" autoComplete="off"
              className="placeholder:text-muted-foreground/50 text-foreground w-full bg-transparent text-5xl font-semibold tracking-tight tabular-nums outline-none focus-visible:outline-none" />
          </label>

          <div className="mt-4 flex flex-col gap-2">
            <Segmented label="Data" value={when} onChange={setWhen} options={[['oggi', 'Oggi'], ['ieri', 'Ieri'], ['altro', 'Altro giorno']] as const} />
            {when === 'altro' && <input type="date" aria-label="Data" value={other} onChange={(e) => setOther(e.target.value)} className={field} />}
          </div>

          {/* tutte le categorie come bottoni: recenti in cima, poi per gruppo */}
          <fieldset className="mt-5">
            <legend className="sr-only">Categoria</legend>
            {groups.map(([g, cs]) => (
              <div key={g} className="mt-5 first:mt-0">
                <h3 className="text-muted-foreground mb-2.5 text-xs font-semibold tracking-[.08em] uppercase">{g}</h3>
                <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-3 sm:gap-3">
                  {cs.map((c) => {
                    const on = c.code === code
                    return (
                      <button key={g + c.code} type="button" onClick={() => setCode(c.code)} aria-pressed={on}
                        className={`m-press flex min-h-[52px] items-center gap-2.5 rounded-2xl border p-1.5 pr-3 text-left text-[15px] ${on ? 'border-primary bg-primary text-primary-foreground shadow-[0_8px_18px_-8px_rgb(119_0_254/.7)]' : 'border-foreground/12 text-foreground hover:border-foreground/40'}`}>
                        <span className={on ? '[&>span]:bg-white/20 [&>span]:text-white' : ''}><CategoryIcon category={c} /></span>
                        <span className="min-w-0 truncate font-semibold">{c.sub}</span>
                      </button>
                    )
                  })}
                </div>
              </div>
            ))}
          </fieldset>

          <label className={`${label} mt-6`}>Nota (facoltativa)
            <input value={note} onChange={(e) => setNote(e.target.value)} className={field} autoComplete="off" />
          </label>
        </div>

        <div className="border-foreground/10 border-t px-5 pt-3 pb-[calc(1rem+env(safe-area-inset-bottom))] sm:px-7 sm:pb-5">
          <Button type="submit" size="lg" className="w-full" disabled={!value || busy}>{busy ? 'Salvo…' : value ? `Salva ${noun} di ${eurCents(value)}${cat ? ` · ${cat.sub}` : ''}` : `Salva ${noun}`}</Button>
        </div>
      </form>
    </div>
  )
}
