import { useState } from 'react'
import { AlertTriangle, Info } from 'lucide-react'
import type { useAppData } from '@/data/useAppData'
import { Decode } from '@/components/motion'
import { MONTHS, yearOptions } from '@/domain/budget'
import type { Category } from '@/domain/types'

export type PageProps = ReturnType<typeof useAppData> & { year: number; setYear: (y: number) => void }

// --- Un solo sistema per tutta l'app (guida "UI senza AI slop" + palette del brand) ---
/** Campo: 48px, testo 16px (iPhone non ingrandisce la pagina), bordo e alone nel colore dell'azione al focus */
export const field =
  'border-input bg-background text-foreground placeholder:text-muted-foreground min-h-12 w-full rounded-xl border px-3.5 text-base outline-none transition-[border-color,box-shadow] duration-150 focus-visible:border-primary focus-visible:shadow-[0_0_0_3px_color-mix(in_oklch,var(--primary),transparent_80%)] focus-visible:outline-none disabled:opacity-60'
/** Campo largo quanto il contenuto (anno, mese) */
export const fieldInline = field.replace(' w-full', ' w-auto')
/** Filtro (anno, mese, categoria): piatto, bianco al 70%, bordo sottile (index.css .flat) */
export const filter = field.replace('border-input bg-background', 'flat').replace(' w-full', ' w-auto')
/** Etichetta sopra un campo: 14px, peso normale (solo 400 e 600 nell'app) */
export const label = 'text-muted-foreground flex flex-col gap-1.5 text-sm'
/** Scheda: quasi piena sopra lo sfondo lavanda, raggio 20px (il pannello scuro ne ha 32, i campi 12) */
export const card = 'pane reveal text-card-foreground rounded-[20px] p-4 sm:p-5'
/** Sezione senza riquadro: si apre con una linea scura (per elenchi e riepiloghi: niente scheda intorno) */
export const lined = 'reveal border-foreground/85 border-t pt-4'
/** Importo in pillola (elenchi): uscite su grigio inchiostro, entrate su verde */
export const amountPill = (income: boolean) =>
  `inline-flex items-center rounded-full px-3 py-1.5 text-[15px] font-semibold tabular-nums whitespace-nowrap ${income ? 'bg-income/12 text-income' : 'bg-foreground/[.07] text-foreground'}`
/** Etichetta piccola sopra un numero: maiuscola, spaziata, grigia */
export const meta = 'text-muted-foreground text-xs font-semibold tracking-[.08em] uppercase'

export function YearSelect({ year, setYear, data }: PageProps) {
  const [current] = useState(() => new Date().getFullYear())
  const dataYears = [year, ...data.budgets.map((b) => b.year), ...data.transactions.map((t) => Number(t.date.slice(0, 4)))]
  return (
    <select aria-label="Anno" className={filter} value={year} onChange={(e) => setYear(Number(e.target.value))}>
      {yearOptions(dataYears, current).map((y) => <option key={y}>{y}</option>)}
    </select>
  )
}

export function MonthSelect({ value, onChange }: { value: number; onChange: (m: number) => void }) {
  return (
    <select aria-label="Mese" className={filter} value={value} onChange={(e) => onChange(Number(e.target.value))}>
      {MONTHS.map((m, i) => <option key={m} value={i}>{m}</option>)}
    </select>
  )
}

/** Select categorie raggruppate per tipo · account */
export function CategorySelect({ categories, name, defaultValue, value, onChange }: { categories: Category[]; name?: string; defaultValue?: string; value?: string; onChange?: (code: string) => void }) {
  const groups = new Map<string, Category[]>()
  for (const c of categories.filter((c) => c.active)) {
    const k = `${c.kind} · ${c.account}`
    groups.set(k, [...(groups.get(k) ?? []), c])
  }
  return (
    <select name={name} aria-label="Categoria" className={field} defaultValue={defaultValue} value={value} onChange={onChange && ((e) => onChange(e.target.value))} required>
      {[...groups].map(([g, cs]) => (
        <optgroup key={g} label={g}>
          {cs.map((c) => <option key={c.code} value={c.code}>{c.sub}</option>)}
        </optgroup>
      ))}
    </select>
  )
}

/** Selettore a segmenti, piatto: sotto la voce scelta scorre una pillola piena (inchiostro) con un piccolo rimbalzo */
export function Segmented<T extends string>({ options, value, onChange, label: aria }: { options: readonly (readonly [T, string])[]; value: T; onChange: (v: T) => void; label: string }) {
  const i = Math.max(0, options.findIndex(([k]) => k === value))
  return (
    <div role="radiogroup" aria-label={aria} className="flat relative grid h-11 rounded-full p-1" style={{ gridTemplateColumns: `repeat(${options.length}, minmax(0, 1fr))` }}>
      <span aria-hidden="true" className="slide-pill bg-foreground absolute inset-y-1 left-1 rounded-full"
        style={{ width: `calc((100% - 0.5rem) / ${options.length})`, transform: `translateX(${i * 100}%)` }} />
      {options.map(([k, l]) => (
        <button key={k} type="button" role="radio" aria-checked={k === value} onClick={() => onChange(k)}
          className={`relative z-10 truncate rounded-full px-2 text-sm font-semibold transition-colors duration-200 ${k === value ? 'text-background' : 'text-muted-foreground hover:text-foreground'}`}>
          {l}
        </button>
      ))}
    </div>
  )
}

/** Intestazione di pagina: eyebrow viola, titolo grande (gradiente viola, si "decodifica" all'apertura), una riga di testo */
export function PageHead({ eyebrow, title, sub }: { eyebrow: string; title: string; sub: string }) {
  return (
    <header className="flex flex-col gap-1.5 pt-1 pb-1 md:pt-2">
      <span className="eyebrow">{eyebrow}</span>
      <h1 className="text-[clamp(30px,3.6vw,44px)] leading-[1.08] font-semibold tracking-[-0.03em]"><Decode text={title} /></h1>
      <p className="text-muted-foreground max-w-[60ch] text-[15px] leading-relaxed">{sub}</p>
    </header>
  )
}

/** Intestazione di una sezione dentro la pagina: stessa ricetta, un gradino sotto */
export function SectionHead({ eyebrow, title, sub }: { eyebrow: string; title: string; sub: string }) {
  return (
    <div className="mt-4 flex flex-col gap-1">
      <span className="eyebrow">{eyebrow}</span>
      <h2 className="text-[clamp(24px,2.6vw,32px)] leading-tight font-semibold tracking-[-0.03em]">{title}</h2>
      <p className="text-muted-foreground text-[15px]">{sub}</p>
    </div>
  )
}

/** Un solo stile di avviso per tutta l'app */
export function Notice({ tone = 'info', children }: { tone?: 'info' | 'error'; children: React.ReactNode }) {
  const Icon = tone === 'error' ? AlertTriangle : Info
  return (
    <div role={tone === 'error' ? 'alert' : 'status'} className={`flex items-start gap-3 rounded-xl border p-3.5 text-[15px] ${tone === 'error' ? 'border-expense/40 bg-expense/5' : 'flat'}`}>
      <Icon className={`mt-0.5 size-[18px] flex-none ${tone === 'error' ? 'text-expense' : 'text-primary-text'}`} />
      <div className="min-w-0 flex-1">{children}</div>
    </div>
  )
}

/** Titolo di sezione dentro una scheda: nome a sinistra, nota (13px) a destra */
export function CardHead({ title, note }: { title: string; note?: React.ReactNode }) {
  return (
    <div className="mb-3 flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1">
      <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground">{title}</h2>
      {note && <span className="text-muted-foreground text-xs">{note}</span>}
    </div>
  )
}

export const NoData = () => <Notice>Nessuna categoria: importa il tuo Excel dalla scheda <b>Dati</b>.</Notice>
