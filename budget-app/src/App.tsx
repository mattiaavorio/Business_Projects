import { useCallback, useEffect, useRef, useState } from 'react'
import type { Session } from '@supabase/supabase-js'
import { Database, House, LogOut, Plus, Receipt, Target, Wallet } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Logo } from '@/components/Logo'
import { QuickAdd } from '@/components/QuickAdd'
import { ThemeToggle } from '@/components/ThemeToggle'
import { clearLocal, hasStoredSession } from '@/data/local'
import { isConfigured, supabase } from '@/data/supabase'
import { useAppData } from '@/data/useAppData'
import { Login, NewPassword } from '@/pages/Login'
import { Dashboard } from '@/pages/Dashboard'
import { Transactions } from '@/pages/Transactions'
import { BudgetPage } from '@/pages/Budget'
import { TargetPage } from '@/pages/Target'
import { defaultYear } from '@/domain/budget'
import { DataPage } from '@/pages/Data'
import { Notice, PageHead } from '@/pages/shared'

const TABS = [
  ['dash', 'Home', House],
  ['tx', 'Spese', Receipt],
  ['budget', 'Budget', Wallet],
  ['target', 'Target', Target],
  ['data', 'Dati', Database],
] as const
type Tab = (typeof TABS)[number][0]

const longDay = new Intl.DateTimeFormat('it-IT', { weekday: 'long', day: 'numeric', month: 'long' })
/** Intestazione di ogni pagina: eyebrow, titolo, una riga che dice a cosa serve */
const heads = (year: number): Record<Tab, [string, string]> => {
  const d = longDay.format(new Date())
  return {
    dash: [d.charAt(0).toUpperCase() + d.slice(1), 'Quanto hai speso oggi, come va il mese e dove sei con gli obiettivi.'],
    tx: ['Movimenti del mese', 'Aggiungi e cancella spese; "Per voce" dice quanto resta su ogni voce.'],
    budget: [`Budget ${year}`, 'Quanto prevedi di incassare e spendere, voce per voce e mese per mese.'],
    target: ['Risparmi e debiti', "Dove arrivi a fine anno rispetto all'obiettivo che hai scelto."],
    data: ['Importa, esporta, backup', 'Il tuo Excel entra ed esce nello stesso formato. Scarica un backup ogni tanto.'],
  }
}

/** La pagina aperta resta nell'indirizzo (#spese…): ricaricando o tornando indietro si riapre lì */
const tabFromHash = (): Tab => {
  const h = location.hash.slice(1)
  if (h === 'voce') return 'tx'
  return (TABS.find(([k]) => k === h)?.[0] ?? 'dash') as Tab
}

export default function App() {
  const [session, setSession] = useState<Session | null>(null)
  const [ready, setReady] = useState(false)
  const [recovery, setRecovery] = useState(false)

  useEffect(() => {
    supabase.auth.getSession().then(({ data }) => {
      setSession(data.session)
      setReady(true)
    })
    const { data } = supabase.auth.onAuthStateChange((e, s) => {
      if (e === 'PASSWORD_RECOVERY') setRecovery(true)
      setSession(s)
    })
    return () => data.subscription.unsubscribe()
  }, [])

  const offlineEntry = !session && ready && !navigator.onLine && hasStoredSession()
  const app = useAppData(!!session || offlineEntry)

  if (!isConfigured) return <p className="p-6">Manca la configurazione Supabase: copia <code>.env.example</code> in <code>.env.local</code>.</p>
  if (!ready) return null
  if (!session && !offlineEntry) return <Login />
  if (recovery) return <NewPassword onDone={() => setRecovery(false)} />
  const signOut = () => {
    if (app.pending && !confirm(`Hai ${app.pending} spese non ancora inviate (salvate senza rete). Uscendo le perdi. Uscire lo stesso?`)) return
    clearLocal()
    void supabase.auth.signOut()
  }
  return <Shell app={app} onSignOut={signOut} />
}

/** L'app una volta entrati: intestazione, sezioni, barra in basso, spesa rapida. Separata dal login per poterla provare con dati finti. */
export function Shell({ app, onSignOut }: { app: ReturnType<typeof useAppData>; onSignOut: () => void }) {
  const [tab, setTabState] = useState<Tab>(tabFromHash)
  const [year, setYear] = useState(() => new Date().getFullYear())
  // ?add=1 apre subito la spesa rapida (scorciatoia "Nuova spesa" dal manifest o da un segnalibro)
  const [quick, setQuick] = useState(() => new URLSearchParams(location.search).has('add'))
  const [toast, setToast] = useState<string | null>(null)

  useEffect(() => {
    const onHash = () => setTabState(tabFromHash())
    window.addEventListener('hashchange', onHash)
    return () => window.removeEventListener('hashchange', onHash)
  }, [])
  const setTab = (t: Tab) => {
    if (location.hash !== `#${t}`) location.hash = t
    setTabState(t)
    window.scrollTo({ top: 0 })
  }

  useEffect(() => {
    if (!toast) return
    const t = setTimeout(() => setToast(null), 3000)
    return () => clearTimeout(t)
  }, [toast])

  // Al primo caricamento: se l'anno corrente non ha dati, apri sull'ultimo anno che ne ha
  const yearPicked = useRef(false)
  useEffect(() => {
    if (yearPicked.current || !app.data.categories.length) return
    yearPicked.current = true
    const years = [...new Set([...app.data.budgets.map((b) => b.year), ...app.data.transactions.map((t) => Number(t.date.slice(0, 4)))])]
    setYear((y) => defaultYear(years, y))
  }, [app.data])

  const closeQuick = useCallback(() => setQuick(false), [])

  const ctx = { ...app, year, setYear }
  const [headTitle, headSub] = heads(year)[tab]
  const idx = TABS.findIndex(([k]) => k === tab)
  const canAdd = app.data.categories.length > 0
  const tabButton = (k: Tab, l: string, Icon: (typeof TABS)[number][2], wide: boolean) => (
    <button key={k} onClick={() => setTab(k)} aria-current={tab === k ? 'page' : undefined}
      className={`relative z-10 flex h-14 flex-col items-center justify-center gap-1 text-[11px] leading-none transition-colors duration-200 md:text-xs ${wide ? 'w-[86px]' : 'flex-1'} ${tab === k ? 'font-semibold text-white' : 'text-white/65 hover:text-white'}`}>
      <Icon className="size-[22px]" strokeWidth={tab === k ? 2 : 1.6} />
      {l}
    </button>
  )

  return (
    <>
      {/* PC: dock flottante in alto al centro (vetro viola scuro, lente sulla voce aperta), segue lo scroll */}
      <div className="sticky top-3 z-30 hidden items-start justify-center px-4 md:flex">
        <nav aria-label="Sezioni" className="dock flex items-center gap-1 rounded-[24px] p-1.5">
          <span className="dock-blob" aria-hidden="true" /><span className="dock-blob" aria-hidden="true" />
          <Logo className="mx-2.5 size-8" />
          <div className="relative flex">
            <span className="lens inset-y-0 left-0 w-[86px]" aria-hidden="true" style={{ transform: `translateX(${idx * 86}px)` }} />
            {TABS.map(([k, l, Icon]) => tabButton(k, l, Icon, true))}
          </div>
          <span className="mx-1.5 h-8 w-px bg-white/15" aria-hidden="true" />
          {canAdd && <Button onClick={() => setQuick(true)}><Plus /> Nuova spesa</Button>}
          <ThemeToggle className="text-white/75 hover:bg-white/10 hover:text-white" />
          <Button variant="ghost" size="icon" className="text-white/75 hover:bg-white/10 hover:text-white" onClick={onSignOut} aria-label="Esci" title="Esci"><LogOut /></Button>
        </nav>
      </div>

      {/* iPhone: in alto solo logo e comandi, scorrono via con la pagina */}
      <div className="mx-auto flex max-w-5xl items-center gap-2 px-4 pt-[calc(0.75rem+env(safe-area-inset-top))] md:hidden">
        <Logo className="size-8" />
        <div className="ml-auto flex items-center">
          {app.loading && <span className="text-muted-foreground mr-1 text-xs" role="status">sincronizzo…</span>}
          <ThemeToggle />
          <Button variant="ghost" size="icon" onClick={onSignOut} aria-label="Esci" title="Esci"><LogOut /></Button>
        </div>
      </div>

      <main className="mx-auto flex max-w-5xl flex-col gap-4 px-4 pt-3 pb-[calc(7.5rem+env(safe-area-inset-bottom))] md:pt-8 md:pb-16">
        <PageHead eyebrow={TABS[idx][1]} title={headTitle} sub={headSub} />
        {app.loading && <span className="text-muted-foreground hidden text-xs md:block" role="status">Sincronizzo…</span>}
        {app.offline && (
          <Notice>
            <b>Sei offline.</b> Vedi i dati dell'ultima apertura{app.pending ? `; ${app.pending} ${app.pending === 1 ? 'spesa parte' : 'spese partono'} appena torni online` : '; le spese che aggiungi partono appena torni online'}.
          </Notice>
        )}
        {!app.offline && app.pending > 0 && <Notice>Invio di {app.pending} {app.pending === 1 ? 'spesa salvata' : 'spese salvate'} senza rete…</Notice>}
        {app.error && <Notice tone="error">{app.error}</Notice>}
        {/* al cambio di sezione la pagina entra dal basso */}
        <div key={tab} className="m-page flex flex-col gap-4">
          {tab === 'dash' && <Dashboard {...ctx} />}
          {tab === 'tx' && <Transactions {...ctx} onAdd={() => setQuick(true)} />}
          {tab === 'budget' && <BudgetPage {...ctx} />}
          {tab === 'target' && <TargetPage {...ctx} />}
          {tab === 'data' && <DataPage {...ctx} />}
        </div>
      </main>

      {/* iPhone: dock in basso con la lente; il + è un cerchio a sé accanto al dock (fuori dal vetro che ritaglia i bordi,
          su Safari dentro poteva sparire) e non copre gli importi */}
      <nav aria-label="Sezioni" className={`dock fixed bottom-[calc(0.625rem+env(safe-area-inset-bottom))] left-3 z-30 flex items-center rounded-[26px] p-1.5 md:hidden ${canAdd ? 'right-[5.25rem]' : 'right-3'}`}>
        <span className="dock-blob" aria-hidden="true" /><span className="dock-blob" aria-hidden="true" />
        <div className="relative flex min-w-0 flex-1">
          <span className="lens inset-y-0 left-0" aria-hidden="true" style={{ width: `${100 / TABS.length}%`, transform: `translateX(${idx * 100}%)` }} />
          {TABS.map(([k, l, Icon]) => tabButton(k, l, Icon, false))}
        </div>
      </nav>
      {canAdd && (
        <button type="button" onClick={() => setQuick(true)} aria-label="Nuova spesa"
          className="m-press bg-primary text-primary-foreground fixed right-3 bottom-[calc(0.625rem+env(safe-area-inset-bottom))] z-30 grid size-[70px] place-items-center rounded-full border border-white/25 shadow-[0_14px_30px_-10px_rgb(119_0_254/.75)] md:hidden">
          <Plus className="size-7" />
        </button>
      )}

      {quick && (
        <QuickAdd categories={app.data.categories} transactions={app.data.transactions} onAdd={app.addTx}
          onClose={closeQuick} onSaved={(msg) => { setQuick(false); setToast(msg); if (location.search) history.replaceState(null, '', location.pathname + location.hash) }} />
      )}
      {toast && (
        <div role="status" className="m-sheet glass-dark fixed inset-x-4 bottom-[calc(6rem+env(safe-area-inset-bottom))] z-40 mx-auto max-w-sm rounded-2xl px-4 py-3 text-center text-[15px] font-semibold md:bottom-6">
          {toast}
        </div>
      )}
    </>
  )
}
