import { useCallback, useEffect, useRef, useState } from 'react'
import { isNetworkError, mergePending, stillPending } from '@/domain/offline'
import type { Transaction } from '@/domain/types'
import { todayISO } from '@/lib/format'
import { loadCache, loadOutbox, saveCache, saveOutbox } from './local'
import { type AppData, addTransaction, generateDue, loadAll, sendPending } from './repo'

const EMPTY: AppData = { categories: [], budgets: [], transactions: [], adjustments: [], targets: [], goals: [], goalsReady: true, rateReady: true, rules: [], rulesReady: true }

const online = () => (typeof navigator === 'undefined' ? true : navigator.onLine)

/**
 * Carica tutti i dati dell'utente (volumi piccoli: uso personale) e li ricarica dopo ogni modifica.
 * Senza rete: mostra la copia dell'ultima apertura e mette in coda le nuove spese, inviate al ritorno della rete.
 */
export function useAppData(enabled: boolean) {
  // parte subito dalla copia locale (apertura istantanea), poi la rete la sostituisce
  const [data, setData] = useState<AppData>(() => {
    const c = loadCache()
    return c ? { ...c, transactions: mergePending(c.transactions, loadOutbox()) } : EMPTY
  })
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [offline, setOffline] = useState(false)
  const [pending, setPending] = useState(() => loadOutbox().length)
  const busy = useRef(false)

  const reload = useCallback(async () => {
    if (busy.current) return
    busy.current = true
    setLoading(true)
    try {
      // prima la coda: così i dati riletti la contengono già
      let outbox = loadOutbox()
      if (outbox.length) {
        outbox = stillPending(outbox, await sendPending(outbox))
        saveOutbox(outbox)
        setPending(outbox.length)
      }
      let d = await loadAll()
      // ricorrenti: registra le scadenze arrivate fino a oggi, poi rilegge
      if (d.rulesReady && d.rules.length && (await generateDue(d.rules, todayISO()))) d = await loadAll()
      saveCache(d)
      setData(d)
      setOffline(false)
      setError(null)
    } catch (e) {
      if (isNetworkError(e, online())) {
        setOffline(true) // resta sui dati locali
        setError(null)
      } else setError((e as Error).message)
    } finally {
      busy.current = false
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    if (!enabled) return
    void reload()
    // al ritorno della rete (o riaprendo l'app dallo sfondo) invia la coda e aggiorna
    const onOnline = () => void reload()
    const onVisible = () => document.visibilityState === 'visible' && void reload()
    const onOffline = () => setOffline(true)
    window.addEventListener('online', onOnline)
    window.addEventListener('offline', onOffline)
    document.addEventListener('visibilitychange', onVisible)
    return () => {
      window.removeEventListener('online', onOnline)
      window.removeEventListener('offline', onOffline)
      document.removeEventListener('visibilitychange', onVisible)
    }
  }, [enabled, reload])

  /** Esegue una modifica e poi ricarica (solo con la rete: offline si possono solo aggiungere spese) */
  const mutate = useCallback(
    async (fn: () => Promise<unknown>) => {
      try {
        await fn()
      } catch (e) {
        setError(isNetworkError(e, online()) ? 'Senza rete questa modifica non si può fare: riprova quando torni online.' : (e as Error).message)
        return
      }
      await reload()
    },
    [reload],
  )

  /** Nuova spesa: con la rete la salva subito, senza la mette in coda e la mostra già. */
  const addTx = useCallback(
    async (t: Omit<Transaction, 'id'>): Promise<'saved' | 'queued' | 'error'> => {
      const row: Transaction = { ...t, id: crypto.randomUUID() }
      try {
        if (!online()) throw new TypeError('Failed to fetch')
        await addTransaction(row)
        await reload()
        return 'saved'
      } catch (e) {
        if (!isNetworkError(e, online())) {
          setError((e as Error).message)
          return 'error'
        }
        const outbox = [...loadOutbox(), row]
        saveOutbox(outbox)
        setPending(outbox.length)
        setOffline(true)
        setData((d) => ({ ...d, transactions: mergePending(d.transactions, [row]) }))
        return 'queued'
      }
    },
    [reload],
  )

  return { data, loading, error, reload, mutate, addTx, offline, pending }
}
