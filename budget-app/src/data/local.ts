// Copia locale per l'uso senza rete: i dati dell'ultima apertura e le spese in coda.
// localStorage può mancare o rifiutare (navigazione privata, spazio pieno): ogni accesso è protetto e l'app
// funziona lo stesso, solo senza copia locale.
import type { Transaction } from '@/domain/types'
import type { AppData } from './repo'

const CACHE = 'budget-cache-v1'
const OUTBOX = 'budget-outbox-v1'

function read<T>(key: string): T | null {
  try {
    const raw = localStorage.getItem(key)
    return raw ? (JSON.parse(raw) as T) : null
  } catch {
    return null
  }
}
function write(key: string, value: unknown) {
  try {
    localStorage.setItem(key, JSON.stringify(value))
  } catch {
    /* niente copia locale: pazienza */
  }
}

export const loadCache = () => read<AppData>(CACHE)
export const saveCache = (d: AppData) => write(CACHE, d)
export const loadOutbox = () => read<Transaction[]>(OUTBOX) ?? []
export const saveOutbox = (rows: Transaction[]) => write(OUTBOX, rows)

/** All'uscita: via la copia dei dati (la coda resta solo se l'utente ha scelto di tenerla) */
export function clearLocal(keepOutbox = false) {
  try {
    localStorage.removeItem(CACHE)
    if (!keepOutbox) localStorage.removeItem(OUTBOX)
  } catch {
    /* ignorato */
  }
}

/** C'è una sessione Supabase salvata sul dispositivo? Serve per entrare senza rete quando il token è scaduto. */
export function hasStoredSession(): boolean {
  try {
    return Object.keys(localStorage).some((k) => k.startsWith('sb-') && k.endsWith('-auth-token'))
  } catch {
    return false
  }
}
