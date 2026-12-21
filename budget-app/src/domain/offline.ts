// Uso senza rete (logica pura): spese in coda finché non torna la connessione, poi inviate una volta sola.
// Ogni spesa in coda ha già il suo id (uuid generato sul telefono): l'invio è un upsert sull'id, quindi
// ripeterlo (rete che cade a metà, due tentativi) non crea mai doppioni.
import type { Transaction } from './types'

/** Movimenti da mostrare: quelli del server più quelli ancora in coda (senza ripetere quelli già arrivati) */
export function mergePending(server: Transaction[], pending: Transaction[]): Transaction[] {
  const ids = new Set(server.map((t) => t.id))
  return [...server, ...pending.filter((t) => !ids.has(t.id))]
}

/** Coda dopo un invio: restano solo quelle non confermate dal server */
export function stillPending(pending: Transaction[], sentIds: string[]): Transaction[] {
  const sent = new Set(sentIds)
  return pending.filter((t) => !sent.has(t.id))
}

/** L'errore viene dalla rete (offline, connessione caduta) e non dai dati? Solo allora si mette in coda. */
export function isNetworkError(e: unknown, online: boolean): boolean {
  if (!online) return true
  const msg = e instanceof Error ? e.message : String(e ?? '')
  return /failed to fetch|networkerror|load failed|network request failed|fetch failed/i.test(msg)
}
