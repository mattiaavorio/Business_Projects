const eur0 = new Intl.NumberFormat('it-IT', { style: 'currency', currency: 'EUR', maximumFractionDigits: 0 })
const eur2 = new Intl.NumberFormat('it-IT', { style: 'currency', currency: 'EUR' })

export const eur = (n: number) => eur0.format(Math.round(n || 0))
export const eurCents = (n: number) => eur2.format(n || 0)
export const signed = (n: number) => (n > 0 ? '+' : '') + eur(n)
export const itDate = (iso: string) => iso.split('-').reverse().join('/')
export function todayISO(d = new Date()) {
  return new Date(d.getTime() - d.getTimezoneOffset() * 6e4).toISOString().slice(0, 10)
}

const pct1 = new Intl.NumberFormat('it-IT', { style: 'percent', minimumFractionDigits: 1, maximumFractionDigits: 1 })
/** +2,0% / −1,6% / — (null = budget zero) */
export const pctLabel = (p: number | null) => (p == null ? '—' : (p > 0 ? '+' : p < 0 ? '−' : '') + pct1.format(Math.abs(p)))
export const MONTHS_LONG = ['Gennaio', 'Febbraio', 'Marzo', 'Aprile', 'Maggio', 'Giugno', 'Luglio', 'Agosto', 'Settembre', 'Ottobre', 'Novembre', 'Dicembre']
