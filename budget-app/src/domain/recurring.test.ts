import * as XLSX from 'xlsx'
import { describe, expect, it } from 'vitest'
import { parseRecurring } from './excel'
import { dueTransactions, nextOccurrence, occurrences } from './recurring'
import type { Category, RecurringRule } from './types'

const rule = (p: Partial<RecurringRule>): RecurringRule => ({
  id: 'r', code: 'F', amount: 750, note: '', cadence: 'monthly', day: 1, start_date: '2027-01-01', end_date: null, generated_until: null, active: true, ...p,
})

describe('scadenze', () => {
  it('mensile, dal giorno di inizio in poi', () => {
    expect(occurrences(rule({ start_date: '2027-01-15' }), '2027-01-01', '2027-04-30')).toEqual(['2027-02-01', '2027-03-01', '2027-04-01'])
  })
  it('giorno 31 → ultimo giorno del mese', () => {
    expect(occurrences(rule({ day: 31 }), '2027-01-01', '2027-04-30')).toEqual(['2027-01-31', '2027-02-28', '2027-03-31', '2027-04-30'])
  })
  it('trimestrale e annuale, con data di fine', () => {
    expect(occurrences(rule({ cadence: 'quarterly', day: 10, start_date: '2027-01-10' }), '2027-01-01', '2027-12-31')).toEqual(['2027-01-10', '2027-04-10', '2027-07-10', '2027-10-10'])
    expect(occurrences(rule({ cadence: 'yearly', day: 5, start_date: '2027-03-01' }), '2027-01-01', '2029-12-31')).toEqual(['2027-03-05', '2028-03-05', '2029-03-05'])
    expect(occurrences(rule({ end_date: '2027-02-15' }), '2027-01-01', '2027-12-31')).toEqual(['2027-01-01', '2027-02-01'])
  })
  it('prossima scadenza', () => {
    expect(nextOccurrence(rule({ day: 15 }), '2027-11-15')).toBe('2027-12-15')
    expect(nextOccurrence(rule({ end_date: '2027-01-31' }), '2027-11-15')).toBeNull()
  })
})

describe('transazioni da creare', () => {
  it('fino a oggi, una sola volta: dopo generated_until non si ripetono', () => {
    const r = rule({ start_date: '2027-10-01' })
    const first = dueTransactions([r], '2027-11-14')
    expect(first.rows.map((x) => x.date)).toEqual(['2027-10-01', '2027-11-01'])
    expect(first.rows[0]).toMatchObject({ code: 'F', amount: 750, rule_id: 'r', note: 'ricorrente' })
    expect(first.advanced).toEqual(['r'])
    const again = dueTransactions([{ ...r, generated_until: '2027-11-14' }], '2027-11-20')
    expect(again).toEqual({ rows: [], advanced: [] })
  })
  it('regole disattivate o future: niente', () => {
    expect(dueTransactions([rule({ active: false }), rule({ start_date: '2028-01-01' })], '2027-11-14').rows).toHaveLength(0)
  })
})

const cat = (code: string, kind: 'Entrate' | 'Uscite', account: string, sub = account): Category => ({ code, kind, grp: 'x', account, sub, sort: 0, active: true })

describe('foglio Eventi ricorrenti', () => {
  it('proposte: TBD da completare, "Menisle" mensile, Bonus su 4 righe = una trimestrale senza categoria', () => {
    const wb = XLSX.utils.book_new()
    const sheet = XLSX.utils.aoa_to_sheet([
      ['Data', 'Account', 'Amount', 'Tipologia', 'Cadenza', null, 'Stipendio'],
      ['TBD', 'Assicurazione', 'TBD', 'SPESA', 'Annuale', null, 1],
      ['Cont', 'Affitto', 750, 'SPESA', 'Menisle'],
      [new Date(2027, 3, 10), 'Bonus Aprile', 500, 'ENTRATA', 'trimestrale'],
      [new Date(2027, 0, 10), 'Bonus Gennaio', 500, 'ENTRATA', 'trimestrale'],
    ], { cellDates: true })
    XLSX.utils.book_append_sheet(wb, sheet, 'Eventi ricorrenti')
    const buf = XLSX.write(wb, { type: 'array', bookType: 'xlsx' })
    const p = parseRecurring(buf, [cat('M', 'Uscite', 'Moto', 'Assicurazione'), cat('C', 'Uscite', 'Casa', 'Affitto')])
    expect(p).toEqual([
      { label: 'Assicurazione', kind: 'Uscite', cadence: 'yearly', amount: null, start: null, code: 'M' },
      { label: 'Affitto', kind: 'Uscite', cadence: 'monthly', amount: 750, start: null, code: 'C' },
      { label: 'Bonus', kind: 'Entrate', cadence: 'quarterly', amount: 500, start: '2027-01-10', code: null },
    ])
  })
})
