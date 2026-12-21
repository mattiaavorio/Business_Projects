import { describe, expect, it } from 'vitest'
import { buildBackup, parseBackup, type BackupData } from './backup'

const data: BackupData = {
  categories: [{ code: '100-001', kind: 'Uscite', grp: 'Costi Fissi', account: 'Casa', sub: 'Affitto', sort: 1, active: true }],
  budgets: [{ year: 2027, month: 1, code: '100-001', amount: -50.5 }],
  transactions: [{ id: 'a', date: '2027-01-02', code: '100-001', amount: 10, note: 'x' }],
  adjustments: [{ id: 'b', year: 2027, month: 1, code: '100-001', amount: -5, note: '' }],
  targets: [{ year: 2027, saldo: null }],
  goals: [{ year: 2027, code: '100-001', amount: 1000, opening: null }],
  rules: [{ id: 'r', code: '100-001', amount: 750, note: '', cadence: 'monthly', day: 1, start_date: '2027-01-01', end_date: null, generated_until: '2027-01-01', active: true }],
}

describe('backup', () => {
  it('round-trip senza perdite', () => {
    expect(parseBackup(buildBackup(data))).toEqual(data)
  })
  it('rifiuta JSON non valido e file di altre app', () => {
    expect(() => parseBackup('{')).toThrow(/JSON/)
    expect(() => parseBackup('{"app":"altro"}')).toThrow(/Budget APP/)
  })
  it('rifiuta versioni e sezioni mancanti', () => {
    const ok = JSON.parse(buildBackup(data))
    expect(() => parseBackup(JSON.stringify({ ...ok, version: 99 }))).toThrow(/Versione/)
    expect(() => parseBackup(JSON.stringify({ ...ok, budgets: undefined }))).toThrow(/budgets/)
  })
  it('accetta i backup precedenti senza obiettivi', () => {
    const old = JSON.parse(buildBackup(data))
    delete old.goals
    delete old.rules
    const back = parseBackup(JSON.stringify(old))
    expect(back.goals).toEqual([])
    expect(back.rules).toEqual([])
  })
  it('rifiuta regole ricorrenti con categoria inesistente', () => {
    const bad = { ...data, rules: [{ ...data.rules[0], code: '999' }] }
    expect(() => parseBackup(buildBackup(bad))).toThrow(/999/)
  })
  it('rifiuta righe con categoria inesistente', () => {
    const bad = { ...data, transactions: [{ ...data.transactions[0], code: '999' }] }
    expect(() => parseBackup(buildBackup(bad))).toThrow(/999/)
  })
})
