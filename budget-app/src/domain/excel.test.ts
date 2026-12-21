import * as XLSX from 'xlsx'
import { describe, expect, it } from 'vitest'
import { budgetMatrix } from './budget'
import { budgetGrid, buildFlatWorkbook, isFlatWorkbook, onlyNew, parseFlatWorkbook, parseWorkbook, toISODate } from './excel'
import type { Category, Kind } from './types'

function book(sheets: Record<string, unknown[]>): ArrayBuffer {
  const wb = XLSX.utils.book_new()
  for (const [n, rows] of Object.entries(sheets)) XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet(rows), n)
  return XLSX.write(wb, { type: 'array', bookType: 'xlsx' })
}
const CATS = [
  { Layer_1: 'Entrate', Layer_2: 'Entrate Fisse', Account: 'Stipendio', 'Sub-Account': 'Stipendio', 'Account Code': '100-001' },
  { Layer_1: 'Uscite', Layer_2: 'Costi Variabili', Account: 'Casa', 'Sub-Account': 'Alimenti', 'Account Code': '100-008' },
]

describe('parseWorkbook', () => {
  it('budget in formato lungo (come il file Excel attuale)', () => {
    const p = parseWorkbook(book({ Categorie: CATS, 'Budget 27': [{ 'Account Code': '100-008', Mese: 1, Amount: 280 }, { 'Account Code': '100-008', Mese: 2, Amount: 300 }] }), 2027)
    expect(p.categories).toHaveLength(2)
    expect(p.budget).toEqual([{ year: 2027, month: 1, code: '100-008', amount: 280 }, { year: 2027, month: 2, code: '100-008', amount: 300 }])
  })
  it('budget in formato largo Gen..Dic', () => {
    const p = parseWorkbook(book({ 'Budget 2028': [{ 'Account Code': '100-008', Account: 'Casa', Gen: 10, Feb: 20, Dic: 120 }] }), 2028)
    expect(p.budget.map((b) => [b.month, b.amount])).toEqual([[1, 10], [2, 20], [12, 120]])
  })
  it('transazioni + warning su codici ignoti e importi negativi', () => {
    const p = parseWorkbook(book({ Categorie: CATS, 'Actuals trans': [{ 'Account Code': '100-008', Amount: -12.5, Data: '2027-01-02', Note: 'x' }, { 'Account Code': '999', Amount: 1, Data: '02/01/2027' }] }), 2027)
    expect(p.transactions[0]).toEqual({ date: '2027-01-02', code: '100-008', amount: 12.5, note: 'x' })
    expect(p.transactions[1].date).toBe('2027-01-02')
    expect(p.warnings.join()).toMatch(/negativo/)
    expect(p.warnings.join()).toMatch(/999/)
  })
  it('date', () => {
    expect(toISODate(new Date(2027, 0, 31))).toBe('2027-01-31')
    expect(toISODate(46388)).toBe('2027-01-01') // seriale Excel
  })
})

const cat = (code: string, kind: Kind, grp: string, account: string, sub = account, sort = 0): Category => ({ code, kind, grp, account, sub, sort, active: true })

describe('file flat (verticale)', () => {
  const cats = [
    cat('100-001', 'Entrate', 'Entrate Fisse', 'Stipendio', 'Stipendio', 0),
    cat('100-008', 'Uscite', 'Costi Variabili', 'Casa', 'Alimenti', 1),
    cat('100-020', 'Uscite', 'Costi Variabili', 'Tempo Libero', 'Varie', 2),
    cat('100-021', 'Uscite', 'Costi Variabili', 'Casa', 'Varie', 3),
  ]
  const txs = [
    { date: '2027-01-31', code: '100-001', amount: 2300, note: '' },
    { date: '2027-01-02', code: '100-008', amount: 12.5, note: 'spesa' },
    { date: '2027-01-02', code: '100-008', amount: 12.5, note: 'spesa' },
  ]

  it('round-trip: export → import = stesse voci, stesso budget, stessi movimenti (nessuna voce nuova)', () => {
    const B = budgetMatrix(cats, [{ year: 2027, month: 1, code: '100-001', amount: 2800 }, { year: 2027, month: 12, code: '100-021', amount: -12.5 }], 2027)
    const buf = buildFlatWorkbook(cats, budgetGrid(cats, B, 2027), txs)
    expect(isFlatWorkbook(buf)).toBe(true)
    const back = parseFlatWorkbook(buf, cats, 1999)
    expect(back.warnings).toEqual([])
    expect(back.categories).toEqual([])
    expect(budgetMatrix(cats, back.budget, 2027)).toEqual(B)
    expect(back.transactions).toEqual([...txs].sort((a, b) => a.date.localeCompare(b.date)))
  })

  it('voci nuove create dal file con codice 900-xxx; anno mancante = anno scelto; mese anche a parole', () => {
    const p = parseFlatWorkbook(book({
      Budget: [
        { Mese: 'Gen', Tipo: 'Uscite', Gruppo: 'Costi Fissi', Categoria: 'Casa', Voce: 'Affitto', Importo: 800 },
        { Anno: 2028, Mese: 2, Tipo: 'Uscite', Gruppo: 'Costi Fissi', Categoria: 'Casa', Voce: ' affitto ', Importo: 800 },
      ],
      Movimenti: [{ Data: '2027-01-01', Voce: 'Affitto', Importo: 800 }, { Data: '2027-01-03', Voce: 'Stipendio', Importo: 2300 }],
    }), cats, 2027)
    expect(p.categories).toEqual([cat('900-001', 'Uscite', 'Costi Fissi', 'Casa', 'Affitto', 4)])
    expect(p.budget).toEqual([{ year: 2027, month: 1, code: '900-001', amount: 800 }, { year: 2028, month: 2, code: '900-001', amount: 800 }])
    expect(p.transactions.map((t) => t.code)).toEqual(['900-001', '100-001'])
  })

  it('voce con lo stesso nome in due categorie: serve la Categoria; voce sconosciuta senza Tipo = avviso', () => {
    const p = parseFlatWorkbook(book({
      Movimenti: [
        { Data: '2027-01-01', Categoria: 'Casa', Voce: 'Varie', Importo: 5 },
        { Data: '2027-01-01', Voce: 'Varie', Importo: 6 },
        { Data: '2027-01-01', Voce: 'Boh', Importo: 7 },
        { Data: '2027-01-01', Voce: 'Alimenti', Importo: -8 },
      ],
    }), cats, 2027)
    expect(p.transactions.map((t) => [t.code, t.amount])).toEqual([['100-021', 5], ['100-008', 8]])
    expect(p.warnings.join('\n')).toMatch(/riga 3.*più categorie/)
    expect(p.warnings.join('\n')).toMatch(/riga 4.*Boh.*sconosciuta/)
    expect(p.warnings.join('\n')).toMatch(/riga 5.*negativo/)
  })

  it('il vecchio Excel non è flat', () => {
    expect(isFlatWorkbook(book({ Categorie: CATS, 'Budget 27': [{ 'Account Code': '100-008', Mese: 1, Amount: 280 }] }))).toBe(false)
  })

  it('onlyNew: ricaricare lo stesso file non duplica, ma due spese uguali nello stesso giorno restano due', () => {
    expect(onlyNew(txs, txs)).toEqual([])
    expect(onlyNew(txs, [txs[1]])).toEqual([txs[0], txs[2]])
    expect(onlyNew(txs, [])).toEqual(txs)
  })
})
