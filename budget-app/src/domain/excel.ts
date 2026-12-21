// Parsing / generazione Excel (pura: riceve un ArrayBuffer, restituisce dati di dominio).
// Formato dell'app: quello flat (verticale) in fondo al file. Il vecchio Excel resta accettato in import:
//  - foglio "Categorie": Layer_1, Layer_2, Account, Sub-Account, Account Code
//  - foglio "Budget…" LUNGO (Account Code, Mese, Amount) oppure LARGO (Account Code, Gen..Dic)
//  - foglio "Actuals…" / "Transazioni…": Account Code, Amount, Data, Note
import * as XLSX from 'xlsx'
import { MONTHS, nextAppCode } from './budget'
import type { BudgetRow, Cadence, Category, Kind, Matrix, Transaction } from './types'

type Row = Record<string, unknown>
const norm = (s: unknown) => String(s ?? '').trim().toLowerCase().replace(/[^a-z0-9]/g, '')
function pick(row: Row, ...names: string[]): unknown {
  for (const k in row) if (names.includes(norm(k))) return row[k]
  return undefined
}
const num = (v: unknown) => {
  const n = typeof v === 'number' ? v : Number(String(v ?? '').replace(',', '.'))
  return Number.isFinite(n) ? n : 0
}

export function toISODate(v: unknown): string | null {
  if (v instanceof Date) {
    // SheetJS crea Date in ora locale a mezzanotte: uso i componenti locali
    return `${v.getFullYear()}-${String(v.getMonth() + 1).padStart(2, '0')}-${String(v.getDate()).padStart(2, '0')}`
  }
  if (typeof v === 'number') return new Date(Math.round((v - 25569) * 864e5)).toISOString().slice(0, 10)
  const s = String(v ?? '')
  let m = s.match(/^(\d{4})-(\d{2})-(\d{2})/)
  if (m) return `${m[1]}-${m[2]}-${m[3]}`
  m = s.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})/)
  if (m) return `${m[3]}-${m[2].padStart(2, '0')}-${m[1].padStart(2, '0')}`
  return null
}

export interface ParsedWorkbook {
  categories: Category[]
  budget: BudgetRow[]
  transactions: Omit<Transaction, 'id'>[]
  warnings: string[]
}

export function parseWorkbook(data: ArrayBuffer, budgetYear: number): ParsedWorkbook {
  const wb = XLSX.read(data, { type: 'array', cellDates: true })
  const sheet = (re: RegExp) => wb.SheetNames.find((n) => re.test(n))
  const rows = (name: string) => XLSX.utils.sheet_to_json<Row>(wb.Sheets[name], { defval: null, raw: true })
  const out: ParsedWorkbook = { categories: [], budget: [], transactions: [], warnings: [] }

  const sc = sheet(/^categor/i)
  if (sc) {
    rows(sc).forEach((r, i) => {
      const code = pick(r, 'accountcode', 'codice')
      if (!code) return
      const kind = String(pick(r, 'layer1') ?? '').trim()
      if (kind !== 'Entrate' && kind !== 'Uscite') return void out.warnings.push(`Categoria ${code}: Layer_1 "${kind}" non valido`)
      out.categories.push({
        code: String(code).trim(),
        kind: kind as Kind,
        grp: String(pick(r, 'layer2') ?? ''),
        account: String(pick(r, 'account') ?? ''),
        sub: String(pick(r, 'subaccount') ?? pick(r, 'account') ?? ''),
        sort: i,
        active: true,
      })
    })
  }

  const sb = sheet(/^budget/i)
  if (sb) {
    for (const r of rows(sb)) {
      const code = pick(r, 'accountcode', 'codice')
      if (!code) continue
      const mese = pick(r, 'mese', 'month')
      if (mese != null && mese !== '') {
        out.budget.push({ year: budgetYear, month: num(mese), code: String(code).trim(), amount: num(pick(r, 'amount', 'importo')) })
      } else {
        MONTHS.forEach((label, i) => {
          const v = pick(r, norm(label), String(i + 1))
          if (v != null && v !== '') out.budget.push({ year: budgetYear, month: i + 1, code: String(code).trim(), amount: num(v) })
        })
      }
    }
    out.budget = out.budget.filter((b) => b.month >= 1 && b.month <= 12)
  }

  const st = sheet(/^(actual|transaz)/i)
  if (st) {
    for (const r of rows(st)) {
      const code = pick(r, 'accountcode', 'codice')
      const date = toISODate(pick(r, 'data', 'date'))
      const raw = pick(r, 'amount', 'importo')
      if (!code || !date || raw == null) continue
      const amount = num(raw)
      // importi negativi nel file → li salvo positivi (il segno lo dà la categoria)
      if (amount < 0) out.warnings.push(`Transazione ${date} ${code}: importo negativo reso positivo`)
      out.transactions.push({ date, code: String(code).trim(), amount: Math.abs(amount), note: String(pick(r, 'note') ?? '') })
    }
  }

  // codici usati ma non presenti nelle categorie
  const known = new Set(out.categories.map((c) => c.code))
  if (known.size) {
    const unknown = new Set([...out.budget, ...out.transactions].map((x) => x.code).filter((c) => !known.has(c)))
    if (unknown.size) out.warnings.push(`Codici senza categoria: ${[...unknown].join(', ')}`)
  }
  return out
}

// --- Foglio "Eventi ricorrenti": Data | Account | Amount | Tipologia (SPESA/ENTRATA) | Cadenza ---
export interface RecurringProposal {
  /** nome nell'Excel, senza il mese (es. "Bonus Gennaio" → "Bonus") */
  label: string
  kind: Kind
  cadence: Cadence
  /** null = "TBD" o mancante: da completare */
  amount: number | null
  /** prima data nota (null = "Cont"/"TBD") */
  start: string | null
  /** categoria trovata per nome (sub-account o account); null = va creata */
  code: string | null
}

const MONTH_WORDS = /\s+(gennaio|febbraio|marzo|aprile|maggio|giugno|luglio|agosto|settembre|ottobre|novembre|dicembre)$/i

function cadenceOf(v: unknown): Cadence | null {
  const s = String(v ?? '').trim().toLowerCase()
  if (s.startsWith('men')) return 'monthly' // anche "Menisle"
  if (s.startsWith('trim')) return 'quarterly'
  if (s.startsWith('ann')) return 'yearly'
  return null
}

/** Proposte di regole ricorrenti dal foglio "Eventi ricorrenti" (colonne a destra ignorate) */
export function parseRecurring(data: ArrayBuffer, categories: Category[]): RecurringProposal[] {
  const wb = XLSX.read(data, { type: 'array', cellDates: true })
  const name = wb.SheetNames.find((n) => /ricorren/i.test(n))
  if (!name) return []
  const rows = XLSX.utils.sheet_to_json<Row>(wb.Sheets[name], { defval: null, raw: true })
  const byKey = new Map<string, RecurringProposal>()
  for (const r of rows) {
    const account = String(pick(r, 'account') ?? '').trim()
    const cadence = cadenceOf(pick(r, 'cadenza', 'cadence'))
    const tip = String(pick(r, 'tipologia', 'tipo') ?? '').trim().toUpperCase()
    if (!account || !cadence || (tip !== 'SPESA' && tip !== 'ENTRATA')) continue
    const kind: Kind = tip === 'SPESA' ? 'Uscite' : 'Entrate'
    const label = account.replace(MONTH_WORDS, '')
    const rawAmt = pick(r, 'amount', 'importo')
    const amount = typeof rawAmt === 'number' ? Math.abs(rawAmt) : null
    const start = pick(r, 'data', 'date') instanceof Date ? toISODate(pick(r, 'data', 'date')) : null
    const key = `${kind}|${label.toLowerCase()}|${cadence}`
    const prev = byKey.get(key)
    if (prev) {
      // stessa voce su più righe (es. Bonus Gennaio/Aprile/…): una regola sola dalla prima data
      if (start && (!prev.start || start < prev.start)) prev.start = start
      if (prev.amount == null) prev.amount = amount
      continue
    }
    const low = label.toLowerCase()
    const cat = categories.find((c) => c.kind === kind && c.sub.toLowerCase() === low) ?? categories.find((c) => c.kind === kind && c.account.toLowerCase() === low)
    byKey.set(key, { label, kind, cadence, amount, start, code: cat?.code ?? null })
  }
  return [...byKey.values()]
}

// --- Formato flat (verticale) dell'app: fogli "Budget" e "Movimenti", senza codici conto ---
// Budget:    Anno | Mese | Tipo | Gruppo | Categoria | Voce | Importo
// Movimenti: Data | Tipo | Gruppo | Categoria | Voce | Importo | Note
// Lookup per nome della Voce (+ Categoria se due voci hanno lo stesso nome);
// voce nuova con Tipo Entrate/Uscite → nuova categoria con codice 900-xxx.

const key = (s: unknown) => String(s ?? '').trim().toLowerCase().replace(/\s+/g, ' ')

/** Il file è nel formato flat? (foglio Movimenti, o foglio Budget con colonna Voce) */
export function isFlatWorkbook(data: ArrayBuffer): boolean {
  const wb = XLSX.read(data, { type: 'array', sheetRows: 2 })
  if (wb.SheetNames.some((n) => /^moviment/i.test(n))) return true
  const b = wb.SheetNames.find((n) => /^budget/i.test(n))
  if (!b) return false
  const head = XLSX.utils.sheet_to_json<unknown[]>(wb.Sheets[b], { header: 1 })[0] ?? []
  return head.some((h) => norm(h) === 'voce')
}

function monthOf(v: unknown): number {
  if (typeof v === 'number') return v
  const s = key(v)
  const i = MONTHS.findIndex((m) => s.startsWith(m.toLowerCase()))
  return i >= 0 ? i + 1 : num(s)
}

/** Trova (o crea) la categoria di una riga dai nomi Tipo/Gruppo/Categoria/Voce */
function resolver(existing: Category[], created: Category[], warnings: string[]) {
  const all = () => [...existing, ...created]
  return (r: Row, where: string): string | null => {
    const voce = String(pick(r, 'voce') ?? '').trim()
    if (!voce) return null
    const categoria = String(pick(r, 'categoria') ?? '').trim()
    const byVoce = all().filter((c) => key(c.sub) === key(voce))
    const exact = byVoce.filter((c) => key(c.account) === key(categoria))
    if (exact.length) return exact[0].code
    if (byVoce.length === 1) return byVoce[0].code
    if (byVoce.length > 1) {
      warnings.push(`${where}: la voce "${voce}" è in più categorie, indica la Categoria`)
      return null
    }
    const tipo = key(pick(r, 'tipo'))
    const kind: Kind | null = tipo.startsWith('entrat') ? 'Entrate' : tipo.startsWith('uscit') ? 'Uscite' : null
    if (!kind) {
      warnings.push(`${where}: voce "${voce}" sconosciuta (scrivi il Tipo, Entrate o Uscite, per crearla)`)
      return null
    }
    const c: Category = {
      code: nextAppCode(all()), kind, grp: String(pick(r, 'gruppo') ?? '').trim(), account: categoria || voce, sub: voce, sort: all().length, active: true,
    }
    created.push(c)
    return c.code
  }
}

/** Legge il file flat. categories = solo le voci nuove; per quelle esistenti si riusa il codice. */
export function parseFlatWorkbook(data: ArrayBuffer, existing: Category[], defaultYear: number): ParsedWorkbook {
  const wb = XLSX.read(data, { type: 'array', cellDates: true })
  const rows = (re: RegExp) => {
    const n = wb.SheetNames.find((s) => re.test(s))
    return n ? XLSX.utils.sheet_to_json<Row>(wb.Sheets[n], { defval: null, raw: true }) : []
  }
  const out: ParsedWorkbook = { categories: [], budget: [], transactions: [], warnings: [] }
  const resolve = resolver(existing, out.categories, out.warnings)

  rows(/^budget/i).forEach((r, i) => {
    const code = resolve(r, `Budget riga ${i + 2}`)
    if (!code) return
    const anno = pick(r, 'anno', 'year')
    const year = anno == null || anno === '' ? defaultYear : num(anno)
    const month = monthOf(pick(r, 'mese', 'month'))
    if (month < 1 || month > 12) return void out.warnings.push(`Budget riga ${i + 2}: mese non valido`)
    out.budget.push({ year, month, code, amount: num(pick(r, 'importo', 'amount')) })
  })

  rows(/^moviment/i).forEach((r, i) => {
    const date = toISODate(pick(r, 'data', 'date'))
    const raw = pick(r, 'importo', 'amount')
    if (!date || raw == null || raw === '') return
    const code = resolve(r, `Movimenti riga ${i + 2}`)
    if (!code) return
    const amount = num(raw)
    if (amount < 0) out.warnings.push(`Movimenti riga ${i + 2}: importo negativo reso positivo`)
    out.transactions.push({ date, code, amount: Math.abs(amount), note: String(pick(r, 'note') ?? '') })
  })
  return out
}

/** Griglia completa di un anno (tutte le voci × 12 mesi), dal budget M o a zero */
export function budgetGrid(categories: Category[], M: Matrix | null, year: number): BudgetRow[] {
  return categories.flatMap((c) => MONTHS.map((_, i) => ({ year, month: i + 1, code: c.code, amount: M?.[c.code]?.[i] ?? 0 })))
}

/** Scarta i movimenti già presenti (stessa data, voce, importo, nota): ricaricare lo stesso file non duplica */
export function onlyNew<T extends Omit<Transaction, 'id'>>(incoming: T[], existing: Omit<Transaction, 'id'>[]): T[] {
  const k = (t: Omit<Transaction, 'id'>) => `${t.date}|${t.code}|${t.amount}|${t.note.trim()}`
  const left = new Map<string, number>()
  for (const t of existing) left.set(k(t), (left.get(k(t)) ?? 0) + 1)
  return incoming.filter((t) => {
    const n = left.get(k(t)) ?? 0
    if (n > 0) left.set(k(t), n - 1)
    return n === 0
  })
}

/** Excel flat: Budget e Movimenti in verticale (una riga per voce/mese e una per movimento) */
export function buildFlatWorkbook(categories: Category[], budget: BudgetRow[], txs: Omit<Transaction, 'id'>[]): ArrayBuffer {
  const cm = new Map(categories.map((c) => [c.code, c]))
  const order = new Map(categories.map((c, i) => [c.code, i]))
  const desc = (code: string) => {
    const c = cm.get(code)
    return { Tipo: c?.kind ?? '', Gruppo: c?.grp ?? '', Categoria: c?.account ?? '', Voce: c?.sub ?? code }
  }
  const b = [...budget]
    .sort((x, y) => x.year - y.year || (order.get(x.code) ?? 0) - (order.get(y.code) ?? 0) || x.month - y.month)
    .map((r) => ({ Anno: r.year, Mese: r.month, ...desc(r.code), Importo: r.amount }))
  const m = [...txs]
    .sort((x, y) => x.date.localeCompare(y.date))
    .map((t) => {
      const [yy, mm, dd] = t.date.split('-').map(Number)
      return { Data: new Date(yy, mm - 1, dd), ...desc(t.code), Importo: t.amount, Note: t.note }
    })
  const sheet = (rows: object[], header: string[]) => {
    const ws = XLSX.utils.json_to_sheet(rows, { header, dateNF: 'dd/mm/yyyy' })
    ws['!cols'] = header.map((h) => ({ wch: h === 'Note' ? 30 : ['Gruppo', 'Categoria', 'Voce'].includes(h) ? 18 : 11 }))
    return ws
  }
  const wb = XLSX.utils.book_new()
  XLSX.utils.book_append_sheet(wb, sheet(b, ['Anno', 'Mese', 'Tipo', 'Gruppo', 'Categoria', 'Voce', 'Importo']), 'Budget')
  XLSX.utils.book_append_sheet(wb, sheet(m, ['Data', 'Tipo', 'Gruppo', 'Categoria', 'Voce', 'Importo', 'Note']), 'Movimenti')
  return XLSX.write(wb, { type: 'array', bookType: 'xlsx' })
}

