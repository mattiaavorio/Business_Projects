// Logica pura di calcolo (nessun accesso a DB/UI): testabile in isolamento.
import type { Adjustment, BudgetRow, Category, Goal, Kind, Matrix, MonthRange, Transaction } from './types'

export const MONTHS = ['Gen', 'Feb', 'Mar', 'Apr', 'Mag', 'Giu', 'Lug', 'Ago', 'Set', 'Ott', 'Nov', 'Dic']
export const FULL_YEAR: MonthRange = { from: 0, to: 11 }

const zeros = () => Array<number>(12).fill(0)
const round2 = (n: number) => Math.round(n * 100) / 100

function emptyMatrix(categories: Category[]): Matrix {
  return Object.fromEntries(categories.map((c) => [c.code, zeros()]))
}

export function budgetMatrix(categories: Category[], rows: BudgetRow[], year: number): Matrix {
  const m = emptyMatrix(categories)
  for (const r of rows) if (r.year === year && m[r.code]) m[r.code][r.month - 1] = round2(m[r.code][r.month - 1] + r.amount)
  return m
}

export function actualMatrix(categories: Category[], txs: Transaction[], year: number): Matrix {
  const m = emptyMatrix(categories)
  for (const t of txs) {
    if (Number(t.date.slice(0, 4)) !== year || !m[t.code]) continue
    const i = Number(t.date.slice(5, 7)) - 1
    m[t.code][i] = round2(m[t.code][i] + t.amount)
  }
  return m
}

/** Forecast = budget + rettifiche one-off dell'anno */
export function forecastMatrix(categories: Category[], rows: BudgetRow[], adjs: Adjustment[], year: number): Matrix {
  const m = budgetMatrix(categories, rows, year)
  for (const a of adjs) if (a.year === year && m[a.code]) m[a.code][a.month - 1] = round2(m[a.code][a.month - 1] + a.amount)
  return m
}

/**
 * Indice (0-11) del mese "in corso" per un anno, rispetto a oggi.
 * Anno passato → 12 (tutti chiusi). Anno futuro → -1 (nessuno iniziato).
 */
export function currentMonthIndex(year: number, today: Date): number {
  if (today.getFullYear() > year) return 12
  if (today.getFullYear() < year) return -1
  return today.getMonth()
}

/** Ultimo mese (0-11) dell'anno con almeno un movimento; -1 = nessuno */
export function lastActualMonth(txs: Transaction[], year: number): number {
  const y = String(year)
  return txs.reduce((m, t) => (t.date.startsWith(y) ? Math.max(m, Number(t.date.slice(5, 7)) - 1) : m), -1)
}

/**
 * Mese "a oggi" per un anno: il mese di calendario, ma se ci sono già movimenti più avanti (es. dati di prova
 * o spese registrate in anticipo in un anno futuro) conta fino all'ultimo mese con movimenti. 12 = anno chiuso.
 */
export function activeMonth(year: number, today: Date, txs: Transaction[]): number {
  return Math.max(currentMonthIndex(year, today), lastActualMonth(txs, year))
}

/**
 * Outlook (stima di chiusura anno):
 *  - mesi chiusi           → actual
 *  - mese in corso         → max(forecast, actual già speso)  (non ignora una spesa che supera il previsto)
 *  - mesi futuri           → forecast
 */
export function outlookMatrix(actual: Matrix, forecast: Matrix, cur: number): Matrix {
  const o: Matrix = {}
  for (const code in forecast) {
    o[code] = forecast[code].map((f, m) => {
      const a = actual[code]?.[m] ?? 0
      if (m < cur) return a
      if (m === cur) return Math.max(f, a)
      return f
    })
  }
  return o
}

export function sumRange(matrix: Matrix, cats: Category[], range: MonthRange = FULL_YEAR): number {
  let s = 0
  for (const c of cats) {
    const row = matrix[c.code]
    if (row) for (let m = range.from; m <= range.to; m++) s += row[m]
  }
  return round2(s)
}

export const byKind = (cats: Category[], kind: Kind) => cats.filter((c) => c.kind === kind)

/**
 * Entrate "invisibili" (Layer_2 = Entrate Invisibili: Risparmio, Investimenti) = accantonamenti.
 * Non sono entrate reali: si pagano con lo stipendio, quindi il saldo le sottrae come le uscite
 * (positivo = messo da parte, negativo = prelievo che aumenta il saldo). Dettaglio nella pagina Target.
 */
export const isInvisible = (c: Category) => c.kind === 'Entrate' && /invisibil/i.test(c.grp)
/** Entrate reali: Stipendio, Varie entrate e ogni altra entrata aggiunta (es. Bonus) */
export const incomeCats = (cats: Category[]) => cats.filter((c) => c.kind === 'Entrate' && !isInvisible(c))
export const savingCats = (cats: Category[]) => cats.filter(isInvisible)
/**
 * Segno nelle viste generali (movimenti, totali del giorno, budget): Risparmio e Investimenti escono dallo
 * stipendio, quindi contano come uscite. Solo le sezioni dedicate (Accantonato, Target) li mostrano positivi.
 */
export const flowKind = (c: Category | undefined): Kind | undefined => (c && isInvisible(c) ? 'Uscite' : c?.kind)

export interface Totals {
  entrate: number
  uscite: number
  /** avanzo dopo i risparmi = entrate − accantonato − uscite */
  saldo: number
  /** Risparmio + Investimenti */
  accantonato: number
}

export function totals(matrix: Matrix, cats: Category[], range: MonthRange = FULL_YEAR): Totals {
  const entrate = sumRange(matrix, incomeCats(cats), range)
  const uscite = sumRange(matrix, byKind(cats, 'Uscite'), range)
  const accantonato = sumRange(matrix, savingCats(cats), range)
  return { entrate, uscite, saldo: round2(entrate - accantonato - uscite), accantonato }
}

/** Saldo mese per mese (entrate − accantonato − uscite) */
export function monthlySaldo(matrix: Matrix, cats: Category[]): number[] {
  return MONTHS.map((_, m) => totals(matrix, cats, { from: m, to: m }).saldo)
}

/** Serie mensile di un sottoinsieme di categorie */
export function monthlySeries(matrix: Matrix, cats: Category[]): number[] {
  return MONTHS.map((_, m) => sumRange(matrix, cats, { from: m, to: m }))
}

/** Saldo cumulato mese per mese */
export function cumulativeSaldo(matrix: Matrix, cats: Category[]): number[] {
  let s = 0
  return MONTHS.map((_, m) => (s = round2(s + totals(matrix, cats, { from: m, to: m }).saldo)))
}

export type Section = 'Entrate' | 'Uscite' | 'Accantonato'
const sectionOf = (c: Category): Section => (isInvisible(c) ? 'Accantonato' : c.kind)

export interface VarianceLine {
  key: string // account
  kind: Kind
  section: Section
  label: string
  budget: number
  actual: number
  forecast: number
  /** actual - budget (per le uscite >0 = sforato, per le entrate >0 = meglio) */
  delta: number
  /** true se lo scostamento è sfavorevole */
  unfavorable: boolean
  subs: Omit<VarianceLine, 'subs'>[]
}

const unfav = (kind: Kind, delta: number) => (kind === 'Uscite' ? delta > 0.005 : delta < -0.005)

/** Scostamenti per account (con dettaglio sub-account) nel range */
export function variance(cats: Category[], B: Matrix, A: Matrix, F: Matrix, range: MonthRange): VarianceLine[] {
  const groups = new Map<string, VarianceLine>()
  for (const c of cats) {
    const key = `${c.kind}|${c.account}`
    let g = groups.get(key)
    if (!g) {
      g = { key, kind: c.kind, section: sectionOf(c), label: c.account, budget: 0, actual: 0, forecast: 0, delta: 0, unfavorable: false, subs: [] }
      groups.set(key, g)
    }
    const budget = sumRange(B, [c], range)
    const actual = sumRange(A, [c], range)
    const forecast = sumRange(F, [c], range)
    const delta = round2(actual - budget)
    g.subs.push({ key: c.code, kind: c.kind, section: sectionOf(c), label: c.sub, budget, actual, forecast, delta, unfavorable: unfav(c.kind, delta) })
    g.budget = round2(g.budget + budget)
    g.actual = round2(g.actual + actual)
    g.forecast = round2(g.forecast + forecast)
  }
  for (const g of groups.values()) {
    g.delta = round2(g.actual - g.budget)
    g.unfavorable = unfav(g.kind, g.delta)
  }
  return [...groups.values()]
}

export type ToDoStatus = 'spendibile' | 'sforato' | 'da-accantonare' | 'accantonato-in-piu' | 'da-incassare' | 'incassato-in-piu' | 'in-linea'

/**
 * Cosa resta da fare su una voce nel periodo (residuo = budget − actual, sempre in valore assoluto):
 * uscite → ancora spendibile o sforato (da coprire spostando da altre voci);
 * accantonato → ancora da mettere da parte o messo in più; entrate → ancora da incassare o incassato in più.
 */
export function toDo(section: Section, budget: number, actual: number): { status: ToDoStatus; amount: number } {
  const rest = round2(budget - actual)
  if (Math.abs(rest) < 0.5) return { status: 'in-linea', amount: 0 }
  const amount = Math.abs(rest)
  if (section === 'Uscite') return { status: rest > 0 ? 'spendibile' : 'sforato', amount }
  if (section === 'Accantonato') return { status: rest > 0 ? 'da-accantonare' : 'accantonato-in-piu', amount }
  return { status: rest > 0 ? 'da-incassare' : 'incassato-in-piu', amount }
}

/**
 * Riepilogo del periodo sulle uscite: quanto avanza sulle voci sotto budget e quanto manca su quelle sforate.
 * "Da spostare" = lo sforato da coprire con l'avanzo di altre voci.
 */
export function moveSummary(lines: VarianceLine[]): { avanzo: number; sforato: number } {
  let avanzo = 0, sforato = 0
  for (const l of lines.filter((x) => x.section === 'Uscite')) {
    for (const s of l.subs) {
      const r = s.budget - s.actual
      if (r > 0) avanzo += r
      else sforato -= r
    }
  }
  return { avanzo: round2(avanzo), sforato: round2(sforato) }
}

export interface ActionItem {
  key: string
  label: string
  account: string
  section: Section
  budget: number
  actual: number
  todo: { status: ToDoStatus; amount: number }
}

/** Voci su cui fare qualcosa nel periodo: uscite sforate e accantonamenti mancanti, dalla più grande */
export function needsAction(lines: VarianceLine[]): ActionItem[] {
  const out: ActionItem[] = []
  for (const l of lines) {
    for (const s of l.subs) {
      const todo = toDo(l.section, s.budget, s.actual)
      if (todo.status === 'sforato' || todo.status === 'da-accantonare') out.push({ key: s.key, label: s.label, account: l.label, section: l.section, budget: s.budget, actual: s.actual, todo })
    }
  }
  return out.sort((a, b) => b.todo.amount - a.todo.amount)
}

/** Range predefiniti per la dashboard */
export type RangePreset = 'month' | 'quarter' | 'ytd' | 'year'
/** cur = mese "a oggi" dell'anno (activeMonth) */
export function presetRange(preset: RangePreset, cur: number): MonthRange {
  const c = Math.min(11, Math.max(0, cur))
  switch (preset) {
    case 'month':
      return { from: c, to: c }
    case 'quarter': {
      const q = Math.floor(c / 3) * 3
      return { from: q, to: q + 2 }
    }
    case 'ytd':
      return { from: 0, to: c }
    case 'year':
      return FULL_YEAR
  }
}

/** Dato un budget di un anno, genera le righe per un nuovo anno (copia 1:1) */
export function copyBudget(rows: BudgetRow[], fromYear: number, toYear: number): BudgetRow[] {
  return rows.filter((r) => r.year === fromYear).map((r) => ({ ...r, year: toYear }))
}

export interface Slice {
  label: string
  value: number
  /** quota sul totale, 0-1 */
  pct: number
}

/**
 * Ripartizione per il grafico a ciambella: le voci più grandi, il resto accorpato in "Altro".
 * Ignora valori nulli o negativi. maxSlices include la fetta "Altro".
 */
export function breakdown(items: { label: string; value: number }[], maxSlices: number): Slice[] {
  const pos = items.filter((i) => i.value > 0).sort((a, b) => b.value - a.value)
  const total = pos.reduce((s, i) => s + i.value, 0)
  if (!total) return []
  const head = pos.length > maxSlices ? pos.slice(0, maxSlices - 1) : pos
  const rest = pos.length > maxSlices ? pos.slice(maxSlices - 1) : []
  const out = [...head]
  if (rest.length) out.push({ label: 'Altro', value: round2(rest.reduce((s, i) => s + i.value, 0)) })
  return out.map((i) => ({ ...i, pct: i.value / total }))
}

/** Variazione percentuale actual vs budget; null se il budget è zero */
export function pctChange(actual: number, budget: number): number | null {
  if (Math.abs(budget) < 0.005) return null
  return (actual - budget) / Math.abs(budget)
}

/** Sposta un range della sua stessa lunghezza (frecce ‹ ›); null se uscirebbe dall'anno */
export function shiftRange(r: MonthRange, dir: 1 | -1): MonthRange | null {
  const len = r.to - r.from + 1
  const from = r.from + dir * len, to = r.to + dir * len
  return from < 0 || to > 11 ? null : { from, to }
}

/** Somma progressiva; dopo l'indice `until` restituisce null (mesi non ancora vissuti) */
export function cumulative(values: number[], until = values.length - 1): (number | null)[] {
  let s = 0
  return values.map((v, i) => (i > until ? null : (s = round2(s + v))))
}

// --- Anni selezionabili ---
export const FIRST_YEAR = 2026
/** Dal 2026 fino a 10 anni oltre l'anno corrente (o oltre, se ci sono dati più lontani) */
export function yearOptions(dataYears: number[], current: number, ahead = 10): number[] {
  const max = Math.max(current + ahead, ...dataYears)
  return Array.from({ length: max - FIRST_YEAR + 1 }, (_, i) => FIRST_YEAR + i)
}
/** Anno di apertura: quello corrente se ha dati, altrimenti l'ultimo anno con dati */
export function defaultYear(yearsWithData: number[], current: number): number {
  if (!yearsWithData.length || yearsWithData.includes(current)) return current
  return Math.max(...yearsWithData)
}

// --- Categorie create dall'app (non dall'Excel) ---
/** Codici 900-001, 900-002…: non si scontrano con quelli dell'Excel (100-xxx) */
export function nextAppCode(cats: Category[], prefix = '900'): string {
  const max = cats.reduce((m, c) => {
    const [p, n] = c.code.split('-')
    return p === prefix && /^\d+$/.test(n ?? '') ? Math.max(m, Number(n)) : m
  }, 0)
  return `${prefix}-${String(max + 1).padStart(3, '0')}`
}

/**
 * Una categoria si può cancellare (insieme al suo budget e agli obiettivi) solo se non ha movimenti né regole
 * ricorrenti: altrimenti si perderebbero spese vere. Restituisce il motivo del blocco, o null.
 */
export function deleteBlock(code: string, txs: Transaction[], rules: { code: string }[]): string | null {
  const n = txs.filter((t) => t.code === code).length
  const r = rules.filter((x) => x.code === code).length
  if (!n && !r) return null
  const parts = [n && `${n} moviment${n === 1 ? 'o' : 'i'}`, r && `${r} regol${r === 1 ? 'a' : 'e'} ricorrent${r === 1 ? 'e' : 'i'}`].filter(Boolean)
  return `Ha ${parts.join(' e ')}: cancella o sposta prima quelli.`
}

/**
 * Importo scritto a mano: "12,50" (iPhone), "12.50" (PC), "1.234,5" (con migliaia). Vuoto o non numerico → NaN.
 * Con la virgola i punti sono migliaia; senza virgola un solo punto è il decimale.
 */
export function parseEuro(s: string): number {
  const t = s.trim().replace(/[€\s]/g, '')
  if (!t) return NaN
  const norm = t.includes(',') ? t.replace(/\./g, '').replace(',', '.') : (t.match(/\./g)?.length ?? 0) > 1 ? t.replace(/\./g, '') : t
  return /^-?\d*\.?\d+$/.test(norm) ? Number(norm) : NaN
}

/**
 * Categorie per l'inserimento rapido: le ultime usate (una volta sola, dalla più recente), poi le uscite
 * nell'ordine del budget fino a riempire n. Solo categorie attive; le spese generate dalle regole non contano.
 */
export function quickCategories(txs: Transaction[], cats: Category[], n = 8): Category[] {
  const active = new Map(cats.filter((c) => c.active).map((c) => [c.code, c]))
  const out: Category[] = []
  const add = (c: Category | undefined) => {
    if (c && out.length < n && !out.includes(c)) out.push(c)
  }
  for (const t of [...txs].filter((t) => !t.rule_id).sort((a, b) => b.date.localeCompare(a.date))) add(active.get(t.code))
  for (const c of [...active.values()].filter((c) => c.kind === 'Uscite' && !isInvisible(c)).sort((a, b) => a.sort - b.sort)) add(c)
  return out
}

// --- Spese raggruppate per giorno ---
export interface DayGroup {
  date: string
  items: Transaction[]
  entrate: number
  uscite: number
}
export function groupByDay(txs: Transaction[], kindOf: (code: string) => Kind | undefined): DayGroup[] {
  const map = new Map<string, DayGroup>()
  for (const t of [...txs].sort((a, b) => b.date.localeCompare(a.date))) {
    let g = map.get(t.date)
    if (!g) map.set(t.date, (g = { date: t.date, items: [], entrate: 0, uscite: 0 }))
    g.items.push(t)
    if (kindOf(t.code) === 'Entrate') g.entrate = round2(g.entrate + t.amount)
    else g.uscite = round2(g.uscite + t.amount)
  }
  return [...map.values()]
}

// --- Target: Risparmio, Investimenti, Debito (budget vs actual vs obiettivi) ---
/** Accantonamenti (entrate invisibili) e debito (uscite con account "Debito") */
export const isTargetCategory = (c: Category) => isInvisible(c) || (c.kind === 'Uscite' && /^debit/i.test(c.account))

export interface TargetLine {
  code: string
  label: string
  /** accumulo = il saldo cresce (risparmio, investimenti); rimborso = il residuo scende (debito) */
  type: 'accumulo' | 'rimborso'
  budget: number[]
  actual: number[]
  fy: number
  ytd: number
  ytdBudget: number
  /** saldo (o debito residuo) a inizio anno; null = non inserito (si parte da 0) */
  opening: number | null
  /** rendimento annuo stimato in % (solo accumulo): capitalizzato mese per mese */
  rate: number | null
  /** obiettivo = saldo (o debito residuo) voluto a fine anno */
  goal: number | null
  /** saldo mese per mese: actual fino all'ultimo mese registrato (null dopo) */
  balanceActual: (number | null)[]
  /** saldo mese per mese previsto dal budget, dal saldo iniziale */
  balancePlan: number[]
  /** saldo stimato: actual fino all'ultimo mese registrato, poi budget */
  balanceProjected: number[]
  /** saldo stimato a fine anno */
  endBalance: number
  /** rendimento stimato nell'anno (interessi sul saldo stimato) */
  returns: number
  /** scarto a fine anno vs obiettivo: positivo = meglio dell'obiettivo */
  gap: number | null
  /** avanzamento verso l'obiettivo (se manca: verso il budget dell'anno) */
  progress: { done: number; target: number }
}

/**
 * Saldo che parte da `opening` e cumula i flussi mese per mese.
 * accumulo: saldo × (1 + tasso/12) + versamento; rimborso: residuo − rata.
 */
function runBalance(opening: number, flows: number[], type: TargetLine['type'], rate: number): { balance: number[]; returns: number } {
  let b = opening, returns = 0
  const balance = flows.map((f) => {
    if (type === 'accumulo') {
      const interest = (b * rate) / 1200
      returns += interest
      b += interest + f
    } else b -= f
    return round2(b)
  })
  return { balance, returns: round2(returns) }
}

/**
 * Voce da seguire negli obiettivi (Target e Dashboard). Accumuli: se hanno qualcosa nell'anno.
 * Debiti: solo se hai indicato il residuo a inizio anno o un obiettivo (una rata senza residuo, es. un prestito che si chiude, resta fuori).
 */
export function isTracked(l: TargetLine): boolean {
  if (l.type === 'rimborso') return l.opening != null || l.goal != null
  return Boolean(l.fy || l.ytd || l.goal != null || l.opening != null)
}

/** Debito che nell'anno ha rate solo a gennaio (es. una rata che finisce): non serve seguirlo, sparisce da Target e Home */
export function isShortDebt(l: TargetLine): boolean {
  if (l.type !== 'rimborso') return false
  const after = (row: number[]) => row.slice(1).every((v) => !v)
  return after(l.budget) && after(l.actual) && Boolean(l.budget[0] || l.actual[0])
}

/**
 * Obiettivi in Home: solo Risparmio, Investimenti e Debito, uno per account (le sotto-voci sommate).
 * Le altre voci seguite restano nella pagina Target.
 */
export function homeGoals(lines: TargetLine[], cats: Category[]): { key: string; label: string; done: number; target: number }[] {
  const acc = new Map(cats.map((c) => [c.code, c.account]))
  const out = new Map<string, { key: string; label: string; done: number; target: number }>()
  for (const l of lines) {
    const a = acc.get(l.code) ?? l.label
    if (!/rispar|invest|debit/i.test(a) || isShortDebt(l) || !isTracked(l) || !(l.progress.target > 0)) continue
    const g = out.get(a) ?? { key: a, label: a, done: 0, target: 0 }
    g.done = round2(g.done + l.progress.done)
    g.target = round2(g.target + l.progress.target)
    out.set(a, g)
  }
  const rank = (x: string) => (/rispar/i.test(x) ? 0 : /invest/i.test(x) ? 1 : 2)
  return [...out.values()].sort((x, y) => rank(x.label) - rank(y.label))
}

/** cur = ultimo mese con actual (indice 0-11; -1 = nessuno; 12 = anno chiuso), vedi activeMonth */
export function targetLines(cats: Category[], B: Matrix, A: Matrix, goals: Goal[], year: number, cur: number): TargetLine[] {
  const last = Math.min(11, cur)
  const upto = (row: number[]) => (last < 0 ? 0 : round2(row.slice(0, last + 1).reduce((s, v) => s + v, 0)))
  return cats.filter(isTargetCategory).map((c): TargetLine => {
    const budget = B[c.code] ?? Array<number>(12).fill(0)
    const actual = A[c.code] ?? Array<number>(12).fill(0)
    const g = goals.find((x) => x.year === year && x.code === c.code)
    const type = c.kind === 'Uscite' ? 'rimborso' : 'accumulo'
    const opening = g?.opening ?? null, goal = g?.amount ?? null
    const rate = type === 'accumulo' ? g?.rate ?? null : null
    const base = opening ?? 0, r = rate ?? 0
    const plan = runBalance(base, budget, type, r)
    const proj = runBalance(base, budget.map((b, m) => (m <= last ? actual[m] : b)), type, r)
    const fy = round2(budget.reduce((s, v) => s + v, 0)), ytd = upto(actual)
    const endBalance = proj.balance[11]
    const now = last < 0 ? base : proj.balance[last]
    const done = type === 'accumulo' ? round2(now - base) : ytd
    const target = goal == null ? fy : round2(type === 'accumulo' ? goal - base : base - goal)
    return {
      code: c.code,
      label: c.sub && c.sub !== c.account ? `${c.account} · ${c.sub}` : c.account,
      type,
      budget,
      actual,
      fy,
      ytd,
      ytdBudget: upto(budget),
      opening,
      rate,
      goal,
      balanceActual: proj.balance.map((v, m) => (m <= last ? v : null)),
      balancePlan: plan.balance,
      balanceProjected: proj.balance,
      endBalance,
      returns: proj.returns,
      gap: goal == null ? null : round2(type === 'accumulo' ? endBalance - goal : goal - endBalance),
      progress: { done, target },
    }
  })
}
