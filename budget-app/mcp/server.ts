// Server MCP (stdio) per l'analisi di fine mese. Solo lettura: entra come l'utente dell'app, quindi la RLS resta attiva.
// Configurazione: .env.local (URL + publishable key, come l'app) e .env.mcp.local (BUDGET_EMAIL, BUDGET_PASSWORD).
// Avvio: registrato in .mcp.json → `node node_modules/tsx/dist/cli.mjs mcp/server.ts`. Log solo su stderr (stdout è il protocollo).
import { existsSync } from 'node:fs'
import path from 'node:path'
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js'
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js'
import { createClient } from '@supabase/supabase-js'
import { z } from 'zod'
import { type AppData, loadAllFrom } from '../src/data/load'
import { dataCoverage, monthReport, readableTransactions } from '../src/domain/report'

const root = path.resolve(import.meta.dirname, '..')
for (const f of ['.env.local', '.env.mcp.local']) if (existsSync(path.join(root, f))) process.loadEnvFile(path.join(root, f))

const { VITE_SUPABASE_URL: url, VITE_SUPABASE_ANON_KEY: key, BUDGET_EMAIL: email, BUDGET_PASSWORD: password } = process.env

const db = createClient(url ?? 'http://localhost', key ?? 'missing', { auth: { persistSession: false, autoRefreshToken: true } })

let cache: { at: number; data: AppData } | null = null
const TTL = 60_000

async function data(): Promise<AppData> {
  if (cache && Date.now() - cache.at < TTL) return cache.data
  if (!url || !key) throw new Error('Manca VITE_SUPABASE_URL / VITE_SUPABASE_ANON_KEY in .env.local')
  if (!email || !password) throw new Error('Manca BUDGET_EMAIL / BUDGET_PASSWORD in .env.mcp.local (vedi mcp/README.md)')
  const { data: s } = await db.auth.getSession()
  if (!s.session) {
    const { error } = await db.auth.signInWithPassword({ email, password })
    if (error) throw new Error(`Login Supabase non riuscito: ${error.message}`)
  }
  cache = { at: Date.now(), data: await loadAllFrom(db) }
  return cache.data
}

const todayISO = () => {
  const d = new Date()
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`
}

/** Ultimo mese finito rispetto a oggi */
function lastClosedMonth(today: string) {
  const y = Number(today.slice(0, 4)), m = Number(today.slice(5, 7))
  return m === 1 ? { year: y - 1, month: 12 } : { year: y, month: m - 1 }
}

const json = (v: unknown) => ({ content: [{ type: 'text' as const, text: JSON.stringify(v) }] })
const fail = (e: unknown) => ({ isError: true, content: [{ type: 'text' as const, text: e instanceof Error ? e.message : String(e) }] })

const server = new McpServer({ name: 'budget-app', version: '1.0.0' })

server.registerTool(
  'coverage',
  {
    title: 'Dati disponibili',
    description: 'Anni con budget e mesi con movimenti, più la data di oggi e l\'ultimo mese chiuso. Chiamalo per primo per scegliere il periodo.',
    inputSchema: {},
    annotations: { readOnlyHint: true },
  },
  async () => {
    try {
      const d = await data(), today = todayISO()
      return json({ today, lastClosedMonth: lastClosedMonth(today), years: dataCoverage(d), categories: d.categories.length, transactions: d.transactions.length })
    } catch (e) {
      return fail(e)
    }
  },
)

server.registerTool(
  'month_report',
  {
    title: 'Report del mese',
    description: [
      'Analisi completa di un mese: budget vs actual (mese e da inizio anno), confronto col mese prima e con lo stesso mese dell\'anno prima,',
      'scostamenti per categoria e voce, voci da sistemare, uscite fisse/variabili, spese per giorno e giorno della settimana, spese più grandi,',
      'serie mensili dell\'anno, stima di chiusura anno, obiettivi (Risparmio, Investimenti, Debito).',
      'Regole: importi in euro, positivi; saldo = entrate reali − accantonato (Risparmio+Investimenti) − uscite; "delta" = actual − budget',
      '(per le uscite positivo = sforato). closed=false vuol dire mese in corso, numeri parziali. Senza argomenti: l\'ultimo mese chiuso.',
    ].join(' '),
    inputSchema: {
      year: z.number().int().min(2000).max(2100).optional().describe('Anno, es. 2027'),
      month: z.number().int().min(1).max(12).optional().describe('Mese 1-12'),
    },
    annotations: { readOnlyHint: true },
  },
  async ({ year, month }) => {
    try {
      const today = todayISO(), def = lastClosedMonth(today)
      return json(monthReport(await data(), year ?? def.year, month ?? (year ? 12 : def.month), today))
    } catch (e) {
      return fail(e)
    }
  },
)

server.registerTool(
  'transactions',
  {
    title: 'Movimenti',
    description: 'Movimenti di un periodo (date ISO incluse) con tipo, gruppo, categoria, voce, nota. Importo col segno: + entrata, − uscita o accantonamento. Facoltativo: filtro sul nome di categoria o voce.',
    inputSchema: {
      from: z.string().regex(/^\d{4}-\d{2}-\d{2}$/).describe('Dal giorno, YYYY-MM-DD'),
      to: z.string().regex(/^\d{4}-\d{2}-\d{2}$/).describe('Al giorno, YYYY-MM-DD'),
      search: z.string().optional().describe('Testo da cercare in categoria, voce o nota'),
    },
    annotations: { readOnlyHint: true },
  },
  async ({ from, to, search }) => {
    try {
      let rows = readableTransactions(await data(), from, to)
      if (search) {
        const q = search.toLowerCase()
        rows = rows.filter((r) => `${r.categoria} ${r.voce} ${r.note}`.toLowerCase().includes(q))
      }
      return json({ count: rows.length, rows })
    } catch (e) {
      return fail(e)
    }
  },
)

server.registerTool(
  'categories',
  {
    title: 'Categorie',
    description: 'Piano dei conti: codice, tipo (Entrate/Uscite), gruppo (Layer_2), categoria (account), voce (sub). "Entrate Invisibili" = accantonamenti, non entrate reali.',
    inputSchema: {},
    annotations: { readOnlyHint: true },
  },
  async () => {
    try {
      return json((await data()).categories.map(({ code, kind, grp, account, sub }) => ({ code, kind, grp, account, sub })))
    } catch (e) {
      return fail(e)
    }
  },
)

await server.connect(new StdioServerTransport())
console.error('budget-app MCP pronto')
