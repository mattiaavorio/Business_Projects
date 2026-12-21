import { useMemo, useState } from 'react'
import { insertTransactions, replaceBudget, resetAll, resetYear, restoreBackup, upsertCategories } from '@/data/repo'
import { buildBackup, parseBackup } from '@/domain/backup'
import { budgetMatrix, yearOptions } from '@/domain/budget'
import { type ParsedWorkbook, budgetGrid, buildFlatWorkbook, isFlatWorkbook, onlyNew, parseFlatWorkbook, parseWorkbook } from '@/domain/excel'
import type { Transaction } from '@/domain/types'
import { Button } from '@/components/ui/button'
import { todayISO } from '@/lib/format'
import { type PageProps, field, fieldInline, label, Notice, lined } from './shared'

const XLSX_TYPE = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'

function download(content: BlobPart, type: string, name: string) {
  const a = document.createElement('a')
  a.href = URL.createObjectURL(new Blob([content], { type }))
  a.download = name
  a.click()
  setTimeout(() => URL.revokeObjectURL(a.href), 1000)
}

function YearPick({ value, onChange, years, label: text }: { value: number; onChange: (y: number) => void; years: number[]; label: string }) {
  return (
    <label className={label}>{text}
      <select className={field} value={value} onChange={(e) => onChange(Number(e.target.value))}>
        {years.map((y) => <option key={y}>{y}</option>)}
      </select>
    </label>
  )
}

interface Preview {
  parsed: ParsedWorkbook
  fresh: Omit<Transaction, 'id'>[]
  newCats: number
  budgetYears: number[]
}

export function DataPage(p: PageProps) {
  const { data, year, mutate } = p
  const [file, setFile] = useState<ArrayBuffer | null>(null)
  const [importYear, setImportYear] = useState(year)
  const [tplYear, setTplYear] = useState(year + 1)
  const [tplFrom, setTplFrom] = useState<number | 0>(year) // 0 = vuoto
  const [resetMode, setResetMode] = useState<'year' | 'all' | null>(null)
  const [resetYearSel, setResetYearSel] = useState(year)
  const [confirmText, setConfirmText] = useState('')
  const [msg, setMsg] = useState('')
  const [currentYear] = useState(() => new Date().getFullYear())

  const dataYears = [...new Set([...data.budgets.map((b) => b.year), ...data.transactions.map((t) => Number(t.date.slice(0, 4)))])].sort()
  const years = yearOptions([year, ...dataYears], currentYear)
  const budgetYears = [...new Set(data.budgets.map((b) => b.year))].sort()
  const hasData = data.categories.length > 0

  // Anteprima dell'import: si ricalcola se cambia l'anno scelto o i dati già presenti
  const preview = useMemo((): Preview | string | null => {
    if (!file) return null
    try {
      const parsed = isFlatWorkbook(file) ? parseFlatWorkbook(file, data.categories, importYear) : parseWorkbook(file, importYear)
      const known = new Set(data.categories.map((c) => c.code))
      return {
        parsed,
        fresh: onlyNew(parsed.transactions, data.transactions),
        newCats: parsed.categories.filter((c) => !known.has(c.code)).length,
        budgetYears: [...new Set(parsed.budget.map((b) => b.year))].sort(),
      }
    } catch (err) {
      return 'File non leggibile: ' + (err as Error).message
    }
  }, [file, importYear, data.categories, data.transactions])

  async function onFile(e: React.ChangeEvent<HTMLInputElement>) {
    const f = e.target.files?.[0]
    e.target.value = ''
    if (!f) return
    setFile(await f.arrayBuffer())
    setMsg('')
  }

  async function confirmImport() {
    if (!preview || typeof preview === 'string') return
    const { parsed, fresh, budgetYears: ys } = preview
    await mutate(async () => {
      await upsertCategories(parsed.categories) // prima le categorie (vincolo sui codici)
      for (const y of ys) await replaceBudget(y, parsed.budget.filter((b) => b.year === y))
      if (fresh.length) await insertTransactions(fresh)
    })
    setMsg(`Import completato: ${fresh.length} movimenti aggiunti${ys.length ? `, budget ${ys.join(', ')} caricato` : ''}.`)
    setFile(null)
  }

  function exportXlsx() {
    const cats = data.categories
    const budget = budgetYears.flatMap((y) => budgetGrid(cats, budgetMatrix(cats, data.budgets, y), y))
    download(buildFlatWorkbook(cats, budget, data.transactions), XLSX_TYPE, `Budget APP ${todayISO()}.xlsx`)
  }

  function exportTemplate() {
    const cats = data.categories
    const B = tplFrom ? budgetMatrix(cats, data.budgets, tplFrom) : null
    download(buildFlatWorkbook(cats, budgetGrid(cats, B, tplYear), []), XLSX_TYPE, `Budget ${tplYear}.xlsx`)
  }

  const backupNow = () => download(buildBackup(data), 'application/json', `budget-backup-${todayISO()}.json`)

  async function onBackupFile(e: React.ChangeEvent<HTMLInputElement>) {
    const f = e.target.files?.[0]
    e.target.value = ''
    if (!f) return
    try {
      const b = parseBackup(await f.text())
      if (!confirm(`Ripristinare il backup? ${b.transactions.length} transazioni, ${b.budgets.length} righe di budget, ${b.rules.length} regole ricorrenti. I dati con lo stesso id/chiave vengono sovrascritti, nulla viene cancellato.`)) return
      await mutate(() => restoreBackup(b))
      setMsg('Backup ripristinato.')
    } catch (err) {
      setMsg('Backup non valido: ' + (err as Error).message)
    }
  }

  async function doReset() {
    if (confirmText.trim() !== 'RESET' || !resetMode) return
    backupNow() // prima il backup, sempre
    const y = resetYearSel
    await mutate(() => (resetMode === 'all' ? resetAll() : resetYear(y)))
    setMsg(resetMode === 'all' ? 'Tutti i dati sono stati cancellati. Il backup è nei download.' : `Dati del ${y} cancellati. Il backup è nei download.`)
    setResetMode(null)
    setConfirmText('')
  }

  return (
    <div className="flex flex-col gap-10">
      {msg && <Notice>{msg}</Notice>}

      <section className={lined}>
        <h2 className="mb-1 text-[19px] font-semibold tracking-[-0.015em] text-foreground">Importa</h2>
        <div className="text-muted-foreground mb-3 flex flex-col gap-1.5 text-sm">
          <p>Excel con due fogli, una riga per valore:</p>
          <p><b>Budget</b>: Anno · Mese · Tipo · Gruppo · Categoria · Voce · Importo</p>
          <p><b>Movimenti</b>: Data · Voce · Importo · Note (Tipo, Gruppo e Categoria facoltativi)</p>
          <p>
            Le voci si riconoscono dal nome; una voce nuova viene creata se ha il Tipo (Entrate/Uscite). Il budget sostituisce quello degli
            anni presenti nel file; i movimenti già presenti non vengono duplicati. Va bene anche il vecchio Excel.
          </p>
        </div>
        <div className="grid items-end gap-3 sm:grid-cols-2">
          <YearPick label="Anno, se il file non lo indica" value={importYear} onChange={setImportYear} years={years} />
          <input type="file" accept=".xlsx,.xls" onChange={onFile} className="text-sm" aria-label="File Excel da importare" />
        </div>
        {typeof preview === 'string' && <p className="text-expense mt-3 text-sm">{preview}</p>}
        {preview && typeof preview !== 'string' && (
          <div className="mt-3 flex flex-col gap-2 text-sm">
            <p>
              {preview.newCats} voci nuove ·{' '}
              {preview.budgetYears.length ? `budget ${preview.budgetYears.join(', ')} (${preview.parsed.budget.length} righe)` : 'nessun budget'} ·{' '}
              {preview.fresh.length} movimenti nuovi
              {preview.parsed.transactions.length > preview.fresh.length && `, ${preview.parsed.transactions.length - preview.fresh.length} già presenti`}
            </p>
            {preview.parsed.warnings.map((w) => <p key={w} className="text-warning">⚠ {w}</p>)}
            <div className="flex flex-wrap gap-2">
              <Button onClick={confirmImport}>Conferma import</Button>
              <Button variant="outline" onClick={() => setFile(null)}>Annulla</Button>
            </div>
          </div>
        )}
      </section>

      <section className={lined}>
        <h2 className="mb-1 text-[19px] font-semibold tracking-[-0.015em] text-foreground">Esporta</h2>
        <p className="text-muted-foreground mb-3 text-sm">Stesso formato dell'import: budget di tutti gli anni e tutti i movimenti, in verticale (pronto per una pivot).</p>
        <Button variant="outline" onClick={exportXlsx} disabled={!hasData}>Scarica Excel</Button>
        <div className="mt-4 border-t pt-4">
          <b>Modello per il budget</b>
          <p className="text-muted-foreground mt-1 mb-3 text-sm">
            Tutte le voci per i 12 mesi dell'anno scelto. Cambi gli importi in Excel (puoi aggiungere righe per voci nuove) e lo ricarichi da "Importa".
          </p>
          <div className="grid items-end gap-3 sm:grid-cols-3">
            <YearPick label="Budget per l'anno" value={tplYear} onChange={setTplYear} years={years} />
            <label className={label}>Valori di partenza
              <select className={field} value={tplFrom} onChange={(e) => setTplFrom(Number(e.target.value))}>
                {budgetYears.map((y) => <option key={y} value={y}>Copia il budget {y}</option>)}
                <option value={0}>Vuoto (tutti zero)</option>
              </select>
            </label>
            <Button variant="outline" onClick={exportTemplate} disabled={!hasData}>Scarica modello</Button>
          </div>
        </div>
      </section>

      <section className={lined}>
        <h2 className="mb-1 text-[19px] font-semibold tracking-[-0.015em] text-foreground">Backup</h2>
        <p className="text-muted-foreground mb-3 text-sm">
          JSON con tutti gli anni: categorie, budget, spese, rettifiche, obiettivi, ricorrenti. Il piano gratuito di Supabase non fa backup: scaricalo ogni tanto e tienilo fuori dal repo.
        </p>
        <div className="flex flex-col gap-3">
          <Button variant="outline" className="sm:self-start" onClick={backupNow} disabled={!hasData}>Scarica backup JSON</Button>
          <label className="text-sm">Ripristina da backup: <input type="file" accept=".json,application/json" onChange={onBackupFile} /></label>
        </div>
      </section>

      <section className={lined}>
        <h2 className="mb-1 text-[19px] font-semibold tracking-[-0.015em] text-foreground">Reset</h2>
        <p className="text-muted-foreground mb-3 text-sm">Prima di cancellare scarico in automatico un backup JSON, così puoi sempre ripristinare.</p>
        <div className="flex flex-wrap items-end gap-2">
          <select aria-label="Anno da cancellare" className={fieldInline} value={resetYearSel} onChange={(e) => setResetYearSel(Number(e.target.value))}>
            {(dataYears.length ? dataYears : [year]).map((y) => <option key={y}>{y}</option>)}
          </select>
          <Button variant="outline" onClick={() => { setResetMode('year'); setConfirmText('') }} disabled={!hasData}>Cancella anno</Button>
          <Button variant="destructive" onClick={() => { setResetMode('all'); setConfirmText('') }} disabled={!hasData}>Cancella tutto</Button>
        </div>
        {resetMode && (
          <div className="border-expense/40 bg-expense/5 mt-3 flex flex-col gap-2.5 rounded-xl border p-3.5">
            <b>{resetMode === 'all' ? 'Cancella tutto' : `Cancella il ${resetYearSel}`}</b>
            <span className="text-sm">
              {resetMode === 'all'
                ? 'Elimina categorie, budget, spese, obiettivi e ricorrenti di tutti gli anni. L\'app torna vuota; il login resta.'
                : `Elimina budget, spese, rettifiche e obiettivi del ${resetYearSel}. Categorie, ricorrenti e altri anni restano.`}
            </span>
            <label className={label}>Scrivi RESET per confermare
              <input className={field} value={confirmText} onChange={(e) => setConfirmText(e.target.value)} autoComplete="off" spellCheck={false} />
            </label>
            <div className="flex flex-wrap gap-2">
              <Button variant="destructive" disabled={confirmText.trim() !== 'RESET'} onClick={doReset}>Scarica backup e cancella</Button>
              <Button variant="outline" onClick={() => setResetMode(null)}>Annulla</Button>
            </div>
          </div>
        )}
      </section>
    </div>
  )
}
