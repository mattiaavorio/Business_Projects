import { useMemo, useState } from 'react'
import { Button } from '@/components/ui/button'
import { X } from 'lucide-react'
import { deleteCategory, replaceBudget, setBudgetCell, upsertCategories } from '@/data/repo'
import { MONTHS, budgetMatrix, byKind, copyBudget, deleteBlock, flowKind, incomeCats, isInvisible, monthlySaldo, nextAppCode, savingCats, sumRange } from '@/domain/budget'
import type { Category, Kind } from '@/domain/types'
import { eur } from '@/lib/format'
import { NoData, type PageProps, YearSelect, card, field, label } from './shared'

/** Aggiunge una categoria anche se non esiste nell'Excel (codice 900-xxx, non si scontra con i 100-xxx dell'import) */
function NewCategory({ categories, mutate }: { categories: Category[]; mutate: PageProps['mutate'] }) {
  const [msg, setMsg] = useState('')
  const grps = [...new Set(categories.map((c) => c.grp).filter(Boolean))]
  const accs = [...new Set(categories.map((c) => c.account))]
  async function submit(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    const form = e.currentTarget, f = new FormData(form)
    const kind = String(f.get('kind')) as Kind
    const grp = String(f.get('grp')).trim(), account = String(f.get('account')).trim()
    const sub = String(f.get('sub') ?? '').trim() || account
    const same = (a: string, b: string) => a.toLowerCase() === b.toLowerCase()
    if (categories.some((c) => c.kind === kind && same(c.account, account) && same(c.sub, sub))) return setMsg(`Esiste già: ${kind} · ${account} · ${sub}`)
    const code = nextAppCode(categories)
    await mutate(() => upsertCategories([{ code, kind, grp, account, sub, sort: Math.max(0, ...categories.map((c) => c.sort)) + 1, active: true }]))
    setMsg(`Aggiunta ${kind} · ${account} · ${sub}: compila il budget nella tabella qui sotto.`)
    form.reset()
  }
  return (
    <form onSubmit={submit} className={`${card} grid items-end gap-3 sm:grid-cols-2 lg:grid-cols-5`}>
      <h2 className="text-[19px] font-semibold tracking-[-0.015em] text-foreground sm:col-span-2 lg:col-span-5">Nuova categoria</h2>
      <label className={label}>Tipo
        <select name="kind" className={field} defaultValue="Uscite"><option>Uscite</option><option>Entrate</option></select>
      </label>
      <label className={label}>Gruppo
        <input name="grp" list="budget-grps" required placeholder="es. Entrate Variabili" className={field} autoComplete="off" />
      </label>
      <label className={label}>Account
        <input name="account" list="budget-accs" required placeholder="es. Bonus" className={field} autoComplete="off" />
      </label>
      <label className={label}>Sotto-conto
        <input name="sub" placeholder="facoltativo" className={field} autoComplete="off" />
      </label>
      <Button type="submit">Aggiungi categoria</Button>
      <datalist id="budget-grps">{grps.map((g) => <option key={g} value={g} />)}</datalist>
      <datalist id="budget-accs">{accs.map((a) => <option key={a} value={a} />)}</datalist>
      {msg && <p className="text-sm sm:col-span-2 lg:col-span-5" role="status">{msg}</p>}
    </form>
  )
}

export function BudgetPage(p: PageProps) {
  const { data, year, mutate } = p
  const B = useMemo(() => budgetMatrix(data.categories, data.budgets, year), [data, year])
  const has = data.budgets.some((b) => b.year === year)
  if (!data.categories.length) return <NoData />

  // Totali: entrate reali (senza Risparmio/Investimenti), uscite, accantonato; saldo = entrate − accantonato − uscite
  const month = (cs: Category[]) => MONTHS.map((_, m) => sumRange(B, cs, { from: m, to: m }))
  const footer: [string, number[], boolean][] = [
    ['Entrate', month(incomeCats(data.categories)), false],
    ['Uscite', month(byKind(data.categories, 'Uscite')), false],
    ['Accantonato', month(savingCats(data.categories)), false],
    ['Saldo', monthlySaldo(B, data.categories), false],
  ]

  function removeCategory(c: Category) {
    const name = `${c.account} · ${c.sub}`
    const block = deleteBlock(c.code, data.transactions, data.rules)
    if (block) return alert(`Non posso cancellare ${name}. ${block}`)
    const years = [...new Set(data.budgets.filter((b) => b.code === c.code && b.amount).map((b) => b.year))].sort()
    const lost = years.length ? ` Si perde anche il suo budget (${years.join(', ')}).` : ''
    if (!confirm(`Cancellare la categoria ${name}?${lost}`)) return
    void mutate(() => deleteCategory(c.code))
  }

  function copyPrev() {
    const rows = copyBudget(data.budgets, year - 1, year)
    if (!rows.length) return alert(`Nessun budget per il ${year - 1}.`)
    if (has && !confirm(`Sovrascrivere il budget ${year}?`)) return
    void mutate(() => replaceBudget(year, rows))
  }

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center gap-2">
        <YearSelect {...p} />
        <Button variant="outline" onClick={copyPrev}>Copia da {year - 1}</Button>
        <span className="text-muted-foreground text-sm">Per importare da Excel usa la scheda Dati.</span>
      </div>
      <NewCategory categories={data.categories} mutate={mutate} />
      {!has && <p className={`${card} text-sm`}>Nessun budget per il {year}.</p>}
      <div className={`${card} overflow-x-auto p-0!`}>
        {/* colonne a larghezza fissa: intestazioni, celle e totali allineati a destra con lo stesso rientro dell'input */}
        <table className="w-max table-fixed border-separate border-spacing-0 text-sm tabular-nums">
          <colgroup>
            <col className="w-52" />
            {MONTHS.map((m) => <col key={m} className="w-[84px]" />)}
            <col className="w-28" />
          </colgroup>
          <thead className="text-muted-foreground text-xs">
            <tr>
              <th className="bg-card sticky left-0 z-10 px-4 py-3 text-left font-normal">Voce</th>
              {MONTHS.map((m) => <th key={m} className="px-1 py-3 text-right font-normal"><span className="pr-2.5">{m}</span></th>)}
              <th className="px-4 py-3 text-right font-semibold">Anno</th>
            </tr>
          </thead>
          <tbody>
            {data.categories.map((c) => (
              <tr key={c.code} className="[&>*]:border-t">
                <th className="bg-card sticky left-0 z-10 py-1.5 pr-1 pl-4 text-left font-normal">
                  <div className="flex items-center gap-1">
                    <span className="min-w-0 flex-1 leading-tight">
                      <span className="text-muted-foreground block truncate text-xs">{flowKind(c) === 'Entrate' ? '+' : '−'} {c.account}{isInvisible(c) ? ' · accantonato' : ''}</span>
                      <span className="block truncate">{c.sub}</span>
                    </span>
                    <button
                      type="button"
                      onClick={() => removeCategory(c)}
                      className="text-muted-foreground hover:text-expense grid size-7 flex-none place-items-center rounded-lg"
                      aria-label={`Cancella la categoria ${c.account} · ${c.sub}`}
                      title="Cancella categoria"
                    >
                      <X className="size-4" />
                    </button>
                  </div>
                </th>
                {B[c.code].map((v, m) => (
                  <td key={m} className="px-1 py-1.5">
                    <input
                      key={`${year}-${v}`}
                      defaultValue={v || ''}
                      inputMode="decimal"
                      aria-label={`${c.sub} ${MONTHS[m]}`}
                      className="bg-background focus-visible:border-ring focus-visible:ring-ring/40 w-full rounded-lg border px-2 py-1.5 text-right outline-none focus-visible:ring-2"
                      onBlur={(e) => {
                        const n = Number(e.target.value.replace(',', '.')) || 0
                        if (n !== v) void mutate(() => setBudgetCell({ year, month: m + 1, code: c.code, amount: n }))
                      }}
                    />
                  </td>
                ))}
                <td className="px-4 py-1.5 text-right font-semibold">{eur(B[c.code].reduce((a, b) => a + b, 0))}</td>
              </tr>
            ))}
          </tbody>
          <tfoot className="font-semibold">
            {footer.map(([label, row], i) => (
              <tr key={label} className={i === 0 ? '[&>*]:border-t-2' : '[&>*]:border-t'}>
                <th className="bg-card sticky left-0 z-10 px-4 py-2.5 text-left">{label}</th>
                {row.map((v, m) => <td key={m} className="px-1 py-2.5 text-right"><span className="pr-2.5">{eur(v)}</span></td>)}
                <td className="px-4 py-2.5 text-right">{eur(row.reduce((a, b) => a + b, 0))}</td>
              </tr>
            ))}
          </tfoot>
        </table>
      </div>
    </div>
  )
}
