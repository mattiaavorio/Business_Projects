import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { Aurora } from '@/components/motion'
import { Logo } from '@/components/Logo'
import { supabase } from '@/data/supabase'
import { field } from './shared'

export function Login() {
  const [err, setErr] = useState<string | null>(null)
  const [info, setInfo] = useState<string | null>(null)

  async function submit(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    const f = new FormData(e.currentTarget)
    const { error } = await supabase.auth.signInWithPassword({ email: String(f.get('email')), password: String(f.get('password')) })
    setErr(error?.message ?? null)
    setInfo(null)
  }

  async function forgot(form: HTMLFormElement | null) {
    const email = String(new FormData(form ?? undefined).get('email') ?? '').trim()
    if (!email) {
      setErr('Scrivi prima la tua email')
      return
    }
    // Il link riporta qui: l'URL deve essere tra i Redirect URLs di Supabase.
    const { error } = await supabase.auth.resetPasswordForEmail(email, { redirectTo: window.location.origin })
    setErr(error?.message ?? null)
    setInfo(error ? null : 'Se l’email è registrata, riceverai un link per reimpostare la password.')
  }

  return (
    <div className="pane mx-4 mt-[max(3rem,env(safe-area-inset-top))] max-w-md overflow-hidden rounded-[32px] sm:mx-auto">
      <div className="panel-dark flex flex-col items-center gap-3 rounded-none border-0 px-6 pt-10 pb-8 text-center">
        <Aurora />
        <Logo className="size-16" />
        <span className="text-[13px] font-semibold tracking-[.1em] text-[#c9a6ff] uppercase">Budget</span>
        <p className="text-[28px] leading-tight font-semibold tracking-[-0.03em]">Le tue spese, il tuo budget</p>
      </div>
      <form onSubmit={submit} className="flex flex-col gap-3 p-5">
        <h1 className="sr-only">Accedi</h1>
        <input name="email" type="email" autoComplete="email" placeholder="Email" className={field} required />
        <input name="password" type="password" autoComplete="current-password" placeholder="Password" className={field} required />
        <Button type="submit">Entra</Button>
        <button type="button" className="text-muted-foreground text-sm underline" onClick={(e) => forgot(e.currentTarget.form)}>
          Password dimenticata?
        </button>
        {err && <p className="text-sm text-expense">{err}</p>}
        {info && <p className="text-sm">{info}</p>}
      </form>
    </div>
  )
}

/** Mostrata dopo il click sul link di recupero: l'utente è autenticato in modalità recovery. */
export function NewPassword({ onDone }: { onDone: () => void }) {
  const [err, setErr] = useState<string | null>(null)

  async function submit(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    const f = new FormData(e.currentTarget)
    const password = String(f.get('password'))
    if (password.length < 8) return setErr('Almeno 8 caratteri')
    if (password !== String(f.get('confirm'))) return setErr('Le due password non coincidono')
    const { error } = await supabase.auth.updateUser({ password })
    if (error) setErr(error.message)
    else onDone()
  }

  return (
    <form onSubmit={submit} className="pane mx-4 mt-24 flex max-w-sm flex-col gap-3 rounded-[32px] p-6 sm:mx-auto">
      <Logo className="mx-auto size-20" />
      <h1 className="mx-auto text-xl font-semibold">Scegli una nuova password</h1>
      <input name="password" type="password" autoComplete="new-password" placeholder="Nuova password" className={field} required />
      <input name="confirm" type="password" autoComplete="new-password" placeholder="Ripeti la password" className={field} required />
      <Button type="submit">Salva</Button>
      {err && <p className="text-sm text-expense">{err}</p>}
    </form>
  )
}
