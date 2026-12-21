import { Monitor, Moon, Sun } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { type ThemePref, useTheme } from '@/lib/theme'

const NEXT: Record<ThemePref, ThemePref> = { auto: 'light', light: 'dark', dark: 'auto' }
const LABEL: Record<ThemePref, string> = { auto: 'Tema: automatico', light: 'Tema: chiaro', dark: 'Tema: scuro' }
const ICON = { auto: Monitor, light: Sun, dark: Moon }

/** Alterna automatico → chiaro → scuro. */
export function ThemeToggle({ className }: { className?: string }) {
  const [pref, setPref] = useTheme()
  const Icon = ICON[pref]
  return (
    <Button variant="ghost" size="icon" className={className} onClick={() => setPref(NEXT[pref])} aria-label={LABEL[pref]} title={LABEL[pref]}>
      <Icon />
    </Button>
  )
}
