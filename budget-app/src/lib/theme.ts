// Tema chiaro/scuro: 'auto' segue il dispositivo, altrimenti scelta manuale salvata nel browser.
// Il tema risolto sta in <html data-theme="light|dark">; lo imposta anche uno script in index.html prima del rendering (niente lampo).
import { useEffect, useState } from 'react'

export type ThemePref = 'auto' | 'light' | 'dark'
const KEY = 'theme'
const DARK_QUERY = '(prefers-color-scheme: dark)'

export const resolveTheme = (pref: ThemePref, systemDark: boolean): 'light' | 'dark' =>
  pref === 'auto' ? (systemDark ? 'dark' : 'light') : pref

export function getPref(): ThemePref {
  try {
    const v = localStorage.getItem(KEY)
    return v === 'light' || v === 'dark' ? v : 'auto'
  } catch {
    return 'auto'
  }
}

function apply(pref: ThemePref) {
  document.documentElement.dataset.theme = resolveTheme(pref, matchMedia(DARK_QUERY).matches)
}

export function useTheme(): [ThemePref, (p: ThemePref) => void] {
  const [pref, setPrefState] = useState<ThemePref>(getPref)

  // In automatico, segue i cambi del dispositivo (es. passaggio al tema scuro la sera)
  useEffect(() => {
    if (pref !== 'auto') return
    const mq = matchMedia(DARK_QUERY)
    const onChange = () => apply('auto')
    mq.addEventListener('change', onChange)
    return () => mq.removeEventListener('change', onChange)
  }, [pref])

  const set = (p: ThemePref) => {
    try {
      if (p === 'auto') localStorage.removeItem(KEY)
      else localStorage.setItem(KEY, p)
    } catch {
      /* browser senza storage: vale solo per questa sessione */
    }
    apply(p)
    setPrefState(p)
  }
  return [pref, set]
}
