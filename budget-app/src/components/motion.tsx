// Movimento con un significato (guida "UI senza AI slop", §7), tutto fermo con "Riduci movimento":
// - Decode: le lettere del titolo passano per simboli di finanza e si fermano in ~0,8 s.
// - useCountUp: il numero grande sale fino al valore quando cambia.
// - Aurora: luci sfocate che si spostano piano nei pannelli scuri (solo CSS).
import { useEffect, useRef, useState } from 'react'

const GLYPHS = '0123456789%€ΣΔ'
const reduced = () => typeof matchMedia !== 'undefined' && matchMedia('(prefers-reduced-motion: reduce)').matches

export function Decode({ text, ms = 800 }: { text: string; ms?: number }) {
  const [shown, setShown] = useState(text)
  useEffect(() => {
    if (reduced()) return setShown(text)
    const t0 = performance.now()
    let raf = 0, last = 0
    const tick = (t: number) => {
      const k = (t - t0) / ms
      if (k >= 1) return setShown(text)
      if (t - last > 45) {
        last = t
        setShown([...text].map((ch, i) => (ch === ' ' || i / text.length < k ? ch : GLYPHS[(Math.random() * GLYPHS.length) | 0])).join(''))
      }
      raf = requestAnimationFrame(tick)
    }
    raf = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(raf)
  }, [text, ms])
  // chi usa uno screen reader sente subito il testo vero
  return <><span className="sr-only">{text}</span><span aria-hidden="true">{shown}</span></>
}

/** Valore che sale da quello precedente al nuovo (ease-out, 900 ms) */
export function useCountUp(value: number, ms = 900) {
  const [v, setV] = useState(() => (reduced() ? value : 0))
  const from = useRef(reduced() ? value : 0)
  useEffect(() => {
    if (reduced()) { from.current = value; return setV(value) }
    const a = from.current, t0 = performance.now()
    let raf = 0
    const tick = (t: number) => {
      const k = Math.min(1, (t - t0) / ms), e = 1 - (1 - k) ** 3
      setV(a + (value - a) * e)
      if (k < 1) raf = requestAnimationFrame(tick)
      else from.current = value
    }
    raf = requestAnimationFrame(tick)
    return () => { cancelAnimationFrame(raf); from.current = value }
  }, [value, ms])
  return v
}

/** Valore animato già formattato (KPI, avanzo): sale al nuovo valore */
export function CountUp({ value, format }: { value: number; format: (n: number) => string }) {
  return <>{format(useCountUp(value))}</>
}

/**
 * Luci che si muovono piano dietro il contenuto dei pannelli scuri: tre macchie sfocate, solo CSS (transform),
 * niente tela né script. Il colore lo dà la variante: 'ink' (pannello quasi nero) o 'deep' (viola scuro).
 */
export function Aurora({ tone = 'ink' }: { tone?: 'ink' | 'deep' }) {
  return <span aria-hidden="true" className={`aurora aurora-${tone}`}><i /><i /><i /></span>
}
