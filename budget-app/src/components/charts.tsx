// Grafici SVG senza librerie: un solo asse, tooltip al passaggio/tocco, colori dai token del tema.
// actual = --s-actual (viola), budget = --s-budget (grigio, tratteggiato nelle linee), obiettivo = inchiostro puntinato.
import { type PointerEvent, useEffect, useId, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { MONTHS, pctChange } from '@/domain/budget'
import type { MonthRange } from '@/domain/types'
import { MONTHS_LONG, eur, pctLabel, signed } from '@/lib/format'

type Tip = { x: number; y: number; title: string; rows: [string, string][] } | null

/** Larghezza reale del contenitore: il grafico si ridisegna invece di rimpicciolirsi */
function useWidth() {
  const ref = useRef<HTMLDivElement>(null)
  const [w, setW] = useState(640)
  useEffect(() => {
    const el = ref.current
    if (!el) return
    const ro = new ResizeObserver(([e]) => setW(Math.max(280, Math.round(e.contentRect.width))))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  return [ref, w] as const
}

function useTip() {
  const [tip, setTip] = useState<Tip>(null)
  useEffect(() => {
    if (!tip) return
    const hide = () => setTip(null)
    window.addEventListener('scroll', hide, { passive: true })
    return () => window.removeEventListener('scroll', hide)
  }, [tip])
  return [tip, setTip] as const
}

function TipBox({ tip }: { tip: Tip }) {
  if (!tip) return null
  const left = Math.max(8, Math.min(tip.x + 14, window.innerWidth - 236))
  const top = Math.max(8, tip.y - 24 - tip.rows.length * 18)
  // nel body: dentro una scheda con un'animazione attiva "fixed" si riferirebbe alla scheda e il riquadro finirebbe in basso
  return createPortal(
    <div className="bg-tip text-tip-foreground pointer-events-none fixed z-50 min-w-44 rounded-lg px-3 py-2 text-xs tabular-nums shadow-lg" style={{ left, top }}>
      <div className="mb-0.5 font-semibold">{tip.title}</div>
      {tip.rows.map(([k, v]) => (
        <div key={k} className="flex justify-between gap-4"><span>{k}</span><span>{v}</span></div>
      ))}
    </div>,
    document.body,
  )
}

function niceStep(span: number) {
  const raw = span / 4, p = 10 ** Math.floor(Math.log10(raw)), n = raw / p
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * p
}
function scale(minV: number, maxV: number) {
  const lo0 = Math.min(0, minV), hi0 = Math.max(0, maxV)
  const st = niceStep(hi0 - lo0 || 1)
  const lo = Math.floor(lo0 / st) * st
  let hi = Math.ceil(hi0 / st) * st
  if (hi === lo) hi = lo + st
  const ticks: number[] = []
  for (let v = lo; v <= hi + st / 2; v += st) ticks.push(Math.round(v * 100) / 100)
  return { lo, hi, ticks }
}
const kfmt = (v: number) => {
  const a = Math.abs(v)
  return (v < 0 ? '−' : '') + (a >= 1000 ? `${(a / 1000).toLocaleString('it-IT', { maximumFractionDigits: 1 })}k` : String(Math.round(a)))
}
/** Barra con angoli superiori arrotondati (4px), ancorata alla base */
function barPath(x: number, y: number, w: number, h: number, r: number) {
  if (h <= 0.5) return ''
  r = Math.min(r, w / 2, h)
  return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`
}
const axisText = 'fill-muted-foreground text-xs'

/** Budget (grigio) e actual (viola) per i 12 mesi; i mesi fuori dal range sono attenuati */
export function BarChart({ budget, actual, range, year, label }: { budget: number[]; actual: number[]; range: MonthRange; year: number; label: string }) {
  const [ref, W] = useWidth()
  const [tip, setTip] = useTip()
  const H = 230, L = 44, R = 6, T = 10, B = 24, iw = W - L - R, ih = H - T - B
  const sc = scale(0, Math.max(...budget, ...actual))
  const y = (v: number) => T + ih - ((v - sc.lo) / (sc.hi - sc.lo)) * ih
  const gw = iw / 12, bw = Math.max(3, Math.min(16, (gw - 10) / 2))
  const show = (m: number) => (e: PointerEvent) =>
    setTip({
      x: e.clientX, y: e.clientY, title: `${MONTHS_LONG[m]} ${year}`,
      rows: [['Actual', eur(actual[m])], ['Budget', eur(budget[m])], ['Variazione', `${signed(actual[m] - budget[m])} (${pctLabel(pctChange(actual[m], budget[m]))})`]],
    })
  return (
    <div ref={ref}>
      <svg viewBox={`0 0 ${W} ${H}`} className="block h-auto w-full touch-pan-y" role="img" aria-label={label}>
        {sc.ticks.map((t) => (
          <g key={t}>
            <line x1={L} x2={W - R} y1={y(t)} y2={y(t)} className="stroke-grid" />
            <text x={L - 8} y={y(t) + 4} textAnchor="end" className={axisText}>{kfmt(t)}</text>
          </g>
        ))}
        {MONTHS.map((mm, m) => {
          const x0 = L + m * gw + (gw - (2 * bw + 2)) / 2, on = m >= range.from && m <= range.to
          return (
            <g key={mm}>
              <g opacity={on ? 1 : 0.3}>
                <path d={barPath(x0, y(budget[m]), bw, y(0) - y(budget[m]), 4)} className="chart-grow fill-series-budget" style={{ animationDelay: `${m * 30}ms` }} />
                <path d={barPath(x0 + bw + 2, y(actual[m]), bw, y(0) - y(actual[m]), 4)} className="chart-grow fill-series-actual" style={{ animationDelay: `${m * 30 + 60}ms` }} />
              </g>
              {(W >= 520 || m % 2 === 0) && <text x={L + m * gw + gw / 2} y={H - 6} textAnchor="middle" className={axisText}>{mm}</text>}
              <rect x={L + m * gw} y={T} width={gw} height={ih} fill="transparent" onPointerMove={show(m)} onPointerDown={show(m)} onPointerLeave={() => setTip(null)} />
            </g>
          )
        })}
        <line x1={L} x2={W - R} y1={y(0)} y2={y(0)} className="stroke-muted-foreground/50" />
      </svg>
      <TipBox tip={tip} />
    </div>
  )
}

export interface LineSeries {
  name: string
  values: (number | null)[]
  kind: 'actual' | 'budget'
}

/** Linee mensili con crosshair; budget tratteggiato; obiettivo come linea orizzontale puntinata */
export function LineChart({ series, goal, year, label, height = 220 }: { series: LineSeries[]; goal?: { value: number; label: string } | null; year: number; label: string; height?: number }) {
  const [ref, W] = useWidth()
  const [tip, setTip] = useTip()
  const [hover, setHover] = useState<number | null>(null)
  const H = height, L = 48, R = 10, T = 16, B = 24, iw = W - L - R, ih = H - T - B
  const all = series.flatMap((s) => s.values.filter((v): v is number => v != null))
  if (goal) all.push(goal.value)
  const sc = scale(Math.min(0, ...all), Math.max(0, ...all))
  const x = (m: number) => L + ((m + 0.5) * iw) / 12
  const y = (v: number) => T + ih - ((v - sc.lo) / (sc.hi - sc.lo)) * ih
  const cls = (k: LineSeries['kind']) => (k === 'actual' ? 'stroke-series-actual' : 'stroke-series-budget')

  const move = (e: PointerEvent<SVGRectElement>) => {
    const r = e.currentTarget.getBoundingClientRect()
    const m = Math.max(0, Math.min(11, Math.floor(((e.clientX - r.left) / r.width) * 12)))
    setHover(m)
    const rows: [string, string][] = series.filter((s) => s.values[m] != null).map((s) => [s.name, eur(s.values[m]!)])
    if (goal) rows.push(['Obiettivo', eur(goal.value)])
    setTip({ x: e.clientX, y: e.clientY, title: `${MONTHS_LONG[m]} ${year}`, rows })
  }

  return (
    <div ref={ref}>
      <svg viewBox={`0 0 ${W} ${H}`} className="block h-auto w-full touch-pan-y" role="img" aria-label={label}>
        {sc.ticks.map((t) => (
          <g key={t}>
            <line x1={L} x2={W - R} y1={y(t)} y2={y(t)} className="stroke-grid" />
            <text x={L - 8} y={y(t) + 4} textAnchor="end" className={axisText}>{kfmt(t)}</text>
          </g>
        ))}
        {sc.lo < 0 && <line x1={L} x2={W - R} y1={y(0)} y2={y(0)} className="stroke-muted-foreground/50" />}
        {/* su telefono un mese sì e uno no, altrimenti le etichette si accavallano */}
        {MONTHS.map((mm, m) => (W >= 520 || m % 2 === 0) && <text key={mm} x={x(m)} y={H - 6} textAnchor="middle" className={axisText}>{mm}</text>)}
        {goal && (
          <g>
            <line x1={L} x2={W - R} y1={y(goal.value)} y2={y(goal.value)} className="stroke-foreground" strokeWidth={1.5} strokeDasharray="2 4" />
            <text x={W - R} y={y(goal.value) - 6} textAnchor="end" className="fill-foreground text-xs font-semibold">{goal.label}</text>
          </g>
        )}
        {series.map((s) => {
          const pts = s.values.map((v, m) => (v == null ? null : `${x(m)},${y(v)}`)).filter(Boolean)
          const last = s.values.reduce<number>((acc, v, m) => (v == null ? acc : m), -1)
          return (
            <g key={s.name}>
              <path d={pts.length ? `M${pts.join('L')}` : ''} pathLength={s.kind === 'budget' ? undefined : 1} fill="none" className={`${cls(s.kind)} ${s.kind === 'budget' ? '' : 'chart-draw'}`} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" strokeDasharray={s.kind === 'budget' ? '5 4' : undefined} />
              {s.kind === 'actual' && last >= 0 && <circle cx={x(last)} cy={y(s.values[last]!)} r={4.5} className="fill-series-actual stroke-card" strokeWidth={2} />}
            </g>
          )
        })}
        {hover != null && (
          <g>
            <line x1={x(hover)} x2={x(hover)} y1={T} y2={T + ih} className="stroke-muted-foreground/60" />
            {series.map((s) => s.values[hover] != null && (
              <circle key={s.name} cx={x(hover)} cy={y(s.values[hover]!)} r={4.5} className={`${s.kind === 'actual' ? 'fill-series-actual' : 'fill-series-budget'} stroke-card`} strokeWidth={2} />
            ))}
          </g>
        )}
        <rect x={L} y={T} width={iw} height={ih} fill="transparent" onPointerMove={move} onPointerDown={move} onPointerLeave={() => { setHover(null); setTip(null) }} />
      </svg>
      <TipBox tip={tip} />
    </div>
  )
}

/**
 * Avanzo del mese giorno per giorno: linea piena fino a oggi, tratteggiata dopo (proiezione).
 * Le pillole (Oggi, domani, dopodomani) stanno sopra i loro punti.
 */
export function DayChart({ values, until, monthLabel, daily, pills }: {
  values: number[]; until: number; monthLabel: string; daily: number; pills: [number, string][]
}) {
  const [ref, W] = useWidth()
  const [tip, setTip] = useTip()
  const [hover, setHover] = useState<number | null>(null)
  const n = values.length, H = 210, L = 50, R = 14, T = 44, B = 22, iw = W - L - R, ih = H - T - B
  const sc = scale(Math.min(...values), Math.max(...values))
  const x = (d: number) => L + ((d - 1) / (n - 1)) * iw
  const y = (v: number) => T + ih - ((v - sc.lo) / (sc.hi - sc.lo)) * ih
  const path = (from: number, to: number) => values.slice(from - 1, to).map((v, i) => `${i ? 'L' : 'M'}${x(from + i)},${y(v)}`).join('')
  const short = monthLabel.slice(0, 3).toLowerCase()
  const ticks = [1, 8, 15, 22, n].filter((d) => d === n || n - d >= 5)
  // pillole in fila sopra il grafico, senza sovrapposizioni, ognuna collegata al suo punto
  const PW = 88, GAP = 6
  const visible = pills.filter(([d]) => d >= 1 && d <= n)
  const xs: number[] = []
  visible.forEach(([d], i) => xs.push(Math.max(L, x(d) - PW / 2, i ? xs[i - 1] + PW + GAP : L)))
  const overflow = Math.max(0, (xs.at(-1) ?? 0) + PW - (W - R))
  const pillBoxes = visible.map(([d, label], i) => ({ d, label, bx: Math.max(L, xs[i] - overflow) }))
  const move = (e: PointerEvent<SVGRectElement>) => {
    const r = e.currentTarget.getBoundingClientRect()
    const d = Math.max(1, Math.min(n, Math.round(((e.clientX - r.left) / r.width) * (n - 1)) + 1))
    setHover(d)
    setTip({ x: e.clientX, y: e.clientY, title: `${d} ${monthLabel.toLowerCase()}${d > until ? ' · proiezione' : ''}`, rows: [['Avanzo', eur(values[d - 1])], ['Budget a quella data', eur(daily * d)]] })
  }
  return (
    <div ref={ref}>
      <svg viewBox={`0 0 ${W} ${H}`} className="block h-auto w-full touch-pan-y" role="img" aria-label={`Avanzo di ${monthLabel} giorno per giorno, con proiezione`}>
        {sc.ticks.map((t) => (
          <g key={t}>
            <line x1={L} x2={W - R} y1={y(t)} y2={y(t)} className="stroke-grid" />
            <text x={L - 8} y={y(t) + 4} textAnchor="end" className={axisText}>{kfmt(t)}</text>
          </g>
        ))}
        {sc.lo < 0 && <line x1={L} x2={W - R} y1={y(0)} y2={y(0)} className="stroke-muted-foreground/60" />}
        {ticks.map((d) => <text key={d} x={x(d)} y={H - 6} textAnchor={d === n ? 'end' : d === 1 ? 'start' : 'middle'} className={axisText}>{d} {short}</text>)}
        {until >= 1 && <path d={path(1, Math.min(until, n))} pathLength={1} fill="none" className="chart-draw stroke-series-actual" strokeWidth={2.5} strokeLinejoin="round" />}
        {until < n && <path d={path(Math.max(1, until), n)} fill="none" className="stroke-series-actual" strokeWidth={2} strokeDasharray="5 4" opacity={0.8} />}
        {pillBoxes.map(({ d, label, bx }) => {
          const px = x(d), py = y(values[d - 1]), w = PW, h = 36, by = 2
          return (
            <g key={d}>
              <line x1={bx + w / 2} y1={by + h} x2={px} y2={py} className="stroke-border" />
              <circle cx={px} cy={py} r={5} className="fill-series-actual stroke-card" strokeWidth={2} />
              <rect x={bx} y={by} width={w} height={h} rx={18} className="fill-card stroke-border" />
              <text x={bx + w / 2} y={by + 14} textAnchor="middle" className={axisText}>{label}</text>
              <text x={bx + w / 2} y={by + 29} textAnchor="middle" className="fill-primary-text text-[13px] font-semibold">{eur(values[d - 1])}</text>
            </g>
          )
        })}
        {hover != null && (
          <g>
            <line x1={x(hover)} x2={x(hover)} y1={T} y2={T + ih} className="stroke-muted-foreground/60" />
            <circle cx={x(hover)} cy={y(values[hover - 1])} r={4.5} className="fill-series-actual stroke-card" strokeWidth={2} />
          </g>
        )}
        <rect x={L} y={T} width={iw} height={ih} fill="transparent" onPointerMove={move} onPointerDown={move} onPointerLeave={() => { setHover(null); setTip(null) }} />
      </svg>
      <TipBox tip={tip} />
    </div>
  )
}

/**
 * Tessera obiettivo in rilievo (sul pannello viola profondo): anello bianco luminoso che si disegna all'apertura,
 * pallino arancio sulla punta, disco centrale "rialzato". Col mouse si inclina verso il puntatore con un riflesso.
 */
export function GoalTile({ label, done, target }: { label: string; done: number; target: number }) {
  const pct = target > 0 ? done / target : 0
  const R = 52, C = 2 * Math.PI * R, k = Math.max(0, Math.min(1, pct)), len = k * C
  const [drawn, setDrawn] = useState(false)
  const ref = useRef<HTMLDivElement>(null)
  const id = useId().replace(/:/g, '')
  useEffect(() => { const t = requestAnimationFrame(() => setDrawn(true)); return () => cancelAnimationFrame(t) }, [])
  const tilt = (e: PointerEvent) => {
    const el = ref.current
    if (!el || e.pointerType !== 'mouse' || matchMedia('(prefers-reduced-motion: reduce)').matches) return
    const r = el.getBoundingClientRect(), x = (e.clientX - r.left) / r.width, y = (e.clientY - r.top) / r.height
    el.style.setProperty('--rx', `${(0.5 - y) * 10}deg`)
    el.style.setProperty('--ry', `${(x - 0.5) * 12}deg`)
    el.style.setProperty('--gx', `${x * 100}%`)
    el.style.setProperty('--gy', `${y * 100}%`)
  }
  const reset = () => { const el = ref.current; if (el) { el.style.setProperty('--rx', '0deg'); el.style.setProperty('--ry', '0deg') } }
  const angle = k * 2 * Math.PI - Math.PI / 2, tipX = 70 + R * Math.cos(angle), tipY = 70 + R * Math.sin(angle)
  const left = target - done
  return (
    <div ref={ref} onPointerMove={tilt} onPointerLeave={reset} className="tile flex flex-col items-center gap-3 rounded-[24px] px-4 pt-5 pb-5 text-center">
      <svg viewBox="0 0 140 140" className="size-[148px] overflow-visible" role="img" aria-label={`${label}: ${Math.round(pct * 100)}% dell'obiettivo`}>
        <defs>
          <radialGradient id={`${id}d`} cx="40%" cy="30%" r="75%">
            <stop offset="0" stopColor="#4a2f6b" />
            <stop offset="1" stopColor="#1f1230" />
          </radialGradient>
          <filter id={`${id}g`} x="-30%" y="-30%" width="160%" height="160%"><feGaussianBlur stdDeviation="4" /></filter>
        </defs>
        {/* disco rialzato: ombra sotto, luce in alto */}
        <circle cx="70" cy="74" r="40" fill="#000" opacity=".35" filter={`url(#${id}g)`} />
        <circle cx="70" cy="70" r="40" fill={`url(#${id}d)`} stroke="rgb(255 255 255 / .14)" />
        <circle cx="70" cy="70" r={R} fill="none" stroke="rgb(255 255 255 / .12)" strokeWidth="10" />
        {len > 0 && <>
          <circle cx="70" cy="70" r={R} fill="none" stroke="#9d65ec" strokeWidth="12" strokeLinecap="round" opacity=".7" filter={`url(#${id}g)`}
            strokeDasharray={`${drawn ? len : 0} ${C}`} transform="rotate(-90 70 70)" className="ring-draw" />
          <circle cx="70" cy="70" r={R} fill="none" stroke="#fff" strokeWidth="10" strokeLinecap="round"
            strokeDasharray={`${drawn ? len : 0} ${C}`} transform="rotate(-90 70 70)" className="ring-draw" />
          {drawn && <circle cx={tipX} cy={tipY} r="5" fill="#ffa666" className="m-fade" />}
        </>}
        <text x="70" y="78" textAnchor="middle" fill="#fff" className="text-[26px] font-semibold tracking-[-0.03em]">{Math.round(pct * 100)}%</text>
      </svg>
      <div className="text-[18px] font-semibold tracking-[-0.01em] text-white">{label}</div>
      <div className="text-[14px] text-white/70 tabular-nums">{eur(done)} di {eur(target)}</div>
      <div className={`rounded-full px-3 py-1 text-[13px] font-semibold tabular-nums ${left > 0.5 ? 'bg-[#ffa666]/15 text-[#ffa666]' : 'bg-white/12 text-white'}`}>
        {left > 0.5 ? `mancano ${eur(left)}` : 'obiettivo raggiunto'}
      </div>
    </div>
  )
}

/** Quadratini stile Check-in: colonne = settimane (lun→dom), acceso = almeno un movimento */
export function CheckinGrid({ weeks }: { weeks: { date: string; on: boolean; future: boolean }[][] }) {
  const dfmt = (iso: string) => `${Number(iso.slice(8, 10))} ${MONTHS[Number(iso.slice(5, 7)) - 1]}`
  const monthOf = (w: { date: string }[]) => Number(w[0].date.slice(5, 7)) - 1
  const labels = weeks.map((w, i) => ({ i, m: monthOf(w), key: w[0].date })).filter((l) => l.i === 0 || l.m !== monthOf(weeks[l.i - 1]))
  return (
    <div className="overflow-x-auto pb-1">
      <div className="relative h-4 text-xs text-muted-foreground" aria-hidden="true">
        {labels.map((l) => <span key={l.key} className="absolute top-0" style={{ left: l.i * 15 }}>{MONTHS[l.m]}</span>)}
      </div>
      <div className="grid w-max grid-flow-col grid-rows-[repeat(7,12px)] gap-[3px]" style={{ gridAutoColumns: '12px' }}>
        {weeks.flat().map((c) => (
          <i key={c.date} title={`${dfmt(c.date)}${c.on ? ' · registrato' : ''}`}
            className={`rounded-[3px] ${c.future ? 'outline-border outline-1 -outline-offset-1 outline-dashed' : c.on ? 'bg-series-actual' : 'bg-muted'}`} />
        ))}
      </div>
    </div>
  )
}

/** Legenda: quadrato per le barre, segmento (pieno/tratteggiato/puntinato) per le linee */
export function Legend({ items }: { items: { label: string; kind: 'actual' | 'budget' | 'goal'; shape?: 'bar' | 'line' }[] }) {
  return (
    <div className="text-muted-foreground flex flex-wrap gap-3.5 text-xs">
      {items.map((i) => (
        <span key={i.label} className="inline-flex items-center gap-1.5">
          {i.shape === 'bar'
            ? <i className={`inline-block size-3 rounded-[3px] ${i.kind === 'actual' ? 'bg-series-actual' : 'bg-series-budget'}`} />
            : <i className={`inline-block w-[18px] border-t-2 ${i.kind === 'actual' ? 'border-series-actual' : i.kind === 'budget' ? 'border-series-budget border-dashed' : 'border-foreground border-dotted'}`} />}
          {i.label}
        </span>
      ))}
    </div>
  )
}
