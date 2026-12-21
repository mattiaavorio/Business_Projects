import { describe, expect, it } from 'vitest'
import { breakdown } from './budget'

const items = [
  { label: 'Casa', value: 1380 },
  { label: 'Alimentari', value: 655 },
  { label: 'Tempo libero', value: 412 },
  { label: 'Trasporti', value: 190 },
  { label: 'Salute', value: 60 },
]

describe('breakdown', () => {
  it('ordina per valore e calcola le quote', () => {
    const s = breakdown(items, 5)
    expect(s.map((x) => x.label)).toEqual(['Casa', 'Alimentari', 'Tempo libero', 'Trasporti', 'Salute'])
    expect(s.reduce((a, x) => a + x.pct, 0)).toBeCloseTo(1, 10)
    expect(s[0].pct).toBeCloseTo(1380 / 2697, 10)
  })
  it('accorpa le voci piccole in "Altro" rispettando maxSlices', () => {
    const s = breakdown(items, 3)
    expect(s.map((x) => x.label)).toEqual(['Casa', 'Alimentari', 'Altro'])
    expect(s[2].value).toBe(412 + 190 + 60)
    expect(s.reduce((a, x) => a + x.pct, 0)).toBeCloseTo(1, 10)
  })
  it('ignora zero e negativi, e dà lista vuota senza spese', () => {
    expect(breakdown([{ label: 'a', value: 0 }, { label: 'b', value: -5 }], 4)).toEqual([])
    expect(breakdown([{ label: 'a', value: 0 }, { label: 'b', value: 10 }], 4).map((x) => x.label)).toEqual(['b'])
  })
})
