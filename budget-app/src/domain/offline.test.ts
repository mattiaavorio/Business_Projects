import { describe, expect, it } from 'vitest'
import { isNetworkError, mergePending, stillPending } from './offline'
import type { Transaction } from './types'

const t = (id: string): Transaction => ({ id, date: '2026-11-20', code: 'A', amount: 5, note: '' })

describe('spese senza rete', () => {
  it('mostra anche quelle in coda, senza doppioni quando il server le ha già', () => {
    expect(mergePending([t('a')], [t('b'), t('a')]).map((x) => x.id)).toEqual(['a', 'b'])
    expect(mergePending([], [])).toEqual([])
  })
  it('dopo l\'invio restano in coda solo quelle non confermate', () => {
    expect(stillPending([t('a'), t('b'), t('c')], ['a', 'c']).map((x) => x.id)).toEqual(['b'])
  })
  it('in coda solo per errori di rete, non per errori sui dati', () => {
    expect(isNetworkError(new Error('qualsiasi'), false)).toBe(true) // offline
    expect(isNetworkError(new TypeError('Failed to fetch'), true)).toBe(true) // Chrome
    expect(isNetworkError(new TypeError('Load failed'), true)).toBe(true) // Safari iPhone
    expect(isNetworkError(new Error('new row violates row-level security policy'), true)).toBe(false)
  })
})
