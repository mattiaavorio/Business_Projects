// Icona per categoria: riquadro neutro + icona inchiostro (l'interfaccia resta neutra, il viola è per le azioni).
// Si sceglie dal nome del sub-account, poi dell'account; se nulla corrisponde, icona generica per tipo.
import { createElement } from 'react'
import {
  Banknote, Bike, Cloud, Coffee, Dumbbell, Fuel, Gift, House, Landmark, type LucideIcon, PiggyBank, Plane, Receipt,
  Repeat, Shirt, ShoppingBag, ShoppingCart, Smartphone, Sparkles, TrendingUp, Utensils, Zap,
} from 'lucide-react'
import type { Category } from '@/domain/types'

const RULES: [RegExp, LucideIcon][] = [
  [/affitt|casa|mutuo|condomin/, House],
  [/aliment|spesa|supermerc/, ShoppingCart],
  [/bollett|luce|gas|energia/, Zap],
  [/bar|caff/, Coffee],
  [/ristor|pranzo|cena|pizza|cibo/, Utensils],
  [/vacanz|viagg|fuori porta|volo/, Plane],
  [/vestit|abbigl|scarpe/, Shirt],
  [/benzin|carbur/, Fuel],
  [/moto|bollo|assicur|manutenz|auto/, Bike],
  [/palestr|sport/, Dumbbell],
  [/regal/, Gift],
  [/debit|prestit|rata/, Landmark],
  [/stipend|bonus|entrat/, Banknote],
  [/rispar/, PiggyBank],
  [/invest/, TrendingUp],
  [/amazon|shopping|acquist/, ShoppingBag],
  [/cloud/, Cloud],
  [/telefon|dati|sim/, Smartphone],
  [/claude|ai\b|software/, Sparkles],
  [/abbonam|netflix|spotify/, Repeat],
]

export function iconFor(c: Category | undefined): LucideIcon {
  if (!c) return Receipt
  for (const name of [c.sub, c.account]) {
    const n = name.toLowerCase()
    const hit = RULES.find(([re]) => re.test(n))
    if (hit) return hit[1]
  }
  return c.kind === 'Entrate' ? Banknote : Receipt
}

export function CategoryIcon({ category, icon }: { category?: Category; icon?: LucideIcon }) {
  return (
    <span className="bg-muted text-foreground grid size-10 flex-none place-items-center rounded-xl" aria-hidden="true">
      {createElement(icon ?? iconFor(category), { className: 'size-[19px]', strokeWidth: 1.8 })}
    </span>
  )
}
