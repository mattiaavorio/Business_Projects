import { Button as ButtonPrimitive } from "@base-ui/react/button"
import { cva, type VariantProps } from "class-variance-authority"
import { cn } from "@/lib/utils"

// Un solo sistema: "default" = l'unico bottone pieno (azione principale), "outline" = tutti i secondari,
// "ghost" = icone e azioni minori, "destructive" = cancellazioni. Alti 44px, micro-animazione m-press (index.css).
const buttonVariants = cva(
  "m-press group/button inline-flex shrink-0 items-center justify-center gap-2 rounded-xl border border-transparent bg-clip-padding font-semibold whitespace-nowrap select-none disabled:pointer-events-none disabled:opacity-50 [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-[18px]",
  {
    variants: {
      variant: {
        default: "bg-primary text-primary-foreground hover:bg-[color-mix(in_oklch,var(--primary),var(--foreground)_14%)]",
        outline: "border-input bg-background text-foreground hover:border-foreground/40 hover:bg-muted",
        secondary: "border-input bg-background text-foreground hover:border-foreground/40 hover:bg-muted",
        ghost: "text-muted-foreground hover:bg-muted hover:text-foreground",
        destructive: "border-expense/40 bg-background text-expense hover:bg-expense/10",
        link: "text-primary-text underline underline-offset-4 decoration-1",
      },
      size: {
        default: "h-11 px-5 text-[15px]",
        sm: "h-9 rounded-lg px-3.5 text-sm",
        lg: "h-12 px-6 text-base",
        xs: "h-8 rounded-lg px-2.5 text-xs",
        icon: "size-11",
        "icon-sm": "size-9 rounded-lg",
        "icon-xs": "size-8 rounded-lg",
        "icon-lg": "size-12",
      },
    },
    defaultVariants: {
      variant: "default",
      size: "default",
    },
  }
)

function Button({
  className,
  variant = "default",
  size = "default",
  ...props
}: ButtonPrimitive.Props & VariantProps<typeof buttonVariants>) {
  return (
    <ButtonPrimitive
      data-slot="button"
      className={cn(buttonVariants({ variant, size, className }))}
      {...props}
    />
  )
}

export { Button, buttonVariants }
