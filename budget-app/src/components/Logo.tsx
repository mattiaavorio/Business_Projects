/** Logo: moneta d'oro di traverso (stesso file della favicon). */
export function Logo({ className = 'size-9' }: { className?: string }) {
  return <img src="/favicon.svg" alt="Budget" className={`${className} flex-none`} />
}
