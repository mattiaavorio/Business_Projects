# Business Projects

Progetti personali tra finanza, dati e prodotto: strumenti costruiti per un problema reale, usati ogni giorno, con il codice e le scelte che li reggono.

| Progetto | Cosa risolve | Stack |
|---|---|---|
| [**Budget App**](budget-app/) | Sostituisce il file Excel del budget personale: spese inserite dal telefono in pochi secondi, budget annuale, scostamenti per voce, obiettivi di risparmio e debito. Web app installabile, funziona anche offline. | React · TypeScript · Supabase · Cloudflare |
| [**Budget MCP**](budget-mcp/) | Porta i dati dell'app dentro Claude: un server MCP in sola lettura restituisce l'analisi del mese già calcolata, e Claude la trasforma in un report con grafici a ogni fine mese. | Model Context Protocol · Node · TypeScript |

<p align="center">
  <img src="budget-app/docs/screenshots/home-desktop.png" width="62%" alt="Budget App, Home su desktop">
  <img src="budget-app/docs/screenshots/spesa-rapida-iphone.png" width="22%" alt="Budget App, spesa rapida su iPhone">
</p>

## Il filo comune

- **Prima i numeri, poi l'interfaccia.** Le regole di calcolo stanno in moduli puri e testati; le schermate e il server MCP le usano, non le riscrivono.
- **Costo zero.** Piani gratuiti di Supabase e Cloudflare, niente servizi a pagamento.
- **Dati personali fuori dal codice.** Le immagini e gli esempi usano dati inventati; l'accesso ai dati reali passa dalla Row Level Security del database.
