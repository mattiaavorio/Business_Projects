---
name: fine-mese
description: Analisi di fine mese del budget personale (app Budget, server MCP budget-app), presentata come pagina/artifact con grafici. Usala quando l'utente chiede l'analisi, il report o il riepilogo del mese, "fine mese", "com'è andato il mese", budget vs speso di un mese.
---

# Analisi di fine mese

I dati arrivano dal server MCP **budget-app** (solo lettura). Se i suoi strumenti non ci sono, dillo all'utente:
il server va aggiunto in Claude Desktop (vedi `C:\dev\Budget-APP\mcp\README.md`) e serve riavviare l'app.

## 1. Dati
- `coverage`: oggi, ultimo mese chiuso, anni e mesi con dati.
- `month_report` con anno/mese chiesti (senza: ultimo mese chiuso). Se `closed` è false il mese è in corso: dillo in cima, i numeri sono parziali.
  Se il mese non ha movimenti (`movements` = 0), dillo e proponi il mese con dati più recente invece di fare una pagina vuota.
- `transactions` solo per spiegare un'anomalia (es. quali spese hanno sforato una voce).

Come leggere i numeri (regole dell'app):
- importi in euro, sempre positivi; `delta` = actual − budget: per le uscite positivo = sforato, per le entrate positivo = meglio.
- entrate = solo entrate reali (stipendio, varie); Risparmio e Investimenti sono **accantonato**, non entrate;
  saldo = entrate − accantonato − uscite.
- `spending.fixed` = costi fissi o generati da regola ricorrente; `variable` = il resto. `top` contiene solo variabili.
- `year_.actual` ha null nei mesi dopo quello analizzato; `outlook` = actual fino al mese + forecast dopo.
- Usa solo i numeri del report, non ricalcolarli a mano e non inventarne.

## 2. Pagina (artifact HTML, un solo file, niente librerie esterne: grafici in SVG)
Italiano, una colonna leggibile su telefono e PC, euro in formato italiano (1.234,50 €).
Stile dell'app: font Inter (o system-ui), sfondo chiaro `#FAFAFA`, titoli `#19181A`, testo `#575559`, etichette `#979699`;
viola `#7700FE` = actual, grigio + tratteggio = budget, viola scuro `#341F4D` per un solo pannello in evidenza;
arancio `#FFA666` solo su viola, mai su chiaro. Raggi ampi, niente ombre pesanti, niente emoji.

Sezioni, in quest'ordine:
1. **In breve**: 3-4 frasi con il giudizio del mese (saldo dopo i risparmi vs budget, uscite vs budget, accantonato).
2. **Numeri del mese**: entrate, uscite, accantonato, saldo; actual vs budget, vs mese prima, vs stesso mese dell'anno prima se c'è.
3. **Da sistemare**: `actions` e `move` (avanzo che copre lo sforato), con le spese che spiegano gli sforamenti.
4. **Dove sono andati i soldi**: `accounts` della sezione Uscite con barre actual vs budget; fisse vs variabili; spese più grandi.
5. **Ritmo**: uscite giorno per giorno, per giorno della settimana, media variabile al giorno.
6. **Anno**: grafico mensile actual vs budget di uscite e saldo; YTD vs budget; chiusura stimata vs budget dell'anno.
7. **Obiettivi**: saldo a fine mese, avanzamento verso l'obiettivo, stima a fine anno e scarto.
8. **Per il mese prossimo**: 2-3 suggerimenti concreti legati ai numeri, niente consigli generici.
9. Se `checks` segnala codici sconosciuti o movimenti futuri: una riga di avviso in fondo.

Titolo: `Budget · <Mese> <Anno>`. Alla fine, in chat, il giudizio in 2 righe.
