---
description: Analisi di fine mese del budget, pubblicata come artifact (server MCP budget-app)
argument-hint: "[anno] [mese]"
---

Analisi di fine mese del budget personale. Argomenti: `$ARGUMENTS` (vuoto = ultimo mese chiuso).

1. Chiama `coverage` del server MCP `budget-app`, poi `month_report` con anno/mese (se mancano, quelli di default).
   Se `closed` è false, dillo in cima: il mese è in corso e i numeri sono parziali.
   Usa `transactions` solo se serve a spiegare un'anomalia (es. una voce sforata: quali spese l'hanno fatta).
2. Leggi la guida dell'artifact (`guide` topic `pages` e `design`, e `dataviz` per i grafici) prima di scrivere la pagina.
3. Pagina in italiano, una sola colonna leggibile su iPhone e PC, palette dell'app (vedi CLAUDE.md: viola `#7700FE` per l'actual,
   grigio + tratteggio per il budget, arancio mai su sfondo chiaro). Contenuto, in quest'ordine:
   - **In breve**: 3-4 frasi con il giudizio del mese (saldo dopo i risparmi vs budget, uscite vs budget, accantonato).
   - **Numeri del mese**: entrate, uscite, accantonato, saldo; actual vs budget e vs mese prima (e anno prima, se c'è).
   - **Da sistemare**: `actions` e `move` (quanto avanza per coprire lo sforato), con le spese che spiegano gli sforamenti.
   - **Dove sono andati i soldi**: categorie (`accounts`, sezione Uscite) con barra actual vs budget; fisse vs variabili; top spese.
   - **Ritmo**: uscite giorno per giorno e per giorno della settimana; spesa variabile media al giorno.
   - **Anno**: grafico mensile actual vs budget (uscite e saldo), YTD vs budget, chiusura stimata (`outlook`) vs budget dell'anno.
   - **Obiettivi**: saldo a fine mese, avanzamento verso l'obiettivo, stima a fine anno e scarto.
   - **Per il mese prossimo**: 2-3 suggerimenti concreti, legati ai numeri (niente consigli generici).
   - In fondo, se `checks` segnala codici sconosciuti o movimenti futuri, una riga di avviso.
4. Regole sui numeri: usa solo quelli del report, non ricalcolarli a mano; euro in formato italiano (1.234,50 €);
   per le uscite delta positivo = sforato. Niente dati inventati.
5. Pubblica un artifact **nuovo** intitolato `Budget · <Mese> <Anno>` (resta privato). Se per lo stesso mese ne esiste già uno
   (`list_artifacts` con query "Budget ·"), pubblica una nuova versione di quello. Alla fine dai il link e il giudizio in 2 righe.
