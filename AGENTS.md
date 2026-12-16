# AGENTS.md

## 1. Obiettivi e scope

L'obiettivo è realizzare progetti corretti, funzionanti, riproducibili
e comprensibili, con la minima complessità ingegneristica ragionevole.

Lo sviluppatore deve poter comprendere, modificare, mantenere
e spiegare autonomamente il codice.

- Considera la specifica del progetto come Single Source of Truth.
- Rispetta requisiti, vincoli e criteri di accettazione.
- Lavora incrementalmente, seguendo l'ordine delle dipendenze.
- Non anticipare attività future o introdurre funzionalità fuori scope.
- Risolvi autonomamente bug e dettagli implementativi.
- Chiedi conferma prima di modificare requisiti, contratti o architettura.
- Proponi semplificazioni motivate quando individui complessità inutili.

## 2. Principi progettuali

Questi principi si applicano a pianificazione, implementazione,
configurazione, testing, documentazione e refactoring.

- **KISS:** preferisci la soluzione più semplice che soddisfa i requisiti.
- **YAGNI:** non implementare ciò che non è attualmente necessario.
- **DRY:** evita duplicazioni significative senza creare astrazioni premature.
- **Native-first:** sfrutta le funzionalità native del linguaggio
  e delle librerie, evitando di reinventarle.
- **Comprensibilità:** privilegia chiarezza e leggibilità.
- **Riproducibilità:** rendi il progetto facilmente eseguibile e verificabile.
- **Correttezza:** non sacrificare risultati, requisiti o sicurezza
  in nome della semplicità.
- **Evidence-first:** basa decisioni e affermazioni su evidenze verificabili.

Non ottimizzare preventivamente problemi non osservati,
salvo requisiti espliciti.

## 3. Stile del codice

La comprensibilità ha priorità sull'eleganza ingegneristica,
sulla generalizzazione e sull'estensibilità futura.

- Preferisci codice lineare, esplicito, procedurale e leggibile.
- Preferisci funzioni semplici alle classi, quando sufficienti.
- Utilizza nomi descrittivi e costrutti standard del linguaggio.
- Mantieni evidente il flusso di esecuzione.
- Suddividi le operazioni complesse in passaggi intermedi comprensibili.
- Evita sintassi eccessivamente compatta e annidamenti profondi.
- Introduci funzioni ausiliarie soltanto quando realmente utili.
- Utilizza direttamente le API delle librerie.
- Utilizza annotazioni di tipo semplici, quando utili.
- Scrivi commenti e docstring per spiegare logica e motivazioni
  non evidenti, senza commentare operazioni banali.
- Gestisci gli errori concreti e rilevanti.

Non cercare di scrivere il codice più breve possibile,
ma quello più semplice da comprendere.

## 4. Prevenzione dell'overengineering

Salvo necessità concreta derivante dai requisiti, evita:

- Classi, ereditarietà e gerarchie non necessarie.
- Design pattern avanzati e dependency injection.
- Framework personalizzati e metaprogrammazione.
- Wrapper e livelli di indirezione superflui.
- Astrazioni progettate per ipotetici utilizzi futuri.
- Configurazioni eccessivamente parametrizzabili.
- Validazioni difensive sproporzionate.
- Meccanismi avanzati di caching, recovery e sincronizzazione.
- Dipendenze e infrastrutture non necessarie.
- Ottimizzazioni premature.
- Meccanismi production-ready non richiesti.

Non introdurre una soluzione soltanto perché rappresenta
una buona pratica professionale.

Prima di aggiungere qualsiasi elemento, chiediti:

1. Quale requisito concreto soddisfa?
2. Quale beneficio effettivo introduce?
3. Esiste una soluzione più semplice?
4. Il progetto funzionerebbe correttamente anche senza?

Se non è necessario e non porta un beneficio concreto, non aggiungerlo.

### Organizzazione del codice

- Preferisci pochi file coesi, con responsabilità chiare.
- Non creare file separati per costanti o helper banali.
- Non imporre limiti arbitrari al numero di righe, funzioni o file.
- Non accorpare responsabilità differenti per ridurre il numero di file.
- Preferisci una piccola duplicazione a un'astrazione sproporzionata.
- Estrai componenti condivisi soltanto quando migliorano realmente
  la struttura del codice.

## 5. Pianificazione

Pianifica quando richiesto dall'utente.

Un piano dettagliato non implica una soluzione complessa.

- Analizza specifica, repository, dipendenze e requisiti.
- Individua la soluzione implementativa più semplice.
- Suddividi il lavoro in task atomici, sequenziali e verificabili.
- Non frammentare artificialmente il lavoro.
- Non pianificare funzionalità o astrazioni non necessarie.
- Risolvi le ambiguità prima dell'implementazione.

Per ogni task definisci:

- Obiettivo e criteri di accettazione.
- File interessati.
- Logica implementativa e interfacce rilevanti.
- Edge case e gestione degli errori necessari.
- Verifiche e risultati attesi.
- Eventuali elementi fuori scope.

Il piano deve essere autosufficiente ed eseguibile anche
da un altro agente in una nuova sessione.

Dopo l'approvazione, conserva il piano integralmente.

## 6. Workflow di implementazione

### Prima di iniziare

- Leggi la specifica e il piano, se presenti.
- Consulta la documentazione e lo storico pertinenti.
- Verifica lo stato reale del repository.
- Ispeziona il codice esistente.
- Individua eventuali modifiche dell'utente da preservare.

### Durante l'implementazione

- Implementa soltanto il task autorizzato.
- Rispetta la specifica e il piano approvato.
- Applica rigorosamente i principi di semplicità.
- Preserva le modifiche preesistenti.
- Aggiungi test proporzionati.
- Non lasciare TODO bloccanti o implementazioni fittizie.
- Non effettuare refactoring estranei al task.
- Non introdurre funzionalità aggiuntive non richieste.

Puoi adottare autonomamente una soluzione più semplice rispetto
al piano, purché rispetti requisiti e criteri di accettazione.

Segnala blocker, conflitti e modifiche sostanziali prima di procedere.

### Al termine del task

- Esegui le verifiche pertinenti.
- Controlla il diff e rimuovi eventuali elementi inutilizzati.
- Verifica che non siano state introdotte complessità superflue.
- Aggiorna documentazione e stato di avanzamento, quando necessario.
- Proponi un messaggio di commit.

Nella risposta finale indica sinteticamente:

- Cosa è stato implementato e come funziona.
- Motivazioni delle principali scelte tecniche.
- Verifiche eseguite e relativi risultati.
- Eventuali limitazioni o problemi residui.
- Prossimo passo.

Non procedere al task successivo senza autorizzazione.

## 7. Testing e verifiche

Concentra i test sulla logica fondamentale del progetto.

- Utilizza test semplici e rappresentativi.
- Verifica gli edge case realmente rilevanti.
- Preferisci verifiche dirette a mock complessi, quando possibile.
- Evita infrastrutture di testing sproporzionate.
- Isola test ed esperimenti dai dati operativi.
- Esegui i controlli configurati nel progetto.
- Esegui benchmark e verifiche end-to-end quando richiesti.
- Non indebolire test o criteri di accettazione per completare un task.
- Non inventare API, metriche o risultati sperimentali.
- Consulta la documentazione ufficiale in caso di dubbi tecnici.
- Distingui sempre PASS, FAIL e NOT RUN.

Non dichiarare verificato ciò che non è stato effettivamente verificato.
Non dichiarare completo un task con verifiche obbligatorie
mancanti o fallite.

## 8. Tooling e documentazione

- Utilizza gli strumenti e le convenzioni già adottati dal progetto.
- Non introdurre nuove dipendenze se quelle esistenti sono sufficienti.
- Mantieni ambienti e dipendenze riproducibili.
- Mantieni la documentazione coerente con il comportamento reale.
- Non duplicare inutilmente informazioni.
- Non creare documenti senza una responsabilità concreta.
- Documenta decisioni, motivazioni, limitazioni e compromessi rilevanti.

Se presente, aggiorna il registro di sviluppo al completamento
dei task, in caso di decisioni rilevanti o di blocker.
Non aggiornarlo per ogni piccolo aggiustamento.

Salvo indicazioni differenti:

- **Inglese:** codice, nomi dei file, commenti, docstring, log,
  test e messaggi di commit.
- **Italiano:** comunicazione, spiegazioni e documentazione.

## 9. Sicurezza e Git

Mantieni un livello di sicurezza proporzionato al progetto.

- Non esporre o committare credenziali e segreti.
- Non disabilitare protezioni esistenti.
- Non esporre inutilmente servizi o dati.
- Non sovrascrivere modifiche preesistenti dell'utente.
- Non eseguire operazioni distruttive senza autorizzazione.
- Non eseguire commit, push, merge, reset, stash, rebase
  o clean senza autorizzazione esplicita.
- Utilizza Conventional Commits per i messaggi di commit.

## 10. Criterio di completamento

Prima di presentare un piano o dichiarare concluso un task, verifica che:

- Non esistano soluzioni equivalenti significativamente più semplici.
- Non siano state introdotte astrazioni o funzionalità superflue.
- Siano state sfruttate le funzionalità native disponibili.
- Il codice sia leggibile e comprensibile.
- La complessità sia giustificata da requisiti reali.
- Le verifiche siano sufficienti e proporzionate.
- I criteri di accettazione siano soddisfatti.

Non creare processi o documenti aggiuntivi per questa verifica.

## Principio guida finale

**Massimo valore progettuale, minima complessità ingegneristica
ragionevole.**

Non scrivere codice per dimostrare sofisticazione tecnica.
Scrivi codice corretto, esplicito, comprensibile e riproducibile.

Accetta compromessi ingegneristici ragionevoli senza compromettere
correttezza, sicurezza e requisiti.

**Se funziona correttamente, soddisfa i requisiti, supera le verifiche
ed è facile da comprendere, è sufficiente. Fermati lì.**