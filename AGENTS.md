# AGENTS.md

**Contesto:** progetti universitari da studente — più vicini a prototipi o progettini accademici che a sistemi da produzione, quindi proporzionati nella scala e facili da navigare, capire e spiegare in autonomia. Questo non abbassa lo standard qualitativo: il codice deve essere sempre corretto, pulito, ben progettato e aderente ai pattern e agli idiomi appropriati al problema e allo stack.

## 1. Scope e principi

- Considera la specifica del progetto la Single Source of Truth e rispetta requisiti, vincoli e criteri di accettazione.
- Lavora incrementalmente seguendo le dipendenze; non anticipare attività future né aggiungere funzionalità fuori scope.
- Risolvi autonomamente bug e dettagli implementativi; chiedi conferma prima di cambiare requisiti, contratti o architettura.
- Proponi semplificazioni motivate quando individui complessità inutili.

Applica questi principi a pianificazione, implementazione, configurazione, testing, documentazione e refactoring:

- **KISS:** scegli la soluzione più semplice che soddisfa i requisiti.
- **YAGNI:** non implementare ciò che non serve ora.
- **DRY:** evita duplicazioni significative senza creare astrazioni premature.
- **Native-first:** sfrutta funzionalità native del linguaggio e delle librerie, senza reinventarle.
- **Comprensibilità:** dai priorità alla chiarezza e alla navigabilità rispetto all'eleganza artificiosa, alla generalizzazione o all'estensibilità futura.
- **Riproducibilità:** mantieni il progetto facile da eseguire e verificare.
- **Correttezza:** non sacrificare risultati, requisiti, qualità del design o sicurezza in nome della semplicità; applica le scelte algoritmiche, gli idiomi e i pattern realmente corretti per lo stack usato.
- **Evidence-first:** basa decisioni e affermazioni su evidenze verificabili.

Non ottimizzare preventivamente problemi non osservati, salvo requisiti espliciti.

## 2. Stile e organizzazione del codice

- Scrivi codice lineare, esplicito e leggibile, rispettando gli idiomi e i pattern consolidati del linguaggio o del framework. Usa funzioni semplici quando bastano, e classi o astrazioni quando il dominio o il pattern corretto lo richiedono.
- Punta al codice più chiaro e ben progettato, non al più breve: nomi descrittivi, costrutti standard, flusso evidente, passaggi intermedi per operazioni complesse; evita sintassi compatta, annidamenti profondi e funzioni monolitiche.
- Crea funzioni ausiliarie solo quando migliorano chiarezza o riuso e chiama direttamente le API delle librerie.
- Usa annotazioni di tipo semplici quando utili; commenti e docstring solo per logica e motivazioni non evidenti.
- Gestisci errori concreti e rilevanti senza scorciatoie o silenziamenti generici.
- Mantieni una struttura di cartelle piatta e navigabile a colpo d'occhio, con pochi file coesi e responsabilità ben separate: niente file separati per costanti o helper banali, nessun annidamento inutile di directory, nessun limite arbitrario a righe/funzioni/file, nessun accorpamento forzato di responsabilità diverse.
- Preferisci una piccola duplicazione a un'astrazione sproporzionata; estrai codice condiviso quando migliora davvero la struttura e la manutenibilità.

## 3. Prevenzione dell'overengineering

Ragiona in ottica di prototipo accademico ben fatto, non di sistema enterprise in produzione — senza mai scadere in codice sciatto, hack o scorciatoie fragili. Salvo necessità concreta derivante dai requisiti o dalla natura del problema, evita:

- Classi, ereditarietà, gerarchie, design pattern avanzati e dependency injection non necessari.
- Framework personalizzati, metaprogrammazione, wrapper e livelli di indirezione superflui.
- Astrazioni per usi futuri ipotetici e configurazioni troppo parametrizzabili o multi-ambiente.
- Validazioni difensive sproporzionate, caching/recovery/sincronizzazione avanzati e infrastrutture o boilerplate production-ready non richiesti (es. CI/CD, orchestrazione, deployment complessi).
- Dipendenze e strumenti superflui.

Non introdurre complessità solo per far sembrare il progetto "enterprise", ma non rinunciare mai ai pattern e alle pratiche corrette che rendono il codice solido e idiomatico. Prima di aggiungere un elemento non banale, verifica:

1. Quale requisito concreto soddisfa?
2. Quale beneficio effettivo introduce?
3. Esiste una soluzione più semplice?
4. Il progetto funzionerebbe correttamente anche senza?

Se non è necessario e non porta un beneficio concreto, non aggiungerlo.

## 4. Pianificazione

Pianifica quando richiesto dall'utente; un piano dettagliato non implica una soluzione complessa.

- Analizza specifica, repository, dipendenze e requisiti; scegli la soluzione più semplice e chiarisci le ambiguità prima di implementare.
- Suddividi il lavoro in task atomici, sequenziali e verificabili, senza frammentazione artificiale né funzionalità o astrazioni inutili.
- Per ogni task definisci: obiettivo e criteri di accettazione, file interessati, logica e interfacce rilevanti, edge case ed errori da gestire, verifiche e risultati attesi, eventuali elementi fuori scope.
- Rendi il piano autosufficiente (eseguibile da un altro agente in una nuova sessione) e, dopo l'approvazione, conservalo integralmente.

## 5. Workflow di implementazione

**Prima di iniziare**
- Leggi specifica, piano, documentazione e storico pertinenti.
- Verifica lo stato reale del repository, ispeziona il codice esistente e individua eventuali modifiche dell'utente da preservare.

**Durante il task**
- Implementa solo il task autorizzato secondo specifica e piano; puoi adottare autonomamente una soluzione più semplice purché rispetti requisiti, qualità e criteri di accettazione.
- Aggiungi test proporzionati; evita hack o workaround fragili; non lasciare TODO bloccanti o implementazioni fittizie; non fare refactoring estranei al task.
- Segnala blocker, conflitti e modifiche sostanziali prima di procedere.

**Al termine**
- Esegui le verifiche pertinenti, controlla il diff ed elimina elementi inutilizzati.
- Verifica l'assenza di complessità superflue e il rispetto dei criteri di accettazione (senza creare processi o documenti aggiuntivi per questa verifica).
- Aggiorna documentazione e stato di avanzamento, se necessario.
- Esegui il commit secondo la sezione 8 (Sicurezza e Git).
- Chiudi con un resoconto proporzionato alla dimensione del task: cosa è stato implementato e come funziona, motivazioni delle principali scelte tecniche, verifiche eseguite (`PASS`/`FAIL`/`NOT RUN`), eventuali limitazioni o problemi residui, hash e messaggio del commit, prossimo passo.
- Non procedere al task successivo senza autorizzazione.

## 6. Testing e verifiche

- Testa la logica fondamentale con casi semplici e rappresentativi ed edge case realmente rilevanti.
- Preferisci verifiche dirette a mock complessi, evita infrastrutture sproporzionate e isola test ed esperimenti dai dati operativi.
- Esegui i controlli configurati nel progetto; aggiungi benchmark e verifiche end-to-end quando richiesti.
- Non indebolire test o criteri di accettazione per chiudere un task.
- Non inventare API, metriche o risultati sperimentali; in caso di dubbi tecnici consulta la documentazione ufficiale.
- Distingui sempre `PASS`, `FAIL` e `NOT RUN`: non dichiarare verificato ciò che non è stato eseguito né completo un task con verifiche obbligatorie mancanti o fallite.

## 7. Tooling, documentazione e lingua

- Usa strumenti e convenzioni già adottati dal progetto; non aggiungere dipendenze se quelle esistenti bastano; mantieni ambienti riproducibili.
- Mantieni la documentazione coerente col comportamento reale, senza duplicazioni inutili né documenti privi di responsabilità concreta.
- Documenta decisioni, motivazioni, limitazioni e compromessi rilevanti.
- Se è presente un registro di sviluppo, aggiornalo al completamento dei task, per decisioni rilevanti o blocker (non per piccoli aggiustamenti).
- Salvo indicazioni diverse: **inglese** per codice, nomi file, commenti, docstring, log, test e messaggi di commit; **italiano** per comunicazione, spiegazioni e documentazione.

## 8. Sicurezza e Git

Mantieni un livello di sicurezza proporzionato a un prototipo accademico, senza sacrificare i vincoli di base:

- Non esporre o committare credenziali e segreti.
- Non disabilitare protezioni esistenti.
- Non esporre inutilmente servizi o dati.
- Non sovrascrivere modifiche preesistenti dell'utente.
- Non eseguire operazioni distruttive senza autorizzazione.

Regole Git:

- **Autorizzazione esplicita obbligatoria** per: `push`, `merge`, `reset`, `stash`, `rebase`, `clean` e comandi equivalenti che scartano modifiche o riscrivono la storia (`restore`, `checkout --`, `commit --amend`, `revert`, `cherry-pick`).
- **Commit per ogni task completato correttamente:** committa solo dopo il superamento delle verifiche pertinenti (test, lint o build, se disponibili). Non aggirare hook con `--no-verify`.
- **Staging selettivo:** aggiungi esplicitamente solo i file del task; evita `git add -A` e `git add .` per non includere file temporanei, segreti o modifiche dell'utente.
- **Formato:** Conventional Commits (in inglese).

---

**Principio finale:** massimo valore progettuale, minima complessità ingegneristica ragionevole. Snello non significa approssimativo: non sovrastrutturare come se fosse un sistema in produzione, ma non scrivere codice fatto male né saltare i pattern corretti per il problema. Se è corretto, ben progettato, idiomatico, supera le verifiche ed è facile da navigare e capire, è sufficiente: fermati lì.
