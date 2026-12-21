# Distributed K-mer Counting with Apache Spark

> **Nota di riferimento:** questo documento è la specifica funzionale e scientifica del progetto. Per contratti tecnici, schemi Parquet esatti, percorsi dei file e suddivisione delle fasi parallele fa fede [MASTER_PLAN.md](MASTER_PLAN.md).

## 1. Obiettivo del progetto

Il progetto consiste nella realizzazione di un sistema Big Data per l'acquisizione, la gestione, l'elaborazione distribuita e l'analisi di grandi dataset genomici.

L'obiettivo principale è studiare e confrontare differenti strategie di conteggio dei k-mer, passando da un'elaborazione centralizzata a implementazioni distribuite generiche e, successivamente, a un algoritmo distribuito specializzato presentato nella letteratura scientifica.

Particolare attenzione sarà dedicata a:

- Elaborazione distribuita.
- Partizionamento dei dati.
- Parallelismo.
- Comunicazione tra nodi e shuffle.
- Bilanciamento del carico.
- Gestione della memoria.
- Scalabilità.
- Prestazioni computazionali.

Il progetto comprenderà inoltre una pipeline di ingestion, controllo qualità e integrazione dei dati, un sistema automatizzato di benchmarking e due dashboard interattive.

## 2. Contesto scientifico

Il conteggio dei k-mer consiste nel determinare il numero di occorrenze di tutte le sottosequenze di lunghezza k presenti in una collezione di sequenze di DNA.

Ad esempio, considerando la sequenza `ATGATGCA` e k = 3, si ottengono i seguenti k-mer:

- ATG
- TGA
- GAT
- ATG
- TGC
- GCA

Il risultato del conteggio è:

| K-mer | Count |
|---|---:|
| ATG | 2 |
| TGA | 1 |
| GAT | 1 |
| TGC | 1 |
| GCA | 1 |

Il conteggio dei k-mer è un'operazione fondamentale in bioinformatica, utilizzata in:

- Assemblaggio genomico.
- Metagenomica.
- Confronto tra genomi.
- Identificazione degli errori di sequenziamento.
- Caratterizzazione delle sequenze biologiche.
- Analisi della diversità genomica.

Dal punto di vista computazionale, il problema è simile al Word Count, ma presenta una maggiore espansione dei dati intermedi.

Una singola sequenza di lunghezza n genera n − k + 1 occorrenze di k-mer. Su grandi dataset genomici, il numero di occorrenze può raggiungere decine o centinaia di miliardi.

Questo rende il problema particolarmente interessante come caso di studio per l'elaborazione Big Data.

## 3. Architettura generale

La pipeline sarà organizzata nelle seguenti componenti:

1. Data Sources.
2. Data Ingestion.
3. Cloud Storage.
4. Data Quality.
5. Data Integration.
6. Distributed Processing.
7. Benchmarking.
8. Data Analytics.
9. Dashboard.

Il flusso generale prevede l'acquisizione delle sequenze genomiche e dei relativi metadati, la loro memorizzazione in cloud, il preprocessing, l'elaborazione mediante differenti motori di conteggio e la successiva analisi dei risultati.

## 4. Sorgenti dati

### 4.1 Sequenze genomiche

Come sorgente principale verranno utilizzati dataset metagenomici reali del progetto Tara Oceans, disponibili attraverso l'European Nucleotide Archive (ENA).

Tara Oceans è un progetto scientifico dedicato allo studio della biodiversità e delle comunità microbiche degli oceani.

Riferimenti:

- Tara Oceans – progetto generale: https://www.ebi.ac.uk/ena/browser/view/PRJEB402
- Dataset di batteri e archei: https://www.ebi.ac.uk/ena/browser/view/PRJEB1787
- Global Ocean Microbiome: https://ocean-microbiome.embl.de/

Verranno selezionati campioni di DNA ottenuti mediante shotgun metagenomic sequencing.

Le sequenze saranno acquisite principalmente in formato FASTQ.gz.

### 4.2 Metadati ambientali

I dati genomici saranno integrati con i metadati dei rispettivi campioni.

Gli attributi di interesse comprendono, quando disponibili:

- Identificativo del campione.
- Identificativo del sequencing run.
- Posizione geografica.
- Regione oceanica.
- Latitudine e longitudine.
- Profondità.
- Temperatura dell'acqua.
- Data di campionamento.
- Informazioni sul sequenziamento.

L'integrazione consentirà di esplorare i risultati del conteggio in relazione alle caratteristiche ambientali dei campioni.

### 4.3 Dimensione dei dataset

Non verrà acquisito necessariamente l'intero dataset Tara Oceans.

Saranno costruiti sottoinsiemi di dimensione crescente, utilizzando sequenze genomiche reali.

| Dataset | Dimensione indicativa |
|---|---:|
| Development | 100 MB |
| Small | 1 GB |
| Medium | 5 GB |
| Large | 10 GB |
| Extra Large | 25 GB |
| Stress Test | 50–200 GB |

Le dimensioni effettive verranno determinate sulla base delle risorse disponibili e dei risultati dei benchmark preliminari.

Verrà mantenuta una distinzione tra dimensione dei file compressi, dimensione dei dati non compressi e numero effettivo di basi nucleotidiche elaborate.

Non sarà necessario eseguire tutte le implementazioni sui dataset più grandi.

## 5. Data Ingestion

Verrà sviluppata una pipeline automatizzata per l'acquisizione dei dati attraverso le API e i servizi di download di ENA.

La pipeline si occuperà di:

- Recuperare l'elenco dei campioni disponibili.
- Recuperare gli URL dei file FASTQ.
- Recuperare dimensioni, checksum e metadati.
- Selezionare i dataset da elaborare.
- Trasferire i file nello storage cloud.
- Verificare l'integrità dei dati acquisiti.
- Registrare i dataset disponibili.

I dati saranno trasferiti verso Azure senza dover essere scaricati preventivamente sulla macchina personale.

L'acquisizione sarà incrementale, permettendo di aggiungere nuovi campioni quando necessario ed evitando download duplicati.

Riferimento:

https://ena-docs.readthedocs.io/

## 6. Cloud Storage

I dati saranno memorizzati attraverso Azure Blob Storage oppure Azure Data Lake Storage Gen2 se disponibili nel Resource Group, oppure tramite uno storage condiviso NFS sulla rete privata Azure (`10.0.1.0/24`) nel caso siano disponibili solo le macchine virtuali.

Lo storage sarà condiviso tra i nodi del cluster, evitando la necessità di replicare manualmente i dataset su ogni macchina virtuale.

L'organizzazione logica dei dati sarà suddivisa in tre livelli.

### Raw Data

Contiene i dati originali acquisiti dalle sorgenti:

- File FASTQ.gz.
- Metadati originali.
- Manifest dei download.
- Checksum.

### Processed Data

Contiene i dati validati e preprocessati:

- Sequenze genomiche.
- Metadati riconciliati.
- Report di qualità.
- Definizioni dei dataset sperimentali.

### Results

Contiene i risultati delle elaborazioni:

- Conteggi dei k-mer.
- Statistiche genomiche.
- Risultati dei benchmark.
- Metriche Spark.
- Event log.

I dati strutturati verranno memorizzati principalmente in formato Apache Parquet.

## 7. Data Quality

Prima dell'elaborazione verrà effettuata una fase di controllo qualità delle sequenze.

I controlli comprenderanno:

- Verifica dell'integrità dei file.
- Validazione della struttura FASTQ.
- Verifica della corrispondenza tra sequenze e stringhe di qualità.
- Controllo dell'alfabeto nucleotidico.
- Identificazione delle basi ambigue.
- Analisi della lunghezza delle reads.
- Analisi dei Phred quality score.
- Identificazione dei record non validi.

I k-mer contenenti basi ambigue verranno esclusi dal conteggio. Le basi ambigue non saranno semplicemente rimosse dalla sequenza, per evitare di generare sottosequenze artificiali.

Non verranno eliminate indiscriminatamente le reads duplicate, poiché la loro frequenza può contenere informazioni biologicamente rilevanti.

Eventuali filtri sulla qualità del sequenziamento verranno definiti esplicitamente e applicati in maniera uniforme.

Le statistiche prodotte durante il controllo qualità saranno conservate e utilizzate nella dashboard genomica.

## 8. Data Integration

L'integrazione riguarderà principalmente l'associazione delle sequenze genomiche e dei risultati del conteggio con i metadati ambientali dei campioni.

Verrà definito uno schema comune per rappresentare le informazioni provenienti dalle diverse sorgenti.

Le principali operazioni saranno:

- Riconciliazione degli identificativi.
- Associazione tra sample accession e run accession.
- Uniformazione dei nomi degli attributi.
- Normalizzazione dei tipi e delle unità di misura.
- Gestione dei valori mancanti.
- Verifica delle corrispondenze tra le sorgenti.

I metadati ambientali non verranno replicati per ogni sequenza, ma mantenuti in una tabella separata e associati attraverso gli identificativi dei campioni.

L'obiettivo non è costruire un data warehouse tradizionale, ma organizzare i dati in maniera coerente e utilizzabile nelle successive elaborazioni.

## 9. Modello dei dati

### Samples

Contiene le informazioni relative ai campioni genomici.

| Attributo | Descrizione |
|---|---|
| sample_id | Identificativo del campione |
| ocean | Regione oceanica |
| latitude | Latitudine |
| longitude | Longitudine |
| depth | Profondità |
| temperature | Temperatura |
| collection_date | Data di campionamento |

### Sequencing Runs

Contiene le informazioni relative ai sequencing run.

| Attributo | Descrizione |
|---|---|
| run_id | Identificativo del run |
| sample_id | Campione associato |
| source_url | Sorgente dei dati |
| file_size | Dimensione del file |
| checksum | Checksum del file |

### Sequences

Contiene le sequenze genomiche preprocessate.

| Attributo | Descrizione |
|---|---|
| read_id | Identificativo della read |
| run_id | Identificativo del run |
| sample_id | Campione associato |
| sequence | Sequenza nucleotidica |

### K-mer Counts

Contiene i risultati del conteggio.

| Attributo | Descrizione |
|---|---|
| dataset_id | Dataset elaborato |
| k | Lunghezza del k-mer |
| kmer | Identificativo del k-mer |
| count | Numero di occorrenze |

Per le analisi genomiche verranno prodotti anche conteggi e statistiche per singolo campione.

I conteggi globali utilizzati nei benchmark e quelli per campione utilizzati nelle analisi genomiche saranno distinti, poiché rappresentano workload differenti.

### Benchmark Results

Contiene i risultati degli esperimenti.

| Attributo | Descrizione |
|---|---|
| experiment_id | Identificativo dell'esperimento |
| engine | Implementazione utilizzata |
| dataset_id | Dataset elaborato |
| dataset_size | Dimensione del dataset |
| k | Lunghezza dei k-mer |
| workers | Numero di worker |
| cores | Risorse computazionali |
| partitions | Numero di partizioni |
| execution_time | Tempo di esecuzione |
| shuffle_read | Byte letti durante lo shuffle |
| shuffle_write | Byte scritti durante lo shuffle |
| disk_spill | Spill su disco |
| status | Esito dell'esperimento |

## 10. Infrastruttura distribuita

L'elaborazione verrà effettuata attraverso un cluster Apache Spark configurato sulle cinque macchine virtuali Azure assegnate nel Resource Group `MAURINOHDPLA-RG` (Ubuntu 22.04 LTS, VNet `10.0.0.0/16`, subnet `10.0.1.0/24`).

Si utilizzerà Spark Standalone, evitando l'introduzione di Kubernetes o YARN.

### Configurazione assegnata

| Macchina | Risorse | IP privato | Ruolo |
|---|---|---|---|
| `my-Bonoli-vm-worker-1` | 16 vCPU, 64 GB RAM | `10.0.1.7` | Spark Master, Driver, History Server, Benchmark Runner, Dashboard, DuckDB Scale-Up, eventuale server NFS |
| `my-Bonoli-vm-VM-1` | 4 vCPU, 16 GB RAM | `10.0.1.6` | Spark Worker 1 *(+ DuckDB single-worker a cluster fermo)* |
| `my-Bonoli-vm-VM-2` | 4 vCPU, 16 GB RAM | `10.0.1.4` | Spark Worker 2 |
| `my-Bonoli-vm-VM-3` | 4 vCPU, 16 GB RAM | `10.0.1.8` | Spark Worker 3 |
| `my-Bonoli-vm-VM-4` | 4 vCPU, 16 GB RAM | `10.0.1.5` | Spark Worker 4 |

I 4 worker omogenei totalizzano 16 vCPU e 64 GB di RAM, garantendo parità hardware esatta rispetto al nodo Large `my-Bonoli-vm-worker-1` (confronto Scale-Up vs Scale-Out).

DuckDB verrà eseguito sia su una macchina equivalente a un singolo worker Spark (`VM-1`, 4 vCPU / 16 GB) sia sul nodo Large (`worker-1`, 16 vCPU / 64 GB).

Il cluster potrà essere utilizzato con differenti numeri di worker, permettendo di studiare la scalabilità dell'elaborazione.

Tutte le macchine accederanno allo storage condiviso attraverso la rete.

La configurazione effettiva dipenderà da:

- Numero di vCPU disponibili.
- Memoria RAM.
- Spazio su disco.
- Prestazioni della rete.
- Disponibilità dello storage cloud.
- Budget computazionale.

## 11. Implementazioni del K-mer Counting

Il progetto prevede quattro implementazioni principali.

Tutte dovranno produrre risultati equivalenti utilizzando gli stessi dataset, gli stessi valori di k e le stesse convenzioni di conteggio.

### 11.1 DuckDB

Implementazione centralizzata basata su SQL.

Le sequenze verranno lette dai file Parquet e i k-mer saranno estratti attraverso operazioni SQL.

Il conteggio sarà effettuato mediante raggruppamento e aggregazione.

Pipeline:

- Lettura delle sequenze.
- Generazione delle sottosequenze.
- Canonicalizzazione.
- GROUP BY.
- COUNT.
- Memorizzazione dei risultati.

DuckDB rappresenterà la baseline centralizzata, sfruttando eventualmente il parallelismo interno alla singola macchina.

L'obiettivo è valutare quando il passaggio a un sistema distribuito diventa vantaggioso.

### 11.2 Spark SQL

Implementazione distribuita attraverso Spark SQL e le API DataFrame.

L'approccio sarà concettualmente analogo a quello utilizzato con DuckDB, ma sfrutterà il motore distribuito di Spark.

Pipeline:

- Lettura distribuita dei dati Parquet.
- Estrazione dei k-mer mediante operazioni SQL/DataFrame.
- Canonicalizzazione.
- Aggregazione distribuita.
- Memorizzazione dei risultati.

Si cercherà di utilizzare le funzioni native di Spark SQL, evitando UDF Python quando possibile.

Questa implementazione permetterà di studiare:

- Elaborazione dichiarativa distribuita.
- Ottimizzatore Catalyst.
- Piani di esecuzione.
- Aggregazioni distribuite.
- Shuffle.
- Differenze rispetto a un motore centralizzato.

### 11.3 Spark RDD

Implementazione distribuita attraverso le API RDD di PySpark.

Il conteggio sarà effettuato secondo il paradigma MapReduce.

Pipeline:

1. Lettura delle sequenze.
2. Estrazione dei k-mer mediante flatMap.
3. Generazione di coppie chiave-valore.
4. Aggregazione locale e distribuita mediante reduceByKey.
5. Memorizzazione dei risultati.

Il codice seguirà concettualmente questo schema:

```python
counts = (
    sequences
    .flatMap(extract_kmers)
    .map(lambda kmer: (kmer, 1))
    .reduceByKey(lambda a, b: a + b)
)
```

L'obiettivo è confrontare l'approccio dichiarativo di Spark SQL con un approccio che offre maggiore controllo sulle trasformazioni, sul partizionamento e sull'aggregazione.

### 11.4 FastKmer-Py

Riproduzione semplificata in PySpark dell'algoritmo FastKmer, presentato nella letteratura scientifica nel 2019.

FastKmer affronta il problema dell'elevato volume dei dati intermedi attraverso tecniche specifiche per le sequenze genomiche.

L'obiettivo non è riprodurre integralmente ogni dettaglio dell'implementazione originale in Scala, ma implementarne le principali tecniche algoritmiche e distribuite.

## 12. FastKmer-Py: descrizione dell'algoritmo

### 12.1 Codifica binaria

Le basi nucleotidiche saranno rappresentate mediante due bit:

| Base | Codifica |
|---|---|
| A | 00 |
| C | 01 |
| G | 10 |
| T | 11 |

Questa rappresentazione permette di ridurre lo spazio necessario per memorizzare le sequenze.

Per semplificare l'implementazione, verranno inizialmente supportati valori di k fino a 31, permettendo di rappresentare un singolo k-mer mediante un intero a 64 bit.

I super-k-mer, potenzialmente più lunghi, utilizzeranno una rappresentazione binaria composta da più byte o parole.

### 12.2 Canonicalizzazione

Un k-mer e il suo reverse complement verranno rappresentati attraverso una forma canonica comune.

Questo permette di considerare equivalenti sequenze provenienti dai due filamenti del DNA.

La stessa convenzione sarà utilizzata in tutte le implementazioni.

### 12.3 Minimizer e signature

Per ciascun k-mer viene individuata una sottosequenza di riferimento di lunghezza m, con m inferiore a k.

FastKmer utilizza le signature, una variante dei minimizer progettata per limitare la formazione di gruppi eccessivamente sbilanciati.

La riproduzione seguirà il criterio di selezione delle signature descritto nel paper, garantendo che tutte le occorrenze dello stesso k-mer canonico siano associate alla medesima unità di conteggio.

### 12.4 Super-k-mer

K-mer consecutivi che condividono la stessa signature vengono raggruppati in una rappresentazione compatta denominata super-k-mer.

Ad esempio:

- ACGTA
- CGTAC
- GTACC

Possono essere rappresentati attraverso la sequenza:

`ACGTACC`

A condizione che condividano la stessa signature.

Questo permette di evitare la trasmissione separata delle basi sovrapposte tra k-mer consecutivi.

### 12.5 Sampling

Prima dell'elaborazione completa verrà analizzato un campione delle sequenze.

Il sampling sarà utilizzato per stimare il numero di occorrenze di k-mer associate alle differenti unità di lavoro.

Le stime verranno utilizzate per costruire una strategia di distribuzione del carico.

### 12.6 Binning e partizionamento

I super-k-mer verranno raggruppati in base alla loro signature.

Si utilizzerà principalmente il binning direttamente basato sulle signature, corrispondente alla configurazione finale adottata nel paper originale.

Le unità di lavoro saranno assegnate alle partizioni Spark mediante l'algoritmo Longest Processing Time (LPT):

1. Ordinamento delle unità di lavoro per peso stimato decrescente.
2. Assegnazione di ciascuna unità alla partizione attualmente meno carica.
3. Costruzione della mappatura tra signature e partizioni.
4. Distribuzione della mappatura agli executor.

Le signature non osservate durante il sampling saranno comunque assegnate a una partizione mediante una politica deterministica.

### 12.7 Shuffle

I super-k-mer verranno redistribuiti utilizzando il partizionamento personalizzato.

L'obiettivo è:

- Ridurre la ridondanza dei dati trasferiti.
- Garantire che le occorrenze dello stesso k-mer siano elaborate nella stessa unità di conteggio.
- Distribuire il carico tra le partizioni.
- Limitare lo sbilanciamento tra task.

La comunicazione tra nodi sarà gestita direttamente da Spark.

### 12.8 Conteggio locale

Dopo lo shuffle, ciascun task elaborerà le unità di lavoro assegnate.

I k-mer verranno ricostruiti a partire dai super-k-mer e conteggiati mediante strutture dati locali.

Le unità di lavoro saranno elaborate separatamente, evitando quando possibile di mantenere contemporaneamente in memoria tutti i conteggi della partizione.

I risultati verranno salvati nello storage condiviso senza raccogliere l'intero output sul driver.

### 12.9 Implementazione computazionale

FastKmer-Py sarà organizzato separando:

- Gestione dell'elaborazione distribuita.
- Operazioni computazionali locali.

Spark gestirà partizionamento, scheduling, parallelismo e shuffle.

Python gestirà la logica dell'algoritmo.

Le operazioni locali computazionalmente intensive potranno essere compilate mediante Numba:

- Codifica binaria.
- Canonicalizzazione.
- Estrazione dei k-mer.
- Calcolo delle signature.
- Generazione dei super-k-mer.
- Conteggio locale, dove conveniente.

Le funzioni saranno progettate fin dall'inizio utilizzando strutture dati compatibili con Numba, mantenendo quando possibile una modalità Python di riferimento per i test.

Numba rappresenta una scelta implementativa e non un'estensione algoritmica del progetto.

## 13. Verifica della correttezza

Prima della valutazione delle prestazioni sarà verificata la correttezza delle implementazioni.

Verranno utilizzati:

- Dataset sintetici di piccole dimensioni.
- Sequenze con conteggi noti.
- Sequenze contenenti basi ambigue.
- Sequenze più corte di k.
- Sequenze ripetute.
- Reverse complement.
- Piccoli dataset genomici reali.

I risultati di tutte le implementazioni dovranno coincidere.

Saranno inoltre verificati:

- Numero totale di occorrenze.
- Numero di k-mer distinti.
- Conservazione dei conteggi dopo la generazione dei super-k-mer.
- Coerenza del partizionamento.
- Assenza di conteggi duplicati o mancanti.

La correttezza sarà verificata mediante test automatici.

## 14. Benchmark Framework

Verrà sviluppato un sistema automatizzato per eseguire gli esperimenti e raccogliere i risultati.

Il framework consentirà di configurare:

- Implementazione utilizzata.
- Dataset.
- Valore di k.
- Valore di m per FastKmer.
- Numero di worker.
- Numero di core.
- Memoria disponibile.
- Numero di partizioni.
- Numero di ripetizioni.

Ogni esperimento sarà identificato univocamente e associato alla propria configurazione.

I risultati verranno salvati in formato strutturato per consentire la successiva interrogazione e visualizzazione.

## 15. Valutazione sperimentale

### 15.1 Confronto tra implementazioni

Verranno confrontate:

- DuckDB.
- Spark SQL.
- Spark RDD.
- FastKmer-Py.

L'obiettivo è determinare le differenze in termini di prestazioni, utilizzo delle risorse e capacità di elaborare dataset di dimensioni crescenti.

### 15.2 Dataset Scaling

Verrà studiato il comportamento delle implementazioni aumentando progressivamente la quantità di dati.

Il confronto sistematico partirà da dataset relativamente piccoli, indicativamente tra 1 e 10 GB, per poi raggiungere dimensioni maggiori compatibilmente con le risorse disponibili.

### 15.3 Strong Scaling

La dimensione del dataset rimarrà costante, aumentando il numero di worker omogenei.

Configurazioni indicative:

- 1 worker (4 vCPU, 16 GB RAM).
- 2 worker (8 vCPU, 32 GB RAM).
- 3 worker (12 vCPU, 48 GB RAM).
- 4 worker (16 vCPU, 64 GB RAM).

L'obiettivo è valutare quanto l'aumento delle risorse computazionali riduca il tempo di esecuzione, affiancando anche il confronto Scale-Up (`worker-1`, 16 vCPU / 64 GB) vs Scale-Out (4 worker, 16 vCPU / 64 GB totali).

### 15.4 Weak Scaling

La dimensione dei dataset aumenterà proporzionalmente al numero di worker.

L'obiettivo è valutare la capacità del sistema di mantenere prestazioni comparabili all'aumentare del carico e delle risorse.

### 15.5 Analisi del partizionamento

Verrà studiato l'impatto del numero e della dimensione delle partizioni sulle prestazioni.

Per FastKmer sarà possibile confrontare il partizionamento standard con quello basato su LPT, isolando uno dei contributi principali del paper.

### 15.6 Analisi dello shuffle

Verrà confrontata la quantità di dati intermedi generata e trasferita dalle diverse implementazioni Spark.

Particolare attenzione sarà dedicata all'effetto della rappresentazione mediante super-k-mer.

### 15.7 Analisi dei limiti

Verrà individuata la dimensione massima dei dataset elaborabili dalle differenti implementazioni entro i limiti di memoria, disco e tempo disponibili.

Non sarà necessario che tutte le implementazioni completino gli esperimenti sui dataset più grandi.

Eventuali fallimenti per memoria insufficiente, spazio su disco o superamento del timeout verranno registrati come risultati sperimentali.

## 16. Metriche di valutazione

### Prestazioni

- Tempo complessivo di esecuzione.
- Throughput in byte al secondo.
- Throughput in basi nucleotidiche al secondo.
- Numero di occorrenze di k-mer elaborate al secondo.

### Scalabilità

- Strong scaling.
- Weak scaling.
- Speedup.
- Efficienza del parallelismo.

Lo speedup sarà calcolato come:

`Speedup(p) = T(1) / T(p)`

L'efficienza del parallelismo, assumendo risorse proporzionali al numero di worker, sarà calcolata come:

`Efficiency(p) = Speedup(p) / p`

Il confronto rispetto a DuckDB sarà riportato separatamente dallo speedup ottenuto aumentando il numero di worker della stessa implementazione.

### Sistema distribuito

- Shuffle read.
- Shuffle write.
- Shuffle remote read.
- Durata degli stage.
- Durata dei task.
- Distribuzione del carico.
- Numero di task falliti.
- Spill su memoria e disco.
- Metriche degli executor.

### Risorse

Quando misurabili:

- Utilizzo della CPU.
- Utilizzo della RAM.
- Utilizzo del disco.
- Traffico di rete.

## 17. Raccolta delle metriche

Le metriche verranno raccolte mediante:

- Timer Python.
- Spark Event Logs.
- Spark History Server.
- Spark REST API.
- Eventuali metriche di sistema delle VM.

Spark History Server consentirà di analizzare le applicazioni anche dopo il completamento dell'esecuzione.

Le metriche di sistema verranno utilizzate quando le informazioni esposte direttamente da Spark non sono sufficienti, ad esempio per misurare la memoria dei processi Python.

## 18. Metodologia sperimentale

Per garantire confronti significativi:

- Tutte le implementazioni utilizzeranno gli stessi dati preprocessati.
- Verranno utilizzate convenzioni di conteggio identiche.
- Verranno mantenute comparabili le configurazioni hardware.
- I parametri degli esperimenti saranno registrati.
- Gli esperimenti principali verranno ripetuti più volte.
- Verranno riportate mediana e variabilità dei tempi.
- Verrà distinto il tempo di preprocessing dal tempo di conteggio.
- Il costo del sampling sarà incluso nel tempo complessivo di FastKmer.
- Verrà considerato separatamente l'eventuale costo iniziale della compilazione JIT di Numba.
- Verrà mantenuta coerente la politica di caching.
- Verranno utilizzati criteri equivalenti per la materializzazione dei risultati.
- Verranno registrati eventuali timeout e fallimenti.

Gli esperimenti saranno eseguiti progressivamente, evitando di utilizzare immediatamente dataset eccessivamente grandi.

I dataset da 50–200 GB saranno utilizzati principalmente come stress test, se compatibili con l'infrastruttura disponibile.

## 19. Dashboard

Verranno realizzate due dashboard interattive, eventualmente integrate all'interno di un'unica applicazione.

Le dashboard interrogheranno i risultati già prodotti dalla pipeline, evitando di eseguire nuovamente il conteggio dei k-mer durante la navigazione.

### 19.1 Performance Analytics

La prima dashboard sarà dedicata alla valutazione sperimentale delle implementazioni.

Funzionalità:

- Confronto dei tempi di esecuzione.
- Confronto del throughput.
- Analisi dello speedup.
- Grafici di strong e weak scaling.
- Analisi dell'efficienza del parallelismo.
- Analisi dello shuffle.
- Analisi del bilanciamento del carico.
- Visualizzazione della durata dei task e degli stage.
- Analisi dell'utilizzo delle risorse.
- Visualizzazione degli esperimenti falliti.
- Consultazione dello storico degli esperimenti.

Filtri:

- Implementazione.
- Dataset.
- Numero di worker.
- Valore di k.
- Numero di partizioni.
- Configurazione del cluster.

La dashboard permetterà di individuare i principali colli di bottiglia delle diverse implementazioni.

### 19.2 Genomic Analytics

La seconda dashboard sarà dedicata all'esplorazione dei risultati del conteggio.

Funzionalità:

- Numero totale di k-mer.
- Numero di k-mer distinti.
- K-mer più frequenti.
- Ricerca di specifici k-mer.
- Distribuzione delle frequenze.
- K-mer spectrum.
- Percentuale di k-mer osservati una sola volta.
- Statistiche sulla qualità delle sequenze.
- Distribuzione della lunghezza delle reads.
- Confronto tra differenti campioni genomici.

Grazie all'integrazione dei metadati ambientali, sarà inoltre possibile esplorare i risultati rispetto a:

- Regione oceanica.
- Posizione geografica.
- Profondità.
- Temperatura dell'acqua.

Nei confronti tra campioni si utilizzeranno anche frequenze relative, tenendo conto delle differenti quantità di dati sequenziati.

Queste analisi avranno carattere descrittivo ed esplorativo e non saranno finalizzate all'identificazione automatica delle specie o alla formulazione di conclusioni biologiche causali.

## 20. Stack tecnologico

| Tecnologia | Utilizzo |
|---|---|
| Python | Linguaggio principale |
| Apache Spark | Elaborazione distribuita |
| PySpark | Implementazione delle pipeline |
| Spark SQL | Elaborazione dichiarativa distribuita |
| Spark RDD | Elaborazione mediante MapReduce |
| DuckDB | Baseline centralizzata e query analitiche |
| NumPy | Rappresentazione numerica dei dati |
| Numba | Accelerazione computazionale locale |
| Apache Parquet | Memorizzazione dei dati strutturati |
| Microsoft Azure VM | Infrastruttura computazionale |
| Azure Blob Storage / ADLS | Storage condiviso |
| Spark History Server | Monitoraggio delle applicazioni |
| Streamlit | Dashboard interattive |
| Plotly | Visualizzazione dei risultati |
| Pytest | Test automatici |
| YAML | Configurazione degli esperimenti |

## 21. Struttura del repository

```text
distributed-kmer-counting/
│
├── ingestion/
│   ├── ena.py
│   ├── metadata.py
│   └── storage.py
│
├── preprocessing/
│   ├── fastq.py
│   ├── quality.py
│   ├── integration.py
│   └── conversion.py
│
├── src/
│   ├── common/
│   ├── duckdb_engine/
│   ├── spark_sql/
│   ├── spark_rdd/
│   └── fastkmer/
│       ├── encoding.py
│       ├── canonical.py
│       ├── signatures.py
│       ├── superkmers.py
│       ├── sampling.py
│       ├── partitioning.py
│       ├── counting.py
│       └── pipeline.py
│
├── benchmarks/
│   ├── runner.py
│   ├── metrics.py
│   └── experiments.yaml
│
├── analytics/
│   ├── genomic_statistics.py
│   └── sample_comparison.py
│
├── dashboard/
│   ├── app.py
│   └── pages/
│       ├── performance.py
│       └── genomic.py
│
├── infrastructure/
├── configs/
├── tests/
├── notebooks/
├── docs/
├── results/
├── main.py
├── pyproject.toml
└── README.md
```

## 22. Organizzazione dello storage

```text
storage/
│
├── raw/
│   ├── sequences/
│   ├── metadata/
│   └── manifests/
│
├── processed/
│   ├── sequences/
│   ├── samples/
│   ├── runs/
│   ├── datasets/
│   └── quality_reports/
│
└── results/
    ├── kmer_counts/
    ├── sample_counts/
    ├── genomic_statistics/
    ├── benchmarks/
    └── spark_event_logs/
```

I dataset sperimentali saranno definiti attraverso manifest o riferimenti ai file esistenti, evitando di duplicare inutilmente grandi quantità di dati.

Non sarà necessario conservare tutte le tabelle complete dei conteggi prodotte durante le ripetizioni dei benchmark. Gli output temporanei potranno essere eliminati dopo la verifica della correttezza e la raccolta delle metriche.

## 23. Fasi di sviluppo

### Fase 0 — Setup

- Configurazione del repository.
- Definizione delle dipendenze.
- Configurazione dell'ambiente locale.
- Configurazione delle VM Azure.
- Configurazione di Spark e dello storage.

### Fase 1 — Data Ingestion

- Studio delle API ENA.
- Selezione dei campioni.
- Download automatizzato.
- Acquisizione dei metadati.
- Memorizzazione in cloud.

### Fase 2 — Data Quality e Integration

- Parsing dei file FASTQ.
- Controllo qualità.
- Riconciliazione dei metadati.
- Conversione in Parquet.
- Preparazione dei dataset sperimentali.

### Fase 3 — Baseline

- Implementazione DuckDB.
- Implementazione Spark SQL.
- Implementazione Spark RDD.
- Test di equivalenza dei risultati.

### Fase 4 — FastKmer-Py

- Codifica binaria.
- Canonicalizzazione.
- Signature.
- Super-k-mer.
- Binning.
- Sampling.
- Partizionamento LPT.
- Conteggio distribuito.
- Eventuale compilazione delle operazioni locali con Numba.
- Test di correttezza.

### Fase 5 — Benchmark Framework

- Configurazione automatizzata degli esperimenti.
- Raccolta delle metriche.
- Integrazione con Spark History Server.
- Persistenza dei risultati.

### Fase 6 — Valutazione sperimentale

- Confronto delle implementazioni.
- Dataset scaling.
- Strong scaling.
- Weak scaling.
- Analisi dello shuffle.
- Analisi del partizionamento.
- Stress test.

### Fase 7 — Dashboard

- Performance Analytics.
- Genomic Analytics.
- Interrogazione dei risultati.
- Visualizzazione interattiva.
- Filtri e confronti.

### Fase 8 — Documentazione

- Descrizione dell'architettura.
- Analisi delle sorgenti.
- Documentazione delle implementazioni.
- Metodologia sperimentale.
- Analisi dei risultati.
- Discussione dei limiti.
- Preparazione della presentazione finale.

## 24. Requisiti minimi del progetto

Il progetto sarà considerato completo quando saranno disponibili:

- Una pipeline automatizzata di ingestion.
- Una procedura di controllo qualità dei dati.
- L'integrazione dei metadati ambientali.
- Uno storage condiviso.
- Un cluster Spark funzionante.
- Le quattro implementazioni del k-mer counting.
- Test di correttezza delle implementazioni.
- Un sistema automatizzato di benchmarking.
- Esperimenti su differenti dimensioni dei dataset.
- Esperimenti con differenti livelli di parallelismo.
- Le due dashboard.
- Documentazione tecnica e sperimentale.

L'elaborazione di 200 GB non rappresenta un requisito minimo.

## 25. Elementi esclusi dal progetto base

Per mantenere il progetto gestibile non verranno introdotti:

- Nuovi algoritmi di conteggio.
- Partizionamento adattivo personalizzato.
- Estensioni algoritmiche di FastKmer.
- Kafka.
- Kubernetes.
- Elaborazione streaming.
- GPU.
- Microservizi.
- Scheduler distribuiti personalizzati.
- Data warehouse multidimensionali.
- Classificazione tassonomica.
- Modelli di machine learning.

## 26. Riferimenti scientifici

### Riferimento principale

Ferraro Petrillo et al. (2019).

*Analyzing big datasets of genomic sequences: fast and scalable collection of k-mer statistics.*

BMC Bioinformatics.

https://pmc.ncbi.nlm.nih.gov/articles/PMC6471689/

DOI: https://doi.org/10.1186/s12859-019-2694-8

### Riferimenti aggiuntivi

**Jellyfish (2011)**

Conteggio efficiente e parallelo dei k-mer attraverso strutture hash.

https://pmc.ncbi.nlm.nih.gov/articles/PMC3051319/

**KMC3 (2017)**

Conteggio efficiente mediante ordinamento e gestione dei dati su disco.

https://arxiv.org/abs/1701.08022

**Discount (2021)**

Strategie alternative di binning e distribuzione dei k-mer.

https://pmc.ncbi.nlm.nih.gov/articles/PMC8428581/

**Tara Oceans – Data Descriptor (2017)**

Viral to metazoan marine plankton nucleotide sequences from the Tara Oceans expedition.

https://www.nature.com/articles/sdata201793

I riferimenti aggiuntivi saranno utilizzati per contestualizzare il progetto nella letteratura scientifica, senza richiedere la riproduzione degli algoritmi descritti.

### Documentazione tecnica

- Apache Spark: https://spark.apache.org/docs/latest/
- PySpark RDD: https://spark.apache.org/docs/latest/rdd-programming-guide.html
- Spark SQL: https://spark.apache.org/docs/latest/sql-programming-guide.html
- Spark Monitoring: https://spark.apache.org/docs/latest/monitoring.html
- DuckDB: https://duckdb.org/docs/
- Apache Parquet: https://parquet.apache.org/
- Numba: https://numba.readthedocs.io/
- ENA: https://ena-docs.readthedocs.io/
- Azure Storage: https://learn.microsoft.com/en-us/azure/storage/

## 27. Risultato atteso

Il risultato finale sarà un sistema Big Data completo per l'elaborazione distribuita di grandi dataset genomici.

Attraverso il confronto tra DuckDB, Spark SQL, Spark RDD e FastKmer-Py sarà possibile analizzare:

- I vantaggi e i costi dell'elaborazione distribuita.
- Le differenze tra elaborazione dichiarativa e programmazione mediante RDD.
- L'effetto della rappresentazione compatta dei dati.
- L'importanza del partizionamento.
- L'impatto dello shuffle.
- Il bilanciamento del carico computazionale.
- La scalabilità delle differenti implementazioni.
- I limiti delle risorse disponibili.

Il progetto comprenderà inoltre l'intero processo di gestione dei dati, dalla loro acquisizione fino alla visualizzazione e all'interrogazione dei risultati.

L'obiettivo finale non è necessariamente dimostrare la superiorità di una specifica implementazione, ma comprendere sperimentalmente in quali condizioni differenti strategie di elaborazione risultino più efficienti.
