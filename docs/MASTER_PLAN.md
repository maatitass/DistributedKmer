# Master Plan — Distributed K-mer Counting with Apache Spark

## 1. Obiettivo e Filosofia Progettuale

Questo Master Plan definisce l'architettura, i contratti di interfaccia e la suddivisione in fasi parallelizzabili del progetto universitario **Distributed K-mer Counting with Apache Spark** (specifica di riferimento: [SPEC.md](SPEC.md)).

Il piano segue rigorosamente [AGENTS.md](../AGENTS.md) e il principio **KISS / YAGNI**:

- **Prototipo accademico solido, non prodotto enterprise:** codice lineare, procedurale, leggibile e facile da spiegare all'esame. Funzioni semplici al posto di gerarchie di classi, factory o wrapper di indirezione.
- **Massimo parallelismo tra agenti:** una breve **Fase 0** fissa contratti, schemi, helper comuni e fixture sintetiche condivise; subito dopo **7 fasi atomiche** possono procedere in parallelo senza conflitti di file.
- **Stage Cloud Azure totalmente disaccoppiato:** l'infrastruttura Azure (5 VM: 1 gestore Large + 4 worker Spark Standalone omogenei, più storage condiviso Blob/ADLS o NFS) è isolata in uno stage indipendente, implementabile e attivabile in qualsiasi momento senza modificare la logica dei motori, dei benchmark o delle dashboard.
- **Autonomia per fase:** questo documento fissa solo le decisioni architetturali e i **punti di contatto** tra i pezzi. Le scelte implementative interne restano all'agente di ciascuna fase.

---

## 2. Decisioni Architetturali Condivise

Tutte le scelte trasversali fissate prima di delegare le singole fasi:

| Area | Decisione fissata | Motivazione (KISS / Specifica) |
|---|---|---|
| **Ambiente locale** | `uv` + Python `3.11` (`pyproject.toml`), PySpark 3.5 in `local[*]` con OpenJDK 17 locale | Setup leggero, test `pytest` veloci senza overhead Docker; codice Spark identico tra locale e cluster Azure. |
| **Astrazione Storage** | Singolo parametro `STORAGE_ROOT` risolto da helper puri (`./storage` in locale; mount NFS `/mnt/kmer_storage` oppure `abfss://...` / `blobfuse2` su Azure) | Nessun layer astratto di storage: DuckDB, Spark e Python usano i path/URI nativi. |
| **Definizione Dataset** | Manifest JSON leggero in `processed/datasets/<dataset_id>.json` che referenzia i run in `processed/sequences/` | Zero duplicazione di GB di sequenze tra `dev`, `small`, `medium`, `large`, ecc. (Spec. §22). |
| **Formato Output K-mer** | Contratto Parquet unico `(kmer: string, count: int64)` con `dataset_id` e `k` nel path; FastKmer usa 2-bit (`uint64`) internamente e decodifica solo i k-mer distinti in output | Equivalenza immediata 1:1 tra i 4 motori, output ispezionabile, query dirette dalla dashboard genomica. |
| **Convenzioni K-mer** | Alfabeto `{A,C,G,T}` uppercase; basi ambigue spezzano la sequenza (nessun k-mer attraverso `N`); canonicalizzazione `min(kmer, revcomp(kmer))`; `1 <= k <= 31`; reads duplicate preservate | Garantisce correttezza scientifica e coerenza con la codifica 2-bit `A=00, C=01, G=10, T=11` (`A < C < G < T`). |
| **FastKmer-Py + Numba** | Kernel locali su array NumPy con `@njit` attivabile/disattivabile (fallback Python puro per test/debug) + warmup JIT misurato a parte + modalità partizionamento `lpt` vs `hash` | Rispetta Spec. §12.9, §15.5 e §18; evita che l'overhead Python falsi il confronto con Spark SQL. |
| **Workload Global vs Per-Sample** | Tutti e 4 i motori implementano solo il **conteggio globale** (§4.3); in `analytics/`, i **conteggi per-sample** raggruppano i `sequence_paths` per `sample_id` (via `processed/runs/`) e richiamano `run_kmer_count(...)` (default `fastkmer`, selezionabile via `--engine`), mentre `sample_summary` e `kmer_spectrum` sono calcolati con query DuckDB/Spark SQL sopra `sample_counts` | Zero duplicazione dell'estrazione k-mer, nessuna modifica ai kernel 2-bit/Numba di FastKmer, migliore scalabilità su campioni grandi e pieno parallelismo di Fase 6. |
| **Raccolta Metriche** | `spark.eventLog.enabled=true` sempre attivo -> parser Python diretto degli Event Log JSONL + `psutil` per RAM/CPU processo locale/driver | Funziona identico in locale e su Azure, sopravvive a OOM/fallimenti, copre stage/task/shuffle/spill senza richiedere il demone History Server acceso durante i run (History Server punta alla stessa cartella solo per ispezione visuale). |
| **Dati ENA prima di Azure** | Client API ENA reale subito: metadati reali + micro-dataset `dev` locale (~10–100 MB reali o troncati) + fixture sintetiche per `pytest`; dataset `Small`–`Stress Test` scaricati direttamente su Azure nello Stage Cloud | Permette sviluppo e test end-to-end reali in locale senza scaricare decine di GB sul Mac. |
| **Lingua e Stile** | Codice, nomi file, commenti, docstring, log, test e commit in **inglese**; documentazione e spiegazioni in **italiano** (Conventional Commits) | Requisito esplicito di `AGENTS.md` §8–9. |

### Elementi Esplicitamente Esclusi (Tagli KISS + Spec. §25)

Non verranno implementati:
- Classi astratte/factory/DI per i motori o lo storage; database relazionali o data warehouse; orchestratori esterni (Airflow, Prefect, Kubernetes, YARN, Kafka, streaming).
- Modalità per-sample interna ai singoli motori (il conteggio per singolo campione in `analytics/` riusa il contratto globale §4.3 filtrando i `sequence_paths` per `sample_id`).
- Agenti di monitoraggio OS distribuiti (Prometheus/Grafana/Ganglia) sulle VM Azure: bastano Event Log Spark + `psutil` sul driver (e comandi OS opzionali manuali se servono).
- Nuovi algoritmi o estensioni di FastKmer, GPU, classificazione tassonomica, ML.

---

## 3. Architettura delle Fasi, Parallelismo e Ownership dei File

### 3.1 Grafo delle Dipendenze

```mermaid
flowchart TD
    F0["Fase 0: Foundation, Contratti e Fixture"]

    F1["Fase 1: Data Ingestion (ENA)"]
    F2["Fase 2: Quality & Preprocessing"]
    F3["Fase 3: Baseline Engines (DuckDB, Spark SQL, RDD)"]
    F4["Fase 4: FastKmer-Py (+ Numba)"]
    F5["Fase 5: Benchmark Framework & Metrics"]
    F6["Fase 6: Genomic Analytics (via Engine Contract)"]
    F7["Fase 7: Dashboard (Streamlit + Plotly)"]
    AZ["Stage Cloud: Azure VM, Spark & Storage (Indipendente)"]

    F8["Fase 8: Integrazione E2E, Esperimenti & Docs"]

    F0 --> F1
    F0 --> F2
    F0 --> F3
    F0 --> F4
    F0 --> F5
    F0 --> F6
    F0 --> F7
    F0 -. "Attivabile in qualsiasi momento" .-> AZ

    F1 --> F8
    F2 --> F8
    F3 --> F8
    F4 --> F8
    F5 --> F8
    F6 --> F8
    F7 --> F8
    AZ -. "Esperimenti su cluster" .-> F8
```

### 3.2 Matrice di Ownership Esclusiva (Zero Conflitti tra Agenti Paralleli)

Ogni fase parallela scrive **solo** nei propri percorsi. Nessuna fase parallela (1–7) modifica `src/common/` dopo la chiusura di Fase 0 (eventuali richieste di modifica a un contratto condiviso vengono segnalate al coordinatore).

| Fase | Directory / File di proprietà esclusiva | Dipendenze (read-only) |
|---|---|---|
| **Setup env** *(completato)* | `pyproject.toml`, `.python-version`, `uv.lock`, `.gitignore`, `docs/SPEC.md`, `docs/MASTER_PLAN.md` | — |
| **Fase 0** | `configs/local.yaml`, `src/common/*`, `tests/fixtures/*`, `tests/test_common.py` | `pyproject.toml`, `docs/*` |
| **Fase 1** | `ingestion/*`, `tests/test_ingestion*.py` | `src/common/*`, `configs/local.yaml` |
| **Fase 2** | `preprocessing/*`, `tests/test_preprocessing*.py` | `src/common/*`, `tests/fixtures/*` |
| **Fase 3** | `src/duckdb_engine/*`, `src/spark_sql/*`, `src/spark_rdd/*`, `tests/test_baselines*.py` | `src/common/*`, `tests/fixtures/*` |
| **Fase 4** | `src/fastkmer/*`, `tests/test_fastkmer*.py` | `src/common/*`, `tests/fixtures/*` |
| **Fase 5** | `benchmarks/*`, `configs/experiments.yaml`, `tests/test_benchmarks*.py` | `src/common/*`, `tests/fixtures/*` |
| **Fase 6** | `analytics/*`, `tests/test_analytics*.py` | `src/common/*`, `tests/fixtures/*` |
| **Fase 7** | `dashboard/*`, `tests/test_dashboard*.py` | `src/common/*`, `tests/fixtures/*` |
| **Stage Cloud** | `infrastructure/*`, `configs/azure.yaml`, `ingestion/azure_transfer.py` (estensione opzionale) | `src/common/*`, `ingestion/storage.py` |
| **Fase 8** | `main.py`, `tests/test_integration_e2e.py`, `docs/*`, `README.md`, `results/` (esperimenti) | Tutte le fasi |

---

## 4. Punti di Contatto e Contratti Condivisi

Questa sezione è il **contratto vincolante** tra tutte le fasi. Le chiavi, i path, gli schemi Parquet e le firme Python qui definite permettono di sviluppare e testare le 7 fasi in isolamento e di collegarle senza rifacimenti in Fase 8.

### 4.1 Layout dello Storage (`STORAGE_ROOT`)

Tutti i path vengono costruiti da `src/common/paths.py` a partire da `STORAGE_ROOT` (default `./storage` da `configs/local.yaml` o variabile d'ambiente `KMER_STORAGE_ROOT`):

```text
<STORAGE_ROOT>/
├── raw/
│   ├── sequences/<run_id>.fastq.gz          # (o <run_id>_1.fastq.gz, _2.fastq.gz se paired)
│   ├── metadata/ena_runs.tsv                # metadati grezzi ENA run
│   ├── metadata/ena_samples.json            # metadati grezzi ENA sample/ambientali
│   └── manifests/ingestion_manifest.json    # registro incrementale file scaricati + checksum
├── processed/
│   ├── samples/                             # Parquet: tabella Samples
│   ├── runs/                                # Parquet: tabella Sequencing Runs
│   ├── sequences/run_id=<run_id>/           # Parquet partizionato per run_id
│   ├── quality_reports/                     # Parquet: statistiche QC per run
│   └── datasets/<dataset_id>.json           # Manifest dei dataset sperimentali
└── results/
    ├── kmer_counts/dataset_id=<id>/k=<k>/engine=<engine>/   # Parquet (output temporaneo/verificabile)
    ├── sample_counts/dataset_id=<id>/k=<k>/sample_id=<sid>/ # Parquet per analisi genomica
    ├── genomic_statistics/
    │   ├── sample_summary.parquet           # KPI per campione (totale, distinti, singletons, top-k)
    │   └── kmer_spectrum.parquet            # Distribuzione frequenze per campione
    ├── benchmarks/
    │   ├── experiments.parquet              # Risultati aggregati di ogni esperimento
    │   └── stages.parquet                   # Dettaglio stage/task per analisi bilanciamento
    └── spark_event_logs/                    # JSONL nativi di Spark (letti da metrics.py e History Server)
```

### 4.2 Contratti Dati (JSON e Schemi Parquet)

#### A. Ingestion Manifest (`raw/manifests/ingestion_manifest.json`) — Contatto Fase 1 → Fase 2

```json
{
  "version": 1,
  "runs": [
    {
      "run_id": "ERR598947",
      "sample_id": "ERS488919",
      "source_url": "ftp://...",
      "local_rel_path": "raw/sequences/ERR598947_1.fastq.gz",
      "file_size_bytes": 12345678,
      "md5_expected": "...",
      "md5_verified": true,
      "truncated_reads": null,
      "downloaded_at": "2026-12-16T14:00:00Z"
    }
  ]
}
```

#### B. Dataset Manifest (`processed/datasets/<dataset_id>.json`) — Contatto Fase 2 → Fasi 3, 4, 5, 6

```json
{
  "dataset_id": "dev",
  "description": "Development slice from Tara Oceans",
  "run_ids": ["ERR598947", "ERR598948"],
  "sequence_paths": [
    "processed/sequences/run_id=ERR598947",
    "processed/sequences/run_id=ERR598948"
  ],
  "total_compressed_bytes": 45000000,
  "total_uncompressed_bytes": 150000000,
  "total_reads": 1200000,
  "total_bases": 120000000
}
```

I `sequence_paths` nel manifest sono **relativi a `STORAGE_ROOT`** così lo stesso manifest funziona invariato se spostato tra disco locale e Azure Storage. `src/common/datasets.py` fornisce `resolve_sequence_paths(manifest, storage_root)`.

#### C. Schemi Parquet Condivisi

| Tabella / Percorso | Produttore | Consumatori | Colonne e tipi Parquet |
|---|---|---|---|
| `processed/samples/` | Fase 2 | Fase 6, 7 | `sample_id: string`, `ocean: string`, `latitude: double`, `longitude: double`, `depth: double`, `temperature: double`, `collection_date: string` |
| `processed/runs/` | Fase 2 | Fase 5, 6, 7 | `run_id: string`, `sample_id: string`, `source_url: string`, `file_size_compressed: int64`, `file_size_uncompressed: int64`, `num_reads: int64`, `num_bases: int64`, `checksum: string` |
| `processed/sequences/run_id=<id>/` | Fase 2 | Fase 3, 4, 6 | `read_id: string`, `run_id: string`, `sample_id: string`, `sequence: string` |
| `processed/quality_reports/` | Fase 2 | Fase 7 | `run_id: string`, `sample_id: string`, `total_reads: int64`, `valid_reads: int64`, `invalid_reads: int64`, `total_bases: int64`, `ambiguous_bases: int64`, `min_read_length: int32`, `mean_read_length: double`, `max_read_length: int32`, `mean_phred_score: double`, `length_histogram_json: string` |
| `results/kmer_counts/dataset_id=<id>/k=<k>/engine=<eng>/` | Fase 3, 4 | Fase 5, Test Eq. | `kmer: string`, `count: int64` |
| `results/sample_counts/dataset_id=<id>/k=<k>/sample_id=<sid>/` | Fase 6 | Fase 7 | `kmer: string`, `count: int64` |
| `results/genomic_statistics/sample_summary.parquet` | Fase 6 | Fase 7 | `dataset_id: string`, `k: int32`, `sample_id: string`, `total_kmers: int64`, `distinct_kmers: int64`, `singleton_kmers: int64`, `singleton_ratio: double`, `top_kmers_json: string` |
| `results/genomic_statistics/kmer_spectrum.parquet` | Fase 6 | Fase 7 | `dataset_id: string`, `k: int32`, `sample_id: string`, `frequency: int64`, `num_distinct_kmers: int64` |
| `results/benchmarks/experiments.parquet` | Fase 5 | Fase 7 | `experiment_id: string`, `run_timestamp: string`, `engine: string`, `dataset_id: string`, `dataset_size_compressed_bytes: int64`, `dataset_size_uncompressed_bytes: int64`, `total_bases: int64`, `total_kmers: int64`, `distinct_kmers: int64`, `k: int32`, `m: int32` (nullable), `partitioning_mode: string` (nullable), `use_numba: bool` (nullable), `workers: int32`, `cores: int32`, `executor_memory: string`, `partitions: int32`, `repetition: int32`, `execution_time_sec: double`, `jit_warmup_sec: double`, `sampling_time_sec: double`, `throughput_bytes_sec: double`, `throughput_bases_sec: double`, `throughput_kmers_sec: double`, `shuffle_read_bytes: int64`, `shuffle_write_bytes: int64`, `shuffle_remote_read_bytes: int64`, `disk_spill_bytes: int64`, `memory_spill_bytes: int64`, `stage_count: int32`, `task_count: int32`, `failed_tasks: int32`, `task_duration_min_ms: int64`, `task_duration_median_ms: double`, `task_duration_p95_ms: double`, `task_duration_max_ms: int64`, `peak_driver_rss_mb: double`, `cluster_config: string`, `status: string` (`OK`/`OOM`/`TIMEOUT`/`ERROR`), `error_message: string`, `spark_app_id: string` |
| `results/benchmarks/stages.parquet` | Fase 5 | Fase 7 | `experiment_id: string`, `spark_app_id: string`, `stage_id: int32`, `stage_name: string`, `duration_ms: int64`, `num_tasks: int32`, `shuffle_read_bytes: int64`, `shuffle_write_bytes: int64`, `disk_spill_bytes: int64`, `task_duration_median_ms: double`, `task_duration_max_ms: int64` |

### 4.3 Contratto Python Comune dei 4 Motori (`Engine Function Contract`) — Contatto Fasi 3, 4 ↔ Fasi 5, 6, 8

Ogni motore espone una sola funzione entrypoint con firma identica:
- `src/duckdb_engine/engine.py` → `run_kmer_count(...)`
- `src/spark_sql/engine.py` → `run_kmer_count(...)`
- `src/spark_rdd/engine.py` → `run_kmer_count(...)`
- `src/fastkmer/pipeline.py` → `run_kmer_count(...)`

```python
def run_kmer_count(
    sequence_paths: list[str],
    k: int,
    output_path: str,
    *,
    spark=None,
    partitions: int | None = None,
    **engine_kwargs,
) -> dict:
    """
    Compute global canonical k-mer counts over Parquet files in sequence_paths
    and write Parquet output with schema (kmer: string, count: int64) to output_path.

    Returns:
        {
            "total_kmers": int,
            "distinct_kmers": int,
            "output_path": str,
            "spark_app_id": str | None,
            "extra_timings": dict[str, float],  # e.g. jit_warmup_sec, sampling_time_sec
        }
    """
```

Parametri `engine_kwargs` specifici riconosciuti:
- `duckdb`: `threads: int | None`, `memory_limit: str | None`
- `spark_sql` / `spark_rdd`: nessuno obbligatorio (usano `spark` e `partitions`)
- `fastkmer`: `m: int = 7`, `sample_fraction: float = 0.01`, `partitioning: str = "lpt"` (`"lpt"` | `"hash"`), `use_numba: bool = True`, `warmup_jit: bool = True`

### 4.4 Contratto Spark Session (`src/common/spark.py`) — Contatto Fase 0 ↔ Fasi 2, 3, 4, 5, 6, Stage Cloud

Una singola funzione `build_spark_session(app_name, config, *, partitions=None, event_log_dir=None, overrides=None)` legge master, memoria, core ed eventuali proprietà Azure (`spark_extra_conf` da YAML) in modo trasparente. In questo modo:
- Tutte le fasi Spark girano con `local[*]` usando `configs/local.yaml`.
- Nello **Stage Cloud**, basta passare `configs/azure.yaml` senza toccare il codice dei motori o delle pipeline.

### 4.5 Punto di Contatto Stage Cloud (Azure)

Topologia reale assegnata nel Resource Group `MAURINOHDPLA-RG` (Ubuntu 22.04 LTS, VNet `10.0.0.0/16`, subnet `10.0.1.0/24`, utente admin `Bonoliadmin`):

| VM | Ruolo nel progetto | Risorse | IP privato (fisso) |
|---|---|---|---|
| `my-Bonoli-vm-worker-1` | **Gestore**: Spark Master, Driver, History Server, Benchmark Runner, Dashboard, Ingestion/Preprocessing, DuckDB Scale-Up, eventuale server NFS | 16 vCPU, 64 GB RAM | `10.0.1.7` |
| `my-Bonoli-vm-VM-1` | **Spark Worker 1** *(+ DuckDB single-worker a cluster fermo)* | 4 vCPU, 16 GB RAM | `10.0.1.6` |
| `my-Bonoli-vm-VM-2` | **Spark Worker 2** | 4 vCPU, 16 GB RAM | `10.0.1.4` |
| `my-Bonoli-vm-VM-3` | **Spark Worker 3** | 4 vCPU, 16 GB RAM | `10.0.1.8` |
| `my-Bonoli-vm-VM-4` | **Spark Worker 4** | 4 vCPU, 16 GB RAM | `10.0.1.5` |

> I 4 worker omogenei sommano **16 vCPU / 64 GB RAM**, garantendo parità hardware esatta nel confronto Scale-Up (`worker-1`) vs Scale-Out (`VM-1..4`) e scaling lineare su `1, 2, 3, 4` worker.

Lo Stage Cloud si collega al resto del progetto attraverso **esattamente 3 ganci leggeri** (previsti da Fase 0 e Fase 1):
1. `configs/azure.yaml`: imposta `storage_root` (mount NFS `/mnt/kmer_storage` oppure `abfss://...`/`blobfuse2`), `spark.master` sull'IP privato fisso (`spark://10.0.1.7:7077`), `spark_extra_conf` (eventuali credenziali/connettore Hadoop Azure via env var, mai hardcoded) e `spark_event_log_dir`.
2. `ingestion/storage.py` (Fase 1): espone `transfer_file(source_url, dest_path, ...)` con scrittura POSIX locale di default (già sufficiente se si usa NFS su `worker-1`); se si usa Azure Blob/ADLS diretto, lo Stage Cloud aggiunge `ingestion/azure_transfer.py` per trasferire da ENA allo storage cloud senza transitare dal Mac.
3. `infrastructure/`: script shell idempotenti per configurare le 5 VM (Java 17, Spark Standalone Master/Worker/History Server, `uv`, storage condiviso NFS o Blob/ADLS) usando solo IP privati `10.0.1.x` e accesso UI tramite tunnel SSH (`ssh -L`). Nessuna password o chiave privata viene salvata nel repository (`AGENTS.md` §9).

---

## 5. Schede delle Fasi (Pronte per Delega ad Agenti)

### Fase 0 — Foundation, Contratti e Fixture Condivise *(Sequenziale — prerequisito delle Fasi 1–7)*

- **Obiettivo:** implementare i moduli condivisi minimi in `src/common/`, `configs/local.yaml` e il generatore di fixture sintetiche ai confini di tutte le fasi parallele.
- **Ownership file:** `configs/local.yaml`, `src/common/{__init__.py, config.py, paths.py, schemas.py, datasets.py, kmer_utils.py, spark.py}`, `tests/fixtures/generate_fixtures.py`, `tests/test_common.py`.
- **Contratti implementati:**
  - `kmer_utils.py`: implementazione Python pura di riferimento (semplice, < 80 righe) di `reverse_complement`, `canonical_kmer`, `extract_canonical_kmers(sequence, k)` (con split su basi ambigue) e `count_kmers_reference(sequences, k) -> dict[str, int]`, più helper `assert_kmer_counts_equal(path_or_df_a, path_or_df_b)` per i test di equivalenza.
  - `paths.py` e `config.py`: lettura YAML + override da env var (`KMER_STORAGE_ROOT`, `KMER_CONFIG`).
  - `datasets.py`: load/save/validate del manifest JSON + `resolve_sequence_paths`.
  - `schemas.py`: definizioni leggere delle colonne attese (liste/dizionari di schema, zero ORM o validatori pesanti).
  - `spark.py`: `build_spark_session(...)` con supporto `eventLog` e `spark_extra_conf`.
  - `tests/fixtures/generate_fixtures.py`: genera in un path temporaneo tutti i dataset sintetici con ground-truth esatto per sbloccare in parallelo Fasi 2, 3, 4, 5, 6, 7 (FASTQ.gz con record validi/corrotti/`N`/read corte/reverse complement, Parquet `sequences/samples/runs/quality_reports/datasets`, Parquet sintetici `benchmarks/stages/sample_counts/genomic_statistics`).
- **Autonomia dell'agente:** organizzazione interna dei moduli in `src/common/` e struttura dei test unitari.
- **Edge case obbligatori:** `k=1` e `k=31`; sequenze vuote o `< k`; sequenze con solo `N`; lowercase/mixed case; palindrome DNA (`ACGT` = revcomp `ACGT`).
- **Criteri di accettazione:** `uv run pytest tests/test_common.py` verde; `SparkSession` locale creata correttamente tramite `build_spark_session`; generatore fixture verificato su tutti gli schemi §4.2.
- **Fuori scope:** qualsiasi logica di ingestion ENA, motori di conteggio, benchmark o UI.

---

### Fase 1 — Data Ingestion (ENA / Tara Oceans) *(Parallela dopo Fase 0)*

- **Obiettivo:** acquisire automaticamente elenco run, metadati dei campioni Tara Oceans (`PRJEB402` / `PRJEB1787`) e file `FASTQ.gz` dalle API ENA, con verifica MD5 e modalità incrementale (niente download duplicati).
- **Ownership file:** `ingestion/{__init__.py, ena.py, metadata.py, storage.py}`, `tests/test_ingestion.py`.
- **Punti di contatto:**
  - *Usa:* `src/common/{config.py, paths.py}`.
  - *Produce:* `raw/sequences/*.fastq.gz`, `raw/metadata/ena_runs.tsv`, `raw/metadata/ena_samples.json`, `raw/manifests/ingestion_manifest.json` (schema §4.2.A).
  - *Gancio Azure:* in `ingestion/storage.py` isola `transfer_file(source_url, dest_path, expected_md5, max_reads=None)` così lo Stage Cloud potrà sostituire/estendere solo il trasferimento verso Azure.
- **Autonomia dell'agente:** formato delle query verso ENA Portal API (`filereport`, XML/JSON sample attributes), selezione di default di 2–3 run reali piccoli per il dataset `dev`, eventuale supporto `max_reads`/`max_bytes` per creare un micro-slice `dev` locale (10–100 MB) senza scaricare file giganti sul Mac.
- **Edge case obbligatori:** download già presenti e verificati (idempotenza incrementale); mismatch MD5 (segnalazione e retry/failure pulita); campi metadati mancanti su alcuni sample ENA; run paired-end (`fastq_ftp` separati da `;`).
- **Criteri di accettazione:** test unitari offline (con risposte HTTP mockate) verdi + almeno 1 verifica live opzionale (marcata `@pytest.mark.network` o CLI) che scarica metadati reali ENA e un micro-sample `dev` verificato nel manifest.
- **Fuori scope:** parsing/QC dei FASTQ, conversione Parquet, setup Azure.

---

### Fase 2 — Data Quality, Integration & Preprocessing *(Parallela dopo Fase 0)*

- **Obiettivo:** validare i `FASTQ.gz`, calcolare le metriche di qualità (lunghezze, Phred, basi ambigue, record invalidi), riconciliare i metadati ambientali dei campioni, convertire le sequenze valide in Parquet partizionato per `run_id` e costruire i manifest dei dataset sperimentali (`dev`, `small`, ...).
- **Ownership file:** `preprocessing/{__init__.py, fastq.py, quality.py, integration.py, conversion.py}`, `tests/test_preprocessing.py`.
- **Punti di contatto:**
  - *Consuma:* `raw/manifests/ingestion_manifest.json`, `raw/sequences/*.fastq.gz`, `raw/metadata/*` (in test usa le fixture di Fase 0).
  - *Produce:* `processed/sequences/run_id=<id>/`, `processed/samples/`, `processed/runs/`, `processed/quality_reports/`, `processed/datasets/<dataset_id>.json` (schemi §4.2.B–C).
- **Autonomia dell'agente:** implementazione del parser FASTQ (Python/gzip streaming a chunk -> PyArrow Parquet writer per basso uso RAM su file grandi, oppure Spark ove opportuno), eventuali filtri Phred espliciti e opzionali (default trasparente e documentato), strategia di normalizzazione unità/colonne dei metadati Tara Oceans (lat/lon, depth, temperature, ocean).
- **Edge case obbligatori:** record FASTQ troncati o con header malformato (non `@` / `+`); lunghezza `sequence != quality`; file `.fastq.gz` corrotto; basi ambigue `N`/IUPAC (contate nel report QC, NON rimosse dalla sequenza salvata); reads duplicate preservate; valori ambientali mancanti salvati come `null`.
- **Criteri di accettazione:** `pytest tests/test_preprocessing.py` verde su fixture con record corrotti e basi `N`; tutti i Parquet prodotti rispettano esattamente gli schemi §4.2.C; il manifest generato distingue byte compressi, non compressi, numero reads e basi totali.
- **Fuori scope:** download da ENA, conteggio k-mer.

---

### Fase 3 — Baseline Engines (DuckDB, Spark SQL, Spark RDD) *(Parallela dopo Fase 0)*

- **Obiettivo:** implementare le 3 strategie baseline di conteggio globale dei k-mer canonici rispettando il contratto unico di motore (§4.3) e verificarne l'equivalenza esatta contro il reference Python di Fase 0.
- **Ownership file:** `src/duckdb_engine/{__init__.py, engine.py}`, `src/spark_sql/{__init__.py, engine.py}`, `src/spark_rdd/{__init__.py, engine.py}`, `tests/test_baselines.py`.
- **Punti di contatto:**
  - *Consuma:* `sequence_paths: list[str]` (Parquet `processed/sequences/`) + `src/common/{kmer_utils.py, spark.py}`.
  - *Produce:* Parquet `(kmer: string, count: int64)` + dict di ritorno conforme a §4.3.
- **Autonomia dell'agente:**
  - *DuckDB:* query SQL nativa (split su basi non-ACGT / `generate_series` / `substring` + canonicalizzazione SQL + `GROUP BY` + `COPY ... TO PARQUET`).
  - *Spark SQL:* operazioni DataFrame/SQL native (`split`, `posexplode`/`sequence`, `substring`, `translate`+`reverse`, `least`, `groupBy().count()`) **senza UDF Python**.
  - *Spark RDD:* `flatMap` per estrazione + canonicalizzazione, `map(kmer -> (kmer, 1))`, `reduceByKey` (con `numPartitions=partitions`), scrittura Parquet.
- **Edge case obbligatori:** `k` piccoli e grandi (`k=3, 15, 21, 31`); reads con `N` multipli all'inizio/mezzo/fine; reads più corte di `k`; dataset vuoto; reverse complement identico (palindromo); dataset con `partitions` esplicito.
- **Criteri di accettazione:** `pytest tests/test_baselines.py` verde; i risultati di DuckDB, Spark SQL e Spark RDD coincidono al 100% con `count_kmers_reference` (totale occorrenze, distinti, ogni singola coppia `(kmer, count)`).
- **Fuori scope:** FastKmer-Py, conteggi per-sample, benchmark runner.

---

### Fase 4 — FastKmer-Py (+ Numba) *(Parallela dopo Fase 0)*

- **Obiettivo:** realizzare la riproduzione semplificata ma fedele in PySpark dell'algoritmo FastKmer (Ferraro Petrillo et al., 2019), separando orchestrazione distribuita Spark e kernel computazionali locali compatibili con Numba (`@njit` opzionale con fallback Python puro).
- **Ownership file:** `src/fastkmer/{__init__.py, encoding.py, canonical.py, signatures.py, superkmers.py, sampling.py, partitioning.py, counting.py, pipeline.py}`, `tests/test_fastkmer.py`.
- **Punti di contatto:**
  - *Consuma:* `sequence_paths: list[str]` + `src/common/{kmer_utils.py, spark.py}`.
  - *Produce:* `pipeline.py` espone `run_kmer_count(...)` conforme a §4.3 (inclusi `extra_timings: {"jit_warmup_sec": ..., "sampling_time_sec": ...}`, supporto `m`, `sample_fraction`, `partitioning="lpt"|"hash"`, `use_numba=True|False`).
- **Autonomia dell'agente:** dettagli di rappresentazione binaria dei super-k-mer (byte array / `uint64` array + lunghezza), scelta dei parametri default (`m=7` o `m=8`, `sample_fraction=0.01`), regola esatta delle signature FastKmer/KMC2 (esclusione prefissi `AAA`/`ACA` e sottostringhe `AA` quando esistono alternative valide), struttura dati per il conteggio locale per singolo bin di signature (sort + run-length o dict locale su `uint64`) e decodifica finale `uint64 -> string`.
- **Edge case obbligatori:**
  - Invarianza della signature sotto reverse complement: un k-mer e il suo reverse complement DEVONO sempre mappare alla **stessa** signature.
  - Conservazione esatta dei k-mer durante il raggruppamento in super-k-mer (test dedicato).
  - Signature mai osservate nel sampling (politica deterministica di assegnazione partizione in LPT).
  - `k=31` (attenzione a overflow 64-bit: `uint64` / masking esplicito a 62 bit).
  - Coerenza esatta tra `use_numba=True` e `use_numba=False`, e tra `partitioning="lpt"` e `partitioning="hash"`.
- **Criteri di accettazione:** `pytest tests/test_fastkmer.py` verde con test unitari su ogni modulo (`encoding`, `canonical`, `signatures`, `superkmers`, `lpt`, `counting`) + test E2E su Spark `local[*]` che coincide al 100% con `count_kmers_reference` in tutte le combinazioni `(numba on/off, lpt/hash, vari k e m)`.
- **Fuori scope:** benchmark suite completa, UI, modifiche agli altri motori.

---

### Fase 5 — Benchmark Framework & Metriche Spark *(Parallela dopo Fase 0)*

- **Obiettivo:** realizzare il runner automatizzato guidato da `configs/experiments.yaml` per eseguire esperimenti ripetuti (confronto motori, dataset scaling, strong/weak scaling, partitioning LPT vs hash, limiti/timeout), estrarre le metriche direttamente dagli Spark Event Log JSONL + `psutil` e salvare i risultati in Parquet.
- **Ownership file:** `benchmarks/{__init__.py, runner.py, metrics.py}`, `configs/experiments.yaml`, `tests/test_benchmarks.py`.
- **Punti di contatto:**
  - *Consuma:* `processed/datasets/<id>.json`, `configs/experiments.yaml`, e richiama i motori tramite il contratto §4.3 (lazy import per nome motore, così i test della Fase 5 funzionano in autonomia usando un dummy/reference engine o qualsiasi motore già presente).
  - *Produce:* `results/benchmarks/experiments.parquet` e `results/benchmarks/stages.parquet` (schemi §4.2.C), lasciando gli Event Log in `results/spark_event_logs/`.
- **Autonomia dell'agente:** struttura dello schema YAML degli esperimenti, gestione dei timeout (subprocess o watchdog), cattura pulita di `OOM`/`TIMEOUT`/`ERROR` registrandoli come righe sperimentali valide (Spec. §15.7), policy di pulizia degli output temporanei `results/kmer_counts/` dopo verifica/conteggio (Spec. §22).
- **Edge case obbligatori:** esperimento che fallisce per timeout o OOM (deve scrivere la riga con `status="TIMEOUT"/"OOM"` e continuare la suite); Event Log parziale o assente (es. DuckDB -> colonne Spark `null`/`0`); append/merge idempotente su `experiments.parquet` senza perdere run precedenti; misurazione separata di `jit_warmup_sec` e `sampling_time_sec`.
- **Criteri di accettazione:** `pytest tests/test_benchmarks.py` verde (verifica del parser Spark Event Log su un vero event log generato da un mini job Spark `local[*]`, verifica della registrazione `OK` + `ERROR`/`TIMEOUT`, verifica schema `experiments.parquet` e `stages.parquet`).
- **Fuori scope:** implementazione dei motori di conteggio, UI della dashboard.

---

### Fase 6 — Genomic Analytics *(Parallela dopo Fase 0)*

- **Obiettivo:** calcolare i conteggi di k-mer **per singolo campione** (`sample_counts`) raggruppando i `sequence_paths` per `sample_id` (da `processed/runs/`) e riusando il contratto motori §4.3 (default `fastkmer`, selezionabile via `--engine` tra `fastkmer`, `spark_sql` e `duckdb`), per poi calcolare le tabelle aggregate (`sample_summary`, `kmer_spectrum`) sopra i `sample_counts` prodotti e integrarle con i metadati ambientali.
- **Ownership file:** `analytics/{__init__.py, genomic_statistics.py, sample_comparison.py}`, `tests/test_analytics.py`.
- **Punti di contatto:**
  - *Consuma:* `processed/runs/` (mapping `run_id -> sample_id`), `processed/sequences/`, `processed/samples/`, `processed/datasets/<id>.json` e il contratto motori §4.3 (lazy import per nome motore o callable iniettabile, così i test di Fase 6 girano in autonomia usando un motore stub/reference senza aspettare Fase 4).
  - *Produce:* `results/sample_counts/dataset_id=<id>/k=<k>/sample_id=<sid>/`, `results/genomic_statistics/sample_summary.parquet`, `results/genomic_statistics/kmer_spectrum.parquet` (schemi §4.2.C).
  - Espone helper di analisi/confronto tra campioni in `sample_comparison.py` (frequenze relative, confronto top-k tra regioni oceaniche/profondità/temperatura).
- **Autonomia dell'agente:** scelta tra DuckDB e Spark SQL per le due query leggere di aggregazione (`sample_summary` e `kmer_spectrum`) sopra i Parquet `sample_counts`, dimensione `N` dei top-k salvati nel summary (es. top 100), metriche descrittive di confronto tra campioni.
- **Edge case obbligatori:** campione con `0` k-mer validi; `run_id` del dataset non trovato in `processed/runs/` (errore esplicito); campioni con profondità di sequenziamento molto diverse (uso di frequenze relative obbligatorio, Spec. §19.2); metadati ambientali parzialmente mancanti (`null` su temperatura/profondità).
- **Criteri di accettazione:** `pytest tests/test_analytics.py` verde su fixture multi-campione (con motore stub/reference); verifica dispatch su `--engine` (`fastkmer`/`spark_sql`/`duckdb`); coerenza matematica (`sum(frequency * num_distinct_kmers) == total_kmers` per ogni campione; somma di `sample_counts` su tutti i campioni == conteggio globale del dataset).
- **Fuori scope:** benchmark prestazionali, reimplementazione dell'estrazione k-mer dentro `analytics/`, UI Streamlit, classificazione tassonomica.

---

### Fase 7 — Dashboard Interattive (Streamlit + Plotly + DuckDB) *(Parallela dopo Fase 0)*

- **Obiettivo:** realizzare l'applicazione Streamlit multipagina con le due dashboard richieste (**Performance Analytics** e **Genomic Analytics**) che interrogano i Parquet precalcolati tramite DuckDB senza mai rieseguire il conteggio dei k-mer.
- **Ownership file:** `dashboard/{__init__.py, app.py, queries.py}` + `dashboard/pages/{1_performance.py, 2_genomic.py}`, `tests/test_dashboard.py`.
- **Punti di contatto:**
  - *Consuma (sola lettura tramite DuckDB):* `results/benchmarks/{experiments.parquet, stages.parquet}`, `results/genomic_statistics/{sample_summary.parquet, kmer_spectrum.parquet}`, `results/sample_counts/`, `processed/samples/`, `processed/quality_reports/`.
  - *Sviluppo autonomo:* lavora subito sulle fixture sintetiche generate in Fase 0.
- **Autonomia dell'agente:** layout Streamlit, grafici Plotly, caching query (`@st.cache_data`), query DuckDB per ricerca interattiva di uno specifico k-mer su `sample_counts` (con canonicalizzazione automatica dell'input tramite `src/common/kmer_utils.py`).
- **Funzionalità minime richieste (Spec. §19):**
  - *Performance Analytics:* filtri (engine, dataset, workers, k, partitions, cluster_config); grafici tempo di esecuzione (mediana + variabilità), throughput, strong/weak scaling, speedup & efficiency (`T(1)/T(p)`, separati dal confronto vs DuckDB), shuffle read/write/remote, disk spill, durata stage/task e bilanciamento carico, tabella esperimenti falliti (`OOM`/`TIMEOUT`) e storico.
  - *Genomic Analytics:* KPI globali e per campione (total/distinct k-mer, singleton %), top-k frequenti, ricerca k-mer specifico, k-mer spectrum (log-scale), statistiche qualità reads & istogramma lunghezze, confronto tra campioni con frequenze relative e filtri/grafici ambientali (oceano, mappa lat/lon, profondità, temperatura).
- **Edge case obbligatori:** tabelle ancora vuote o parzialmente popolate (messaggio chiaro in UI, nessun crash); ricerca di un k-mer non trovato o con input lowercase / reverse complement / caratteri invalidi; esperimenti falliti (`execution_time_sec` nullo) esclusi dai calcoli di speedup ma visibili nella tabella errori.
- **Criteri di accettazione:** `pytest tests/test_dashboard.py` verde sulle funzioni di query/aggregazione DuckDB + smoke test avvio Streamlit senza eccezioni sulle fixture di Fase 0.
- **Fuori scope:** esecuzione di job Spark dalla UI, autenticazione utenti.

---

### Stage Cloud — Infrastruttura Azure, Spark Cluster e Storage *(Indipendente — attivabile in qualsiasi momento dopo Fase 0)*

- **Obiettivo:** predisporre configurazione e script minimi per eseguire la pipeline e i benchmark sulle **5 VM Azure** in `MAURINOHDPLA-RG` (`my-Bonoli-vm-worker-1` come gestore 16 vCPU/64 GB + `VM-1..4` come 4 Spark Worker omogenei 4 vCPU/16 GB), configurare lo storage condiviso (Azure Blob/ADLS se disponibile, altrimenti NFS su `10.0.1.0/24`) e scaricare i dataset reali direttamente da ENA dentro Azure senza passare dal Mac.
- **Ownership file:** `infrastructure/{README.md, setup_vm.sh, start_master.sh, start_worker.sh, start_history_server.sh, spark-defaults.conf.template}`, `configs/azure.yaml`, `ingestion/azure_transfer.py` *(opzionale, solo se si usa Blob/ADLS diretto)*.
- **Punti di contatto:**
  - *Usa:* `src/common/spark.py` (tramite `configs/azure.yaml` -> `spark_extra_conf`, `spark.master=spark://10.0.1.7:7077` e `storage_root`) e `ingestion/storage.py`.
  - *Segreti:* credenziali SSH e eventuali chiavi Azure gestite solo fuori dal repo (chiavi SSH + variabili d'ambiente; mai committate, `AGENTS.md` §9).
- **Autonomia dell'agente:**
  - *Storage condiviso (da finalizzare dopo `lsblk`/`df -h` e check di `MAURINOHDPLA-RG`):* se presente Blob/ADLS -> `abfss://` o `blobfuse2`; se presenti solo le 5 VM -> server NFS su `worker-1` (`10.0.1.7`) montato allo stesso path su `VM-1..4`.
  - *Gestione spazio disco (se OS disk da 30 GB / ~22 GB liberi):* opzione di pulizia dei `FASTQ.gz` subito dopo la conversione in Parquet, pulizia `results/kmer_counts/` a fine run, e uso dell'eventuale SSD temporaneo `/mnt` solo per `spark.local.dir` (shuffle/spill) o dataset ricreabili nella sessione, mantenendo codice e `results/{benchmarks,genomic_statistics}` sempre su disco persistente.
  - Configurazione memoria/core executor sui 4 worker (es. 4 core, ~10–12 GB RAM utile per worker) e script per avviare/fermare selettivamente `1, 2, 3 o 4` worker durante Strong/Weak Scaling.
- **Edge case obbligatori:**
  - IP pubblici dinamici su `VM-1..4` dopo stop/start -> tutte le configurazioni interne devono usare esclusivamente gli IP privati fissi (`10.0.1.4`–`10.0.1.8`).
  - Variazione controllata del numero di worker (`1, 2, 3, 4`) senza includere `worker-1` tra i worker Spark (per preservare l'omogeneità del cluster).
  - Tutte le VM devono vedere lo stesso `STORAGE_ROOT` e la stessa directory `spark_event_logs/`.
  - Procedura operativa chiara per Stop/Deallocate dal portale Azure a fine sessione (evitando dati persistenti su eventuali dischi effimeri `/mnt`) e tunnel SSH (`ssh -L`) per Spark UI (8080), History Server (18080) e Streamlit (8501).
- **Criteri di accettazione:** cluster Spark Standalone raggiungibile su Master UI (8080) e History Server (18080) via tunnel SSH con 1–4 worker registrati; smoke test end-to-end su dataset `dev` su Azure con scrittura Parquet e Event Log verificati; download diretto ENA dentro Azure funzionante per almeno 1 run reale.
- **Fuori scope:** Terraform/Pulumi/Ansible complessi, Kubernetes, YARN, esposizione pubblica non protetta delle porte Spark/Streamlit su internet.

---

### Fase 8 — Integrazione End-to-End, Campagna Sperimentale e Documentazione *(Finale — Fan-in)*

- **Obiettivo:** collegare tutti i moduli in `main.py`, verificare la correttezza cross-engine su dati reali Tara Oceans (`dev`), eseguire la campagna sperimentale (in locale per validazione e su Azure appena disponibile) e produrre la documentazione finale e il materiale di presentazione.
- **Ownership file:** `main.py`, `tests/test_integration_e2e.py`, `docs/{architecture.md, methodology.md, results_analysis.md}`, `README.md`.
- **Attività principali:**
  1. **Wiring CLI (`main.py`):** sottocomandi semplici (`argparse`) per `ingest`, `preprocess`, `count`, `benchmark`, `analytics`, `dashboard`, più un sottocomando one-shot **`run`** (`ingest -> preprocess -> count`, con `--with-analytics` opzionale) su un motore specifico (`--engine`) e un'opzione **`--fastq <file_o_cartella>`** per registrare ed elaborare anche file `.fastq`/`.fq`/`.fastq.gz`/`.fq.gz` locali già pronti (metadati ambientali a `null`) senza dipendere dalla rete ENA — zero business logic dentro `main.py`.
  2. **Test E2E cross-engine (`tests/test_integration_e2e.py`):** pipeline completa `ingest (mock/dev) -> preprocess -> 4 motori -> equivalence check -> benchmark -> analytics -> dashboard query smoke check`.
  3. **Campagna sperimentale (Spec. §15 & §18):** equivalenza su `dev` reale, confronto 4 motori, Dataset Scaling, Strong Scaling (`1/2/3/4` worker omogenei), Weak Scaling, confronto Scale-Up vs Scale-Out (DuckDB su `VM-1` 4 vCPU/16 GB vs 1 worker Spark e DuckDB su `worker-1` 16 vCPU/64 GB vs 4 worker Spark), analisi Shuffle & Partizionamento (`LPT` vs `Hash`), limiti/Stress test compatibilmente con lo spazio disco, ripetizioni multiple con mediana e variabilità.
  4. **Documentazione finale (`docs/` e `README.md`):** architettura, sorgenti dati, implementazioni, metodologia, analisi risultati, limiti e guida riproducibile.
  5. **Modalità Demo per la presentazione:** flusso live rapido (15–30s su `dev` o FASTQ locale con un solo comando `main.py run` e verifica di identità dei k-mer tra i motori) più guida breve nel `README.md` finale per presentare **100% offline sul Mac** importando `~/kmer_persistent` da Azure in `./storage/` (mini-run live + Spark History Server locale sugli Event Log di Azure + Dashboard Streamlit *Performance* e *Genomic*).
- **Criteri di accettazione:** suite `uv run pytest` completa verde; comando `main.py run` (anche in modalità locale/offline con `--fastq`) funzionante end-to-end senza errori; tutti i risultati sperimentali visibili nelle due dashboard; documentazione coerente con i risultati realmente misurati (`AGENTS.md` §7).

---

## 6. Strategia di Verifica Complessiva

### Test Automatici (`uv run pytest`)
- **Fase 0:** `uv run pytest tests/test_common.py` (canonicalizzazione, ambiguità, manifest, spark session, fixture).
- **Fasi 1–7:** ogni fase ha il proprio file `tests/test_<fase>.py` eseguibile indipendentemente usando le fixture di Fase 0.
- **Equivalenza Cross-Engine (Fase 8):** `uv run pytest tests/test_integration_e2e.py` verifica che DuckDB, Spark SQL, Spark RDD e FastKmer-Py (Numba ON/OFF, LPT/Hash) producano conteggi identici al reference Python su casi sintetici patologici e su dataset `dev` reale.

### Verifiche Manuali
1. Avvio dashboard: `uv run streamlit run dashboard/app.py` e ispezione di entrambe le pagine (*Performance Analytics* e *Genomic Analytics*).
2. Verifica Spark History Server sugli Event Log in `results/spark_event_logs/`.
3. *(Su Azure)* Smoke test su `1, 2, 3 e 4` worker, verifica della visibilità condivisa dello storage e accesso alle UI (Master 8080, History Server 18080, Streamlit 8501) tramite tunnel SSH.
