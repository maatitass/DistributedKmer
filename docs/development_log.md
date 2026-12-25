# Development Log — Distributed K-mer Counting with Apache Spark

Registro di sviluppo cumulativo del progetto, pensato sia per tracciare decisioni e verifiche reali (`AGENTS.md` §8) sia come materiale di studio per l'esame orale.

Dopo ogni fase completata, aggiungi una nuova sezione `## Fase X — ...` usando il template in fondo al file e aggiorna la tabella **Stato delle fasi**.

- **Specifica funzionale:** [SPEC.md](SPEC.md)
- **Piano architetturale e contratti:** [MASTER_PLAN.md](MASTER_PLAN.md)
- **Principi implementativi:** [AGENTS.md](../AGENTS.md)

---

## Stato delle fasi

| Fase | Stato | Branch / Commit | Note |
|---|---|---|---|
| Setup env | Completato | `21e1396` | `pyproject.toml`, `.python-version`, `uv.lock`, `.gitignore`, `docs/` |
| **Fase 0** — Foundation, contratti e fixture | Completato | `main` (`4033136`) | 10 file creati, 18/18 test verdi (17 in sandbox + 1 Spark locale) |
| **Fase 1** — Data Ingestion (ENA) | Completato | `feat/phase-1-ingestion` (in attesa di commit) | 5 file creati (`ingestion/*`, `tests/test_ingestion.py`), 7/7 test offline + 1/1 test live ENA verdi |
| Fase 2 — Quality & Preprocessing | In corso (branch creato) | `preprocessing` (`4033136`) | `preprocessing/*` |
| Fase 3 — Baseline Engines (DuckDB, Spark SQL, RDD) | Da fare | — | `src/duckdb_engine/*`, `src/spark_sql/*`, `src/spark_rdd/*` |
| Fase 4 — FastKmer-Py (+ Numba) | Da fare | — | `src/fastkmer/*` |
| Fase 5 — Benchmark Framework & Metriche | Da fare | — | `benchmarks/*`, `configs/experiments.yaml` |
| Fase 6 — Genomic Analytics | Da fare | — | `analytics/*` |
| Fase 7 — Dashboard (Streamlit + Plotly) | Da fare | — | `dashboard/*` |
| Stage Cloud — Azure VM, Spark & Storage | Da fare | — | `infrastructure/*`, `configs/azure.yaml` |
| Fase 8 — Integrazione E2E, Esperimenti & Docs | Da fare | — | `main.py`, `tests/test_integration_e2e.py`, `README.md` |

---

## Fase 0 — Foundation, Contratti e Fixture

- **Data:** 2026-12-21
- **Commit di riferimento:** `4033136` (rebase sopra `44a5f40`)

### 1. Obiettivo e ruolo

La Fase 0 non implementa ancora alcun motore di conteggio, né l'ingestion da ENA, né la dashboard. Il suo scopo è creare **la base comune minima** su cui poggiano tutte le fasi successive (Fasi 1–7 e Stage Cloud), in modo che due persone possano lavorare **in parallelo senza conflitti di file** e senza dover aspettare che gli altri moduli siano finiti.

In concreto, la Fase 0 fissa quattro elementi:

1. **Configurazione unica** per separare ambiente locale e futuro cluster Azure (`configs/local.yaml`, `src/common/config.py`).
2. **Contratti condivisi** per percorsi di storage, schemi Parquet e manifest dei dataset (`paths.py`, `schemas.py`, `datasets.py`).
3. **Semantica matematica di riferimento e sessione Spark comune** (`kmer_utils.py`, `spark.py`).
4. **Dati sintetici deterministici e test di contratto** (`tests/fixtures/generate_fixtures.py`, `tests/test_common.py`).

```mermaid
flowchart LR
    YAML["configs/local.yaml"] --> CFG["src/common/config.py"]
    CFG --> PATHS["src/common/paths.py"]
    CFG --> SPARK["src/common/spark.py"]
    PATHS --> SPARK
    PATHS --> DS["src/common/datasets.py"]
    SCHEMAS["src/common/schemas.py"] --> FIX["tests/fixtures/generate_fixtures.py"]
    PATHS --> FIX
    DS --> FIX
    KMER["src/common/kmer_utils.py"] --> FIX
    FIX --> TEST["tests/test_common.py"]
    SPARK --> TEST
```

- **Durante sviluppo e test:** Fasi 1–7 e Stage Cloud restano **scollegate** (ownership esclusiva dei file in `MASTER_PLAN.md` §3.2, input sintetici da `generate_fixtures.py`, motori chiamati con import pigro tramite `run_kmer_count(...)`).
- **A runtime (Fase 8):** le fasi si collegano lungo `Fase 1 (raw/) -> Fase 2 (processed/) -> Fasi 3–4 (run_kmer_count) -> Fasi 5–6 (benchmarks/, sample_counts/, genomic_statistics/) -> Fase 7 (dashboard in sola lettura)`.

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Stile architetturale** | Codice procedurale con funzioni pure e dizionari standard | Facile da leggere, modificare e spiegare all'orale (KISS/YAGNI, `AGENTS.md` §2–4) | Gerarchie di classi, factory, dependency injection, wrapper astrazione storage |
| **Perimetro Fase 0** | Solo i 10 file elencati in `MASTER_PLAN.md` §3.2/§5 | Nessun codice anticipato o fuori scope (`README.md` resta in Fase 8) | Stub vuoti per Fasi 1–7, `tests/conftest.py` prematuro |
| **Risoluzione Java** | Verifica esplicita di `JAVA_HOME` con errore `RuntimeError` se assente/invalida | Comportamento fail-fast e trasparente su macchine diverse (macOS/Linux/Azure) | Auto-rilevazione silenziosa di percorsi Homebrew/sistema o campo `java_home` nel YAML |
| **Gestione percorsi** | Concatenazione esplicita con `/` in `paths.py` | Preserva prefissi URI remoti come `abfss://...` o `file://...` | Usare `pathlib.Path` su tutti i path (corrompe `://` riducendolo a `:/`) |
| **Schemi Parquet** | `SCHEMAS` con `pyarrow.Schema` nativi + `validate_parquet_schema` | Tipi binari esatti (`int32`, `int64`, `float64`, `bool`, `string`) senza avviare JVM/Spark | Dizionari `{colonna: "int64"}` non verificabili direttamente o validazione solo via PySpark |
| **Colonna `run_id` in `sequences`** | Scrivere `run_id` anche *dentro* i file Parquet oltre che nella cartella `run_id=<id>/` | Spark e PyArrow leggono tutte e 4 le colonne senza opzioni `basePath` aggiuntive | Affidarsi alla sola inferenza Hive del path |
| **Validazione schema Parquet** | Disabilitare Hive (`partitioning=None`) e ignorare il flag `nullable` | Verifica le colonne fisiche reali; Spark scrive sempre campi `nullable=true` in Parquet | Confronto stretto di `nullable` (genererebbe falsi errori sui file prodotti da Spark) |
| **Import di `pyspark`** | Import locale dentro `build_spark_session` e duck-typing in `kmer_utils.py` | Chi importa `config`, `paths` o `kmer_utils` non paga il costo di importazione di PySpark | Import globale di `pyspark` in cima ai moduli o in `src/common/__init__.py` |
| **Fixture condivise** | Un solo generatore importabile nei test + CLI opzionale `--output` | Unica fonte di verità per tutti gli schemi §4.2.C, test offline veloci e deterministici | Fixture duplicate e incoerenti nei singoli file `tests/test_*.py` |
| **Lingua** | Codice, commenti, docstring, test e commit in inglese; documentazione in italiano | Requisito di `AGENTS.md` §8–9 (Conventional Commits) | Mescolare italiano e inglese nel codice |

### 3. Dettaglio dei file creati

#### `configs/local.yaml`
Configurazione di default per lo sviluppo locale:
- `storage_root: ./storage` (cartella ignorata da Git in `.gitignore`).
- `spark_event_log_dir: null`: se `null`, `spark.py` usa automaticamente `<storage_root>/results/spark_event_logs`.
- `spark_extra_conf`: imposta `spark.driver.host: "127.0.0.1"` (evita problemi di binding di rete locale su laptop) e `spark.ui.showConsoleProgress: "false"` (output di test pulito).
- `spark`: `master: "local[*]"`, `driver_memory: "2g"`, `executor_memory: "2g"`, `executor_cores: null`, `default_partitions: 4`, `event_log_enabled: true`.
- `duckdb`: `threads: null`, `memory_limit: "4GB"`.

Quando si passerà al cluster Azure (Stage Cloud), basterà passare `configs/azure.yaml` con `spark://10.0.1.7:7077`, il `storage_root` condiviso (NFS o `abfss://...`) ed eventuali opzioni in `spark_extra_conf`, senza modificare i motori.

#### `src/common/__init__.py`
Contiene solo la docstring del package. È intenzionalmente privo di import per evitare di caricare dipendenze non necessarie (come PySpark o PyArrow) a tempo di importazione.

#### `src/common/config.py`
Espone `DEFAULT_CONFIG_PATH = "configs/local.yaml"` e `load_config(config_path=None) -> dict`.
- **Ordine di priorità per individuare il YAML:** argomento esplicito `config_path` -> variabile d'ambiente `KMER_CONFIG` -> `configs/local.yaml`.
- Se il path è relativo e non esiste rispetto alla directory corrente, prova `REPO_ROOT / path` (`Path(__file__).resolve().parents[2]`), così gli script funzionano anche se lanciati da sottodirectory.
- Usa `yaml.safe_load` e verifica che il risultato sia un `dict`.
- Se `KMER_STORAGE_ROOT` è impostata (non vuota), sovrascrive `config["storage_root"]`.
- **Errori espliciti:** `FileNotFoundError` se il file non esiste; `ValueError` se il YAML è vuoto/non-mapping o manca `storage_root`.

#### `src/common/paths.py`
Unico punto di verità per il layout di storage definito in `MASTER_PLAN.md` §4.1.
- `is_remote_uri(path)`: controlla `"://" in str(path)`.
- `join_storage_path(storage_root, *parts)`: concatena i segmenti con `/` ripulendo gli slash ridondanti ma preservando lo schema URI (es. `abfss://container@account.dfs.core.windows.net/root/`). Gestisce correttamente anche il caso limite `"/"`.
- `ensure_local_dir(path)`: crea la directory con `mkdir(parents=True, exist_ok=True)` solo se il path è locale; sulle URI remote restituisce `None`.
- Helper puri per i tre livelli:
  - **Raw:** `raw_sequences_dir`, `raw_metadata_dir`, `ena_runs_path`, `ena_samples_path`, `ingestion_manifest_path`.
  - **Processed:** `processed_samples_dir`, `processed_runs_dir`, `processed_sequences_dir`, `run_sequences_dir(root, run_id)`, `quality_reports_dir`, `dataset_manifest_path(root, dataset_id)`.
  - **Results:** `kmer_counts_dir(root, dataset_id, k, engine)`, `sample_counts_dir(root, dataset_id, k, sample_id)`, `genomic_statistics_dir`, `sample_summary_path`, `kmer_spectrum_path`, `benchmarks_dir`, `experiments_path`, `stages_path`, `spark_event_logs_dir`.

#### `src/common/schemas.py`
Definisce `SCHEMAS: dict[str, pa.Schema]` per tutte le **10 tabelle Parquet** di `MASTER_PLAN.md` §4.2.C:

| Tabella | Colonne | Produttore -> Consumatori |
|---|---:|---|
| `samples` | 7 | Fase 2 -> Fasi 6, 7 |
| `runs` | 8 | Fase 2 -> Fasi 5, 6, 7 |
| `sequences` | 4 | Fase 2 -> Fasi 3, 4, 6 |
| `quality_reports` | 12 | Fase 2 -> Fase 7 |
| `kmer_counts` | 2 | Fasi 3, 4 -> Fase 5, test equivalenza |
| `sample_counts` | 2 | Fase 6 -> Fase 7 |
| `sample_summary` | 8 | Fase 6 -> Fase 7 |
| `kmer_spectrum` | 5 | Fase 6 -> Fase 7 |
| `experiments` | 41 | Fase 5 -> Fase 7 |
| `stages` | 11 | Fase 5 -> Fase 7 |

Funzioni esposte:
- `get_schema(table_name)`: restituisce il `pa.Schema`; se il nome non esiste lancia `KeyError` elencando i nomi validi.
- `validate_parquet_schema(path, table_name)`: legge il file o directory Parquet via `pq.ParquetDataset(str(path), partitioning=None)` e confronta la lista ordinata `[(name, type)]` contro lo schema atteso (ignorando `nullable`). In caso di discrepanza solleva `ValueError` riportando chiaramente colonne mancanti, extra, tipi diversi o ordine errato.

#### `src/common/datasets.py`
Implementa il contratto **Dataset Manifest** (`processed/datasets/<dataset_id>.json`, `MASTER_PLAN.md` §4.2.B) per definire dataset sperimentali (`dev`, `small`, `medium`, ...) come file JSON leggeri senza duplicare GB di sequenze.
- `validate_dataset_manifest(manifest)`: controlla presenza delle 8 chiavi obbligatorie (`dataset_id`, `description`, `run_ids`, `sequence_paths`, `total_compressed_bytes`, `total_uncompressed_bytes`, `total_reads`, `total_bases`), stringhe non vuote e interi `>= 0`.
  - Dettaglio importante: in Python `bool` è una sottoclasse di `int` (`isinstance(True, int)` è `True`), quindi `_is_non_negative_int` esclude esplicitamente `bool`.
- `load_dataset_manifest(path)` / `save_dataset_manifest(manifest, path)`: I/O JSON UTF-8 con validazione.
- `resolve_sequence_paths(manifest, storage_root)`: prefissa ogni path relativo in `sequence_paths` con `storage_root` usando `join_storage_path`, lasciando invariati path assoluti (`os.path.isabs`) e URI remote (`is_remote_uri`).

#### `src/common/kmer_utils.py`
Contiene il **riferimento Python puro** del conteggio dei k-mer canonici (specifica matematica unica contro cui saranno verificati DuckDB, Spark SQL, Spark RDD e FastKmer-Py) e l'helper di equivalenza cross-engine.
- `_validate_k(k)`: impone `1 <= k <= 31` ed esclude `bool` (codifica 2-bit di FastKmer: `2 * 31 = 62 bit`, dentro `uint64` senza overflow).
- `reverse_complement(sequence)`: uppercase, rifiuta caratteri non-`ACGT` con `ValueError`, applica `str.maketrans("ACGT", "TGCA")` e inverte (`[::-1]`).
- `canonical_kmer(kmer)`: restituisce `min(upper, reverse_complement(upper))`.
- `extract_canonical_kmers(sequence, k)`: splitta la sequenza su `[^ACGT]+`. Le basi ambigue (`N` o IUPAC) **non vengono rimosse**, ma spezzano la sequenza evitando k-mer artificiali. I segmenti più corti di `k` vengono ignorati.
- `count_kmers_reference(sequences, k)`: valida `k` anche su iterabile vuoto e accumula con `collections.Counter`, **preservando le read duplicate** (`SPEC.md` §7).
- `assert_kmer_counts_equal(actual, expected)`: accetta `dict[str, int]`, path Parquet, `pyarrow.Table`, `pandas.DataFrame` o `pyspark.sql.DataFrame` (via duck-typing `collect` + `select` per evitare l'import di `pyspark`). Fallisce con `ValueError` su **k-mer duplicati** (`SPEC.md` §13) o conteggi non interi, e con `AssertionError` (fino a 5 esempi per categoria) su differenze di totali, distinti, chiavi o valori.

Esempi verificati nei test:
- `k = 1`, `"acgt"` -> `A` (rc `T`) -> `A`, `C` (rc `G`) -> `C`, `G` (rc `C`) -> `C`, `T` (rc `A`) -> `A` => `["A", "C", "C", "A"]`.
- `k = 3`, `["ATGATGCA", "ATGATGCA", "TGCATCAT"]`:
  - `ATGATGCA`: `{ATG: 2, TCA: 1, ATC: 1, GCA: 2}`.
  - `TGCATCAT` (reverse complement di `ATGATGCA`): `{ATG: 2, TCA: 1, ATC: 1, GCA: 2}`.
  - Totale sulle 3 read (duplicato preservato): `ATG: 6, TCA: 3, ATC: 3, GCA: 6` (somma = `18`).

#### `src/common/spark.py`
Espone `build_spark_session(app_name, config, *, partitions=None, event_log_dir=None, overrides=None)` (`MASTER_PLAN.md` §4.4):
1. `_require_java_home()`: verifica che `JAVA_HOME` sia impostata e contenga `bin/java`, altrimenti solleva `RuntimeError` con esempi per macOS (Homebrew) e Linux.
2. `os.environ.setdefault("PYSPARK_PYTHON", sys.executable)` e `PYSPARK_DRIVER_PYTHON`: forza i worker Spark a usare il Python del `.venv` di `uv` (rispettando eventuali override espliciti).
3. Import pigro di `pyspark.sql.SparkSession`.
4. Applica `appName`, `master` (default `"local[*]"`), memoria driver/executor ed `executor_cores` (se presente).
5. Applica `partitions` (o `default_partitions`) a `spark.sql.shuffle.partitions` e `spark.default.parallelism`.
6. Con `event_log_enabled=true`, risolve `event_log_dir` (`event_log_dir` -> `config["spark_event_log_dir"]` -> `spark_event_logs_dir(storage_root)`), crea la cartella se locale, passa l'URI (`resolve().as_uri()`) e attiva `spark.eventLog.enabled=true`.
7. Applica `spark_extra_conf` e infine `overrides` (massima precedenza).
8. Restituisce `builder.getOrCreate()`.

#### `tests/fixtures/generate_fixtures.py`
Generatore **deterministico** di dati sintetici conformi a tutti i contratti §4.1 e §4.2, pensato per sbloccare in parallelo le Fasi 2–7.
- **API Python:** `generate_all_fixtures(output_root, k=5) -> dict`.
- **CLI opzionale:** `uv run python tests/fixtures/generate_fixtures.py --output ./storage --k 5`.
- **Layer generati:**
  - `raw/`: `SYN_RUN_1.fastq.gz` (7 read valide + 1 header malformato senza `@`) e `SYN_RUN_2.fastq.gz` (5 read valide + 1 mismatch lunghezza sequenza/qualità), compressi con `mtime=0` per MD5 riproducibili; `ena_runs.tsv`, `ena_samples.json`, `ingestion_manifest.json` con MD5 reali.
  - `processed/`: `samples` (3 campioni; `SYN_SAMPLE_3` con `depth=None`, `temperature=None`), `runs` (3 run), `sequences/run_id=SYN_RUN_{1,2,3}/part-0.parquet` con tutte le 4 colonne materializzate (`SYN_RUN_3` con sole `N` e read `< k` -> 0 k-mer validi), `quality_reports` (Phred `40.0` da `'I'` in Phred+33, `invalid_reads`, istogramma lunghezze JSON), `datasets/synthetic_dev.json` con `sequence_paths` relativi.
  - `results/`: `kmer_counts` reference, `sample_counts` (incluso Parquet vuoto conforme allo schema per `SYN_SAMPLE_3`), `sample_summary`, `kmer_spectrum`, `experiments` (`duckdb`, `spark_sql`, `spark_rdd`, `fastkmer` `lpt`/`hash`, scaling `1..4` worker, `OOM` e `TIMEOUT`), `stages`, directory `spark_event_logs/`.

#### `tests/test_common.py`
Suite `pytest` da **18 casi di test**:
1. `config.py` (2): default, override `KMER_CONFIG`/`KMER_STORAGE_ROOT`, errori su file mancante / YAML vuoto / `storage_root` assente.
2. `paths.py` (2 parametrizzati): `./storage` e `abfss://...` (`://` intatto, `ensure_local_dir -> None`).
3. `datasets.py` (6): round-trip, risoluzione path relativi+remoti, errori su chiavi mancanti, negativi, `bool`, stringhe vuote.
4. `kmer_utils.py` (3): `reverse_complement`/`canonical_kmer`, casi limite (`k=1`, `k=31`, `0`, `32`, vuote, `< k`, solo `N`, split `N`, lowercase, duplicate), `assert_kmer_counts_equal` su `dict`, Parquet, `pyarrow.Table`, `pandas.DataFrame` ed errori (`missing`/`extra`/`mismatched`/`duplicate`).
5. `schemas.py` (1): 10 tabelle presenti, schema valido, errori su `int32` vs `int64` e colonna mancante.
6. `spark.py` (2): `RuntimeError` con `JAVA_HOME` assente/invalida; `SparkSession` locale reale con `partitions=2`, `event_log_dir`, `overrides`, `assert_kmer_counts_equal` su `pyspark.sql.DataFrame` e file event log non vuoto.
7. `generate_fixtures.py` (2): tutti i 10 schemi Parquet, MD5 reali dei `.fastq.gz`, invariante `sum(sample_counts) == global_counts`, invariante `sum(frequency * num_distinct_kmers) == total_kmers`, casi `OK`/`OOM`/`TIMEOUT`, smoke test CLI.

Nota di sviluppo: prima del primo run sono stati corretti due valori attesi sbagliati scritti nei test (`["A", "C", "C", "A"]` per `k=1` e `ATG=6, GCA=6` sulle 3 read). Nessun bug in `src/common/`.

### 4. Ambiente e verifiche eseguite

- Python `3.11.15` (`uv`, `.venv`), `pyspark 3.5.10`, `duckdb 2.0.1`, `pyarrow 26.0.1`.
- OpenJDK 17 installato via Homebrew in `/opt/homebrew/opt/openjdk@17` (da esportare in `JAVA_HOME`).

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Test Fase 0 in sandbox | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run pytest tests/test_common.py -v` | PASS (17/18), 1 FAIL atteso da ambiente | Sandbox blocca socket loopback TCP (`PermissionError` in `py4j`). |
| Test Spark locale (loopback consentiti) | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run pytest tests/test_common.py -k test_build_spark_session_local_event_log_and_spark_df_check -v` | **PASS (1/1)** | Config Spark, `overrides`, DataFrame Spark ed event log non vuoto verificati. |
| Smoke test CLI fixture | `uv run python tests/fixtures/generate_fixtures.py --output /tmp/kmer_fixture_smoke --k 5` | **PASS** | `total_kmers=50, distinct_kmers=14`; directory temporanea rimossa. |
| Import moduli condivisi | `uv run python -c "from src.common import config, paths, schemas, datasets, kmer_utils, spark; print('IMPORTS OK')"` | **PASS** | `IMPORTS OK`. |
| Errore `JAVA_HOME` assente | `env -u JAVA_HOME uv run python -c "from src.common.config import load_config; from src.common.spark import build_spark_session; build_spark_session('test', load_config())"` | **PASS** | `RuntimeError` esplicito (`EXIT=1`). |
| Popolamento `./storage` | `uv run python tests/fixtures/generate_fixtures.py --output ./storage` | **NOT RUN** | Opzionale, lasciato non eseguito. |
| Cluster Azure | — | **NOT RUN** | Di competenza dello Stage Cloud. |

### 5. Organizzazione Git e lavoro in due

Cronologia su `main` / `origin/main`:
- `21e1396` — `initial commit`
- `7914b84` / `44a5f40` — commit remoti del collega (`prova.txt`)
- `4033136` — `feat: add phase 0 config, shared contracts, fixtures, and tests` (dopo `git pull --rebase origin main` e push)
- Branch locale attivo creato da `4033136`: `preprocessing` (dedicato alla Fase 2).

Divisione bilanciata suggerita (basata sull'ownership esclusiva di `MASTER_PLAN.md` §3.2):
- **Persona A (Data, Analytics, Dashboard):** Fase 1 (`ingestion/*`), Fase 2 (`preprocessing/*`), Fase 6 (`analytics/*`), Fase 7 (`dashboard/*`).
- **Persona B (Motori, Benchmark, Azure):** Fase 3 (`duckdb_engine`, `spark_sql`, `spark_rdd`), Fase 4 (`fastkmer`), Fase 5 (`benchmarks/*`), Stage Cloud (`infrastructure/*`, `configs/azure.yaml`).
- **Insieme:** Fase 8 (`main.py`, `tests/test_integration_e2e.py`, esperimenti reali, documentazione finale).

**Regola di coordinamento:** nessuno modifica `src/common/` unilateralmente dopo Fase 0; ogni cambio ai contratti condivisi va concordato prima.

### 6. Limiti noti e compromessi

- Le fixture sintetiche coprono **correttezza logica e schemi**, non le prestazioni reali né anomalie dei dati reali ENA / Tara Oceans (da verificare con Fase 1 live e dataset `dev` reale in Fase 8).
- `generate_fixtures.py` ha ~450 righe perché popola tutte le 10 tabelle Parquet di §4.2.C; con lavoro strettamente sequenziale sarebbe superfluo, qui serve a sbloccare le fasi parallele.
- `JAVA_HOME` va esportata manualmente nella shell locale prima di eseguire test o job PySpark.
- `src/common/schemas.py` valida nomi, ordine e tipi delle colonne, non i vincoli semantici sui valori (es. intervalli lat/lon o valori ammessi per `status`).
- `prova.txt` è ancora presente nel repository dai commit iniziali di prova.

### 7. Domande tipiche per l'orale

1. **Perché avete fatto una Fase 0 senza logica di business?**
   Per fissare contratti (schemi Parquet, path, manifest, riferimento k-mer, `SparkSession`) e fixture sintetiche, rompendo le dipendenze tra Fasi 1–7 e permettendo lavoro parallelo senza conflitti Git.
2. **Perché le basi ambigue (`N`) spezzano la sequenza invece di essere rimosse?**
   Rimuoverle unirebbe basi separate nella molecola reale, inventando k-mer falsi. Splittare su `[^ACGT]+` garantisce che ogni k-mer estratto esista davvero.
3. **Perché `k` è limitato a `1 <= k <= 31`?**
   Per coerenza con la codifica 2-bit di FastKmer (`A=00, C=01, G=10, T=11`): 31 basi occupano 62 bit e stanno in un singolo `uint64` senza overflow.
4. **Perché non eliminate le read duplicate?**
   La frequenza di una read riflette l'abbondanza biologica nel campione metagenomico; eliminarla falserebbe i conteggi (`SPEC.md` §7).
5. **Perché usare manifest JSON invece di copiare i Parquet tra dataset?**
   Per evitare di duplicare decine di GB tra `dev`, `small`, `medium` e `large`. I path relativi a `STORAGE_ROOT` rendono lo stesso manifest portabile tra locale e Azure.
6. **Perché `paths.py` usa stringhe e `/` invece di `pathlib.Path`?**
   `pathlib.Path` normalizza `://` in `:/` sulle URI remote come `abfss://...`, rompendo la compatibilità con Azure Data Lake Storage.
7. **Perché `validate_parquet_schema` ignora `nullable` e disabilita Hive?**
   Spark scrive sempre campi `nullable=true` in Parquet; controllarlo causerebbe falsi errori. `partitioning=None` verifica lo schema fisico reale (incluso `run_id`, materializzato dentro il file).
8. **Perché `spark.py` imposta `PYSPARK_PYTHON` e `spark.eventLog.enabled=true`?**
   `PYSPARK_PYTHON` forza gli executor a usare il Python del `.venv` di `uv`. Gli Event Log catturano stage/task/shuffle/spill anche in caso di crash o OOM e alimentano parser metriche (Fase 5) e Spark History Server.

---

## Fase 1 — Data Ingestion (ENA / Tara Oceans)

- **Data:** 2026-12-25
- **Branch / Commit:** `feat/phase-1-ingestion` (in attesa di commit, basato su `87bd8ca`)

### 1. Obiettivo e perimetro

La Fase 1 implementa la pipeline automatizzata di acquisizione dei dati grezzi dal progetto **Tara Oceans** tramite le API dell'European Nucleotide Archive (**ENA**, studi `PRJEB402` e `PRJEB1787`).

- **File di proprietà creati:** `ingestion/__init__.py`, `ingestion/storage.py`, `ingestion/metadata.py`, `ingestion/ena.py`, `tests/test_ingestion.py`. Nessun file di `src/common/` o di altre fasi è stato modificato.
- **Contratti consumati (sola lettura):** `src/common/config.py` (`load_config`) e `src/common/paths.py` (`ena_runs_path`, `ena_samples_path`, `ingestion_manifest_path`, `join_storage_path`, `ensure_local_dir`).
- **Artefatti prodotti (`<STORAGE_ROOT>/raw/`):**
  - `raw/sequences/*.fastq.gz` (single-end o paired-end `_1.fastq.gz`, `_2.fastq.gz`);
  - `raw/metadata/ena_runs.tsv` (elenco run ENA deduplicato per `run_accession`);
  - `raw/metadata/ena_samples.json` (metadati ambientali per `sample_id` pronti per Fase 2);
  - `raw/manifests/ingestion_manifest.json` (registro incrementale conforme a `MASTER_PLAN.md` §4.2.A).
- **Fuori scope:** parsing/QC dei FASTQ, conversione Parquet (Fase 2) e trasferimento verso Azure (Stage Cloud, predisposto tramite l'hook `transfer_file` / `transfer_fn`).

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Protocollo di download** | Normalizzazione URL ENA `ftp://` o senza schema in `https://` via `requests` | Funziona su reti/firewall dove FTP passivo viene bloccato ed evita dipendenze extra (`ftplib`) | Client FTP dedicato |
| **Integrità e sicurezza su disco** | Scrittura su file temporaneo `.part` + verifica MD5 streaming + `replace` atomico | Evita file corrotti o parziali in `raw/sequences/`; in caso di mismatch MD5 cancella `.part` e ritenta | Scrittura diretta sul file finale con controllo MD5 a posteriori |
| **Micro-slice locale (`max_reads`)** | Decompressione gzip incrementale via `zlib.decompressobj(16 + zlib.MAX_WBITS)` e ricompressione delle sole prime `max_reads * 4` righe | Permette di creare dataset `dev` reali da pochi MB in pochi secondi senza scaricare archivi da GB sul PC locale | Scaricare l'intero `.fastq.gz` da ENA e troncarlo localmente |
| **Metadati ambientali Tara Oceans** | Query batch su ENA Portal API (`result=sample`, lotti da 50) + fallback batch su ENA Browser XML | Dalla verifica live su `PRJEB1787` è emerso che il Portal JSON restituisce vuoti `temperature` e `collection_date`, presenti invece nei tag XML `Temperature` ed `Event Date/Time Start` | Usare solo il Portal API (perdendo temperatura e data di campionamento per la dashboard genomica) |
| **Idempotenza e ripresa** | Salvataggio atomico di `ingestion_manifest.json` dopo ogni file trasferito + controllo `is_already_ingested` | Un run interrotto riprende senza riscaricare file già verificati; file completi verificati soddisfano anche richieste slice | Salvare il manifest solo a fine pipeline |
| **Gancio Stage Cloud Azure** | Funzione isolata `transfer_file(...)` in `ingestion/storage.py` iniettabile via parametro `transfer_fn` in `ingest_from_ena` | Sostituibile in una riga dallo Stage Cloud senza toccare logica ENA né introdurre classi astratte/factory (`AGENTS.md` §4) | Gerarchia `StorageBackend` con sottoclassi `LocalBackend` / `AzureBackend` |

### 3. Dettaglio dei file creati / modificati

#### `ingestion/__init__.py`
Contiene la sola docstring di package per mantenere gli import leggeri.

#### `ingestion/storage.py`
Gestisce il trasferimento fisico e il manifest incrementale:
- `normalize_download_url(source_url)`: converte URL FTP o senza schema in HTTPS.
- `compute_md5(path)`: calcola l'MD5 esadecimale a chunk da 64 KB.
- `transfer_file(source_url, dest_path, expected_md5=None, max_reads=None, ...)`: esegue download atomico (`.part` -> rename), retry con backoff lineare, verifica MD5 per download completi (`md5_verified=True`, `truncated_reads=None`) oppure troncamento streaming gzip via `zlib` (`md5_verified=False`, `truncated_reads=<N>`).
- `load_ingestion_manifest`, `save_ingestion_manifest` (scrittura atomica `.json.tmp` -> rename), `is_already_ingested`, `upsert_manifest_entry`, `utc_now_iso`.

#### `ingestion/metadata.py`
Gestisce i metadati ambientali dei campioni ENA:
- `normalize_sample_record(raw, fallback_sample_id=None)`: normalizza token mancanti (`""`, `"not collected"`, `"missing"`, `"NA"`, ecc.) in `None`, estrae valori numerici anche in presenza di unità (`"5 m"`, `"14.5 C"`), rimuove virgolette spurie da `ocean`.
- `fetch_sample_metadata(sample_ids, ...)`: interroga ENA Portal API (`result=sample`, batch da 50) indicizzando sia `sample_accession` sia `secondary_sample_accession`, arricchisce i campi mancanti tramite `_enrich_from_ena_xml` (`https://www.ebi.ac.uk/ena/browser/api/xml/<ids>`) usando `xml.etree.ElementTree` della stdlib e garantisce una voce per ogni `sample_id` richiesto anche se assente su ENA.
- `save_sample_metadata(samples, storage_root)`: merge deduplicato per `sample_id` in `raw/metadata/ena_samples.json`.

#### `ingestion/ena.py`
Orchestra discovery, selezione e download da ENA:
- `fetch_project_runs(project_accession, ...)`: interroga `https://www.ebi.ac.uk/ena/portal/api/filereport` in formato TSV, filtrando i run privi di `fastq_ftp`.
- `save_runs_tsv(runs, storage_root)`: merge deduplicato per `run_accession` in `raw/metadata/ena_runs.tsv`.
- `expand_run_files(run)`: gestisce run single-end e **paired-end** splittando `fastq_ftp`, `fastq_bytes` e `fastq_md5` su `;` con controllo esplicito di coerenza delle lunghezze.
- `select_runs(runs, run_ids=None, max_runs=2, max_file_bytes=None)`: seleziona run espliciti oppure i `max_runs` più piccoli ordinati per byte compressi crescenti.
- `ingest_from_ena(...)` e CLI `main()` (`uv run python -m ingestion.ena --projects PRJEB1787 --max-runs 2 --max-reads 2000`).

#### `tests/test_ingestion.py`
Suite `pytest` da **8 test** (7 offline con HTTP mockato + 1 test live `@pytest.mark.network`):
- Normalizzazione URL, espansione paired-end `;` ed errore su mismatch numero MD5.
- Selezione run espliciti, filtrati per dimensione e ordinamento smallest-first.
- Normalizzazione metadati con valori mancanti, campione assente e arricchimento da XML ENA.
- Mismatch MD5 persistente (retry + pulizia di file target e `.part`) e mismatch transitorio recuperato al secondo tentativo.
- Troncamento streaming `max_reads` con chunk piccoli (verifica decompressione e numero esatto di righe FASTQ).
- Flusso completo paired-end + idempotenza incrementale (secondo run con `0` download e `2` skip).
- Iniezione di `transfer_fn` personalizzato per verificare il gancio Stage Cloud Azure.
- Test live `@pytest.mark.network` su `PRJEB1787` (`max_runs=1`, `max_reads=20`) con controllo manifest §4.2.A e decompressione FASTQ reale.

### 4. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Test unitari offline (HTTP mockato) | `.venv\Scripts\pytest.exe -v -m "not network" tests/test_ingestion.py` | **PASS (7/7)** | 2.76s, zero chiamate di rete. |
| Test live ENA (micro-slice reale) | `.venv\Scripts\pytest.exe -v -m network tests/test_ingestion.py` | **PASS (1/1)** | 43.44s su `PRJEB1787` (20 read reali decompresse e verificate con header `@`/`+`). |
| Verifica live arricchimento XML | `.venv\Scripts\python.exe -c "from ingestion.metadata import fetch_sample_metadata; ..."` | **PASS** | `SAMEA2591098`: `temperature=15.194062`, `collection_date=2009-11-18`, `depth=55.0`. |
| Pulizia file e ownership | `git status -u` | **PASS** | Solo i 5 file di Fase 1 + aggiornamento log. |
| Download dataset `dev` in `./storage` | `uv run python -m ingestion.ena --projects PRJEB1787 --max-runs 2 --max-reads 2000` | **NOT RUN** | Rimandato a quando si popola `./storage` per i test E2E. |

### 5. Limiti noti, bug risolti e compromessi

- **Scoperta e fix su metadati reali ENA:** durante la verifica live su `PRJEB1787` è emerso che l'API `portal/api/search` lascia vuoti `temperature` e `collection_date` per i campioni Tara Oceans. Risolto aggiungendo il fallback batch sull'endpoint XML ufficiale ENA (`browser/api/xml`), verificato live su `SAMEA2591098`.
- **Stringhe `ocean` grezze:** ENA restituisce descrizioni verbosi come `(search radius=5 degree) Marine Ecoregion:Adriatic Sea (MRGID:3314)...`; la Fase 1 salva il dato pulito dalle virgolette senza interpretazioni arbitrarie, demandando la normalizzazione semantica alla Fase 2 (`preprocessing/integration.py`).
- **Verifica MD5 in modalità `max_reads`:** troncando lo stream gzip ai primi `max_reads`, il checksum MD5 dell'archivio completo remoto non può coincidere; il manifest registra esplicitamente `md5_verified=False` e `truncated_reads=<N>` per trasparenza verso la Fase 2.
- **Test live su archivio completo:** la verifica live è stata eseguita sullo slice da 20 read per evitare download di GB in ambiente di sviluppo; il percorso full-download con verifica MD5 è coperto dai test offline.

### 6. Domande tipiche per l'orale

- **Come gestite il download incrementale evitando file corrotti o duplicati?**
  Ogni file viene scaricato su un file temporaneo `.part`, verificato con MD5 (in modalità completa) e spostato atomicamente sul path definitivo solo a verifica superata; il manifest `ingestion_manifest.json` viene aggiornato dopo ogni file. Al rilancio, `is_already_ingested` verifica presenza, dimensione e stato nel manifest e salta i file già acquisiti.
- **Perché in modalità `max_reads` non scaricate prima l'intero `.fastq.gz`?**
  I run Tara Oceans possono pesare diversi GB ciascuno. Decomprimendo lo stream HTTP al volo con `zlib.decompressobj` e chiudendo la connessione dopo `max_reads * 4` righe, si trasferiscono solo pochi MB per costruire un micro-dataset `dev` reale.
- **Come si collega la Fase 1 al futuro trasferimento su Azure senza riscrivere il client ENA?**
  Tutta la logica di trasferimento è isolata in `ingestion/storage.py` (`transfer_file`) e passata tramite parametro `transfer_fn` a `ingest_from_ena`. Nello Stage Cloud basterà passare `ingestion/azure_transfer.py` mantenendo invariati discovery, metadati, paired-end e manifest.
- **Come gestite i run paired-end di ENA?**
  ENA restituisce i due file concatenati con `;` nei campi `fastq_ftp`, `fastq_bytes` e `fastq_md5`. `expand_run_files` li separa verificando che le lunghezze coincidano e produce due voci distinte nel manifest (`_1.fastq.gz` e `_2.fastq.gz`) legate allo stesso `run_id` e `sample_id`.

---

## Template per le fasi successive

Copia e compila questa sezione al termine di ogni nuova fase:

```markdown
## Fase X — <Titolo>

- **Data:** YYYY-MM-DD
- **Branch / Commit:** `<branch>` (`<hash>`)

### 1. Obiettivo e perimetro
Cosa fa la fase, quali file tocca e quali contratti consuma/produce.

### 2. Decisioni progettuali e alternative scartate
| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| ... | ... | ... | ... |

### 3. Dettaglio dei file creati / modificati
Elenco sintetico di moduli, funzioni principali e logica non ovvia.

### 4. Verifiche eseguite
| Verifica | Comando | Esito (PASS/FAIL/NOT RUN) | Note |
|---|---|---|---|
| ... | ... | ... | ... |

### 5. Limiti noti, bug risolti e compromessi
Eventuali problemi incontrati e come sono stati risolti.

### 6. Domande tipiche per l'orale
- **Domanda?** Risposta sintetica basata sulle evidenze della fase.
```
