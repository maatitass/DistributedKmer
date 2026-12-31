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
| **Fase 1** — Data Ingestion (ENA) | Completato | `main` (`dc4586a`, fix `c81cd1d`, `8ad053c`) | 5 file creati (`ingestion/*`, `tests/test_ingestion.py`), integrata e verificata live con Fase 2 (fallback HTTP incluso) |
| **Fase 2** — Quality & Preprocessing | Completato | `main` (`4f6cf12`, fix `c81cd1d`) | 6 file creati (`preprocessing/*`, `tests/test_preprocessing.py`), verificata E2E su dati reali ENA |
| **Fase 3** — Baseline Engines (DuckDB, Spark SQL, RDD) | Completato | `feat/phase-3-baselines` (`b5363e1`, fix `83bec82`) | 6 file motori (`duckdb_engine`, `spark_sql`, `spark_rdd`) + `tests/test_baselines.py` + fix Windows `java.exe` in `spark.py`, 44/44 test verdi (`test_baselines` + `test_common`) |
| **Fase 4** — FastKmer-Py (+ Numba) | Completato | `feat/phase-4-fastkmer` (`ff1f76a`, `89096fb`, `cbad51d`, refactor `1dba76e`) | 9 file in `src/fastkmer/*` + `tests/test_fastkmer.py`, 49/49 test verdi + 31/31 regressione + E2E reale su `dev` (5915/5644) |
| **Fase 5** — Benchmark Framework & Metriche | Completato | `feat/phase-5-benchmarks` (`0e717df`, `4a10888`, `6df79d6`, fix `576a369`) | `benchmarks/*`, `configs/experiments.yaml`, `tests/test_benchmarks.py`; 7/7 test verdi + 87/87 regressione + E2E reale `dev` (`fastkmer` `lpt`/`hash`, `5915`/`5644`) |
| Fase 6 — Genomic Analytics | Da fare | — | `analytics/*` |
| Fase 7 — Dashboard (Streamlit + Plotly) | Da fare | — | `dashboard/*` |
| Stage Cloud — Azure VM, Spark & Storage | Implementato (da verificare su Azure) | `main` | `infrastructure/*`, `configs/azure.yaml` (NFS + NVMe effimeri su `MAURINOHDPLA-RG`) |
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
- **Branch / Commit:** `feat/phase-1-ingestion` (`d5b9ff9`, basato su `87bd8ca`)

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

## Fase 2 — Data Quality, Integration & Preprocessing

- **Data:** 2026-12-23
- **Branch / Commit:** `preprocessing` (`4f6cf12`, diramato da `main`)

### 1. Obiettivo e ruolo

La Fase 2 implementa lo strato di **validazione, controllo qualità, riconciliazione dei metadati ambientali e conversione in Parquet** che trasforma i file grezzi del livello `raw/` (prodotti dalla Fase 1 o dalle fixture sintetiche di Fase 0) nel livello `processed/` pronto per essere letto da tutti i motori di conteggio (DuckDB, Spark SQL, Spark RDD, FastKmer-Py) e dalla dashboard genomica.

In concreto, la Fase 2 copre cinque responsabilità distinte:

1. **Parsing FASTQ streaming e validazione strutturale** (`preprocessing/fastq.py`): legge file `.fastq.gz` (o `.fastq`) 4 righe per volta a memoria costante, normalizza le sequenze in uppercase e scarta i record malformati o troncati preservando basi ambigue e read duplicate.
2. **Calcolo delle metriche di qualità (QC)** (`preprocessing/quality.py`): accumula in streaming lunghezze, basi ambigue, Phred+33 medio e istogramma delle lunghezze per singolo run.
3. **Riconciliazione dei metadati ambientali** (`preprocessing/integration.py`): normalizza `raw/metadata/ena_samples.json` (gestendo valori mancanti e alias ENA piatti) e garantisce che ogni `sample_id` referenziato dai run compaia in `processed/samples/samples.parquet`.
4. **Conversione Parquet e creazione dataset manifest** (`preprocessing/conversion.py`): scrive `processed/sequences/run_id=<id>/part-0.parquet` a chunk tramite `ParquetWriter`, aggrega run single-end e paired-end in `runs.parquet` e `quality_reports.parquet`, costruisce i manifest JSON portabili (`processed/datasets/<dataset_id>.json`) ed espone una CLI autonoma.
5. **Verifica isolata su fixture Fase 0** (`tests/test_preprocessing.py`): verifica tutti gli schemi Parquet §4.2.C, i casi limite richiesti da `MASTER_PLAN.md` §5 e l'equivalenza matematica dei k-mer rispetto a `count_kmers_reference`.

```mermaid
flowchart LR
    IM["raw/manifests/ingestion_manifest.json"] --> CONV["preprocessing/conversion.py"]
    FQ["raw/sequences/*.fastq.gz"] --> FASTQ["preprocessing/fastq.py"]
    FASTQ --> QUAL["preprocessing/quality.py"]
    FASTQ --> CONV
    META["raw/metadata/ena_samples.json"] --> INT["preprocessing/integration.py"]
    INT --> CONV

    COMMON["src/common/{config,paths,schemas,datasets}"] -. "read-only" .-> CONV
    COMMON -. "read-only" .-> INT

    CONV --> SEQ["processed/sequences/run_id=ID/part-0.parquet"]
    CONV --> RUNS["processed/runs/runs.parquet"]
    CONV --> QC["processed/quality_reports/quality_reports.parquet"]
    INT --> SMP["processed/samples/samples.parquet"]
    CONV --> DS["processed/datasets/DATASET_ID.json"]
```

- **Isolamento di Fase 2:** nessuno dei file di Fase 0 (`src/common/*`, `configs/*`, `tests/fixtures/*`) è stato modificato; i test copiano solo `raw/` dalle fixture di Fase 0 in una directory temporanea e rigenerano l'intero strato `processed/` da zero.
- **Collegamento a valle (Fasi 3–7 e Fase 8):** i motori di Fase 3 e Fase 4 leggono `processed/sequences/run_id=<id>/` tramite `resolve_sequence_paths(manifest, storage_root)`; Fase 6 usa `runs/` e `samples/`; Fase 7 (Genomic Analytics) legge `quality_reports/` e `samples/`.

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Motore di esecuzione** | Streaming Python puro (`gzip` + `pyarrow.parquet.ParquetWriter` a chunk) | RAM costante anche su file multi-GB, zero overhead JVM/Spark, esecuzione immediata su locale, NFS e `blobfuse2` | PySpark RDD/DataFrame (i `.fastq.gz` non sono splittabili da Hadoop/Spark: 1 file = 1 task, con avvio pesante) |
| **Lettura binaria FASTQ** | Apertura in modalità `"rb"` con `readline()` e decodifica ASCII per record | Permette di sommare `len(raw_line)` ottenendo `file_size_uncompressed` esatto al byte senza rileggere il file | Apertura in testo `"rt"` (non misura i byte reali dei line ending né corrisponde al payload grezzo) |
| **Run paired-end (`_1`/`_2`)** | Raggruppamento delle voci di `ingestion_manifest.json` per `run_id` | Produce un solo `processed/sequences/run_id=<id>/part-0.parquet` e 1 riga aggregata in `runs` e `quality_reports` (URL e checksum uniti con `;`) | Assumere 1 solo file per `run_id` (incompatibile con run paired-end Tara Oceans di Fase 1) |
| **Filtri Phred / lunghezza** | Nessun filtro con drop di default; solo validazione strutturale FASTQ + metriche QC | Mantiene intatti i dati scientifici e codice semplice da prototipo (`AGENTS.md` §4, taglio YAGNI concordato) | Soglie Phred/lunghezza hardcoded o framework di filtraggio configurabile |
| **Normalizzazione sequenze** | Uppercase con preservazione di basi ambigue IUPAC (`ACGTNRYSWKMBDHV`) e read duplicate | Coerente con `SPEC.md` §7 e `MASTER_PLAN.md` §2; rimuovere le `N` creerebbe k-mer artificiali inesistenti | Rimozione delle basi `N` o deduplicazione delle read |
| **Calcolo veloce QC** | `str.count` per `A/C/G/T` + `sum(quality.encode("ascii")) - 33 * len(quality)` | Esegue i loop sui caratteri in C dentro CPython restando codice Python standard di 2 righe | Loop Python carattere-per-carattere `sum(ord(c) - 33 for c in quality)` (molto più lento su milioni di read) |
| **Metadati ambientali** | JSON piatto (`ena_samples.json`) + alias ENA base (`sample_accession`, `lat`/`lon`, `marine_region`) e sentinelle `NA`/`not collected` → `null` | Semplice e allineato alle fixture di Fase 0; i `sample_id` del manifest assenti dai metadati ricevono una riga con campi `null` così i join a valle non li perdono | Parser XML BioSamples annidato, conversione unità complesse o cross-check rigido su `ena_runs.tsv` |
| **Integrità e MD5** | Fail-fast su file mancante o `.fastq.gz` corrotto; MD5 ricalcolato solo con `verify_md5=True` oppure quando `md5_verified=False` e `truncated_reads is None` | Evita doppia scansione su GB già verificati in Fase 1, gestisce correttamente gli slice troncati `dev` e impedisce Parquet parziali corrotti | Ricalcolo MD5 forzato sempre oppure skip silenzioso dei file corrotti |
| **Idempotenza riscrittura** | Rimozione dei vecchi `*.parquet` in `run_id=<id>/` prima di scrivere `part-0.parquet` e rigenerazione pulita di `runs`/`quality_reports`/`samples` | Deterministico, zero righe duplicate tra riesecuzioni, nessuna logica complessa di merge incrementale | Upsert/merge incrementale su `runs.parquet` e `quality_reports.parquet` |
| **Colonna `run_id` fisica** | Materializzare tutte e 4 le colonne (`read_id`, `run_id`, `sample_id`, `sequence`) dentro `part-0.parquet` | Rispetta `validate_parquet_schema(..., partitioning=None)` e consente lettura diretta da DuckDB, PyArrow e Spark senza opzioni Hive | Scrivere solo 3 colonne affidandosi al nome cartella `run_id=<id>/` |

### 3. Dettaglio dei file creati

#### `preprocessing/__init__.py`
Contiene solo la docstring del package, coerentemente con `src/common/__init__.py`, evitando import eager di `pyarrow` quando non necessari.

#### `preprocessing/fastq.py`
Parser streaming puro per file `.fastq.gz` e `.fastq` non compressi (`93` righe):
- `IUPAC_BASES = frozenset("ACGTNRYSWKMBDHV")`: definisce l'alfabeto nucleotidico ammesso (basi canoniche + codici di ambiguità IUPAC).
- `validate_fastq_record(header, sequence, separator, quality) -> tuple[str, str, str] | None`:
  - Verifica che `header` inizi con `"@"` e prende come `read_id` il primo token separato da spazi dopo `"@"` (es. `@ERR598947.1 length=101` → `ERR598947.1`).
  - Verifica `separator.startswith("+")`, sequenza non vuota e `len(sequence) == len(quality)`.
  - Controlla che la stringa qualità rientri nel range ASCII stampabile Phred+33 (`'!'` = 33 fino a `'~'` = 126).
  - Converte la sequenza in uppercase e rifiuta caratteri estranei a `IUPAC_BASES` (es. cifre o simboli). Restituisce `(read_id, sequence_upper, quality)` oppure `None`.
- `iter_fastq_records(file_path)`:
  - Solleva `FileNotFoundError` se il file non esiste; sceglie `gzip.open` se il nome termina con `.gz`, altrimenti `open`, sempre in modalità binaria `"rb"`.
  - Legge 4 righe per volta e somma i byte grezzi (`raw_bytes`). Se il file termina con un record incompleto (< 4 righe) o contiene byte non-ASCII, emette `(None, raw_bytes)`.
  - Intercetta `(gzip.BadGzipFile, EOFError, zlib.error)` su tutto il blocco `with` (includendo il controllo CRC in chiusura) e li converte in un `ValueError` esplicito con il percorso del file.

#### `preprocessing/quality.py`
Accumulatore streaming procedurale delle statistiche QC per singolo run (`93` righe):
- `count_ambiguous_bases(sequence)`: calcola `len(upper) - (upper.count("A") + upper.count("C") + upper.count("G") + upper.count("T"))`.
- `sum_phred_scores(quality)`: calcola `sum(quality.encode("ascii")) - 33 * len(quality)` in Phred+33 (es. `'I'` = ASCII 73 → punteggio `40`; `'5'` = ASCII 53 → punteggio `20`).
- `init_quality_stats(run_id, sample_id)`, `update_quality_stats(stats, sequence, quality)` e `record_invalid_read(stats)`: aggiornano contatori scalari e `Counter()` delle lunghezze su un semplice `dict` mutabile, riutilizzabile trasparentemente su più file di uno stesso run paired-end.
- `finalize_quality_report(stats)`: restituisce un dizionario con esattamente le 12 colonne di `SCHEMAS["quality_reports"]`. Calcola `mean_phred_score` pesata per base (`phred_sum / total_bases`) e serializza `length_histogram_json` con chiavi ordinate per lunghezza intera crescente. Se `valid_reads == 0`, restituisce `0` / `0.0` / `"{}"` evitando divisioni per zero.

#### `preprocessing/integration.py`
Normalizzazione e riconciliazione dei metadati ambientali dei campioni (`145` righe):
- `_MISSING_VALUES`: insieme di sentinelle case-insensitive mappate a `None` (`""`, `"na"`, `"n/a"`, `"null"`, `"none"`, `"nan"`, `"not collected"`, `"not applicable"`, `"missing"`).
- `_clean_str` e `_clean_float`: ripuliscono stringhe e convertono interi/float finiti (`math.isfinite`) o stringhe numeriche (es. `"-10.5"`), rifiutando `bool` e valori non numerici senza far fallire l'intera tabella.
- `normalize_sample_record(raw)`: mappa lo schema piatto delle fixture e gli alias ENA più comuni (`sample_accession`, `marine_region`/`geographic_location`/`environment_biome`, `lat`, `lon`) alle 7 colonne di `SCHEMAS["samples"]`. Solleva `ValueError` se manca `sample_id`.
- `load_and_reconcile_samples(samples_json_path, required_sample_ids=None)`: carica `ena_samples.json`, deduplica per `sample_id` preservando l'ordine e inserisce righe con campi ambientali `None` per eventuali `sample_id` presenti nei run processati ma assenti dal JSON.
- `write_samples_table(sample_rows, output_dir)`: scrive `<output_dir>/samples.parquet` applicando `get_schema("samples")`.

#### `preprocessing/conversion.py`
Orchestrazione della conversione FASTQ → Parquet, costruzione dei dataset manifest e CLI standalone (`413` righe):
- `load_ingestion_manifest(manifest_path)`: valida la presenza della lista non vuota `"runs"` e dei campi obbligatori `run_id`, `sample_id`, `local_rel_path`.
- `_should_verify_md5(entry, verify_md5)` e `_compute_file_md5(file_path)`: calcola l'MD5 in streaming a chunk da 1 MB solo se `verify_md5=True` oppure se `md5_verified=False` su file non troncati (`truncated_reads is None`).
- `convert_run_to_parquet(run_id, sample_id, manifest_entries, storage_root, *, chunk_size=50_000, verify_md5=False)`:
  - Verifica esistenza e (se richiesto) MD5 di tutti i file del run prima di toccare la directory di output.
  - Ripulisce eventuali `*.parquet` preesistenti in `processed/sequences/run_id=<run_id>/` e apre `pq.ParquetWriter` su `part-0.parquet` con `get_schema("sequences")`.
  - Bufferizza fino a `chunk_size` read valide alla volta e fa flush a blocchi con `_flush_sequence_chunk`. Se `valid_reads == 0`, scrive comunque una tabella vuota con schema valido.
  - In caso di eccezione durante la lettura (es. `.fastq.gz` corrotto), chiude il writer ed elimina il file `part-0.parquet` parziale prima di rilanciare l'errore.
  - Restituisce `(run_row, quality_row)` con somme aggregate sui file paired-end e `source_url`/`checksum` uniti tramite `";"`.
- `build_dataset_manifest(storage_root, dataset_id, run_ids=None, description="")`: legge `processed/runs/`, seleziona tutti i run o il sottoinsieme richiesto (errore `ValueError` su `run_id` sconosciuti o selezione vuota), calcola i totali esatti di byte compressi, non compressi, read e basi, scrive `sequence_paths` relativi (`processed/sequences/run_id=<id>`) e salva con `src.common.datasets.save_dataset_manifest`.
- `run_preprocessing_pipeline(...)`: raggruppa il manifest per `run_id` (controllando coerenza di `sample_id` per run paired-end), converte ogni run, scrive `runs.parquet`, `quality_reports.parquet` e `samples.parquet`, e genera opzionalmente il dataset manifest.
- CLI `python -m preprocessing.conversion`: supporta `--config`, `--storage-root`, `--chunk-size`, `--verify-md5`, `--dataset-id`, `--description`, `--run-ids`.

#### `tests/test_preprocessing.py`
Suite `pytest` da **6 casi di test** (`367` righe) eseguiti interamente in `tmp_path`:
1. `test_fastq_parser_valid_invalid_truncated_and_corrupt`: verifica validazione header `@`, separatore `+`, mismatch lunghezza, caratteri non-IUPAC, record troncato a EOF, uppercase, preservazione `N` e read duplicate, conteggio esatto dei byte non compressi e `ValueError` su `.fastq.gz` corrotto.
2. `test_quality_stats_metrics_and_empty_run`: verifica `ambiguous_bases`, `mean_phred_score` pesata (`(4*40 + 6*20) / 10 = 28.0`), `min/mean/max_read_length`, `length_histogram_json` e comportamento sicuro con `valid_reads == 0`.
3. `test_integration_reconcile_flat_aliases_and_missing_values`: verifica alias piatti ENA (`sample_accession`, `lat`, `lon`, `marine_region`), stringhe numeriche e sentinelle mancanti (`"NA"`, `"not collected"`, `""`) → `None`, `sample_id` non presente nel JSON → riga `null` e `validate_parquet_schema(..., "samples")`.
4. `test_pipeline_on_phase0_raw_fixtures_schemas_and_kmer_equivalence`: isola solo `raw/` generato da `generate_all_fixtures`, esegue `run_preprocessing_pipeline(..., chunk_size=3, dataset_id="dev_test")`, valida tutti e 4 gli schemi Parquet (`samples`, `runs`, `quality_reports`, `sequences`), verifica i numeri esatti di QC (`SYN_RUN_1`: `7` valide / `1` invalida / `3` basi ambigue / Phred `40.0`; `SYN_RUN_2`: `5` valide / `1` invalida / `6` basi ambigue / Phred `40.0`), verifica `total_reads=12`, `total_bases=110` e `total_uncompressed_bytes > total_compressed_bytes > 0`, e confronta i k-mer (`k=5`) contro `count_kmers_reference` tramite `assert_kmer_counts_equal`.
5. `test_paired_end_run_aggregation_empty_run_and_md5_check`: verifica raggruppamento paired-end (`PAIR_1_1.fastq.gz` + `PAIR_1_2.fastq.gz` → 1 solo `run_id=PAIR_1/`, 1 riga aggregata in `runs` e `quality_reports`, Phred medio `30.0`, URL e MD5 uniti con `;`), errore su MD5 alterato con `verify_md5=True` e run con `0` read valide che produce Parquet vuoto valido.
6. `test_build_dataset_manifest_subset_errors_and_cli_smoke`: verifica esecuzione end-to-end della CLI `python -m preprocessing.conversion --run-ids SYN_RUN_1` e `ValueError` su `run_id` inesistente in `build_dataset_manifest`.

### 4. Ambiente e verifiche eseguite

- Python `3.11.15` (`uv`, `.venv`), `pyarrow 26.0.1`, `duckdb 2.0.1`, `pytest 9.2.0`.

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Test Fase 2 | `uv run pytest tests/test_preprocessing.py -v` | **PASS (6/6)** | Completato in `2.66s`: schemi §4.2.C, QC, paired-end, MD5, 0-valid-reads, equivalenza k-mer e CLI verdi. |
| Regressione Fase 0 (sandbox) | `uv run pytest tests/test_common.py -k "not test_build_spark_session_local" -v` | **PASS (17/17)** | Nessun contratto condiviso modificato o rotto (`1.13s`). |
| Test Spark locale Fase 0 | `test_build_spark_session_local_event_log_and_spark_df_check` | **NOT RUN** | Sandbox blocca loopback TCP; `src/common/` non toccato (già PASS in Fase 0). |
| Smoke test CLI + lettura DuckDB | `uv run python -m preprocessing.conversion --storage-root /tmp/kmer_p2_smoke --dataset-id smoke_dev` + `SELECT run_id, count(*) FROM '.../sequences/run_id=*/*.parquet'` | **PASS** | Output CLI: `Preprocessed 2 run(s) and 3 sample(s)`; DuckDB legge `[('SYN_RUN_1', 7), ('SYN_RUN_2', 5)]` senza opzioni Hive. Cartelle `/tmp` rimosse a fine check. |
| Dati reali ENA / Tara Oceans | — | **NOT RUN** | Fase 1 (`ingestion/*`) non ancora implementata. |

### 5. Limiti noti e compromessi

- La lettura/scrittura usa `PyArrow` su filesystem locale/POSIX (`./storage`, NFS `/mnt/kmer_storage`, `blobfuse2`); non supporta URI `abfss://` dirette senza mount POSIX.
- `integration.py` si aspetta che Fase 1 scriva `raw/metadata/ena_samples.json` come lista di dizionari piatti coerenti con le fixture di Fase 0 (o con alias ENA standard `sample_accession`, `lat`, `lon`, `marine_region`, `geographic_location`, `environment_biome`); eventuali formati XML/annidati dovranno essere appiattiti in Fase 1.
- Nessun filtro qualitativo Phred o lunghezza minima con scarto di read: scelta intenzionale (KISS/YAGNI) per preservare i dati grezzi validi e non introdurre parametri non richiesti.
- La pipeline rigenera `runs.parquet`, `quality_reports.parquet` e `samples.parquet` a partire da `ingestion_manifest.json` senza merge incrementali sui Parquet preesistenti (idempotente rispetto all'intero manifest).
- La verifica su dati reali multi-GB di Tara Oceans e la lettura Spark dei Parquet prodotti restano da eseguire dopo Fase 1 e nell'integrazione di Fase 8.

### 6. Domande tipiche per l'orale

1. **Perché il preprocessing usa Python streaming + `ParquetWriter` invece di PySpark?**
   I file `.fastq.gz` sono compressi con gzip e quindi non splittabili tra più task Spark (un file finisce comunque su un singolo executor). Con Python binario + `ParquetWriter` a chunk si elaborano file da molti GB in RAM costante, senza overhead JVM e producendo Parquet identici per tutti i motori a valle.
2. **Perché aprite i file FASTQ in modalità binaria (`"rb"`) invece che testuale (`"rt"`)?**
   Per sommare esattamente i byte decompressi letti (`len(line)` inclusi i terminatori `\n`/`\r\n`), popolando `file_size_uncompressed` in `runs.parquet` e `total_uncompressed_bytes` nel dataset manifest senza dover decomprimere il file una seconda volta.
3. **Come calcolate il `mean_phred_score` e perché è pesato per base?**
   In Phred+33 il punteggio di ogni base è `ord(char) - 33` (es. `'I'` = 73 → 40). Usando `sum(quality.encode("ascii")) - 33 * len(quality)` la somma gira in C ed è molto veloce; dividere la somma totale per `total_bases` pesa correttamente read di lunghezze diverse.
4. **Come gestite basi ambigue (`N`/IUPAC) e read duplicate durante il preprocessing?**
   Le basi ambigue vengono contate nel campo `ambiguous_bases` del report QC ma **preservate** in `sequence` (rimuoverle unirebbe nucleotidi non adiacenti generando k-mer artificiali); i motori di conteggio spezzano poi la sequenza sulle basi non-`ACGT`. Le read duplicate vengono preservate perché la loro frequenza riflette l'abbondanza biologica (`SPEC.md` §7).
5. **Come vengono gestiti i run paired-end (`_1.fastq.gz`, `_2.fastq.gz`)?**
   `conversion.py` raggruppa le voci di `ingestion_manifest.json` per `run_id`: entrambi i file vengono streammati nello stesso `processed/sequences/run_id=<id>/part-0.parquet` e producono una sola riga aggregata in `runs.parquet` e `quality_reports.parquet` (sommando dimensioni, read e basi, e unendo `source_url` e `checksum` con `;`).
6. **Perché l'MD5 non viene ricalcolato sempre su tutti i file, e che ruolo ha `truncated_reads`?**
   Fase 1 verifica già l'MD5 al download; ricalcolarlo sempre rileggerebbe inutilmente decine di GB. Viene quindi verificato solo se richiesto (`verify_md5=True`) o se `md5_verified=False` su file non troncati (`truncated_reads is None`), evitando falsi errori sui micro-dataset `dev` creati troncando file ENA.
7. **Cosa succede se un `.fastq.gz` è corrotto o se un run ha `0` read valide?**
   Su un `.fastq.gz` corrotto (`BadGzipFile`/`EOFError`/`zlib.error`), la pipeline fallisce subito (`ValueError`) e rimuove il `part-0.parquet` parziale per non lasciare dati corrotti su disco. Se invece un run ha `0` read valide, viene scritto comunque un file Parquet vuoto con lo schema `sequences` corretto e metriche lunghezza/Phred a `0`.
8. **Perché `sequence_paths` nel dataset manifest contiene percorsi relativi e non assoluti?**
   Così lo stesso file `processed/datasets/<dataset_id>.json` rimane portabile tra `./storage` in locale e lo storage condiviso Azure (`/mnt/kmer_storage`), risolvendo i path a runtime con `resolve_sequence_paths(manifest, storage_root)`.

---

## Integrazione Fase 1 + Fase 2 — Verifica E2E, Bug Fix & Audit

- **Data:** 2026-12-27 / 2026-12-28
- **Branch / Commit:** `main` (`dc4586a` merge Fase 1 → `c81cd1d` fix integrazione → `8ad053c` fallback HTTP ENA)

### 1. Obiettivo e perimetro

Dopo il merge della Fase 1 in `main` (`dc4586a`), è stata verificata l'integrazione reale tra `ingestion/` e `preprocessing/` (sia offline che live contro ENA `PRJEB1787`) ed è stato eseguito un audit dei due package rispetto ad `AGENTS.md`.

### 2. Bug individuati e risolti (`c81cd1d`, `8ad053c`)

| Area | Bug osservato | Fix applicato | File modificati |
|---|---|---|---|
| **Metadati `ocean` live ENA** | Su `SAMEA2622097` (live ENA `PRJEB1787`), `marine_region` era vuoto e `ingestion/metadata.py` faceva fallback su `location` (`"13.0023 S 95.9759 W"`, coordinate), bloccando l'arricchimento XML. Inoltre `preprocessing/integration.py` faceva fallback su `environment_biome` (`"marine biome (ENVO:00000447)"`) e non puliva le stringhe ENA verbosi con `MRGID`. | Rimossi fallback impropri su `location`, `environment_feature` ed `environment_biome`; aggiunto match XML su `PRIMARY_ID`/`SECONDARY_ID`/`EXTERNAL_ID`; aggiunto `_clean_ocean` in Fase 2 (es. `(search radius=5 degree) Marine Ecoregion:Adriatic Sea (MRGID:3314), ...` → `"Adriatic Sea"`) e allineati i token mancanti tra le due fasi. | `ingestion/metadata.py`, `preprocessing/integration.py` |
| **`--verify-md5` su slice troncati** | `preprocessing.conversion --verify-md5` verificava `md5_expected` (MD5 dell'archivio completo remoto) anche sugli slice creati con `--max-reads`, causando sempre `ValueError: MD5 mismatch`. | `_should_verify_md5` salta sempre le voci con `truncated_reads is not None`; confronto MD5 normalizzato in lowercase. | `preprocessing/conversion.py` |
| **Gzip multi-membro / BGZF con `--max-reads`** | `_download_truncated_fastq_gz` usava un singolo `zlib.decompressobj` senza gestire `eof`/`unused_data`, interrompendo la decompressione alla fine del primo membro gzip (es. archivi BGZF). | Reset del `decompressobj` su `decompressor.eof` continuando sui byte di `unused_data` finché non si raggiungono `max_reads * 4` righe. | `ingestion/storage.py` |
| **Porta 443 chiusa su mirror EBI (`8ad053c`)** | Il 28/12 `ftp.sra.ebi.ac.uk` (`hl-xfer-public.ebi.ac.uk`) rifiutava connessioni su HTTPS (`ConnectionRefusedError` su porta 443) pur servendo i file su HTTP (`200 OK` su porta 80). | Estratto `_download_once` in `transfer_file`: su `requests.ConnectionError` con URL originariamente `ftp://` o senza schema fa fallback automatico `https://` → `http://` (mai downgrade su URL `https://` espliciti). | `ingestion/storage.py` |

Aggiunti test di regressione mirati in `tests/test_ingestion.py` e `tests/test_preprocessing.py` per tutti e quattro i casi.

### 3. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Suite offline (`common`, `ingestion`, `preprocessing`) | `.venv/bin/pytest -v -m "not network" -k "not test_build_spark_session_local_event_log_and_spark_df_check" tests/test_common.py tests/test_ingestion.py tests/test_preprocessing.py` | **PASS (30/30)** | Inclusi i test di regressione di `c81cd1d` e `8ad053c` (13/13 ri-verificati dopo `8ad053c`). |
| E2E live ENA → Preprocessing in `./storage` (2 run reali + idempotenza + DuckDB) | `.venv/bin/python -m ingestion.ena --projects PRJEB1787 --max-runs 2 --max-reads 20 --query-limit 25` → `.venv/bin/python -m preprocessing.conversion --dataset-id dev --verify-md5 --description "Real Tara Oceans dev slice"` + query DuckDB e `count_kmers_reference(..., k=21)` | **PASS** | `ERR599063` saltato (`skipped=2`), `ERR599067` scaricato via fallback HTTP (`downloaded=2`); 5 percorsi Parquet validi; `SAMEA2622097` → `ocean=None`, `SAMEA2622362` → `ocean="Eastern Galapagos Islands"`; join DuckDB diretto OK (`80` read, `7619` basi, `7` ambigue); `k=21` reference: `5915` totali / `5644` distinti. |
| Test Spark locale Fase 0 | `test_build_spark_session_local_event_log_and_spark_df_check` | **NOT RUN** | `src/common/` invariato. |

### 4. Esito audit `AGENTS.md`

- **Conforme** su KISS/YAGNI, struttura piatta e coesa, 0 classi/astrazioni superflue nei moduli di produzione, solo dipendenze già presenti in `pyproject.toml`, codice/commenti/test/commit in inglese, nessuna modifica a `src/common/`, nessuna credenziale esposta, commit atomici con staging selettivo (`c81cd1d`, `8ad053c`, pushati su `origin/main`).
- **Nota minore:** in `ingestion/metadata.py`, il blocco `except (requests.RequestException, ET.ParseError): continue` nell'arricchimento XML opzionale salta silenziosamente eventuali errori dell'endpoint XML (accettabile come fallback best-effort).

---

## Fase 4 — FastKmer-Py (+ Numba)

- **Data:** 2026-12-29
- **Branch / Commit:** `feat/phase-4-fastkmer` (`ff1f76a`, `89096fb`, `cbad51d`, refactor `1dba76e`)

### 1. Obiettivo e perimetro

La Fase 4 implementa il motore distribuito **FastKmer-Py** in PySpark, riproduzione semplificata ma fedele dell'algoritmo FastKmer (Ferraro Petrillo et al., 2019), con kernel locali accelerati tramite **Numba** (`@njit(cache=True)`) e fallback Python puro equivalente.

- **File creati (ownership esclusiva):** `src/fastkmer/{__init__.py, encoding.py, canonical.py, signatures.py, superkmers.py, sampling.py, partitioning.py, counting.py, pipeline.py}` e `tests/test_fastkmer.py`. Nessuna modifica a `src/common/`, `ingestion/`, `preprocessing/` o `configs/`.
- **Contratti consumati / prodotti (`MASTER_PLAN.md` §4.2–4.3):**
  - *Consuma:* `sequence_paths: list[str]` (Parquet `processed/sequences/run_id=<id>/`) e helper condivisi `src/common/{config.py, spark.py}`.
  - *Produce:* Parquet `(kmer: string, count: int64)` + dict di ritorno standard `{"total_kmers", "distinct_kmers", "output_path", "spark_app_id", "extra_timings": {"jit_warmup_sec", "sampling_time_sec"}}`.
- **Fuori scope:** CLI standalone in `pipeline.py` (spetta a `main.py` in Fase 8), conteggi per-sample, benchmark suite completa e modifica agli altri motori.

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Lunghezza signature `m`** | `m: int \| None = None` con default adattivo (`7` se `k >= 8`, altrimenti `max(1, k - 1)`); `ValueError` se `m` esplicito è fuori `[1, k]` | Funziona subito anche con fixture piccole (`k=5`) o `k=1` senza nascondere errori del chiamante | Default fisso `m=7` o clamp silenzioso `min(m, k)` |
| **Shuffle e memoria per signature** | Batching locale per `sig_id` per partizione (soglia flush `16 MB`) → singolo shuffle `repartitionAndSortWithinPartitions` → conteggio streaming via `itertools.groupby` | Riduce drasticamente i record nello shuffle, garantisce un solo shuffle ed elabora una sola signature alla volta in RAM | `groupByKey` o emissione di un record per singolo super-k-mer |
| **Conteggio locale per bin** | Array `uint64` estratti con rolling 2-bit → `np.sort` in-place + run-length counting lineare (`@njit` / fallback Python) | Zero overhead di hash table Python/dict sui k-mer, decodifica `uint64 -> str` solo per i k-mer distinti | `dict` Python / `numba.typed.Dict` su tutti i k-mer |
| **Totali in output** | Singola aggregazione post-write sul Parquet (`sum(count)`, `count(*)`) | Sempre esatta anche in caso di task retry e compatibile con `abfss://` senza `collect()` dell'output | Spark Accumulator (rischio doppio conteggio con retry) |
| **Warmup JIT Numba** | `@njit(cache=True)` sui kernel top-level + warmup su driver e mini-job sui worker quando `warmup_jit=True` | Isola correttamente `jit_warmup_sec` sia in locale sia sui worker del cluster Azure | Warmup solo sul driver |
| **Hash deterministico e fallback LPT** | SplitMix64 in aritmetica Python `int` a 64 bit | Cross-process deterministico e distribuzione uniforme anche per `num_partitions` potenza di 2 | `hash()` nativo Python (randomizzato via `PYTHONHASHSEED`) |
| **Caching dell'RDD di input** | Nessuna `.cache()` tra sampling e Stage 1 | Evita pressione RAM / OOM sui dataset grandi (due scan Parquet puliti) | `.cache()` sull'intero RDD di input |

### 3. Dettaglio dei file creati / modificati

- `src/fastkmer/__init__.py`: sola docstring di package (nessun import eager di Numba/PySpark).
- `src/fastkmer/encoding.py`: validazione `validate_k` (`1 <= k <= 31`) e `resolve_m`, codifica `A=0, C=1, G=2, T=3` (`-1` per non-ACGT), decodifica scalare/vettorizzata (`decode_kmers_batch`) e packing binario 4 basi/byte MSB-first (`pack_2bit_slice_njit` / `_py`, `unpack_superkmer_2bit`).
- `src/fastkmer/canonical.py`: `reverse_complement_2bit_njit` / `_py` e `canonical_2bit_njit` / `_py` in aritmetica `uint64` esplicita (`2 * k <= 62` bit).
- `src/fastkmer/signatures.py`: filtro validità KMC2 (per `m >= 3` esclude prefissi `AAA`/`ACA` e `AA` in posizione `>= 1`), bit rank `INVALID_SIG_FLAG = 1 << 62` e calcolo `compute_segment_signatures_njit` / `_py` con deque monotonica `O(L)` garantendo invarianza sotto reverse complement.
- `src/fastkmer/superkmers.py`: split su basi ambigue (`< 0`), raggruppamento run contigui con uguale signature (`extract_superkmers_ranges_njit` / `_py`) e batching locale `batch_superkmers_from_sequences` con formato `[uint32_le length][packed_bytes]` e flush cap a `16 MB`.
- `src/fastkmer/sampling.py`: `count_signature_weights_local` (senza bit-packing) e `sample_signature_weights` (`sample(False, sample_fraction, seed=42)` + merge sul driver, zero shuffle).
- `src/fastkmer/partitioning.py`: `deterministic_sig_hash` (SplitMix64), `hash_partition`, `build_lpt_partition_map` (`heapq` min-load con tie-break deterministico), `assign_partition` con fallback deterministico per signature non viste e `make_partition_func` picklable (cattura solo primitive e handle `Broadcast`).
- `src/fastkmer/counting.py`: ricostruzione rolling 2-bit a 2 passaggi da blob impacchettati (`extract_canonical_kmers_from_blob_njit` / `_py`), ordinamento in-place + run-length (`count_sorted_u64_njit` / `_py`), `count_signature_bin` e `count_partition_bins` via `itertools.groupby`.
- `src/fastkmer/pipeline.py`: `warmup_numba_kernels`, `_warmup_worker_partition` e `run_kmer_count` conforme a `MASTER_PLAN.md` §4.3 (gestione ownership `SparkSession`, `unpersist()` del broadcast in `finally`, scrittura Parquet con schema esplicito `(kmer: string, count: int64)` e aggregazione post-write).
- `tests/test_fastkmer.py`: 49 test (37 unitari puri + 12 PySpark/validazione), inclusa integrazione Fase 2 → Fase 4.

### 4. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Test unitari puri (offline, sandbox) | `.venv/bin/pytest -v tests/test_fastkmer.py -k "not spark"` | **PASS (37/37)** | 1.03s; encoding, `k=31` estremi, KMC2, invarianza revcomp, conservazione super-k-mer, multi-flush, LPT, blob corrotti, parità Numba/Python. |
| Suite completa Fase 4 (con Spark `local[*]`) | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/pytest -v tests/test_fastkmer.py` | **PASS (49/49)** | 12.64s (loopback fuori sandbox); 4 combinazioni `(numba on/off, lpt/hash)`, `k=1, 3, 5, 21, 31`, `SYN_RUN_3` (0 k-mer), `warmup_jit`, validazione input e integrazione Fase 2 → Fase 4. |
| Regressione Fasi 0, 1 e 2 | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/pytest -v -m "not network" tests/test_common.py tests/test_ingestion.py tests/test_preprocessing.py` | **PASS (31/31)** | 8.35s, incluso `test_build_spark_session_local_event_log_and_spark_df_check`. |
| E2E reale Tara Oceans `dev` (`k=21`) + re-preprocessing Fase 2 | `run_preprocessing_pipeline` su copia di `storage/raw` + `run_kmer_count` in 5 configurazioni su `/tmp/fastkmer_real_e2e` (poi rimosso) | **PASS (5/5)** | `ERR599063`/`ERR599067`: `80` read, `7619` basi, `5915` totali / `5644` distinti identici a `count_kmers_reference` e schema valido. Tempi: `orig_lpt_numba` `3.810s` (`jit=1.261s`, `sample=0.275s`), `orig_lpt_py` `0.763s`, `orig_hash_numba` `0.462s`, `orig_hash_py` `0.575s`, `fresh_p2_lpt_numba` `0.677s` (`jit=0.072s`, `sample=0.077s`). |
| Cluster Azure / dataset multi-GB | — | **NOT RUN** | Previsto in Fase 5 e Stage Cloud. |

### 5. Limiti noti, bug risolti e compromessi

- **Refactoring `AGENTS.md` (`1dba76e`):** rimossi 153 netti di duplicazione (`91 ins / 244 del`) usando `.py_func` sui kernel `@njit(cache=True)` foglia e `np.unique(kmers, return_counts=True)` in `counting.py`; collegate direttamente le costanti `INVALID_SIG_FLAG`/`SIG_VALUE_MASK` in `signatures.py`; rimosse validazioni ridondanti dagli hot loop (`validate_k`, `_validate_num_partitions`, `pack_superkmer_2bit`) e il warmup inutilizzato di `canonical_2bit_njit` in `pipeline.py`. Dopo il refactoring: `37/37` unitari puri (`3.42s`), `49/49` suite Spark (`16.89s`), `31/31` regressione Fasi 0–2 (`11.22s`) e `4/4` run reali su `dev` (`k=21`, `5915` totali / `5644` distinti, `5386` singleton = `95.43%`, istogramma `{1: 5386, 2: 245, 3: 13}`).
- **NumPy 2.4 `uint64` vs Python `int`:** tutti i `sig_id` usati come chiavi dizionario, RDD key o in `deterministic_sig_hash` sono convertiti esplicitamente a `int(...)` per evitare `OverflowError` e problemi di pickle.
- **Bug di test corretti durante l'implementazione:** aspettativa errata sul bilanciamento LPT in `test_lpt_balance_determinism_and_unseen_fallback` (l'algoritmo trova `[110, 110, 120]`, migliore di `[100, 120, 120]`); nome parametro `dataset_description` e lettura per-directory in `pq.read_table` nel test di integrazione Fase 2 → Fase 4. Nessun bug nel codice di `src/fastkmer/`.
- **Micro-stage aggiuntivo post-write:** `sum(count)` e `count(*)` leggono il Parquet scritto aggiungendo un piccolo stage Spark nei log di Fase 5, in cambio di esattezza garantita sotto task retry.
- **Overhead su micro-dataset:** su `dev` (80 read) il costo di warmup/chiamata Numba e Spark domina il tempo totale; il beneficio algoritmico di super-k-mer, 2-bit, Numba e LPT emergerà sui dataset `Small`/`Medium`/`Large` in Fase 5 / Azure.
- **Sandbox macOS:** i test Spark `local[*]` richiedono loopback TCP fuori sandbox; i test unitari puri girano interamente in sandbox.

### 6. Domande tipiche per l'orale

1. **Perché la codifica 2-bit (`A=00, C=01, G=10, T=11`) permette di canonicalizzare confrontando due interi?**
   L'ordine numerico big-endian in `uint64` coincide con l'ordine lessicografico `A < C < G < T`. Per `1 <= k <= 31`, `2 * k <= 62` bit entrano senza overflow in un `uint64`, quindi `min(fwd, rev)` equivale esattamente a `min(kmer, revcomp(kmer))`.
2. **Come garantite che un k-mer e il suo reverse complement finiscano sempre nella stessa signature?**
   Le signature KMC2 vengono valutate sugli `m`-mer **canonici**, e un k-mer e il suo reverse complement condividono lo stesso multiset di `m`-mer canonici. Il flag `INVALID_SIG_FLAG = 1 << 62` mette in coda gli `m`-mer esclusi (`AAA`, `ACA`, `AA` interno) senza mai collidere con i 62 bit del valore.
3. **A cosa servono i super-k-mer e perché basta un solo shuffle con `repartitionAndSortWithinPartitions`?**
   K-mer consecutivi con la stessa signature vengono fusi in un unico blocco compatto (4 basi/byte), evitando di trasmettere le sovrapposizioni. Ordinando per `sig_id` dentro ciascuna partizione durante lo shuffle, Stage 2 legge una signature alla volta con `itertools.groupby` senza accumulare tutti i conteggi in memoria.
4. **Come funziona LPT senza uno shuffle extra di sampling?**
   Il sampling campiona una piccola frazione delle sequenze (default 1%), calcola localmente i pesi `(sig_id -> numero k-mer)` per partizione senza impacchettare bit e li somma sul driver. Lo scheduler LPT (`heapq` min-load) assegna le signature più pesanti alle partizioni meno cariche e distribuisce la mappa via `Broadcast`; le signature mai viste usano un fallback deterministico SplitMix64.
5. **Perché separare `jit_warmup_sec` e `sampling_time_sec` in `extra_timings`?**
   Per rispettare `SPEC.md` §18: nei benchmark di Fase 5 il costo una-tantum della compilazione JIT Numba va analizzato separatamente dal tempo di calcolo, mentre il costo del sampling fa parte integrante del tempo totale di FastKmer.

---

## Fase 3 — Baseline Engines (DuckDB, Spark SQL, Spark RDD)

- **Data:** 2026-12-30
- **Branch / Commit:** `feat/phase-3-baselines` (`83bec82` fix Windows `spark.py`, `b5363e1` implementazione Fase 3)

### 1. Obiettivo e perimetro

La Fase 3 implementa i **tre motori baseline** di conteggio globale dei k-mer canonici (`1 <= k <= 31`, split su basi non-`ACGT`, preservazione delle read duplicate), tutti esposti tramite il contratto comune `run_kmer_count(...)` (`MASTER_PLAN.md` §4.3), così da poter essere confrontati equamente con FastKmer-Py (Fase 4) nel framework di benchmarking (Fase 5).

- **File di proprietà creati:** `src/duckdb_engine/{__init__.py, engine.py}`, `src/spark_sql/{__init__.py, engine.py}`, `src/spark_rdd/{__init__.py, engine.py}`, `tests/test_baselines.py`.
- **Fix trasversale (1 riga):** `src/common/spark.py` (`83bec82`) controlla `bin/java.exe` su Windows (`os.name == "nt"`) invece di `bin/java`, mantenendo invariato il messaggio d'errore atteso da `test_common.py`.
- **Contratti consumati (sola lettura):** `src/common/config.py` (`load_config`), `src/common/paths.py` (`is_remote_uri`), `src/common/kmer_utils.py` (`_validate_k`, `extract_canonical_kmers`), `src/common/spark.py` (`build_spark_session`).
- **Artefatto prodotto:** directory Parquet con schema `(kmer: string, count: int64)` + dizionario riepilogativo (`total_kmers`, `distinct_kmers`, `output_path`, `spark_app_id`, `extra_timings: {}`).
- **Fuori scope:** FastKmer-Py (Fase 4), benchmark runner (Fase 5), conteggi per-sample (Fase 6) e dashboard (Fase 7).

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Motore DuckDB** | SQL nativo puro (`regexp_split_to_array` + `generate_series` + `substring` + `least`/`reverse`/`translate` + `GROUP BY` + `COPY ... TO PARQUET`) e `con.execute(...).fetchone()` | Zero UDF Python, esecuzione vettorizzata in-process e compatibilità con DuckDB 2.0.1 (dove `duckdb.sql(...).fetchone()` è stato rimosso) | UDF Python oppure `duckdb.sql(...).fetchone()` |
| **Overwrite DuckDB** | Rimozione della directory esistente (o file `.parquet` singolo) e scrittura di `part-0.parquet` | Semantica di overwrite pulita ed equivalente a Spark `mode("overwrite")`, senza lasciare file Parquet stantii | Scrittura nella stessa directory senza pulizia preliminare |
| **Motore Spark SQL** | Operazioni DataFrame/SQL native zero UDF con `F.expr(f"substring(seg, pos, {k})")` | Sfrutta Catalyst e Tungsten senza serializzazione Python; evita l'errore di PySpark 3.5 in cui `F.substring` rifiuta una `Column` come `pos` | UDF Python oppure `.repartition(...)` extra prima di `groupBy` |
| **Partizioni su sessione Spark condivisa** | Salvataggio e ripristino in `finally` di `spark.sql.shuffle.partitions` in `spark_sql` quando `partitions` è esplicito | Permette di variare `partitions` per esperimento senza contaminare la configurazione di chiamate successive sulla stessa sessione | Lasciare modificato lo stato globale della `SparkSession` |
| **Motore Spark RDD** | MapReduce classico (`flatMap(extract_canonical_kmers)` -> `map((kmer, 1))` -> `reduceByKey(add, numPartitions=...)`) con `StructType` esplicito | Riusa direttamente il reference `extract_canonical_kmers`, combina localmente prima dello shuffle (`reduceByKey`) e produce schema `(kmer, count)` valido anche su dataset vuoti | Duplicare l'estrazione k-mer, usare `groupByKey` o inferire lo schema da un RDD vuoto |
| **Validazione e totali post-scrittura** | Helper `_validate_inputs` locale per motore e aggregazione `SUM(count)`/`COUNT(*)` letta dal Parquet scritto | Mantiene ogni modulo autonomo, allineato a `src/fastkmer/pipeline.py`, evitando modifiche non necessarie a `src/common/` e conteggi doppi in caso di retry | Nuovi helper in `src/common/` o accumulatori Spark / `collect()` |

### 3. Dettaglio dei file creati / modificati

#### `src/common/spark.py` (`83bec82`)
Aggiornata la riga `java_bin = Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")` per consentire l'avvio di Spark su Windows con OpenJDK 17 mantenendo intatto il controllo e il messaggio di errore su macOS/Linux.

#### `src/duckdb_engine/__init__.py` e `src/duckdb_engine/engine.py`
Docstring minimale in `__init__.py`. `engine.py` implementa:
- `_validate_inputs`: valida `sequence_paths`, `k` (`1 <= k <= 31`, no `bool`), `output_path`, `partitions`, `threads` e `memory_limit`.
- `_expand_parquet_inputs`: converte directory locali in glob POSIX `*.parquet` e preserva glob o URI remoti (sollevando `FileNotFoundError` su path locali mancanti).
- `_prepare_output_file`: gestisce overwrite pulito sia per path `.parquet` singoli sia per directory standard (`part-0.parquet`).
- `run_kmer_count`: apre `duckdb.connect()`, applica `threads`/`memory_limit`, esegue `COPY (...) TO ... (FORMAT PARQUET)`, calcola `total_kmers`/`distinct_kmers` con `con.execute(...).fetchone()` e restituisce `spark_app_id=None`, `extra_timings={}`.

#### `src/spark_sql/__init__.py` e `src/spark_sql/engine.py`
Docstring minimale in `__init__.py`. `engine.py` implementa `run_kmer_count`:
- Gestisce il ciclo di vita della `SparkSession` (`owns_spark`), applica e ripristina `spark.sql.shuffle.partitions` se passato su sessione condivisa.
- Pipeline nativa: `F.upper(F.coalesce(F.col("sequence"), F.lit("")))` -> `F.split("[^ACGT]+")` -> `F.explode` -> filtro `length >= k` -> `F.sequence(1, length - (k - 1))` -> `F.expr(f"substring(seg, pos, {k})")` -> canonicalizzazione `F.least(raw, F.reverse(F.translate(raw, "ACGT", "TGCA")))` -> `groupBy("kmer").agg(F.count(F.lit(1)).cast("bigint").alias("count"))`.
- Scrittura Parquet overwrite e aggregazione post-scrittura per `total_kmers` e `distinct_kmers`.

#### `src/spark_rdd/__init__.py` e `src/spark_rdd/engine.py`
Docstring minimale in `__init__.py`. `engine.py` implementa `run_kmer_count`:
- Estrae la colonna `sequence` come RDD di stringhe (`row[0] or ""`).
- Applica `flatMap(lambda seq: extract_canonical_kmers(seq, k))`, `map(lambda kmer: (kmer, 1))`, `reduceByKey(add, numPartitions=effective_partitions)`.
- Materializza il DataFrame con `StructType` esplicito `(kmer: string, count: int64)`, scrive in Parquet overwrite e legge i totali post-scrittura.

#### `tests/test_baselines.py`
Suite `pytest` da **26 test** sui 3 motori con fixture `spark_session` di modulo:
- `test_baselines_equivalence_on_phase0_fixtures` (3 motori): schema `kmer_counts`, equivalenza 1:1 contro `reference`, campi di ritorno §4.3.
- `test_baselines_edge_k_and_pathological_sequences` (3 motori x `k in [1, 3, 15, 21, 31]` = 15 casi): basi `N` multiple (inizio/mezzo/fine), IUPAC (`RYSW`), read corte, lowercase, palindromi, reverse complement, read duplicate, `""`, `None` e read `>= 31 bp`.
- `test_baselines_zero_valid_kmers_and_empty_dataset` (3 motori): `SYN_RUN_3` (0 k-mer validi) e tabella Parquet da 0 righe -> schema valido e conteggi vuoti.
- `test_baselines_explicit_partitions_and_duckdb_options`: partizioni esplicite `2` e `6` per Spark SQL/RDD (incluso ripristino `spark.sql.shuffle.partitions`), opzioni `threads`/`memory_limit` e doppio run overwrite per DuckDB.
- `test_baselines_input_validation_errors` (3 motori): errori `ValueError` su input non validi e `FileNotFoundError` per path locale mancante in DuckDB.
- `test_baselines_phase2_integration`: pipeline `preprocessing` su fixture `raw/` di Fase 0 e verifica 1:1 di tutti e 3 i motori contro `count_kmers_reference`.

### 4. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Suite Fase 3 + Fase 0 (Windows, OpenJDK 17 + `HADOOP_HOME`) | `.venv\Scripts\pytest.exe -v tests/test_baselines.py tests/test_common.py` | **PASS (44/44)** | 105.68s: 26 test `test_baselines.py` + 18 test `test_common.py` (incluso Spark locale con Event Log), 0 failed, 0 skipped. |
| Regressione Fasi 1, 2 e 4 | `tests/test_ingestion.py`, `tests/test_preprocessing.py`, `tests/test_fastkmer.py` | **NOT RUN** | Moduli non toccati da questo branch. |
| Diff e pulizia repository | `git diff src/common/spark.py` e `git status -u` | **PASS** | Solo i 7 file di Fase 3 + fix da 1 riga in `src/common/spark.py`. |
| Benchmark comparativi e cluster Azure | — | **NOT RUN** | Competenza di Fase 5, Fase 8 e Stage Cloud. |

### 5. Limiti noti, bug risolti e compromessi

- **Bug Windows in `src/common/spark.py` (`83bec82`):** `_require_java_home` cercava solo `bin/java`, assente su Windows dove OpenJDK 17 installa `bin/java.exe`. Risolto scegliendo `"java.exe" if os.name == "nt" else "java"` e mantenendo inalterato il messaggio d'errore per i test.
- **Portabilità path DuckDB:** `COPY ... TO` espande directory locali e prefissi URI in glob `*.parquet` con separatori POSIX; in modalità overwrite directory rimuove la cartella esistente prima di riscrivere `part-0.parquet`.
- **Prestazioni attese di `spark_rdd`:** la baseline RDD esegue Python puro per riga nei worker (più costosa di Catalyst/Tungsten in Spark SQL e dei kernel Numba/2-bit in FastKmer-Py). È intenzionale perché rappresenta il riferimento MapReduce classico per il confronto sperimentale.

### 6. Domande tipiche per l'orale

1. **Qual è la differenza architetturale tra DuckDB, Spark SQL e Spark RDD nel vostro progetto?**
   DuckDB è un motore analitico centralizzato vettorizzato su singola macchina (`COPY ... TO PARQUET`). Spark SQL distribuisce il piano dichiarativo ottimizzato da Catalyst/Tungsten senza UDF Python. Spark RDD usa il modello MapReduce imperativo in Python (`flatMap` + `reduceByKey`), utile per misurare il costo di serializzazione Python e il controllo manuale sulle partizioni.
2. **Perché in Spark SQL usate `F.expr("substring(seg, pos, k)")` al posto di `F.substring`?**
   In PySpark 3.5 `F.substring(col, pos, len)` accetta solo interi Python per `pos`, mentre ogni k-mer richiede un indice dinamico generato da `F.explode(F.sequence(...))`. Usare `F.expr` mantiene l'intera operazione dentro la JVM/Catalyst senza introdurre UDF Python.
3. **Perché `spark_rdd` usa `reduceByKey` invece di `groupByKey`?**
   `reduceByKey` esegue una pre-aggregazione locale (map-side combine) su ogni partizione prima dello shuffle, riducendo drasticamente i byte trasferiti in rete rispetto a `groupByKey` che spedisce tutte le occorrenze `(kmer, 1)` grezze.
4. **Come garantite che lo schema Parquet `(kmer: string, count: int64)` resti valido anche su dataset con 0 k-mer?**
   In Spark RDD si passa uno `StructType` esplicito a `createDataFrame` (l'inferenza fallisce su RDD vuoto); in Spark SQL e DuckDB i tipi provengono dalle espressioni SQL esplicite (`CAST(COUNT(*) AS BIGINT)` / `.cast("bigint")`), verificati dai test `test_baselines_zero_valid_kmers_and_empty_dataset`.
5. **Perché `total_kmers` e `distinct_kmers` vengono ricalcolati dopo la scrittura Parquet?**
   Evita di raccogliere l'output sul driver (`collect()`) e resta esatto anche in presenza di task retry o esecuzione speculativa di Spark, mantenendo lo stesso comportamento di `src/fastkmer/pipeline.py`.

---

## Fase 5 — Benchmark Framework & Metriche Spark

- **Data:** 2026-12-29
- **Branch / Commit:** `feat/phase-5-benchmarks` (`0e717df`, `4a10888`, `6df79d6`, fix `576a369`, basato su `main` `feb5874`)

### 1. Obiettivo e perimetro

La Fase 5 implementa il framework automatizzato di benchmarking e raccolta metriche Spark conforme ai contratti di `MASTER_PLAN.md` §4.2–4.3 e `SPEC.md` §14–18.

- **File di proprietà creati:** `benchmarks/__init__.py`, `benchmarks/metrics.py`, `benchmarks/runner.py`, `configs/experiments.yaml`, `tests/test_benchmarks.py`. Nessuna modifica a `src/common/`, `configs/local.yaml` o ad altre fasi (`git diff --name-only feb5874`).
- **Contratti consumati / prodotti:**
  - *Consuma:* `processed/datasets/<dataset_id>.json`, `configs/experiments.yaml`, `configs/local.yaml` (o `azure.yaml`), `src/common/{config, datasets, paths, schemas, spark}`, motori tramite lazy import `run_kmer_count(...)` (§4.3) ed Event Log Spark JSONL in `results/spark_event_logs/`.
  - *Produce:* `results/benchmarks/experiments.parquet` (41 colonne) e `results/benchmarks/stages.parquet` (11 colonne), validati con `validate_parquet_schema`.
- **Fuori scope:** implementazione dei motori di conteggio (Fasi 3–4), controllo di equivalenza k-mer dentro il runner (coperto dai test delle Fasi 3, 4 e 8), UI Streamlit (Fase 7) e cleanup remoto diretto su URI `abfss://` (solo POSIX locale).

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Isolamento dei run** | Subprocess isolato (`subprocess.Popen` + `--_worker-spec` + IPC JSON temporaneo) con polling `psutil` sul process tree ogni `0.1s` e hard timeout (`SIGTERM` → grace → `SIGKILL`) | Cattura `OOM`/`SIGKILL` e timeout senza abbattere la suite; misura `peak_driver_rss_mb` per singolo run (Python + JVM in client/local mode); percorso in-process usato solo per callable iniettati nei test | Esecuzione in-process con watchdog thread (timeout non garantito su JVM/DuckDB e RSS cumulativo) |
| **Semantica tempi** | `execution_time_sec = max(0.0, wall_sec - jit_warmup_sec)` per `status="OK"` (`None` su fallimenti); `sampling_time_sec` incluso in `execution_time_sec` e salvato nella sua colonna; throughput calcolati su `execution_time_sec` | Allineato a `SPEC.md` §18: separa il costo JIT una-tantum dal tempo di elaborazione mantenendo il sampling dentro il tempo di FastKmer | Salvare il solo wall-clock grezzo lasciando la sottrazione alla dashboard |
| **Idempotenza e upsert** | `experiment_id` deterministico (`<suite>_<engine>_<dataset>_k<k>_w<w>_p<p>_r<rep>_<sha1[:8]>`); skip automatico dei run già `OK`; `--overwrite` sostituisce atomicamente (`.tmp` + `os.replace`) le righe in `experiments.parquet` e `stages.parquet` | Riprendibile dopo interruzioni (salvataggio dopo ogni esperimento) ed evita stage orfani quando un re-run fallisce | Append puro con UUID/timestamp senza deduplicazione né pulizia stage stantii |
| **Pulizia output temporanei** | `cleanup_output: true` di default nel `finally` (solo path locali POSIX, marcato `# shortcut:`), disattivabile con `--keep-outputs` o YAML | Rispetta `SPEC.md` §22 evitando saturazione disco durante suite ripetute | Conservare sempre tutti i `results/kmer_counts/` |
| **Struttura YAML** | `defaults` globali (`m: null`) + 7 suite nominate con espansione a griglia semplice (`itertools.product`) e deduplicazione per `experiment_id` | Leggibile, filtrabile via `--suite`/`--engine`/`--dataset`/`--dry-run` e pronto sia per locale sia per Azure | Lista piatta verbosa di esperimenti espliciti |
| **Event Log Spark 3.5** | Parser JSONL streaming sui campi verificati da `spark-core_2.12-3.5.10.jar` (`JsonProtocol$`), con recupero file nuovi (`discover_new_event_log`) e tolleranza a righe JSON troncate su `.inprogress` | Funziona identico in locale e su Azure senza demone History Server acceso e preserva metriche parziali anche dopo crash/OOM | Interrogazione REST History Server (richiede servizio attivo e fallisce su processi terminati male) |

### 3. Dettaglio dei file creati / modificati

- `benchmarks/__init__.py`: sola docstring di package (nessun import eager).
- `benchmarks/metrics.py`: `EMPTY_SPARK_METRICS`, `find_event_log_path`, `discover_new_event_log`, `parse_spark_event_log` (shuffle read `Remote + Local`, `shuffle_remote_read_bytes`, `shuffle_write_bytes`, disk/memory spill, stage/task count, task falliti, percentili `min`/`median`/`p95`/`max` con `numpy.percentile`, stage rows con fallback `max(finish) - min(launch)` se manca `Completion Time`), `sample_process_tree_rss_mb` (`psutil`) e `compute_throughputs`.
- `benchmarks/runner.py`: lazy dispatch motori (`ENGINE_ENTRYPOINTS`, `load_engine_fn`), caricamento ed espansione YAML (`load_experiments_config`, `expand_experiments`, `make_experiment_id`), classificazione errori (`classify_failure` → `OOM`/`ERROR`), worker interno `--_worker-spec`, isolamento subprocess con timeout (`_execute_in_subprocess`, `_terminate_process_tree`), percorso test in-process (`_execute_in_process`), upsert atomico (`upsert_parquet_rows`), orchestrazione (`run_single_experiment`, `run_benchmark_suite`) e CLI (`python -m benchmarks.runner`).
- `configs/experiments.yaml`: `defaults` + 7 suite (`dev_smoke`, `engine_comparison`, `dataset_scaling`, `strong_scaling`, `weak_scaling`, `partitioning`, `stress_test`; 222 esperimenti espansi totali, 5 in `dev_smoke` con `duckdb` a `partitions: 1`).
- `tests/test_benchmarks.py`: 7 test (5 offline: parser completo + `.inprogress` troncato, helper/error classification, espansione YAML + `--dry-run`, runner su fixture `synthetic_dev` con `OK`/`OOM`/`ERROR`/skip/`--overwrite`/cleanup, timeout & OOM reali in subprocess; 2 Spark `local[*]`: parsing vero event log con shuffle, E2E subprocess reale con `fastkmer` `lpt`/`hash`).

### 4. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Dry-run CLI `experiments.yaml` | `.venv/bin/python -m benchmarks.runner --dry-run` / `--suite dev_smoke --dry-run` | **PASS** | 222 esperimenti totali; 5 in `dev_smoke` (`duckdb` `p=1`, `spark_sql`/`spark_rdd`/`fastkmer` `p=4`). |
| Test offline Fase 5 (sandbox) | `.venv/bin/pytest -v tests/test_benchmarks.py -k "not spark"` | **PASS (4/4)** | 2.06s (eseguito anche 5/7 in sandbox; i 2 test Spark falliscono per blocco loopback Py4J). |
| Suite completa Fase 5 (Spark `local[*]`) | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/pytest -v tests/test_benchmarks.py` | **PASS (7/7)** | 23.66s fuori sandbox; inclusi vero event log Spark con shuffle ed E2E subprocess `fastkmer` `lpt`/`hash` su `synthetic_dev` (`50/14`). |
| E2E reale dataset `dev` (`ERR599063`/`ERR599067`, `k=21`) | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/python -m benchmarks.runner --experiments configs/experiments.yaml --storage-root /tmp/kmer_p5_dev_e2e --suite dev_smoke --engine fastkmer` | **PASS (2/2)** | Entrambi `OK` con `5915` totali / `5644` distinti, schemi `experiments` e `stages` validi, 15 righe stage totali, `kmer_counts/` rimosso, 2 event log completi (`local-1798552932496`, `local-1798552940441`). Cartella `/tmp` rimossa. |
| Regressione Fasi 0, 1, 2, 4 e 5 | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/pytest -v -m "not network" tests/test_common.py tests/test_ingestion.py tests/test_preprocessing.py tests/test_fastkmer.py tests/test_benchmarks.py` | **PASS (87/87)** | 35.27s fuori sandbox (`1 deselected`: test live `network`). |
| Ownership esclusiva | `git diff --name-only feb5874` | **PASS** | Solo `benchmarks/{__init__,metrics,runner}.py`, `configs/experiments.yaml`, `tests/test_benchmarks.py` (+ `docs/development_log.md`). |
| Motori baseline Fase 3 (`duckdb`, `spark_sql`, `spark_rdd`) | — | **NOT RUN** | Non ancora integrati in `main`; verificati via lazy import/stub. |
| Cluster Azure / dataset multi-GB | — | **NOT RUN** | Di competenza di Stage Cloud e Fase 8. |

#### Risultati E2E reali `dev_smoke` su `fastkmer` (`k=21`, `m=7`, `p=4`, `local[*]`)

| `experiment_id` | Modalità | Stato | K-mer (tot/dist) | `exec_s` | `jit_s` | `sample_s` | Shuffle R/W (B) | Stage / Task | Peak RSS (MB) |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| `dev_smoke_fastkmer_dev_k21_w1_p4_r1_f8dbec1c` | `lpt` | `OK` | `5915 / 5644` | `2.963` | `1.290` | `0.299` | `12295 / 12295` | `8 / 19` | `1122.6` |
| `dev_smoke_fastkmer_dev_k21_w1_p4_r1_de346630` | `hash` | `OK` | `5915 / 5644` | `2.888` | `1.278` | `0.000` | `12297 / 12297` | `7 / 17` | `1154.8` |

Throughput misurati: `lpt` `6548.7 B/s`, `2571.6 bases/s`, `1996.5 kmers/s`; `hash` `6719.0 B/s`, `2638.5 bases/s`, `2048.4 kmers/s`. Task falliti: `0`; spill memoria/disco: `0 B`; `shuffle_remote_read_bytes`: `0 B` (esecuzione locale).

### 5. Limiti noti, bug risolti e compromessi

- **Pulizia `results/kmer_counts/` solo POSIX locale:** `# shortcut:` in `_cleanup_output_dir`; se sullo Stage Cloud si usano URI `abfss://` dirette senza `blobfuse2`/NFS andrà estesa.
- **Motore non eseguito in sandbox macOS:** un primo lancio sandboxato di `dev_smoke` su `fastkmer` ha confermato in modo utile che il runner cattura il blocco loopback di Py4J salvando righe `[ERROR]` e RSS (`~242 MB`) senza interrompersi; rilanciando fuori sandbox entrambi i run sono terminati `[OK]`.
- **Stage di sampling su micro-dataset:** in `lpt` si osserva 1 stage extra (`sampling.py:64`, `257 ms`) e 2 task extra rispetto ad `hash`; su un dataset da 80 read l'overhead Spark domina, rendendo `lpt` e `hash` quasi identici.
- **Nessuna modifica a `src/common/`:** il runner riutilizza integralmente `config.py`, `datasets.py`, `paths.py`, `schemas.py` e `spark.py`.
- **`defaults.m: null` in `configs/experiments.yaml`:** delega al default del motore (`7` per `k >= 8`, altrimenti `max(1, k - 1)`), evitando errori quando si eseguono esperimenti con `k` piccoli.
- **Fix post-audit (`576a369`):** (1) `_execute_in_subprocess` ora reindirizza `stdout=DEVNULL` e `stderr` su file temporaneo (`stderr.log`) eliminando il rischio di deadlock sui buffer pipe OS da 64 KB (verificato con test stderr da `200 KB`); (2) in `configs/experiments.yaml` (`engine_comparison` e `dataset_scaling`) `duckdb` è separato con `workers: 1, partitions: 1, cluster_config: "duckdb-scaleup"`; (3) `parse_spark_event_log` è stato scomposto in `_handle_stage_event` e `_handle_task_end` per ridurre annidamento e lunghezza. Regressione rieseguita: `4/4` offline (`2.13s`) e `87/87` Fasi 0–5 (`37.96s`).

### 6. Domande tipiche per l'orale

1. **Perché ogni esperimento gira in un subprocess separato invece che in un loop Python?**
   Un subprocess garantisce isolamento di memoria (evita che cache/JVM di un run influenzino il successivo), consente un hard timeout affidabile con terminazione del process tree (`SIGTERM`/`SIGKILL`), cattura eventuali `OOM`/`SIGKILL` come righe sperimentali valide e misura la RAM reale di picco (`Python + JVM`) con `psutil`.
2. **Come vengono raccolte le metriche Spark anche se un job va in crash o timeout?**
   Il runner attiva `spark.eventLog.enabled=true` e legge direttamente i file JSONL generati da Spark 3.5; se il subprocess muore prima di restituire `spark_app_id`, `discover_new_event_log` individua il nuovo file `.inprogress` e il parser ignora l'eventuale ultima riga JSON troncata, recuperando comunque stage/task/shuffle/spill parziali.
3. **Perché `jit_warmup_sec` è escluso da `execution_time_sec` mentre `sampling_time_sec` resta incluso?**
   La compilazione JIT di Numba è un costo implementativo una-tantum (`SPEC.md` §18) e va isolata per non penalizzare artificialmente FastKmer sui benchmark brevi; il sampling invece fa parte integrante dell'algoritmo FastKmer e deve contribuire sia al tempo totale sia ai throughput.
4. **Come garantite idempotenza e assenza di stage orfani in `stages.parquet`?**
   Ogni combinazione parametrica + `repetition` produce un `experiment_id` deterministico con hash SHA1; i run già `OK` vengono saltati e `--overwrite` riscrive atomicamente (`.tmp` + `os.replace`) sia `experiments.parquet` sia `stages.parquet` filtrando via il vecchio `experiment_id` prima di inserire le nuove righe (anche se il nuovo run fallisce con 0 stage).

---

## Stage Cloud — Infrastruttura Azure, Spark Cluster e Storage

- **Data:** 2026-12-30
- **Branch / Commit:** `main` (in attesa di commit/push verso Azure)

### 1. Obiettivo e perimetro

Predisporre configurazione runtime e script di provisioning/gestione per eseguire il cluster **Apache Spark 3.5.10 Standalone** sulle **5 VM Ubuntu 22.04.5 LTS** assegnate nel Resource Group `MAURINOHDPLA-RG` (subnet privata `10.0.1.0/24`, utente `Bonoliadmin`), senza modificare alcun codice di motori, ingestion, preprocessing o benchmark.

- **File creati:** `configs/azure.yaml`, `infrastructure/{spark-defaults.conf.template, setup_vm.sh, mount_storage.sh, start_master.sh, start_worker.sh, start_history_server.sh, sync_results.sh, README.md}`.
- **Segreti:** nessuna password, chiave SSH o credenziale è presente nel repository.

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Storage condiviso** | Server **NFS** su `worker-1` (`10.0.1.7`) montato su `/mnt/kmer_storage` su tutte e 5 le VM | Verifica live di `MAURINOHDPLA-RG`: nessun Storage Account Azure presente, solo VM/dischi/NIC/PIP | Connettore `abfss://` / `blobfuse2` (non applicabile senza Storage Account) |
| **Gestione dischi NVMe** | `nvme1n1` (`440 GB`) su `worker-1` → `/mnt/kmer_storage` (NFS); `nvme2n1` (`440 GB`) e `nvme1n1` (`220 GB`) su `VM-1..4` → `/mnt/spark_tmp` (`spark.local.dir`) | Hardware reale verificato: dischi `Microsoft NVMe Direct Disk v2` locali effimeri, velocissimi per dataset grandi e spill Spark, azzerati allo Stop/Deallocate | Salvare dataset grandi sul disco OS persistente (`30 GB`, solo `27 GB` liberi) |
| **Persistenza risultati** | Script `sync_results.sh <backup\|restore>` che copia solo tabelle/metadati leggeri in `~/kmer_persistent` su `/` (escludendo `raw/sequences`, `processed/sequences`, `results/kmer_counts`) | Protegge risultati e log Spark dallo Stop/Deallocate senza saturare il disco OS da `30 GB` | Backup dell'intero `/mnt/kmer_storage` (esaurirebbe `/`) |
| **Memoria Spark / DuckDB** | `driver_memory: 8g`, `executor_memory: 10g` (`4` core), `duckdb.memory_limit: 24GB` | RAM reale verificata con `free -h`: `worker-1` ha **31 GiB** (non 64 GB) e `VM-1..4` hanno **15 GiB** ciascuna | Valori nominali da mail (`50g`/`12g`), a rischio OOM su Python+Numba+JVM |
| **Binari Spark** | Risoluzione dinamica di `SPARK_HOME` da `.venv` (`pyspark==3.5.10`) | Garantisce parità esatta di versione tra driver, worker e History Server senza download tarball da 400 MB | Download e manutenzione di una distribuzione Spark separata in `/opt/spark` |
| **Omogeneità worker** | `start_worker.sh` blocca l'avvio su `10.0.1.7` (`worker-1`) salvo `ALLOW_MASTER_WORKER=1` | Preserva 4 worker omogenei (`VM-1..4`, 4 vCPU / 15 GiB) per Strong/Weak Scaling | Includere `worker-1` (16 vCPU / 31 GiB) tra gli executor Spark |

### 3. Dettaglio dei file creati

- `configs/azure.yaml`: parametri cluster (`storage_root: /mnt/kmer_storage`, `spark.master: spark://10.0.1.7:7077`, `driver_memory: 8g`, `executor_memory: 10g`, `executor_cores: 4`, `default_partitions: 16`, `spark.local.dir: /mnt/spark_tmp`, `duckdb.memory_limit: 24GB`).
- `infrastructure/spark-defaults.conf.template`: template di riferimento allineato a `configs/azure.yaml`.
- `infrastructure/setup_vm.sh <master|worker>`: provisioning idempotente Ubuntu 22.04 (OpenJDK 17, `git`, `curl`, `rsync`, `nfs-kernel-server`/`nfs-common`, `uv`, `uv sync` in `~/DistributedKmer`).
- `infrastructure/mount_storage.sh <master|worker>`: rileva solo i dischi effimeri `Microsoft NVMe Direct Disk` (non tocca il disco OS `nvme0n1`), formatta/monta `ext4` se vuoti, esporta e monta NFSv4 su `10.0.1.0/24`.
- `infrastructure/start_master.sh`, `start_worker.sh`, `start_history_server.sh`: wrapper `[start|stop|status]` su `spark-daemon.sh` di `pyspark==3.5.10`.
- `infrastructure/sync_results.sh <backup|restore>`: backup/ripristino selettivo con `rsync -a --delete` su disco OS persistente.
- `infrastructure/README.md`: runbook operativo completo in italiano (setup, sessione, tunnel SSH, scaling 1–4 worker, shutdown).

### 4. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Sintassi script shell | `chmod +x infrastructure/*.sh && bash -n infrastructure/*.sh` | **PASS** | Verificato localmente prima del commit (dettagli in riepilogo). |
| Load config `azure.yaml` e dry-run runner | `.venv/bin/python -c ...` + `.venv/bin/python -m benchmarks.runner --config configs/azure.yaml --dry-run` | **PASS** | Verificato localmente (`222` esperimenti espansi). |
| Smoke test `sync_results.sh` in `/tmp` | `STORAGE_DIR=/tmp/kmer_sync_src BACKUP_DIR=/tmp/kmer_sync_dst ./infrastructure/sync_results.sh ...` | **PASS** | Copia selettiva ed esclusione `processed/sequences` verificate. |
| Regressione test offline config/runner | `.venv/bin/pytest -v tests/test_common.py tests/test_benchmarks.py -k "not spark"` | **PASS** | Zero regressioni su config e runner. |
| Deploy reale e cluster Spark su 5 VM Azure | Runbook `infrastructure/README.md` | **NOT RUN** | Da eseguire dopo `git push` accendendo le 5 VM su `MAURINOHDPLA-RG`. |

### 5. Limiti noti, bug risolti e compromessi

- **Discrepanza RAM mail vs hardware reale:** `worker-1` riporta `31 GiB` di RAM (non `64 GB`) e `VM-1..4` riportano `15 GiB`; tutti i limiti sono stati tarati sulle misure reali di `free -h`.
- **Dischi NVMe effimeri:** i file in `/mnt/kmer_storage` e `/mnt/spark_tmp` vengono persi allo **Stop (Deallocate)**; `sync_results.sh backup` è obbligatorio a fine sessione.
- **DuckDB su `VM-1`:** per il baseline single-worker 4 vCPU / 15 GiB va fermato lo Spark Worker su `VM-1` e ridotto `duckdb.memory_limit` (es. `12GB`).
- **Fix live `PYTHONPATH` sugli executor remoti:** nel primo smoke test `dev_smoke` su Azure, `ingestion`, `preprocessing`, `duckdb` (`0.681s`) e `spark_sql` (`8.215s`, `834280 / 702962`) sono riusciti al primo tentativo su NFS + Spark Standalone, mentre `spark_rdd` e `fastkmer` fallivano con `ModuleNotFoundError: No module named 'src'` sugli executor remoti (`10.0.1.5`). Risolto impostando `spark.executorEnv.PYTHONPATH: "/home/Bonoliadmin/DistributedKmer"` in `configs/azure.yaml` (e allineando `spark-defaults.conf.template` e `start_worker.sh`).

---

## Fase 6 — Genomic Analytics

- **Data:** 2026-12-30
- **Branch / Commit:** `main` (commit di chiusura fase)

### 1. Obiettivo e perimetro

Calcolare i conteggi k-mer **per singolo campione** (`results/sample_counts/dataset_id=<id>/k=<k>/sample_id=<sid>/`) riusando il contratto motori condiviso (`MASTER_PLAN.md` §4.3), aggregare via DuckDB `sample_summary.parquet` e `kmer_spectrum.parquet` e fornire helper descrittivi essenziali di confronto tra campioni con metadati ambientali (frequenze relative, riepilogo per oceano).

- **File creati:** `analytics/__init__.py`, `analytics/genomic_statistics.py`, `analytics/sample_comparison.py`, `tests/test_analytics.py`.
- **Contratti invariati:** nessuna modifica a `src/common/`, ai motori o a `benchmarks/`.

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Dispatch motori** | Mappa lazy `ENGINE_ENTRYPOINTS` locale ad `analytics/` + parametro `engine_fn` iniettabile | Mantiene indipendente la fase da `benchmarks/` e consente test offline veloci senza avviare Spark | Import diretto da `benchmarks.runner` o reimplementazione del conteggio k-mer |
| **Sessione Spark** | Una sola `SparkSession` riusata su tutti i campioni del dataset (`warmup_jit=True` solo sul primo campione per `fastkmer`) | Riduce overhead JVM e compilazione Numba ripetuta | Avvio/arresto di Spark e warmup JIT per ogni campione |
| **Aggregazioni** | Query SQL native DuckDB sopra `sample_counts` + upsert atomico (`.tmp` + `os.replace`) per `(dataset_id, k)` | Veloce, zero duplicazione di logica, sicuro su più dataset e valori di `k` | Scrittura distruttiva dell'intera tabella o job Spark aggiuntivi per poche righe |
| **Retention `sample_counts/`** | Mantenuta di default con flag opzionale `--cleanup-sample-counts` | Rispetta `MASTER_PLAN.md` §4.1 e abilita la ricerca completa di k-mer in Fase 7, pur permettendo risparmio disco su Azure | Cancellazione automatica sempre attiva |
| **Semplicità analitica** | Solo KPI descrittivi, frequenze relative top-k e aggregazioni per oceano | Allineato a `SPEC.md` §19.2 e §25 (nessuna tassonomia, PCA o ML) | Indici ecologici/biologici avanzati o pipeline di classificazione |

### 3. Dettaglio dei file creati

- `analytics/__init__.py`: export minimali delle funzioni pubbliche principali.
- `analytics/genomic_statistics.py`: `load_engine_fn`, `group_sequence_paths_by_sample`, `_compute_sample_stats_duckdb` (gestione esplicita di campioni a `0` k-mer validi), `_upsert_genomic_table`, `run_genomic_analytics` e CLI `python -m analytics.genomic_statistics`.
- `analytics/sample_comparison.py`: `load_sample_comparison` (`LEFT JOIN` DuckDB su `processed/samples/` + `distinct_ratio`), `build_top_kmers_table` (frequenze relative), `compare_top_kmers_matrix` (griglia completa per grafici multi-campione) e `summarize_by_ocean` (`null` → `"Unknown"`).
- `tests/test_analytics.py`: 7 test su fixture sintetiche di Fase 0 (schemi Parquet, conservazione `sum(freq * num_distinct) == total_kmers` e somma per-sample == globale, campione a `0` k-mer, `run_id` mancante, upsert multi-`k`, dispatch e warmup singolo `fastkmer`, `--cleanup-sample-counts`, helper `sample_comparison`).

### 4. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Test unitari Fase 6 | `uv run pytest -v tests/test_analytics.py` | **PASS** | `7 passed in 1.64s` (incluso motore reale `duckdb` su fixture `k=5`). |
| Run locale reale `dev` (`k=21`, `fastkmer`) | `JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run python -m analytics.genomic_statistics --dataset dev --k 21 --engine fastkmer` | **NOT RUN** | Eseguito al termine di Fase 7 insieme alla regressione completa. |

### 5. Limiti noti, bug risolti e compromessi

- `--cleanup-sample-counts` rimuove solo directory POSIX locali (`shortcut:` documentato nel codice per eventuale supporto `abfss://` diretto senza `blobfuse2`).
- `compare_top_kmers_matrix` considera i top k-mer salvati in `sample_summary.parquet` (default `top_n=100` per campione): sufficiente per analisi esplorative leggere senza riscansionare `sample_counts/`.

### 6. Domande tipiche per l'orale

1. **Perché i conteggi per-sample riusano `run_kmer_count` invece di aggiungere un parametro ai motori?**
   Evita di duplicare l'estrazione/canonicalizzazione dei k-mer e lascia invariati i kernel 2-bit/Numba di FastKmer: basta raggruppare i `sequence_paths` per `sample_id` tramite `processed/runs/`.
2. **Perché usate frequenze relative nel confronto tra campioni?**
   Campioni diversi hanno profondità di sequenziamento molto diverse (es. `ERR599063` con 40 read vs `ERR164409` con 2.000 read in `dev`); confrontare conteggi assoluti falserebbe la lettura.

---

## Fase 7 — Dashboard Interattive (Streamlit + Plotly + DuckDB)

- **Data:** 2026-12-30
- **Branch / Commit:** `main` (commit di chiusura fase)

### 1. Obiettivo e perimetro

Realizzare l'applicazione Streamlit multipagina in inglese basata su query DuckDB in sola lettura e grafici Plotly (100% offline), organizzata in **4 tab puliti** per ciascuna delle due dashboard di `SPEC.md` §19 (**Performance Analytics** e **Genomic Analytics**), senza mai rieseguire il conteggio dei k-mer durante la navigazione.

- **File creati:** `dashboard/__init__.py`, `dashboard/queries.py`, `dashboard/app.py`, `dashboard/pages/1_performance.py`, `dashboard/pages/2_genomic.py`, `tests/test_dashboard.py`.
- **Contratti invariati:** nessuna modifica a `src/common/`, ai motori o agli script di Fase 6.

### 2. Decisioni progettuali e alternative scartate

| Decisione | Scelta adottata | Motivazione | Alternativa scartata |
|---|---|---|---|
| **Separazione query / UI** | Tutte le letture DuckDB e metriche derivate in `dashboard/queries.py` | Testabile con `pytest` senza dipendere dalla UI Streamlit; riusa `analytics/sample_comparison.py` | SQL DuckDB incorporato direttamente nelle pagine Streamlit |
| **Mappa geografica offline** | Plotly `px.scatter_geo` (`projection="natural earth"`) | Funziona 100% offline durante la demo all'esame senza tile server esterni | Mapbox / OpenStreetMap (richiedono connessione internet) |
| **Speedup & DuckDB** | `compute_strong_scaling` restituisce `(distributed_df, duckdb_df)` separati | Rispetta `SPEC.md` §16: evita di mescolare Scale-Up DuckDB nello speedup Spark | Unica curva di speedup con baseline DuckDB |
| **Ricerca k-mer** | Canonicalizzazione automatica + query DuckDB su `results/sample_counts/` + fallback su `top_kmers_json` | Copre sia il caso completo locale sia backup compatti Azure (`sync_results.sh`) segnalando il fallback in UI | Ricerca bloccata quando `sample_counts/` manca |
| **Lingua e layout UI** | Interfaccia completamente in inglese con 4 tab (`st.tabs`) per pagina | Scelta confermata dall'utente, navigazione ordinata e compatta | Pagina unica lunga o widget extra non richiesti |

### 3. Dettaglio dei file creati

- `dashboard/queries.py`: `resolve_storage_root`, `get_storage_overview`, `load_experiments`, `load_stages`, `filter_experiments` (6 filtri `SPEC.md` §19.1), `aggregate_experiment_metrics` (`dropna=False` per preservare motori con campi FastKmer nulli), `compute_strong_scaling`, `compute_weak_scaling`, `compute_load_balance_metrics`, `get_failed_experiments`, `load_kmer_spectrum`, `load_quality_reports`, `parse_read_length_histogram` e `search_kmer`.
- `dashboard/app.py`: home overview con `storage_root` attivo, contatori delle tabelle Parquet disponibili e guida sintetica alle due pagine.
- `dashboard/pages/1_performance.py`: sidebar con 6 filtri + 4 tab (`Overview & Throughput`, `Scaling`, `Shuffle & Load Balance`, `Failures & History`).
- `dashboard/pages/2_genomic.py`: sidebar dataset/k/oceano/campioni + slider opzionali depth/temperature + 4 tab (`Overview & Top K-mers`, `K-mer Spectrum`, `Read Quality`, `Environmental & Map`).
- `tests/test_dashboard.py`: 12 test (unit test query/scaling/ricerca k-mer/fallback/storage vuoto + smoke test `streamlit.testing.v1.AppTest` su tutte e 3 le pagine sia con fixture sia con storage vuoto).

### 4. Verifiche eseguite

| Verifica | Comando | Esito | Note |
|---|---|---|---|
| Test unitari & smoke `AppTest` Fase 7 | `uv run pytest -v tests/test_dashboard.py` | **PASS** | `12 passed in 2.84s` (dopo fix asserzione `pytest.approx` su lista); `13 passed in 3.11s` dopo restyling UI e helper `display_engine_name`/`shorten_stage_name`. |
| Verifica manuale interattiva browser | `uv run streamlit run dashboard/app.py` | **PARTIAL** | Prima ispezione Chrome ha individuato il bug del footer Home residuo sotto `performance`, etichette lunghe e tabelle grezze; dopo il restyling (`st.navigation` + tema + layout compatto), la seconda ispezione Chrome è andata in timeout sul dialogo `Allow remote debugging?`. |

### 5. Limiti noti, bug risolti e compromessi

- **Risolto:** in `tests/test_dashboard.py`, `(lb_df["skew_ratio"] == pytest.approx(scalar)).all()` falliva per semantica pandas/pytest; sostituito con confronto tra liste (`tolist()`).
- **Risolto (restyling UI & `st.navigation`):** sostituito il multipage implicito con `st.navigation([st.Page(...)])` in `dashboard/app.py` per eliminare il leak della sezione Home sotto `1_performance.py` e avere nomi sidebar leggibili con icone (`Overview`, `Performance Analytics`, `Genomic Analytics`). Aggiunto tema sobrio in `.streamlit/config.toml`, palette semantica fissa per motore (`ENGINE_COLORS`), selettore singolo `Dataset`/`k` in sidebar con filtri secondari dentro `st.expander`, etichette corte sugli assi senza pipe né SHA1, grafici compatti affiancati con valori sulle barre, tabelle formattate con `st.column_config` e barre orizzontali per i top k-mer da 21 bp.
- Su backup compatti Azure privi di `results/sample_counts/`, la ricerca k-mer copre solo i top-N (`100`) salvati in `sample_summary.parquet`, con banner informativo esplicito in UI.
- I marker della mappa `scatter_geo` usano `total_kmers.clip(lower=1)` così i campioni con `0` k-mer validi restano visualizzabili senza errori.

### 6. Domande tipiche per l'orale

1. **Perché `aggregate_experiment_metrics` usa `groupby(..., dropna=False)`?**
   DuckDB, Spark SQL e Spark RDD non hanno valori per `m`, `partitioning_mode` e `use_numba` (sono `null`); con il default `dropna=True` di pandas verrebbero silenziosamente scartati dai grafici.
2. **Perché il confronto con DuckDB è separato dallo speedup Spark?**
   Lo speedup misura il guadagno di parallelismo della stessa implementazione al crescere dei worker (`T(1)/T(p)`). DuckDB è un motore centralizzato diverso (baseline Scale-Up) e va riportato a parte per chiarezza metodologica (`SPEC.md` §16).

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
