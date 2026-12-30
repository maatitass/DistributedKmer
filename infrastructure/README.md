# Runbook Azure — Gestione VM, Dataset ed Esperimenti (`MAURINOHDPLA-RG`)

Guida operativa per accendere il cluster Spark Standalone sulle 5 VM Azure, preparare i dataset senza duplicare file, lanciare le suite di benchmark e spegnere tutto senza perdere i risultati.

> **Attenzione:** `MAURINOHDPLA-RG` è condiviso con altri gruppi. Tocca **solo** le 5 VM con `Bonoli` nel nome (nel Portale Azure → *Macchine virtuali* filtra per `Bonoli`).

## Regole d'oro e topologia

- **Collegamento SSH:** dal Mac ti colleghi **sempre e solo a `my-Bonoli-vm-worker-1`** (`ssh Bonoliadmin@51.124.47.111`). Le altre 4 VM (`VM-1..4`) si comandano da dentro `worker-1` tramite i loro IP privati fissi.
- **Cosa sopravvive allo Stop (Deallocate):** il disco OS persistente `/` (30 GB), quindi `~/DistributedKmer` (codice e `.venv`) e `~/kmer_persistent` (backup dei risultati creato da `sync_results.sh backup`).
- **Cosa si azzera ad ogni Stop (Deallocate):** i dischi NVMe effimeri `/mnt/kmer_storage` (dataset e risultati non salvati) e `/mnt/spark_tmp` (spill e log Spark locali). Per questo `sync_results.sh backup` è obbligatorio prima di spegnere le VM.

| VM | IP pubblico | IP privato | Risorse reali | Ruolo |
|---|---|---|---|---|
| `my-Bonoli-vm-worker-1` | `51.124.47.111` *(verifica in Overview)* | `10.0.1.7` | 16 vCPU, 31 GiB, 2 × 440 GB NVMe | Master, Driver, History Server, NFS, Runner, Dashboard, DuckDB Scale-Up (16 core). **Non** è uno Spark Worker. |
| `MY-BONOLI-VM-VM-1` | Dinamico | `10.0.1.6` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 1 *(+ DuckDB 4 core a worker fermo)* |
| `my-Bonoli-vm-VM-2` | Dinamico | `10.0.1.4` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 2 |
| `my-Bonoli-vm-VM-3` | Dinamico | `10.0.1.8` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 3 |
| `my-Bonoli-vm-VM-4` | Dinamico | `10.0.1.5` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 4 |

> I 4 worker omogenei totalizzano 16 vCPU e 60 GiB di RAM. `start_worker.sh` blocca di proposito l'avvio di un worker su `10.0.1.7` (`worker-1`) per mantenere omogeneo il pool di executor.

---

## 1. Avvio sessione (copia-incolla ogni volta)

1. Sul **Portale Azure** → **Macchine virtuali** → filtra `Bonoli` → seleziona tutte e 5 le VM → **Avvia** (*Start*). Attendi che siano tutte **In esecuzione**.
2. Dal Mac collegati **solo a `worker-1`**:
   ```bash
   ssh Bonoliadmin@51.124.47.111
   ```
   Per run lunghi conviene lavorare dentro una sessione `tmux` (es. `tmux new -s kmer`, così un eventuale distacco SSH non interrompe il benchmark).
3. Dentro `worker-1`, monta NVMe/NFS, ripristina i risultati salvati e avvia Spark (~15 secondi):
   ```bash
   export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
   export PATH="$HOME/.local/bin:$PATH"
   cd ~/DistributedKmer

   ./infrastructure/mount_storage.sh master
   ./infrastructure/sync_results.sh restore

   for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
     ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/mount_storage.sh worker"
   done

   ./infrastructure/start_master.sh start
   ./infrastructure/start_history_server.sh start
   for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
     ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/start_worker.sh start"
   done
   ```

*(Opzionale — solo dopo un `git push` dal Mac per aggiornare il codice su tutte le VM)*:
```bash
git -C ~/DistributedKmer pull
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "git -C ~/DistributedKmer pull && (cd ~/DistributedKmer && ~/.local/bin/uv sync)"
done
```

---

## 2. Aprire Spark UI, History Server e Dashboard dal Mac (Tunnel SSH, opzionale)

Apri un secondo terminale sul Mac:
```bash
ssh -L 8080:127.0.0.1:8080 \
    -L 18080:127.0.0.1:18080 \
    -L 8501:127.0.0.1:8501 \
    Bonoliadmin@51.124.47.111
```

- Spark Master UI: `http://localhost:8080` (verifica 4 worker in stato `ALIVE`)
- Spark History Server: `http://localhost:18080`
- Dashboard Streamlit *(Fase 7)*: `http://localhost:8501`

---

## 3. Preparare i dataset su `/mnt/kmer_storage`

Un dataset (`dev`, `small`, `medium`, `large`, ...) **non duplica i file Parquet**: è un semplice manifest JSON in `/mnt/kmer_storage/processed/datasets/<dataset_id>.json` che elenca i `run_id` già convertiti in `/mnt/kmer_storage/processed/sequences/run_id=<id>/`.

Dimensioni target definite in `docs/SPEC.md` e usate da `configs/experiments.yaml`:

| `dataset_id` | Dimensione indicativa | Suite che lo usano |
|---|---|---|
| `dev` | ~100 MB *(o micro-slice `--max-reads 2000`)* | `dev_smoke` |
| `small` | ~1 GB | `engine_comparison`, `dataset_scaling`, `weak_scaling` (1w) |
| `small_2x` | ~2 GB (~2× `small`) | `weak_scaling` (2w) |
| `small_4x` | ~4 GB (~4× `small`) | `weak_scaling` (4w) |
| `medium` | ~5 GB | `dataset_scaling`, `strong_scaling`, `partitioning` |
| `large` | ~10 GB | `dataset_scaling` |
| `extra_large` | ~25 GB | `stress_test` *(opzionale)* |
| `stress` | ~50–200 GB | `stress_test` *(opzionale)* |

### A) Dataset veloce `dev` (solo smoke test)

```bash
cd ~/DistributedKmer
uv run python -m ingestion.ena --config configs/azure.yaml --projects PRJEB1787 --max-runs 2 --max-reads 2000
uv run python -m preprocessing.conversion --config configs/azure.yaml --dataset-id dev --description "Azure dev slice"
```

### B) Dataset sperimentali completi (`small`, `small_2x`, `small_4x`, `medium`, `large`, ...)

1. **Scarica i run completi da ENA** (senza `--max-reads`). Il download è incrementale: i file già presenti e verificati vengono saltati.
   ```bash
   # Scarica gli N run più piccoli del progetto
   uv run python -m ingestion.ena --config configs/azure.yaml --projects PRJEB1787 --max-runs 4

   # Oppure scarica esattamente i run scelti
   uv run python -m ingestion.ena --config configs/azure.yaml --projects PRJEB1787 --run-ids ERR1 ERR2 ERR3
   ```

2. **Converti in Parquet una sola volta:**
   ```bash
   uv run python -m preprocessing.conversion --config configs/azure.yaml
   ```
   > **Nota:** `python -m preprocessing.conversion` riconverte **tutti** i run presenti in `raw/manifests/ingestion_manifest.json` ad ogni esecuzione. Non rilanciarlo solo per aggiungere un nuovo manifest JSON.

3. **Controlla le dimensioni reali dei run convertiti** (per decidere quali combinare in `small`, `medium`, `large`, ecc.):
   ```bash
   uv run python -c "
   import pyarrow.parquet as pq
   for r in pq.read_table('/mnt/kmer_storage/processed/runs/runs.parquet').to_pylist():
       mb_c = r['file_size_compressed'] / 1e6
       mb_u = r['file_size_uncompressed'] / 1e6
       print(f\"{r['run_id']}  comp={mb_c:.1f}MB  uncomp={mb_u:.1f}MB  reads={r['num_reads']}  bases={r['num_bases']}\")
   "
   ```

4. **Crea i vari manifest JSON in un secondo senza riconvertire nulla** usando `build_dataset_manifest`:
   ```bash
   uv run python -c "
   from preprocessing.conversion import build_dataset_manifest
   root = '/mnt/kmer_storage'
   build_dataset_manifest(root, 'small',    run_ids=['ERR1'], description='~1 GB')
   build_dataset_manifest(root, 'small_2x', run_ids=['ERR1', 'ERR2'], description='~2 GB')
   build_dataset_manifest(root, 'small_4x', run_ids=['ERR1', 'ERR2', 'ERR3', 'ERR4'], description='~4 GB')
   build_dataset_manifest(root, 'medium',   run_ids=['ERR1', 'ERR2', 'ERR3', 'ERR4', 'ERR5'], description='~5 GB')
   build_dataset_manifest(root, 'large',    run_ids=['ERR1', 'ERR2', 'ERR3', 'ERR4', 'ERR5', 'ERR6', 'ERR7', 'ERR8'], description='~10 GB')
   "
   ```

---

## 4. Lanciare gli esperimenti (`configs/experiments.yaml`)

### Suite disponibili (222 run espansi totali)

| Suite | Dataset richiesti | Run totali | Cosa misura | Note pratiche |
|---|---|---:|---|---|
| `dev_smoke` | `dev` | 5 (1 rep) | Tutti i 4 motori (`fastkmer` `lpt` e `hash`) | Smoke test rapido (~1 min) |
| `engine_comparison` | `small` | 12 (3 rep) | `duckdb` (16c) vs `spark_sql`, `spark_rdd`, `fastkmer` (4w/16c) | Confronto diretto fra i 4 motori |
| `dataset_scaling` | `small`, `medium`, `large` | 36 (3 rep) | Tutti i 4 motori al crescere del dataset | `spark_rdd` su `large` può andare in timeout/OOM (atteso) |
| `strong_scaling` | `medium` | 42 (3 rep) | Spark (`sql`/`rdd`/`fastkmer`) con `w=1,2,3,4` + `duckdb` (`4c`, `16c`) | **Lascia tutti e 4 i worker accesi** (vedi sotto) |
| `weak_scaling` | `small`, `small_2x`, `small_4x` | 27 (3 rep) | Spark (`sql`/`rdd`/`fastkmer`) con `(1w,small)`, `(2w,2x)`, `(4w,4x)` | **Lascia tutti e 4 i worker accesi** (vedi sotto) |
| `partitioning` | `medium` | 96 (3 rep) | Solo `fastkmer` (4w): `m=[7,8]` × `lpt/hash` × `numba=[true,false]` × `p=[4,8,16,32]` | **Molto lunga**: i 48 run `use_numba=false` su 5 GB sono lenti |
| `stress_test` | `extra_large`, `stress` | 4 (1 rep) | `fastkmer` e `spark_sql` (4w, timeout 3600s) | Opzionale, compatibilmente con tempo e disco |

### Comandi principali (da `worker-1`, in `~/DistributedKmer`)

```bash
# 1. Anteprima senza eseguire (controlla ID, motori, dataset, worker e core)
uv run python -m benchmarks.runner --config configs/azure.yaml --suite engine_comparison --dry-run

# 2. Esegui una suite (salva dopo ogni run e salta automaticamente i run già OK)
uv run python -m benchmarks.runner --config configs/azure.yaml --suite engine_comparison

# 3. Riesegui forzando la sovrascrittura anche dei run già OK
uv run python -m benchmarks.runner --config configs/azure.yaml --suite dev_smoke --overwrite

# 4. Filtra per motore e/o dataset (flag ripetibili)
uv run python -m benchmarks.runner --config configs/azure.yaml --suite dataset_scaling --engine fastkmer --engine spark_sql --dataset small --dataset medium
```

Comportamento del runner:
- Ogni esperimento gira in un **subprocess isolato** con timeout (`1800s` default, `3600s` in `stress_test`). Errori, `OOM` e `TIMEOUT` vengono registrati come righe in `experiments.parquet` e la suite continua.
- I risultati vengono scritti subito dopo ogni run: se interrompi con `Ctrl+C` e rilanci lo stesso comando, riparte dai run mancanti.
- Di default elimina `results/kmer_counts/` dopo ogni run per non riempire il disco (`--keep-outputs` per conservarlo).

### Come funzionano `strong_scaling`, `weak_scaling` e DuckDB

- **Spark (`strong_scaling` e `weak_scaling`): lascia sempre tutti e 4 i worker accesi.**
  `configs/azure.yaml` imposta `executor_cores: 4` e `executor_memory: 10g` (quindi al massimo 1 executor per worker da 4 vCPU / 12 GB configurati in `start_worker.sh`), e `benchmarks/runner.py` passa automaticamente `spark.cores.max = spec["cores"]` (`4`, `8`, `12` o `16`). Spark alloca così da solo 1, 2, 3 o 4 worker.
  > **Attenzione:** `benchmarks/runner.py` **non** ha un flag `--workers`. Se spegnessi manualmente dei worker prima di lanciare `strong_scaling`, i run con `w=3` o `w=4` girerebbero comunque su meno worker del dichiarato, falsando le misure.

- **DuckDB Scale-Up (16 vCPU) vs single-worker (4 vCPU):**
  - Con `configs/azure.yaml`, DuckDB gira su `worker-1` (`memory_limit: "24GB"`). In `strong_scaling`, i due casi `cores: 4` e `cores: 16` impostano rispettivamente `threads=4` e `threads=16`, entrambi però con il limite RAM di `24GB` di `worker-1`.
  - Se vuoi eseguire la baseline DuckDB 4 vCPU con **parità RAM stretta su `VM-1`** (`10.0.1.6`, 4 vCPU / 15 GiB):
    1. Esegui prima gli engine Spark su `worker-1` con `--engine spark_sql --engine spark_rdd --engine fastkmer`.
    2. Ferma lo Spark Worker **solo** su `VM-1`:
       ```bash
       ssh Bonoliadmin@10.0.1.6 "~/DistributedKmer/infrastructure/start_worker.sh stop"
       ```
    3. Collegati a `VM-1` (`ssh Bonoliadmin@10.0.1.6`), lancia la baseline DuckDB con una copia locale del config che imposta `duckdb.memory_limit: "12GB"` e `--dataset medium`, poi riavvia lo Spark Worker su `VM-1`:
       ```bash
       ssh Bonoliadmin@10.0.1.6 "~/DistributedKmer/infrastructure/start_worker.sh start"
       ```

### Controllare subito risultati ed eventuali errori

```bash
uv run python -c "
import pyarrow.parquet as pq
rows = pq.read_table('/mnt/kmer_storage/results/benchmarks/experiments.parquet').to_pylist()
for r in rows:
    t = f\"{r['execution_time_sec']:.2f}s\" if r['execution_time_sec'] is not None else 'n/a'
    print(f\"[{r['status']}] {r['engine']:9s} mode={str(r['partitioning_mode']):4s} ds={r['dataset_id']} w={r['workers']} c={r['cores']} p={r['partitions']} t={t} kmers={r['total_kmers']}/{r['distinct_kmers']} shuffleW={r['shuffle_write_bytes']}B\")
    if r['status'] != 'OK':
        print('   ERR:', r['error_message'][:300])
"
```

---

## 5. Chiusura sessione (OBBLIGATORIA ogni volta)

1. Da `worker-1`, ferma il cluster e salva su disco OS persistente tutti i risultati leggeri (`benchmarks`, `genomic_statistics`, `spark_event_logs`, manifest, metadati e `quality_reports`; esclude automaticamente `raw/sequences`, `processed/sequences` e `results/kmer_counts`):
   ```bash
   for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
     ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/start_worker.sh stop"
   done
   ~/DistributedKmer/infrastructure/start_history_server.sh stop
   ~/DistributedKmer/infrastructure/start_master.sh stop
   ~/DistributedKmer/infrastructure/sync_results.sh backup
   ```
2. *(Opzionale, dal Mac)* copia in locale i risultati salvati:
   ```bash
   scp -r Bonoliadmin@51.124.47.111:~/kmer_persistent ./azure_backup/
   ```
3. Vai sul **Portale Azure** → **Macchine virtuali** → filtra `Bonoli` → seleziona tutte e 5 le VM → **Arresta** (*Stop*), verificando che passino allo stato **`Stopped (deallocated)`**.

---

*Solo su una VM ricreata da zero: `./infrastructure/setup_vm.sh <master|worker>`.*
