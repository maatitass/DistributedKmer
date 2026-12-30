# Runbook Azure — Uso Quotidiano ed Esperimenti (`MAURINOHDPLA-RG`)

Solo i comandi che servono **ogni volta** per accendere il cluster, preparare i dataset, lanciare i benchmark e spegnere tutto senza perdere i risultati.

> **Attenzione:** `MAURINOHDPLA-RG` è condiviso con altri gruppi. Tocca **solo** le 5 VM con `Bonoli` nel nome (in *Macchine virtuali* filtra per `Bonoli`). I dischi NVMe (`/mnt/kmer_storage` e `/mnt/spark_tmp`) sono **effimeri** e si azzerano ad ogni **Arresta (Deallocate)**.

| VM | IP pubblico | IP privato | Risorse reali | Ruolo |
|---|---|---|---|---|
| `my-Bonoli-vm-worker-1` | `51.124.47.111` *(verifica in Overview)* | `10.0.1.7` | 16 vCPU, 31 GiB, 2 × 440 GB NVMe | Master, Driver, History Server, NFS, Runner, DuckDB Scale-Up |
| `MY-BONOLI-VM-VM-1` | Dinamico | `10.0.1.6` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 1 (+ DuckDB 4 vCPU a worker fermo) |
| `my-Bonoli-vm-VM-2` | Dinamico | `10.0.1.4` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 2 |
| `my-Bonoli-vm-VM-3` | Dinamico | `10.0.1.8` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 3 |
| `my-Bonoli-vm-VM-4` | Dinamico | `10.0.1.5` | 4 vCPU, 15 GiB, 220 GB NVMe | Spark Worker 4 |

---

## 1. Avvio sessione (ogni volta)

1. Sul **Portale Azure** → **Macchine virtuali** → filtra `Bonoli` → seleziona tutte e 5 le VM → **Avvia** (*Start*). Attendi che siano tutte **In esecuzione**.
2. Dal Mac collegati **solo a `worker-1`**:
   ```bash
   ssh Bonoliadmin@51.124.47.111
   ```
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

*(Opzionale — solo se hai fatto `git push` dal Mac per aggiornare il codice)*:
```bash
git -C ~/DistributedKmer pull
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "git -C ~/DistributedKmer pull && (cd ~/DistributedKmer && ~/.local/bin/uv sync)"
done
```

---

## 2. Tunnel SSH dal Mac (opzionale, per Spark UI)

```bash
ssh -L 8080:127.0.0.1:8080 \
    -L 18080:127.0.0.1:18080 \
    -L 8501:127.0.0.1:8501 \
    Bonoliadmin@51.124.47.111
```

- Spark Master UI: `http://localhost:8080` (verifica 4 worker `ALIVE`)
- Spark History Server: `http://localhost:18080`
- Dashboard Streamlit *(Fase 7)*: `http://localhost:8501`

---

## 3. Preparare i dataset su `/mnt/kmer_storage`

### Dataset veloce `dev` (per smoke test)
```bash
cd ~/DistributedKmer
uv run python -m ingestion.ena --config configs/azure.yaml --projects PRJEB1787 --max-runs 2 --max-reads 2000
uv run python -m preprocessing.conversion --config configs/azure.yaml --dataset-id dev --description "Azure dev slice"
```

### Dataset grandi per i benchmark (`small`, `medium`, `large`, `small_2x`, `small_4x`, `extra_large`, `stress`)
Scarica run completi da ENA (senza `--max-reads`), poi crea i manifest JSON leggeri con `--dataset-id` e `--run-ids` (zero duplicazione di Parquet):

```bash
# Scarica N run completi (oppure specifica run precisi con --run-ids ERR... ERR...)
uv run python -m ingestion.ena --config configs/azure.yaml --projects PRJEB1787 --max-runs 4

# Converte tutto raw/ in Parquet e crea il manifest per tutti i run
uv run python -m preprocessing.conversion --config configs/azure.yaml --dataset-id small --description "Tara Oceans small"

# Oppure crea un manifest su un sottoinsieme di run già convertiti (es. small / medium / large)
uv run python -m preprocessing.conversion --config configs/azure.yaml --dataset-id medium --run-ids ERR1,ERR2,ERR3 --description "Tara Oceans medium"
```

---

## 4. Lanciare gli esperimenti

### Suite disponibili in `configs/experiments.yaml`

| Suite | Dataset richiesti | Worker Spark | Cosa misura |
|---|---|---|---|
| `dev_smoke` | `dev` | 4 *(o 1)* | Smoke test rapido su tutti i 4 motori (`fastkmer` `lpt`/`hash`) |
| `engine_comparison` | `small` | 4 *(+ DuckDB)* | Confronto diretto `duckdb`, `spark_sql`, `spark_rdd`, `fastkmer` |
| `dataset_scaling` | `small`, `medium`, `large` | 4 *(+ DuckDB)* | Scalabilità al crescere del dataset |
| `strong_scaling` | `medium` | **1, 2, 3, 4** *(+ DuckDB)* | Tempo e speedup variando il numero di worker |
| `weak_scaling` | `small`, `small_2x`, `small_4x` | **1, 2, 4** | Dataset proporzionale al numero di worker |
| `partitioning` | `medium` | 4 | `fastkmer` variando `m`, `lpt`/`hash`, `use_numba`, partizioni |
| `stress_test` | `extra_large`, `stress` | 4 | Limiti e stabilità di `fastkmer` e `spark_sql` |

### Comandi principali (da `worker-1`, in `~/DistributedKmer`)

```bash
# 1. Anteprima senza eseguire (controlla ID, motori, dataset e worker)
uv run python -m benchmarks.runner --config configs/azure.yaml --suite dev_smoke --dry-run

# 2. Esegui una suite (salta automaticamente i run già OK -> riprendibile!)
uv run python -m benchmarks.runner --config configs/azure.yaml --suite dev_smoke

# 3. Riesegui forzando la sovrascrittura delle righe già OK
uv run python -m benchmarks.runner --config configs/azure.yaml --suite dev_smoke --overwrite

# 4. Filtra per motore e/o dataset (utile per run selettivi o scaling)
uv run python -m benchmarks.runner --config configs/azure.yaml --suite engine_comparison --engine fastkmer --dataset small
```

### Variare il numero di worker (`1, 2, 3, 4`) per `strong_scaling` / `weak_scaling`

```bash
# Esempio: lascia accesi solo 2 worker (VM-1=10.0.1.6, VM-2=10.0.1.4)
ssh Bonoliadmin@10.0.1.8 "~/DistributedKmer/infrastructure/start_worker.sh stop"
ssh Bonoliadmin@10.0.1.5 "~/DistributedKmer/infrastructure/start_worker.sh stop"

# Per riaccenderli tutti e 4
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/start_worker.sh start"
done
```

- **DuckDB Scale-Up (16 vCPU, 31 GiB):** esegui direttamente su `worker-1` con `configs/azure.yaml` (`memory_limit: "24GB"`).
- **DuckDB single-worker (4 vCPU, 15 GiB):** esegui su `VM-1` (`10.0.1.6`) **con lo Spark Worker fermo** e `memory_limit: "12GB"`.

### Controllare subito risultati ed eventuali errori

```bash
uv run python -c "
import pyarrow.parquet as pq
rows = pq.read_table('/mnt/kmer_storage/results/benchmarks/experiments.parquet').to_pylist()
for r in rows:
    t = f\"{r['execution_time_sec']:.2f}s\" if r['execution_time_sec'] is not None else 'n/a'
    print(f\"[{r['status']}] {r['engine']:9s} mode={str(r['partitioning_mode']):4s} ds={r['dataset_id']} w={r['workers']} p={r['partitions']} t={t} kmers={r['total_kmers']}/{r['distinct_kmers']} shuffleW={r['shuffle_write_bytes']}B\")
    if r['status'] != 'OK':
        print('   ERR:', r['error_message'][:300])
"
```

---

## 5. Chiusura sessione (OBBLIGATORIO ogni volta)

```bash
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/start_worker.sh stop"
done
~/DistributedKmer/infrastructure/start_history_server.sh stop
~/DistributedKmer/infrastructure/start_master.sh stop
~/DistributedKmer/infrastructure/sync_results.sh backup
```

*(Opzionale, dal Mac)* copia una copia locale dei risultati:
```bash
scp -r Bonoliadmin@51.124.47.111:~/kmer_persistent ./azure_backup/
```

Infine vai sul **Portale Azure** → **Macchine virtuali** → filtra `Bonoli` → seleziona tutte e 5 le VM → **Arresta** (*Stop*), verificando che passino a **`Stopped (deallocated)`**.

---

*Solo su una VM ricreata da zero: vedi `./infrastructure/setup_vm.sh <master|worker>`.*
