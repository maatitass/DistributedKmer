# Stage Cloud — Infrastruttura Azure (`MAURINOHDPLA-RG`)

Guida operativa per configurare, avviare e spegnere il cluster **Apache Spark 3.5.10 Standalone** sulle 5 VM Ubuntu 22.04.5 LTS assegnate in `MAURINOHDPLA-RG` (VNet `10.0.0.0/16`, subnet `10.0.1.0/24`, utente `Bonoliadmin`).

> **Importante:** in `MAURINOHDPLA-RG` non è presente un Azure Storage Account; lo storage condiviso è realizzato via **NFS** ospitato su `worker-1` (`10.0.1.7`) su un disco NVMe locale effimero (`440 GB`) montato in `/mnt/kmer_storage` su tutte e 5 le VM.

---

## 1. Hardware reale verificato

| VM | IP pubblico | IP privato | CPU | RAM reale | Disco OS persistente (`/`) | NVMe locali (effimeri!) | Ruolo |
|---|---|---|---:|---:|---:|---|---|
| `my-Bonoli-vm-worker-1` | `51.124.47.111` *(verifica in Overview se cambia)* | `10.0.1.7` | 16 vCPU | **31 GiB** | 30 GB (~27 GB liberi) | 2 × 440 GB (`Microsoft NVMe Direct Disk v2`) | Spark Master (`7077`, UI `8080`), Driver, History Server (`18080`), Runner, **NFS Server**, DuckDB Scale-Up |
| `MY-BONOLI-VM-VM-1` | Dinamico *(non necessario)* | `10.0.1.6` | 4 vCPU | **15 GiB** | 30 GB | 1 × 220 GB (`Microsoft NVMe Direct Disk v2`) | Spark Worker 1 (+ DuckDB 4 vCPU a cluster fermo) |
| `my-Bonoli-vm-VM-2` | Dinamico *(non necessario)* | `10.0.1.4` | 4 vCPU | **15 GiB** | 30 GB | 1 × 220 GB (`Microsoft NVMe Direct Disk v2`) | Spark Worker 2 |
| `my-Bonoli-vm-VM-3` | Dinamico *(non necessario)* | `10.0.1.8` | 4 vCPU | **15 GiB** | 30 GB | 1 × 220 GB (`Microsoft NVMe Direct Disk v2`) | Spark Worker 3 |
| `my-Bonoli-vm-VM-4` | Dinamico *(non necessario)* | `10.0.1.5` | 4 vCPU | **15 GiB** | 30 GB | 1 × 220 GB (`Microsoft NVMe Direct Disk v2`) | Spark Worker 4 |

- **Resource Group condiviso:** `MAURINOHDPLA-RG` contiene anche risorse di altri gruppi (Broglio, Sormani, PuckTrick, ecc.). Tocca **solo** le 5 VM con `Bonoli` nel nome: puoi avviarle/fermarle tutte insieme da **Macchine virtuali** filtrando per `Bonoli`.
- **IP interni fissi:** usa sempre `10.0.1.x` tra le VM (gli IP pubblici di `VM-1..4` sono dinamici).
- **Accesso SSH dal Mac:** ti basta collegarti solo a `worker-1` (`ssh Bonoliadmin@51.124.47.111`); da lì controlli tutte le altre 4 VM.
- **Dischi NVMe effimeri:** vengono **azzerati ad ogni Stop (Deallocate)** dal Portale Azure. Prima di spegnere le VM esegui sempre `./infrastructure/sync_results.sh backup` (salva solo risultati e metadati leggeri in `~/kmer_persistent` su `/`, escludendo `raw/sequences`, `processed/sequences` e `results/kmer_counts`).
- **Riutilizzo binari Spark:** gli script risolvono `SPARK_HOME` direttamente dal package `pyspark==3.5.10` dentro `.venv` (zero download tarball esterni e stessa versione tra driver, worker e History Server).
- **Omogeneità worker:** `start_worker.sh` rifiuta di avviare un worker su `10.0.1.7` (`worker-1`) salvo override esplicito `ALLOW_MASTER_WORKER=1`.

---

## 2. Configurazione una-tantum (primo setup)

Accendi tutte e 5 le VM dal Portale Azure, poi collegati a `worker-1`:

```bash
ssh Bonoliadmin@51.124.47.111
```

### 2.1 Chiave SSH da `worker-1` verso `VM-1..4`

```bash
ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh-copy-id Bonoliadmin@"$ip"
done
```

### 2.2 Clone del repository nello stesso path (`~/DistributedKmer`) e provisioning

> `PYSPARK_PYTHON` deve puntare allo stesso path assoluto su tutte le 5 VM (`/home/Bonoliadmin/DistributedKmer/.venv/bin/python`).

```bash
# Su worker-1
git clone https://github.com/maatitass/DistributedKmer.git ~/DistributedKmer
cd ~/DistributedKmer
./infrastructure/setup_vm.sh master

# Sui 4 worker (VM-1..4)
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "git clone https://github.com/maatitass/DistributedKmer.git ~/DistributedKmer && ~/DistributedKmer/infrastructure/setup_vm.sh worker"
done
```

Per aggiornare il codice in seguito:

```bash
git -C ~/DistributedKmer pull
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "git -C ~/DistributedKmer pull && (cd ~/DistributedKmer && ~/.local/bin/uv sync)"
done
```

---

## 3. Avvio di ogni sessione (dopo Start dal Portale Azure)

Poiché gli NVMe locali sono effimeri, riesegui `mount_storage.sh` ad ogni riavvio delle VM (è idempotente):

```bash
# 1. Su worker-1: monta i 2 NVMe da 440 GB (/mnt/kmer_storage + /mnt/spark_tmp) ed esporta NFS
cd ~/DistributedKmer
./infrastructure/mount_storage.sh master

# 2. Ripristina eventuali risultati/metadati salvati nella sessione precedente
./infrastructure/sync_results.sh restore

# 3. Su VM-1..4: monta NVMe 220 GB (/mnt/spark_tmp) e NFS (/mnt/kmer_storage)
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/mount_storage.sh worker"
done

# 4. Verifica visibilità condivisa dello storage
echo "ok" > /mnt/kmer_storage/.nfs_check
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "cat /mnt/kmer_storage/.nfs_check"
done
rm -f /mnt/kmer_storage/.nfs_check

# 5. Avvia Master e History Server su worker-1
./infrastructure/start_master.sh start
./infrastructure/start_history_server.sh start

# 6. Avvia i 4 worker omogenei (VM-1..4)
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/start_worker.sh start"
done
```

---

## 4. Tunnel SSH dal Mac per le UI

Non esporre mai le porte Spark o Streamlit pubblicamente. Dal Mac apri un tunnel SSH verso `worker-1`:

```bash
ssh -L 8080:127.0.0.1:8080 \
    -L 18080:127.0.0.1:18080 \
    -L 8501:127.0.0.1:8501 \
    Bonoliadmin@51.124.47.111
```

Poi apri nel browser locale:
- **Spark Master UI:** `http://localhost:8080` (verifica che i worker risultino `ALIVE`)
- **Spark History Server:** `http://localhost:18080`
- **Streamlit Dashboard** *(quando pronta in Fase 7)*: `http://localhost:8501`

---

## 5. Smoke test `dev` end-to-end sul cluster

Da `worker-1` (`~/DistributedKmer`):

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$HOME/.local/bin:$PATH"

uv run python -m ingestion.ena --config configs/azure.yaml --projects PRJEB1787 --max-runs 2 --max-reads 2000
uv run python -m preprocessing.conversion --config configs/azure.yaml --dataset-id dev --description "Azure smoke dev slice"
uv run python -m benchmarks.runner --config configs/azure.yaml --suite dev_smoke --overwrite
```

Controlla anche la presenza dei file in `/mnt/kmer_storage/results/benchmarks/` e `/mnt/kmer_storage/results/spark_event_logs/`.

---

## 6. Gestione `1, 2, 3, 4` worker (Strong/Weak Scaling) e DuckDB

Usa la tabella IP fissi (`VM-1=10.0.1.6`, `VM-2=10.0.1.4`, `VM-3=10.0.1.8`, `VM-4=10.0.1.5`) per tenere attivi esattamente *N* worker omogenei:

```bash
# Esempio: passa a 2 worker (attivi VM-1 e VM-2, fermi VM-3 e VM-4)
ssh Bonoliadmin@10.0.1.8 "~/DistributedKmer/infrastructure/start_worker.sh stop"
ssh Bonoliadmin@10.0.1.5 "~/DistributedKmer/infrastructure/start_worker.sh stop"
ssh Bonoliadmin@10.0.1.6 "~/DistributedKmer/infrastructure/start_worker.sh status"
ssh Bonoliadmin@10.0.1.4 "~/DistributedKmer/infrastructure/start_worker.sh status"
```

- **DuckDB Scale-Up (16 vCPU, 31 GiB):** su `worker-1`, con `configs/azure.yaml` (`memory_limit: "24GB"`).
- **DuckDB single-worker (4 vCPU, 15 GiB):** su `VM-1` (`10.0.1.6`) **a worker Spark fermo**, sovrascrivendo la memoria (es. config temporanea o `duckdb.memory_limit: "12GB"`).

---

## 7. Chiusura sessione (obbligatoria!)

```bash
# 1. Ferma worker, Master e History Server
for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/start_worker.sh stop"
done
~/DistributedKmer/infrastructure/start_history_server.sh stop
~/DistributedKmer/infrastructure/start_master.sh stop

# 2. Salva risultati e metadati sul disco persistente (/)
~/DistributedKmer/infrastructure/sync_results.sh backup
```

*(Opzionale, dal Mac)* copia una copia di sicurezza dei risultati in locale:

```bash
scp -r Bonoliadmin@51.124.47.111:~/kmer_persistent ./azure_backup/
```

3. Vai sul **Portale Azure** → `MAURINOHDPLA-RG` → esegui **Stop** su **tutte e 5 le VM** verificando che lo stato sia **`Stopped (deallocated)`** (altrimenti continuano a consumare crediti).
