# Runbook Azure — Comandi Giornalieri (`MAURINOHDPLA-RG`)

- `MAURINOHDPLA-RG` è condiviso: tocca **solo** le 5 VM con `Bonoli` nel nome.
- Dal Mac collegati sempre e solo a **`worker-1`** (`51.124.47.111`). I dischi NVMe (`/mnt/kmer_storage`, `/mnt/spark_tmp`) si azzerano allo Stop/Deallocate: fai sempre `sync_results.sh backup` prima di spegnere.

---

## 1. Accendi sessione

1. Portale Azure → **Macchine virtuali** → filtra `Bonoli` → **Avvia** tutte e 5 le VM.
2. Dal Mac:
   ```bash
   ssh Bonoliadmin@51.124.47.111
   ```
3. Su `worker-1`:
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

---

## 2. Apri Spark UI dal Mac (opzionale)

Lancia questo comando in un **nuovo terminale del Mac** (non dentro `worker-1`) e lascialo aperto:
```bash
ssh -N -L 8080:127.0.0.1:8080 -L 18080:127.0.0.1:18080 Bonoliadmin@51.124.47.111
```

- Spark Master UI: `http://localhost:8080`
- Spark History Server: `http://localhost:18080`

---

## 3. Aggiorna il codice (solo dopo un `git push` dal Mac)

Su `worker-1`:
```bash
git -C ~/DistributedKmer pull
# Opzionale se sono cambiate le dipendenze:
# (cd ~/DistributedKmer && ~/.local/bin/uv sync)

for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
  ssh Bonoliadmin@"$ip" "git -C ~/DistributedKmer pull && (cd ~/DistributedKmer && ~/.local/bin/uv sync)"
done
```

---

## 4. Spegni sessione (OBBLIGATORIO ogni volta)

1. Su `worker-1`:
   ```bash
   for ip in 10.0.1.6 10.0.1.4 10.0.1.8 10.0.1.5; do
     ssh Bonoliadmin@"$ip" "~/DistributedKmer/infrastructure/start_worker.sh stop"
   done
   ~/DistributedKmer/infrastructure/start_history_server.sh stop
   ~/DistributedKmer/infrastructure/start_master.sh stop
   ~/DistributedKmer/infrastructure/sync_results.sh backup
   ```
2. *(Opzionale, dal Mac)* copia una copia locale dei risultati:
   ```bash
   scp -r Bonoliadmin@51.124.47.111:~/kmer_persistent ./azure_backup/
   ```
3. Portale Azure → **Macchine virtuali** → filtra `Bonoli` → **Arresta** tutte e 5 le VM → verifica **`Stopped (deallocated)`**.
