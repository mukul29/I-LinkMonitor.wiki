# 10. Setup, Reproduction & Execution Guide

## 10.1 Prerequisites
* **Java Development Kit:** JDK 21
* **Build Tool:** Maven
* **Container Runtime:** Docker (with Docker Compose)
* **Frontend & Proxy Runtime:** Bun

> **Tip (`--help`):** Every runnable JAR (`workload-generator.jar`, `master.jar`, `producer.jar`, `consumer.jar`) supports `--help` to print all supported CLI flags and defaults:
> ```bash
> java -jar target/<module>.jar --help
> ```

---

## 10.2 Pull & Build

```bash
git clone git@github.com:mukul29/I-LinkMonitor.git
cd I-LinkMonitor
git pull

for m in workload-generator kafka-master kafka-producer kafka-consumer; do
    (cd src/modules/$m && mvn clean package)
done
```

---

## 10.3 Generate Workload (Once per Dataset)

Place your semicolon-separated CSV dataset inside `data/<dataset_name>/` (or any directory), then convert it into an insert/delete workload. Each output row is double-quoted (`QuoteMode.ALL`) and starts with a prepended **`"op"`** column (**`"i"`** = insert, **`"d"`** = delete with full row). Outputs go to `<path_to_raw_csv_dir>-workload` by default (override with `--outputDir`):

```bash
cd src/modules/workload-generator
java -jar target/workload-generator.jar --help
java -jar target/workload-generator.jar --inputDir <path_to_raw_csv_dir>

# Example (WDC with default 10% deletes):
java -jar target/workload-generator.jar --inputDir ../../../data/WDC

# Example (inserts-only workload like TPCH-inserts):
java -jar target/workload-generator.jar --inputDir <path_to_raw_tpch_dir> --deleteRate 0 --outputDir ../../../data/TPCH-inserts
```

* **Useful Flags:** `--deleteRate` (default `0.1`), `--maxGap` (default `500000` rows), `--seed` (default `42`), `--hasHeader` (default `true`).

---

## 10.4 Start Kafka (Docker)

```bash
# Single machine
docker compose -f src/modules/kafka/docker-compose.yml up -d

# Multi-machine LAN (replace <host_lan_ip> with this machine's LAN IP)
LAN_HOST=<host_lan_ip> docker compose -f src/modules/kafka/docker-compose.yml up -d
```

---

## 10.5 Run Master → Producer → Consumer → Frontend

Start each module from its directory in a separate terminal (**order matters** so the Master receives the catalog and Kafka topics exist before consumers read partition metadata):

```bash
# 1. Master (add --help to inspect port options)
cd src/modules/kafka-master
java -jar target/master.jar --help
java -jar target/master.jar

# 2. Producer (add --help to see --dependencies, --batchSize, --partitions, etc.)
cd src/modules/kafka-producer
java -jar target/producer.jar --help
java -jar target/producer.jar --dataDir <path_to_workload_dir>
# Example: --dataDir ../../../data/<dataset_name>-workload

# 3. Consumer (JAR — add --help to see --threads, --partitionRange, --stateDir, --stopWhenCaughtUp, etc.)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --help
java -jar target/consumer.jar --threads <num_threads>

# 3b. Consumer (Docker alternative — edit args in docker-compose.yml)
docker compose -f src/modules/kafka-consumer/docker-compose.yml up --build

# 4. Frontend (configure src/modules/frontend/.env from .env.example if needed)
cd src/modules/frontend
bun install && bun run dev   # Opens at http://localhost:<vite_port> (default 5173)
```

---

## 10.6 Multi-Machine LAN Consumers

Ensure the Producer creates enough partitions (`--partitions <total_partitions>`), then split `--partitionRange` without overlap across machines (all hosts must reach Kafka on port `9094` and Master on port `50051`):

```bash
# Host A (Kafka + Master machine)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <num_threads> --partitionRange <start_a>-<end_a>

# Host B (Remote machine on the same LAN)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <num_threads> --partitionRange <start_b>-<end_b> \
  --bootstrapServers <host_lan_ip>:9094 --masterHost <host_lan_ip>
# Example for 24 partitions across 2 machines: 0-11 on Host A, 12-23 on Host B
```

---

## 10.7 Reset Between Runs (Full Wipe)

```bash
./scripts/reset.sh   # Deletes Kafka topics, Docker consumer volume, and local RocksDB state
```

Restart `master.jar` as well so its in-memory state starts fresh.

---

## 10.8 Re-running Consumer Thread Tests on Existing Kafka Data

To run the Producer **once** and benchmark multiple consumer `--threads` counts from offset `0` (do **not** run `reset.sh`, as it deletes the topics):

```bash
# 1. Wipe ONLY the consumer's RocksDB state (an empty store auto-seeks Kafka to offset 0)
rm -rf src/modules/kafka-consumer/state/*

# 2. Restart Master in its terminal
cd src/modules/kafka-master && java -jar target/master.jar

# 3. Re-register catalog without re-sending data (use the same --dataDir / --dependencies / --partitions)
cd src/modules/kafka-producer
java -jar target/producer.jar --catalogOnly --dataDir <path_to_workload_dir>

# 4. Run Consumer with the next thread count (--stopWhenCaughtUp exits & logs total time)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <num_threads> --stopWhenCaughtUp
```
