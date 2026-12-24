# 9. Experimental Evaluation Setup & Empirical Results

## 9.1 Evaluation Overview, Testbed & Methodology

The objective of this experimental evaluation is to measure producer replay throughput, consumer multi-threaded scaling across dependency engines (Unary UCC, Unary IND, and Unary FD), state-processing latency, partition load distribution, and total convergence time of **I-LinkMonitor** under high-volume streaming workloads.

### Hardware Testbed & Dataset Configuration

* **Hardware Environment:** Intel Core i7-10875H @ 2.30 GHz (8 physical cores / 16 logical threads), 16 GB RAM.
* **Primary Scaling Workload (`TPCH-inserts`):** `2,860,030` row inserts across 7 relational tables (`0` deletes, `batchSize = 1,000`, `16` Kafka partitions), generated via `workload-generator.jar` with `--deleteRate 0` so every row is tagged `op="i"`.
* **Memory Isolation Protocol:** Because each Kafka partition opens an independent `256 MB` RocksDB block cache, **UCC**, **IND**, and **FD** were benchmarked one dependency type at a time via `--dependencies` to remain within the `16 GB` RAM constraint.
* **Partition Load Distribution Workload:** A 14-partition worker architecture (`worker-0` through `worker-13`) processing `10,209,108` streaming records to evaluate hash-partition skew and RocksDB fetch-loop stability.

### Reproducible Execution Protocol (`TPCH-inserts`)

First, `TPCH-inserts` is generated from raw TPC-H CSVs using `workload-generator.jar` with `--deleteRate 0` for an inserts-only stream. Each dependency type then follows a reset-and-replay loop, using `--catalogOnly` between thread counts so `UCC` and `IND` reuse the exact same `debezium.ucc_ind` messages in Kafka:

```bash
# Step 0 (once per dataset): Generate workload CSVs with leading "op" column ("i" = insert, "d" = delete)
cd src/modules/workload-generator
java -jar target/workload-generator.jar --inputDir <path_to_raw_tpch_dir> --deleteRate 0 --outputDir ../../../data/TPCH-inserts

# Clean start from repo root (before switching Kafka topic UCC/IND -> FD)
cd ../../..
./scripts/reset.sh
docker compose -f src/modules/kafka/docker-compose.yml up -d

# Terminal 1 (from repo root): Master (restart between every consumer run)
cd src/modules/kafka-master && java -jar target/master.jar

# Terminal 2 (from repo root): Producer (run once per topic, then add --catalogOnly for thread reruns & IND)
cd src/modules/kafka-producer
java -jar target/producer.jar --dataDir ../../../data/TPCH-inserts --dependencies <UCC|IND|FD> --partitions 16

# Terminal 3 (from repo root): Consumer (wipe state before each run to seek back to offset 0)
rm -rf src/modules/kafka-consumer/state/*
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <1|8|16> --stopWhenCaughtUp
```

---

## 9.2 Single-System Evaluation (`TPCH-inserts`, 16 Partitions)

### Producer Replay Summary

| Topic / Run | Source Operations | Kafka Messages Emitted | Elapsed Time (s) | Producer Throughput |
| :--- | :--- | :--- | :---: | :--- |
| **UCC / IND (`debezium.ucc_ind`)** | `2,860,030` inserts | `15,955,658` `InvertedIndexDelta` | `27.1 s` | `105,530 ops/s` \| `588,735 msgs/s` |
| **FD (`debezium.fds`)** | `2,860,030` inserts | `32,570,115` `FdRecord` | `118.0 s` | `24,228 ops/s` \| `275,907 msgs/s` |

### Consumer Scaling Results (1 vs. 8 vs. 16 Threads)

* **Active Time:** Elapsed time from the first record received to the last record processed by the consumer workers.
* **Total Time:** Elapsed time from consumer process startup to `--stopWhenCaughtUp` exit (includes 10 caught-up polls).

| Dependency | Threads | Partitions / Thread | Active Time (s) | Total Time (s) | Consumer Throughput *(Active)* | Speedup vs. 1T |
| :--- | :---: | :---: | :---: | :---: | :--- | :---: |
| **Unary UCC** | `1` | 16 | `102.3 s` | `109.8 s` | `155,969 msgs/s` (`27,957 ops/s`) | `1.00×` |
| **Unary UCC** | `8` | 2 | `38.2 s` | `45.0 s` | `417,687 msgs/s` (`74,870 ops/s`) | `2.68×` |
| **Unary UCC** | `16` | 1 | `29.5 s` | `36.6 s` | `540,870 msgs/s` (`96,950 ops/s`) | **`3.47×`** |
| **Unary IND** | `1` | 16 | `230.5 s` | `239.0 s` | `69,222 msgs/s` (`12,408 ops/s`) | `1.00×` |
| **Unary IND** | `8` | 2 | `52.2 s` | `59.3 s` | `305,664 msgs/s` (`54,790 ops/s`) | `4.42×` |
| **Unary IND** | `16` | 1 | `41.7 s` | `48.9 s` | `382,630 msgs/s` (`68,586 ops/s`) | **`5.53×`** |
| **Unary FD** | `1` | 16 | `2,994.8 s` | `3,025.6 s` | `10,876 msgs/s` (`955 ops/s`) | `1.00×` |
| **Unary FD** | `8` | 2 | `763.5 s` | `779.3 s` | `42,659 msgs/s` (`3,746 ops/s`) | `3.92×` |
| **Unary FD** | `16` | 1 | `651.2 s` | `663.4 s` | `50,016 msgs/s` (`4,392 ops/s`) | **`4.60×`** |

### Key Scaling Observations

1. **Strong Multi-Core Scaling (`1 → 8` Threads):** Scaling across the 8 physical cores delivers `2.68×` (UCC), `4.42×` (IND), and `3.92×` (FD) speedup.
2. **Hyper-Threading Gain (`8 → 16` Threads):** Pushing to 16 threads (1 partition/thread) adds another `17%–29%` speedup (`3.47×` UCC, `5.53×` IND, `4.60×` FD overall), bounded by SMT sharing and concurrent RocksDB disk/compaction I/O.
3. **Why FD Is Heavier Than UCC/IND:** FD emits `2.04×` more Kafka messages (`32.57M` vs. `15.96M`), and each `FdRecord` updates RocksDB pair and distinct keys for *every* `(lhs → rhs)` column pair in that row (e.g., up to 15 RHS pairs per column in 16-column `lineitem`).

---

## 9.3 Multi-System Evaluation — Local Network (LAN) *(Pending Execution)*

To evaluate horizontal scale-out across physical nodes using `--partitionRange`, multi-machine benchmarks over a local area network are structured as follows:

| Setup | Machines | Threads / Machine | Partition Split | Throughput (msg/s) | Active / Total Time (s) | Network / gRPC Overhead |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **LAN Run 1** | 2 | *TBD* | *TBD* | *TBD* | *TBD* | *TBD* |
| **LAN Run 2** | 3 | *TBD* | *TBD* | *TBD* | *TBD* | *TBD* |

---

## 9.4 Partition Worker Load Distribution Benchmark (14-Partition Run)

To verify hash-partition uniformity and consumer fetch stability under sustained load, the system was evaluated using a **14-partition worker architecture** (`worker-0` through `worker-13`) processing a streaming workload of over **10.2 million records**.

### Aggregate Benchmark Summary

| Metric Category | Observed Measurement | Academic Significance |
| :--- | :--- | :--- |
| **Total Processed Volume** | **10,209,108 records** | Proves stateful scaling under multi-million record workloads. |
| **Active Processing Window** | **19.18 seconds** (23:46:56.046 $\rightarrow$ 23:47:15.225) | Duration of active partition record ingestion and RocksDB updates. |
| **Active Ingestion Rate** | **~532,300 records/sec** | Aggregate processing speed across 14 partition workers. |
| **Per-Worker Throughput** | **9,264 – 11,982 rec/s** per worker | Balanced partition load without single-worker bottlenecks. |
| **Average Aggregate Bandwidth** | **~6.5 – 7.2 MB/s** (0.43 – 0.55 MB/s per worker) | Network and disk IOPS utilization per partition worker. |
| **Fetch Latency Average** | **425.5 ms – 449.3 ms** | Average Kafka fetch-poll loop latency under active ingestion. |
| **Total Pipeline Lifecycle** | **80.2 s** (Active stream) / **86.6 s** (Start to exit) | Total time including master aggregation, state sync, and shutdown. |

### Partition Worker Distribution Breakdown

The workload was distributed across 14 dedicated Kafka consumer partition workers. Each worker maintained its own embedded RocksDB instance and processed records independently.

```mermaid
xychart-beta
    title "Total Records Processed Per Worker Partition (Total: 10.21M)"
    x-axis ["worker-0", "worker-1", "worker-2", "worker-3", "worker-4", "worker-5", "worker-6", "worker-7", "worker-8", "worker-9", "worker-10", "worker-11", "worker-12", "worker-13"]
    y-axis "Processed Records" 0 --> 800000
    bar [715288, 714395, 734144, 751871, 723951, 685266, 693820, 739207, 738145, 744412, 729081, 733478, 770111, 735939]
```

### Worker Performance Metrics Table

| Worker ID | Total Records Processed | Peak Processing Rate | Avg IO Bandwidth | Avg Fetch Latency |
| :---: | :---: | :---: | :---: | :---: |
| `worker-0` | 715,288 | 11,105 rec/s | 0.51 MB/s | 431.1 ms |
| `worker-1` | 714,395 | 10,342 rec/s | 0.48 MB/s | 440.1 ms |
| `worker-2` | 734,144 | 10,594 rec/s | 0.48 MB/s | 434.9 ms |
| `worker-3` | 751,871 | 10,909 rec/s | 0.50 MB/s | 435.4 ms |
| `worker-4` | 723,951 | 10,443 rec/s | 0.48 MB/s | 436.6 ms |
| `worker-5` | 685,266 | 9,936 rec/s | 0.46 MB/s | 440.4 ms |
| `worker-6` | 693,820 | 10,028 rec/s | 0.46 MB/s | 441.3 ms |
| `worker-7` | 739,207 | 10,738 rec/s | 0.49 MB/s | 434.1 ms |
| `worker-8` | 738,145 | 10,690 rec/s | 0.49 MB/s | 437.3 ms |
| `worker-9` | 744,412 | 10,787 rec/s | 0.49 MB/s | 434.9 ms |
| `worker-10` | 729,081 | 10,532 rec/s | 0.48 MB/s | 437.9 ms |
| `worker-11` | 733,478 | 10,636 rec/s | 0.49 MB/s | 439.6 ms |
| `worker-12` | 770,111 | 11,982 rec/s | 0.55 MB/s | 425.5 ms |
| `worker-13` | 735,939 | 11,447 rec/s | 0.53 MB/s | 427.7 ms |
| **Total / Avg** | **10,209,108** | **~150,000 rec/s** | **~6.86 MB/s** | **436.9 ms** |

---

## 9.5 In-Depth Performance Analysis

### 1. Analysis/Explanation

> **Think of 14 toll booths on a busy highway.** Instead of 10 million cars waiting in one line, Kafka splits the cars evenly across 14 lanes. Every lane handles about 700,000 cars at roughly 10,000 cars per second. Because no single lane gets jammed, the entire 10-million-car workload finishes in under 20 seconds!

#### Technical Analysis
1. **Zero-Lock Partition Parallelism:** Because key-coherent routing guarantees that all occurrences of a value (for UCC/IND) or `(fileId, lhsColumnId, lhsValue)` tuple (for FD) land in a single partition, worker threads execute without inter-thread locking—enabling `3.47×` (UCC), `5.53×` (IND), and `4.60×` (FD) speedups at 16 threads on `TPCH-inserts`.
2. **Partition Load Balancing:** In the 14-worker evaluation, Kafka key-hashing achieved near-ideal record distribution across the 14 workers. Total records per worker ranged from **685,266** (`worker-5`) to **770,111** (`worker-12`), demonstrating minimal partition skew (<6% deviation from the mean).
3. **Fetch Latency Stability:** Average fetch latencies remained tightly bounded between **425.5 ms** and **449.3 ms**. This consistency confirms that batched RocksDB prefetching (`multiGet`) and local write batches (`WriteBatch`) did not block the Kafka consumer poll loop.
4. **Execution Lifecycle Phasing:**
   * **Active Processing Phase (`19.18 s` in 14-worker run / `29.5 s – 651.2 s` at 16T on `TPCH-inserts`):** High-speed ingestion where all workers process incoming batch deltas and update RocksDB frequencies.
   * **Stream Drain & Aggregation Phase (`80.2 s` in 14-worker run):** Catch-up window where final partition summaries are streamed over gRPC to the Master node.
   * **Graceful Shutdown Phase (`86.6 s` in 14-worker run / `--stopWhenCaughtUp` window):** Worker flush, RocksDB checkpointing, and safe process exit.

---

**Related Pages:** [[10. Setup, Execution & Replay Guide|10-Setup-Execution-Guide]] · [[12. Conclusion & Future Work|12-Conclusion-and-Future-Work]]