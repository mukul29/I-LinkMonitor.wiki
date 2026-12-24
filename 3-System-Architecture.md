# 3. System Architecture & Streaming Pipeline

## 3.1 Technology Stack & Component Responsibilities

| Layer / Module | Core Technologies | Primary Responsibility |
| :--- | :--- | :--- |
| **`workload-generator`** | Java 21, Maven, JCommander 3.0, Apache Commons CSV | Converts raw semicolon-separated CSVs into reproducible, double-quoted (`QuoteMode.ALL`) insert (`op="i"`) and delete (`op="d"`) CDC streams. |
| **`kafka-producer`** | Java 21, Kafka Client 3.8.0, Protobuf 4.33.5, FastUtil 8.5.18 | Registers catalog metadata (`file_id`, `column_id`, `--dependencies`) with Master via gRPC, creates Kafka topics, performs intra-batch cancellation for UCC/IND, and publishes binary Protobuf payloads in round-robin batches. |
| **Streaming Backbone** | Apache Kafka 3.8.0 (KRaft, Docker) | Provides key-coherent partitioned topics: `debezium.ucc_ind` (Unary UCC & IND) and `debezium.fds` (Unary FD). |
| **`kafka-consumer`** | Java 21, RocksDB 9.11.2 (`rocksdbjni`), gRPC 1.82.2, FastUtil 8.5.18 | Pins each partition to a fixed worker thread via `assign()`, prefetches keys in bulk (`multiGet`), commits state + recovery offsets atomically, and streams incremental `UnreportedChanges` snapshots to Master. |
| **`kafka-master`** | Java 21, gRPC Server 1.82.2, Protobuf 4.33.5 | Maintains the file/column catalog, aggregates partition summaries via delta math (`applyReported`), rechecks affected candidates, and increments `version` on verdict flips. |
| **`frontend`** | React 19, TypeScript, Vite 8, Bun | Polls the Bun HTTP-to-gRPC proxy (`proxy.ts`) every `1000 ms`, skipping re-renders when `version` is unchanged. |

---

## 3.2 End-to-End Pipeline Diagram

```mermaid
flowchart LR
  CSV["Raw CSVs"] --> WG["workload-generator"]
  WG --> WL["Workload CSVs"]
  WL --> P["kafka-producer"]
  P -->|"1. Register Catalog via gRPC"| M["kafka-master"]
  P -->|"2. debezium.ucc_ind"| K["Kafka Partitions"]
  P -->|"2. debezium.fds"| K
  K --> C["kafka-consumer threads + RocksDB"]
  C -->|"3. Partition Snapshots via gRPC"| M
  M -->|"4. Combine & Final Check"| PX["Bun Proxy"]
  PX --> UI["React Frontend"]
```

---

## 3.3 Shared Execution Pipeline (`Workload → Producer → Kafka → Consumer → Master → Frontend`)

### 0. Workload Generator — Deterministic Insert/Delete Streams
* **Logic:** Converts raw semicolon-separated CSVs (`;`) into self-contained, double-quoted Change Data Capture (CDC) logs (`QuoteMode.ALL`) by prepending a leading **`op`** column (`"op";"Col1";"Col2";...`). Each row is written as an **insert (`"i"`)**, and a fraction `--deleteRate` (default `0.1`, or `0` for insert-only runs like `TPCH-inserts`) is scheduled as a matching **delete (`"d"`)** carrying the full row `1` to `--maxGap` (`500,000`) rows later (clamped within EOF), controlled by `--seed` (`42`). Headerless files (`--hasHeader false`) receive generated column names `Attr_1 ... Attr_n`. When the Producer's `TableStream` reads the workload, it strips `op` (so `op` is never profiled as a data column) and converts `"i" → +1` / `"d" → -1` (for `InvertedIndexDelta`) or `is_delete = false / true` (for `FdRecord`).
* **Why / How It Helps:** Carrying the full row in `"d"` records keeps the Producer stateless, deterministic seeding makes every run reproducible across batch sizes, and separating `op` from schema columns keeps dependency candidates clean.
* **Implementation:** [`WorkloadGenerator#generate`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/workload-generator/src/main/java/com/linkmonitor/workload/WorkloadGenerator.java#L92-L162) · [`TableStream`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java#L53-L92)

### 1. Producer — Catalog Registration & Round-Robin Batching
* **Logic:** Before sending data, the Producer registers all file names, column names, integer IDs, and selected `--dependencies` with the Master over gRPC (`CatalogServiceImpl`). It then creates the required Kafka topics (`--partitions`, default `6`) and streams all CSV files in **round-robin** batches (`--batchSize`, default `1000`).
* **Why / How It Helps:** Small integer IDs (`file_id`, `column_id`) replace long strings to shrink wire messages, while round-robin interleaving lets cross-table INDs update dynamically instead of waiting for one full table to finish before the next starts.
* **Implementation:** [`Producer#buildCatalog`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L158-L181) · [`Producer#main`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L290-L309)

### 2. Kafka — Key-Coherent Partitioning
* **Logic:** The Producer publishes Protobuf byte payloads to `debezium.ucc_ind` or `debezium.fds` with deterministic string keys. Kafka hashes each key so identical keys always land in the same partition (consumers disable auto-topic creation so partition counts always match).
* **Why / How It Helps:** Each Consumer partition sees 100% of the history for its assigned keys, allowing worker threads and LAN machines to run independently without cross-partition coordination.
* **Implementation:** [`Producer#flushBatch`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L43-L136)

### 3. Consumer — Fixed Partition Ownership, Batch Prefetch & Atomic RocksDB Flush
* **Logic:**
  * **Fixed Ownership:** Workers use `consumer.assign()` (not group `subscribe()`) to pin each partition to a fixed thread/machine (`stateDir/<topic>-<partition>`).
  * **Batch Prefetch:** Before processing a poll batch, `CompositeTopicHandler#prepareBatch` (plus `IndHandler#prepareMessages`) and `FdsHandler#prepareBatch` fetch all needed RocksDB keys in **one** `multiGet` call.
  * **Shared Engine (`debezium.ucc_ind`):** `CompositeTopicHandler` parses each `InvertedIndexDelta` **once** and runs `FrequencyProcessor.process()` to emit a `FrequencyTransition(oldCount, newCount)` shared by both `IndHandler` and `UccHandler`.
  * **Atomic Flush:** `WriteContext#flush` writes the RocksDB `WriteBatch` and the partition's recovery offset atomically together (while `consumer.commitAsync` updates Kafka for lag tracking only).
* **Why / How It Helps:** `assign()` prevents Kafka rebalances from separating a partition from its local RocksDB disk files; `multiGet` eliminates thousands of per-record disk reads; sharing `FrequencyProcessor` avoids double-parsing/double-counting; atomic RocksDB offsets prevent lost or double-counted messages on restart.
* **Implementation:** [`ConsumerWorker#run`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L128-L180) · [`CompositeTopicHandler`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/CompositeTopicHandler.java#L34-L71) · [`FrequencyProcessor`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/FrequencyProcessor.java#L19-L25) · [`WriteContext#flush`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java#L115-L129)

### 4. Master & Frontend — Incremental gRPC Snapshots, Delta Resolution & Live Polling
* **Logic:** A partition sends a full summary on startup and **incremental** summaries (`UnreportedChanges`—only changed keys with their new absolute counts) every `--reportInterval` (default `500 ms`) or immediately when caught up. The Master (`PartitionSummaryServiceImpl`) updates global totals using `diff = reported - previousForPartition` (`applyReported`), rechecks *only* affected candidates, and bumps `version` whenever a verdict flips. The React UI polls the Bun gRPC proxy every `1000 ms` and skips re-renders if `version` is unchanged (listing INDs up to `IND_LIST_LIMIT = 10,000` unless filtered by file).
* **Why / How It Helps:** Sending only changed counters keeps gRPC payloads tiny, delta math avoids re-summing all partitions on every update, and `version` gating keeps the UI smooth even on wide datasets.
* **Implementation:** [`ConsumerWorker#reportDue`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L273-L314) · [`PartitionSummaryServiceImpl`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L167-L420) · [`proxy.ts`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/server/proxy.ts#L22-L52)

---

## 3.4 Streaming Protocol Definitions

### `InvertedIndexDelta` Payload (Topic: `debezium.ucc_ind`)
Shared by **Unary UCC** and **Unary IND** discovery. Packages signed column frequency changes by value:

```protobuf
message InvertedIndexDelta {
    string value = 1;
    int32 file_id = 2;
    map<int32, int32> column_deltas = 3; // column_id -> signed delta (+1 / -1)
}
```
* **Kafka Key:** `value` (e.g., `"CS101"` or `"London"`).
* **Guaranteed Invariant:** Every occurrence of a value across *all* columns and tables streams to the exact same consumer partition.

### `FdRecord` Payload (Topic: `debezium.fds`)
Dedicated to **Unary FD** discovery. Packages row-level RHS mappings for an LHS attribute value:

```protobuf
message FdRecord {
    int32 file_id = 1;
    int32 lhs_column_id = 2;
    string lhs_value = 3;
    map<int32, string> rhs_columns = 4; // rhs_column_id -> rhs_value
    bool is_delete = 5;
}
```
* **Kafka Key:** `"<file_id>:<lhs_col_id>:<lhs_value>"` (e.g., `"1:0:10001"`).
* **Guaranteed Invariant:** All rows sharing the same `(file_id, lhs_column_id, lhs_value)` stream to the exact same consumer partition.

* **Schema Definition:** [`link_event.proto`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/protobuf/link_event.proto)

---

## 3.5 Storage & Communication Architecture

```mermaid
flowchart TD
    subgraph Worker ["Consumer Partition Worker"]
        direction TD
        KP["Kafka Poll Batch (assign)"] --> MG["RocksDB Batch Prefetch (multiGet)"]
        MG --> WC["In-Memory WriteContext"]
        WC --> RW["Atomic RocksDB WriteBatch<br/>(State Deltas + Recovery Offset)"]
    end

    RW -->|"Incremental UnreportedChanges (gRPC)"| Master["Kafka Master Node<br/>(Delta Resolution + Version Gating)"]
```
