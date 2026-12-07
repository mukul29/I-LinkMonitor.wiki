# 3. System Architecture & Streaming Pipeline

## 3.1 Technology Stack & Component Responsibilities

| Module Name | Core Technologies | Primary Function |
| :--- | :--- | :--- |
| **`workload-generator`** | Java 21, JCommander | Converts raw CSV files into reproducible streams of insert (`op=i`) and delete (`op=d`) operations using a seedable random scheduler. |
| **`kafka-producer`** | Java 21, Kafka Client 3.8, Protobuf | Registers catalog metadata with the Master, performs intra-batch cancellation, and serializes payloads into Kafka topics. |
| **`kafka-consumer`** | Java 21, RocksDB 9.11, gRPC | Runs isolated worker threads owning dedicated partition RocksDB instances; streams state summaries to Master. |
| **`kafka-master`** | Java 21, gRPC Server | Maintains candidate sets, aggregates global partition violation counts, and serves valid dependency snapshots. |
| **`frontend`** | React 19, TypeScript, Bun Proxy | Polls Master snapshot every second via an HTTP-to-gRPC proxy server (`proxy.ts`). |

---

## 3.2 Streaming Protocol Definitions

### `InvertedIndexDelta` Payload (Topic: `debezium.ucc_ind`)
Optimized for UCC and IND discovery. Packages column frequency changes by value:

```protobuf
message InvertedIndexDelta {
    string value = 1;
    int32 file_id = 2;
    map<int32, int32> column_deltas = 3; // column_id -> signed delta (+1 / -1)
}
```
* **Kafka Key:** `value` (e.g., `"London"`).
* **Guaranteed Invariant:** All attribute occurrences of `"London"` stream to the exact same consumer worker.

### `FdRecord` Payload (Topic: `debezium.fds`)
Optimized for FD discovery. Packages full row contexts for LHS attributes:

```protobuf
message FdRecord {
    int32 file_id = 1;
    int32 lhs_column_id = 2;
    string lhs_value = 3;
    map<int32, string> rhs_columns = 4; // rhs_column_id -> rhs_value
    bool is_delete = 5;
}
```
* **Kafka Key:** `fileId:lhsColumnId:lhsValue` (e.g., `"1:3:London"`).
* **Guaranteed Invariant:** All RHS mappings for LHS value `"London"` stream to the exact same consumer worker.

---

## 3.3 Storage & Communication Architecture

```mermaid
flowchart TD
    subgraph Worker ["Consumer Partition Worker"]
        direction TD
        KP["Kafka Poll Batch"] --> WC["In-Memory WriteContext"]
        WC --> RW["Atomic RocksDB Write Batch<br/>(State Mutations + Kafka Offset)"]
    end

    RW -->|Incremental gRPC Summary| Master["Kafka Master Node<br/>(Synchronized State Map)"]
```