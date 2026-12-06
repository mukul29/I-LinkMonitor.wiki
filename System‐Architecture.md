# 1. System Architecture & Runtime Flow

## Module Overview

| Module Name | Tech Stack | Primary Responsibility |
| :--- | :--- | :--- |
| **workload-generator** | Java 21, JCommander | Converts raw CSV rows into deterministic insert ($op=i$) and delete ($op=d$) operation streams using a seedable random generator. |
| **kafka-producer** | Java 21, Kafka Client 3.8 | Reads workload batches, registers catalog metadata with Master, cancels intra-batch insert/delete pairs, and publishes protobuf deltas. |
| **kafka-consumer** | Java 21, RocksDB 9.11, gRPC | Maintains partition-bound RocksDB state stores, tracks offsets atomically in write batches, and streams incremental summaries to Master. |
| **kafka-master** | Java 21, gRPC Server | Maintains global candidate set, aggregates partition violation/shared counts, and computes dependency verdicts. |
| **frontend** | React 19, TypeScript, Bun Proxy | Polls Master via HTTP-to-gRPC proxy once per second to visualize valid UCCs, FD matrices, and IND subsets. |

---

## Multi-Topic Partitioning Scheme

Kafka events are routed based on semantic key invariants to guarantee single-partition isolation for identical key entities:

1. **`debezium.ucc_ind` Topic:**
   * **Payload:** `InvertedIndexDelta` (value string, file ID, column delta map).
   * **Kafka Key:** `value` string (e.g., `"London"`).
   * **Guarantee:** All attribute occurrences of `"London"` across the dataset route to the exact same consumer partition.

2. **`debezium.fds` Topic:**
   * **Payload:** `FdRecord` (file ID, LHS column ID, LHS value, RHS value map, delete flag).
   * **Kafka Key:** `fileId:lhsColumnId:lhsValue` (e.g., `"1:3:London"`).
   * **Guarantee:** All RHS associations for a given LHS value stream to the same partition worker.

---

## Storage & Communication Layer
                    [Consumer Partition Worker]
                    ┌─────────────────────────┐
                    │  Kafka Poll (Batch)     │
                    │            │            │
                    │            ▼            │
                    │  In-Memory WriteContext │
                    │            │            │
                    │            ▼            │
                    │  Atomic RocksDB Write   │
                    │  (State + Kafka Offset) │
                    └────────────┬────────────┘
                                 │ Incremental gRPC Summary
                                 ▼
                      [Kafka Master Node]
                   (Synchronized State Map)

# 2. Unary Unique Column Constraint (UCC) Discovery

## Formal Definition
A column $A$ satisfies a Unary Unique Column Constraint $\operatorname{UCC}(A)$ if and only if no distinct value occurs more than once:

$$\operatorname{UCC}(A) \iff \forall v,\ \operatorname{frequency}_A(v) \le 1$$

---

## State Transition Logic

Each consumer worker tracks value frequencies in RocksDB (`COUNT: file_id:column_id:value`). A UCC violation is defined as a distinct value having $\text{frequency} > 1$.

```mermaid
flowchart LR
    F0["Frequency = 0"] -->|Insert| F1["Frequency = 1"]
    F1 -->|Insert| F2["Frequency = 2 (Violation +1)"]
    F2 -->|Insert| F3["Frequency = 3+"]
    F3 -->|Delete| F1_v["Frequency = 1 (Violation -1)"]
    F1_v -->|Delete| F0_v["Frequency = 0"]
    F1 -->|Delete| F1_v
    F0_v -->|Delete| F0
```

### Boundary Rules
* **$1 \rightarrow 2$ Transition:** Violation counter for column $A$ increases by $+1$.
* **$2 \rightarrow 1$ or $2 \rightarrow 0$ Transition:** Violation counter for column $A$ decreases by $-1$.
* **$3 \rightarrow 4$ or higher:** No change to violation count (the value was already violating uniqueness).

---

### Master Aggregation Formula

The Master aggregates partition-local violation totals:

$$\text{GlobalViolations}(A) = \sum_{p=0}^{P-1} \text{PartitionViolations}_p(A)$$

$$\text{UCC}(A) \text{ is Valid} \iff \text{GlobalViolations}(A) = 0$$