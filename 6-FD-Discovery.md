# 6. Unary Functional Dependency (FD) Engine

## 6.1 Message & State Format

| Layer | Key | Value | Example |
| :--- | :--- | :--- | :--- |
| **Kafka (`debezium.fds`)** | `"<file_id>:<lhs_col_id>:<lhs_value>"` (`String`) | `FdRecord` (Protobuf bytes) | Key: `"1:0:10001"` → `{ file_id: 1, lhs_column_id: 0, lhs_value: "10001", rhs_columns: { 1: "NYC" }, is_delete: false }` |
| **RocksDB (`0x06` FD Pair)** | `[0x06 \| file \| lhs \| rhs \| lhs_len \| lhs_val \| rhs_val]` | `int32` pair count | `("10001", "NYC")` → `3` |
| **RocksDB (`0x08` FD Distinct)** | `[0x08 \| file \| lhs \| rhs \| lhs_val]` | `int32` distinct RHS values | `"10001"` → `2` (violates!) |
| **RocksDB (`0x07` FD Violation)** | `[0x07 \| file \| lhs \| rhs]` | `int32` violating LHS values | `(col 0 → col 1)` → `1` |

---

## 6.2 Hierarchical Key Space for Constant-Cost Updates

To evaluate $A \rightarrow B$ without scanning historical rows, `FdsHandler` maintains three nested state levels (deleting RocksDB keys whenever counts drop to `0`):

1. **Pair Count Level (`0x06`):**

   ```text
   Key: [0x06 | file | lhs | rhs | lhs_len | lhs_val | rhs_val] -> int32 (pair count)
   ```

   Length-prefixing `lhs_len` ensures variable-length strings such as `("ab", "c")` and `("a", "bc")` never collide.

2. **Distinct RHS Level (`0x08`):**

   ```text
   Key: [0x08 | file | lhs | rhs | lhs_val] -> int32 (distinct RHS count)
   ```

3. **Violating LHS Level (`0x07`):**

   ```text
   Key: [0x07 | file | lhs | rhs] -> int32 (violating LHS count)
   ```

The three key spaces form a hierarchy: pair counts identify which `(lhs_val, rhs_val)` combinations are active, distinct-RHS counts track how many different RHS values map to each LHS value, and the violation count records how many LHS values map to more than one RHS value.

---

## 6.3 End-to-End Logic (`Producer → Kafka → Consumer → Master → Frontend`)

1. **Producer:** Unlike `InvertedIndexDelta`, FDs are row-oriented without batch cancellation: for each row (`op=i` → `is_delete=false`, `op=d` → `is_delete=true`) and each candidate left-hand column `lhs_column_id`, the Producer emits an `FdRecord` carrying `lhs_value` and all other columns in `rhs_columns`.
2. **Kafka (`debezium.fds`):** Publishes to `debezium.fds` with **Key = `"<file_id>:<lhs_col_id>:<lhs_value>"`**. Every row sharing the same LHS value (e.g., `ZipCode = "10001"`) routes to the exact same partition.
3. **Consumer (`FdsHandler`):** Updates the RocksDB **Pair count** (`0x06`) and **Distinct RHS count** (`0x08`) for each `(A → B)` pair—deleting keys when counts drop to `0`:
   * When pair count crosses $`0 \leftrightarrow 1`$, `distinct` shifts by `±1`.
   * When `distinct` crosses $`1 \rightarrow 2`$, `"10001"` violates `A → B` (**violation `+1`**); dropping $`2 \rightarrow 1`$ clears it (**violation `-1`**).
4. **Master & Frontend:** Master sums FD violation counts across all partitions. If `totalViolations == 0`, `A → B` is **valid** and rendered in `FdView.tsx`.

```mermaid
flowchart TD
    Op["Incoming Operation: (lhsValue = x, rhsValue = y)"] --> UpdatePair["Update Pair Count (x, y) [0x06]"]
    UpdatePair --> PairBoundary{"Did pair count cross 0 ↔ 1?"}
    PairBoundary -->|"No"| Flush["Flush Atomic RocksDB Batch"]
    PairBoundary -->|"Yes"| UpdateDistinct["Update Distinct RHS Count [0x08]"]
    UpdateDistinct --> RHSBoundary{"Did distinct RHS count cross 1 ↔ 2?"}
    RHSBoundary -->|"No"| Flush
    RHSBoundary -->|"Yes"| UpdateViolation["Update FD Violation Count [0x07]"]
    UpdateViolation --> Flush
```

---

## 6.4 Master Global Aggregation

Each consumer partition reports its count of violating LHS values for an FD candidate. The Master tracks the latest reported count per partition and calculates the global violation total:

$$\text{GlobalFDViolations}(A \rightarrow B) = \sum_{p=0}^{P-1} \text{ViolatingLHS}_p(A \rightarrow B)$$

$$A \rightarrow B \text{ is Valid} \iff \text{GlobalFDViolations}(A \rightarrow B) = 0$$

---

## 6.5 Why It Helps & Implementation References

* **Why It Helps:** Keying by `(file, lhsCol, lhsVal)` isolates each LHS value's RHS history onto a single partition, so each consumer thread checks FD violations in `O(1)` RocksDB lookups without cross-partition joins.
* **Producer & Schema:** [`Producer#emitFdEvents`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L93-L136) · [`FdRecord`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/protobuf/link_event.proto#L28-L35)
* **Consumer & Keys:** [`FdsHandler`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsHandler.java) · [`FdsWriteContext`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsWriteContext.java) · [`FdsKeys`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsKeys.java)
* **Master & UI:** [`PartitionSummaryServiceImpl#recheckFds`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L335-L344) · [`FdView.tsx`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/src/components/FdView.tsx)
