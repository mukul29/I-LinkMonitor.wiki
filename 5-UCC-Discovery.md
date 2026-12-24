# 5. Unary Unique Column Combination (UCC) Engine

## 5.1 Message & State Format

| Layer | Key | Value | Example |
| :--- | :--- | :--- | :--- |
| **Kafka (`debezium.ucc_ind`)** | `value` (`String`) | `InvertedIndexDelta` (Protobuf bytes) | Key: `"Alice"` → `{ file_id: 1, value: "Alice", column_deltas: { 0: +1 } }` |
| **RocksDB (`0x01` Count)** | `[0x01 \| (file_id, col_id) \| value]` | `int32` row count | `"Alice"` in col `0` → `2` |
| **RocksDB (`0x02` Violation)** | `[0x02 \| (file_id, col_id)]` | `int32` violating values (`count > 1`) | Col `0` → `1` |

---

## 5.2 End-to-End Logic (`Producer → Kafka → Consumer → Master → Frontend`)

1. **Producer (Intra-Batch Cancellation):** Uses the **exact same** batch-folded `InvertedIndexDelta` Protobuf message (`+1`/`-1` deltas folded in `deltas[value][columnId]`, canceling same-batch `0`s) shared directly with IND:

   $$\text{Net Delta} = (+1 \text{ insert}) + (-1 \text{ delete}) = 0$$

   If the net delta is `0`, the entry is suppressed before sending to Kafka.
2. **Kafka (`debezium.ucc_ind`):** Publishes to `debezium.ucc_ind` with **Key = `value`** (e.g., `"Alice"`). Every occurrence of `"Alice"` always routes to the same partition.
3. **Consumer (`UccHandler`):** `CompositeTopicHandler` parses each `InvertedIndexDelta` once and invokes `FrequencyProcessor.process()`, which updates the `0x01` count and emits `FrequencyTransition(oldCount, newCount)`:
   * If `oldCount <= 1 && newCount > 1`: `"Alice"` just became a duplicate → **violation count `+1`** (`0x02`).
   * If `oldCount > 1 && newCount <= 1`: the duplicate cleared → **violation count `-1`** (`0x02`).
4. **Master & Frontend:** Master sums violation counts across all partitions for each column. If `totalViolations == 0`, the column is a **valid UCC**; otherwise it is flagged on `UccView.tsx`.

---

## 5.3 Frequency Boundary State Machine ($`1 \leftrightarrow 2`$)

```mermaid
flowchart LR
    F0["Frequency = 0"] -->|"Insert"| F1["Frequency = 1"]
    F1 -->|"Insert"| F2["Frequency = 2 (Violation +1)"]
    F2 -->|"Insert"| F3["Frequency = 3+ (No Change)"]
    F3 -->|"Delete (count > 2)"| F2stay["Frequency = 2+ (No Change)"]
    F2 -->|"Delete (2 → 1)"| F1_v["Frequency = 1 (Violation -1)"]
    F1_v -->|"Delete"| F0_v["Frequency = 0"]
    F1 -->|"Delete"| F0_v
```

### Boundary Rules
* **`oldCount <= 1 && newCount > 1`:** A distinct value transitions from unique (`0` or `1`) to duplicate (`>= 2`). Column violation counter increments by `+1`.
* **`oldCount > 1 && newCount <= 1`:** A duplicate value drops back to unique (`1`) or absent (`0`). Column violation counter decrements by `-1`.
* **`count >= 2` staying `>= 2`:** No change to the violation counter (the value was already counted as one violating value).

---

## 5.4 Master Global Aggregation

$$\text{GlobalViolations}(A) = \sum_{p=0}^{P-1} \text{PartitionViolations}_p(A)$$

$$\text{UCC}(A) \text{ is Valid} \iff \text{GlobalViolations}(A) = 0$$

---

## 5.5 Why It Helps & Implementation References

* **Why It Helps:** Keying by `value` lets every partition detect duplicates **100% independently**, while sharing `debezium.ucc_ind` and `FrequencyProcessor` with IND halves Kafka traffic and RocksDB count writes.
* **Producer & Schema:** [`Producer#flushBatch`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L60-L80) · [`InvertedIndexDelta`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/protobuf/link_event.proto#L22-L26)
* **Consumer & Keys:** [`UccHandler#handle`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ucc/UccHandler.java#L24-L70) · [`StateKeys`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/StateKeys.java#L15-L20)
* **Master & UI:** [`PartitionSummaryServiceImpl#recheckUccs`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L347-L356) · [`UccView.tsx`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/src/components/UccView.tsx)
