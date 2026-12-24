# 7. Unary Inclusion Dependency (IND) Engine

## 7.1 Dual-Counter Partition Principle

Rather than broadcasting missing values across workers, `IndHandler.java` tracks two partition-local metrics:
* $\text{distinct}_p(A)$: Distinct values in source column $A$ on partition $p$.
* $\text{shared}_p(A, B)$: Distinct values present in **both** column $A$ and column $B$ on partition $p$.

The Master evaluates global validity by summing partition counters (an empty column $A$ with $\text{distinct}(A) = 0$ holds vacuously):

$$\text{GlobalDistinct}(A) = \sum_{p=0}^{P-1} \text{distinct}_p(A), \quad \text{GlobalShared}(A, B) = \sum_{p=0}^{P-1} \text{shared}_p(A, B)$$

$$A \subseteq B \text{ is Valid} \iff \text{GlobalDistinct}(A) = \text{GlobalShared}(A, B)$$

---

## 7.2 Message & State Format

| Layer | Key | Value | Example |
| :--- | :--- | :--- | :--- |
| **Kafka (`debezium.ucc_ind`)** | `value` (`String`) | `InvertedIndexDelta` (Protobuf bytes) | Key: `"CS101"` → `{ file_id: 2, value: "CS101", column_deltas: { 1: +1 } }` |
| **RocksDB (`0x01` Count)** | `[0x01 \| (file_id, col_id) \| value]` | `int32` row count | `"CS101"` in `attr(2,1)` → `1` |
| **RocksDB (`0x03` Membership)** | `[0x03 \| value]` | Sorted list of `int64` `(file_id, col_id)` | `"CS101"` → `[attr(1,0), attr(2,1)]` |
| **RocksDB (`0x04` Intersection)** | `[0x04 \| attr_small \| attr_large]` | `int32` shared distinct values | `(attr(1,0), attr(2,1))` → `45` |
| **RocksDB (`0x05` Distinct)** | `[0x05 \| attr]` | `int32` distinct values in `attr` | `attr(2,1)` → `45` |

---

## 7.3 End-to-End Logic (`Producer → Kafka → Consumer → Master → Frontend`)

1. **Producer:** Folds all rows in a batch into `deltas[value][columnId]` (`+1` insert, `-1` delete). All columns in that table sharing `value` pack into **one** `InvertedIndexDelta` message, and same-batch `+1`/`-1` pairs cancel to `0` (never sent).
2. **Kafka (`debezium.ucc_ind`):** Publishes with **Key = `value`** (e.g., `"CS101"`). Every occurrence of `"CS101"` across *all* tables routes to the exact same partition.
3. **Consumer (`IndHandler`):** `FrequencyProcessor` updates the `0x01` count and emits `FrequencyTransition(oldCount, newCount)`. `IndHandler` reacts **only** when a value enters ($`old \le 0 \land new > 0`$) or leaves ($`old > 0 \land new \le 0`$) an attribute—updating `0x03` membership and in-memory `distinct(A)` (`0x05`) and `shared(A, B)` (`0x04`) counters, which flush once at batch end (`IndWriteContext#stageChanges`).
4. **Master & Frontend:** Master sums `distinct(A)` and `shared(A, B)` across all partitions. `A ⊆ B` holds iff `sum(distinct(A)) == sum(shared(A, B))`. Live results render in `IndView.tsx` (up to `IND_LIST_LIMIT = 10,000` unless filtered by file).

---

## 7.4 Worked Partition Calculation

| Partition Worker | Source $A$ Values | Target $B$ Values | $\text{distinct}_p(A)$ | $\text{shared}_p(A, B)$ |
| :--- | :--- | :--- | :---: | :---: |
| **Partition 0** | `["London", "Paris"]` | `["London"]` | **2** | **1** |
| **Partition 1** | `["Rome"]` | `["Rome", "Berlin"]` | **1** | **1** |
| **Global Sums** | — | — | **3** | **2** |

> **Verdict:**  
> $\text{GlobalDistinct}(A) = 3 \neq \text{GlobalShared}(A, B) = 2 \implies \mathbf{A \subseteq B \text{ is INVALID}}$ *(Missing 1 value: `"Paris"`)*

---

## 7.5 Why It Helps & Implementation References

* **Why It Helps:** Counting what is **shared** (intersection) rather than what is missing means a partition only updates attributes that actually contain `value`—no cross-partition communication or back-filling is ever needed.
* **Producer & Schema:** [`Producer#flushBatch`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L60-L80) · [`InvertedIndexDelta`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/protobuf/link_event.proto#L22-L26)
* **Consumer & Keys:** [`IndHandler`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ind/IndHandler.java) · [`IndWriteContext`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ind/IndWriteContext.java) · [`StateKeys`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/StateKeys.java#L21-L32)
* **Master & UI:** [`PartitionSummaryServiceImpl#recheckInds`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L371-L403) · [`IndView.tsx`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/src/components/IndView.tsx)
