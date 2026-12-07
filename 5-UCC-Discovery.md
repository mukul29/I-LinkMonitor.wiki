# 5. Unary Unique Column Constraint (UCC) Engine

## 5.1 Intra-Batch Cancellation in the Producer

When processing a batch of operations, `Producer.java` cancels matching inserts and deletes occurring within the same batch window:

$$\text{Net Delta} = (+1 \text{ insert}) + (-1 \text{ delete}) = 0$$

If the net delta is $0$, the record is suppressed before sending to Kafka. This reduces network load without affecting final consumer state.

---

## 5.2 RocksDB Key-Space Layout

Consumer workers store state using structured byte prefixes:

```text
1. Value Frequency Key:
   [COUNT_PREFIX] : [file_id] : [column_id] : [value]  ==>  int32 (frequency)

2. Partition Violation Key:
   [VIOLATION_PREFIX] : [file_id] : [column_id]        ==>  int32 (count of values with freq > 1)
```

---

## 5.3 Frequency Boundary State Machine ($1 \leftrightarrow 2$)

`UccHandler.java` evaluates value frequency transitions:

```mermaid
flowchart LR
    F0["Frequency = 0"] -->|Insert| F1["Frequency = 1"]
    F1 -->|Insert| F2["Frequency = 2 (Violation +1)"]
    F2 -->|Insert| F3["Frequency = 3+"]
    F3 -->|Delete| F1_v["Frequency = 1 (Violation -1)"]
    F1_v -->|Delete| F0_v["Frequency = 0"]
    F1 -->|Delete| F0_v
```

### Boundary Rules
* **$1 \rightarrow 2$ Transition:** A value becomes duplicate. Column violation counter increases by $+1$.
* **$2 \rightarrow 1$ or $2 \rightarrow 0$ Transition:** A duplicate value is removed. Column violation counter decreases by $-1$.
* **$3 \rightarrow 4$ or higher:** No change to violation counter (the value was already counted as a violation).

---

## 5.4 Master Global Aggregation

$$\text{GlobalViolations}(A) = \sum_{p=0}^{P-1} \text{PartitionViolations}_p(A)$$

$$\text{UCC}(A) \text{ is Valid} \iff \text{GlobalViolations}(A) = 0$$