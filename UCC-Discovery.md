# 2. Unary Unique Column Constraint (UCC) Discovery

## Formal Definition

A column $A$ satisfies a Unary Unique Column Constraint $\text{UCC}(A)$ if and only if no distinct value occurs more than once:

$$\text{UCC}(A) \iff \forall v,\ \text{frequency}_A(v) \le 1$$

---

## State Transition Logic

Each consumer worker tracks value frequencies in RocksDB (`COUNT: file_id:column_id:value`). A UCC violation is defined as a distinct value having frequency > 1.

```mermaid
flowchart LR
    F0["Frequency = 0"] -->|Insert| F1["Frequency = 1"]
    F1 -->|Insert| F2["Frequency = 2 (Violation +1)"]
    F2 -->|Insert| F3["Frequency = 3+"]
    F3 -->|Delete| F1_v["Frequency = 1 (Violation -1)"]
    F1_v -->|Delete| F0_v["Frequency = 0"]
    F1 -->|Delete| F0_v
```

---

## Boundary Rules

* **$1 \rightarrow 2$ Transition:** Violation counter for column $A$ increases by $+1$.
* **$2 \rightarrow 1$ or $2 \rightarrow 0$ Transition:** Violation counter for column $A$ decreases by $-1$.
* **$3 \rightarrow 4$ or higher:** No change to violation count (the value was already violating uniqueness).

---

## Master Aggregation Formula

The Master aggregates partition-local violation totals:

$$\text{GlobalViolations}(A) = \sum_{p=0}^{P-1} \text{PartitionViolations}_p(A)$$

$$\text{UCC}(A) \text{ is Valid} \iff \text{GlobalViolations}(A) = 0$$