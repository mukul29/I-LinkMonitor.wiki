# 2. Unary Unique Column Constraint (UCC) Discovery

## Formal Definition
A column $A$ satisfies a Unary Unique Column Constraint $\operatorname{UCC}(A)$ if and only if no distinct value occurs more than once:

$$\operatorname{UCC}(A) \iff \forall v,\ \operatorname{frequency}_A(v) \le 1$$

---

## State Transition Logic

Each consumer worker tracks value frequencies in RocksDB (`COUNT: file_id:column_id:value`). A UCC violation is defined as a distinct value having $\text{frequency} > 1$.

flowchart TD
    subgraph Top ["Insert Flow"]
        direction LR
        F0_top["Frequency = 0"] -->|Insert| F1_top["Frequency = 1"]
        F1_top -->|Insert| F2_top["Frequency = 2 (Violation +1)"]
    end

    subgraph Bottom ["Delete & Higher Frequencies"]
        direction RL
        F3_bot["Frequency = 3+"] --> F1_bot["Frequency = 1 (Violation -1)"]
        F1_bot -->|Delete| F0_bot["Frequency = 0"]
    end

    %% Vertical connections matching the diagram
    F0_bot -->|Delete| F0_top
    F1_top -->|Delete| F0_bot
    F2_top -->|Insert| F1_bot

### Boundary Rules
* **$1 \rightarrow 2$ Transition:** Violation counter for column $A$ increases by $+1$.
* **$2 \rightarrow 1$ or $2 \rightarrow 0$ Transition:** Violation counter for column $A$ decreases by $-1$.
* **$3 \rightarrow 4$ or higher:** No change to violation count (the value was already violating uniqueness).

---

## Master Aggregation Formula

The Master aggregates partition-local violation totals:

$$\operatorname{GlobalViolations}(A) = \sum_{p=0}^{P-1} \operatorname{PartitionViolations}_p(A)$$

$$\operatorname{UCC}(A) \text{ is Valid} \iff \operatorname{GlobalViolations}(A) = 0$$