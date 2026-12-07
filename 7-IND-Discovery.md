# 5. Unary Inclusion Dependency (IND) Engine

## 5.1 Dual-Counter Partition Principle

Rather than broadcasting missing values across workers, `IndHandler.java` tracks two partition-local metrics:
* $\text{distinct}_p(A)$: Distinct values in source column $A$ on partition $p$.
* $\text{shared}_p(A, B)$: Distinct values present in **both** column $A$ and column $B$ on partition $p$.

The Master evaluates global validity by summing partition counters:

$$\text{GlobalDistinct}(A) = \sum_{p=0}^{P-1} \text{distinct}_p(A), \quad \text{GlobalShared}(A, B) = \sum_{p=0}^{P-1} \text{shared}_p(A, B)$$

$$A \subseteq B \text{ is Valid} \iff \text{GlobalDistinct}(A) = \text{GlobalShared}(A, B)$$

---

## 5.2 RocksDB Layout & Worked Example

Attribute presence per distinct value is stored in a packed array:

$$\text{Key: } [\text{MEMBERSHIP\_PREFIX}] : [\text{value}] \longrightarrow \text{Array of Attribute IDs } [(f_1, c_1), (f_2, c_2), \dots]$$

### Worked Partition Calculation

| Partition Worker | Source $A$ Values | Target $B$ Values | $\text{distinct}_p(A)$ | $\text{shared}_p(A, B)$ |
| :--- | :--- | :--- | :---: | :---: |
| **Partition 0** | `["London", "Paris"]` | `["London"]` | **2** | **1** |
| **Partition 1** | `["Rome"]` | `["Rome", "Berlin"]` | **1** | **1** |
| **Global Sums** | — | — | **3** | **2** |

> **Verdict:**  
> $\text{GlobalDistinct}(A) = 3 \neq \text{GlobalShared}(A, B) = 2 \implies \mathbf{A \subseteq B \text{ is INVALID}}$ *(Missing 1 value: `"Paris"`)*