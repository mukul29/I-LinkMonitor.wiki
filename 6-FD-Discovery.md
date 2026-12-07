# 6. Unary Functional Dependency (FD) Engine

## 6.1 Hierarchical Key Space for $O(1)$ Updates

To evaluate $A \rightarrow B$ without scanning historical rows, `FdsHandler.java` maintains three nested state levels:

1. **Pair Count Level:**
   $$\text{Key: } [\text{FD\_PAIR}] : [f] : [c_{lhs}] : [c_{rhs}] : [v_{lhs}] : [v_{rhs}] \longrightarrow \text{int32 (row count)}$$
2. **Distinct RHS Level:**
   $$\text{Key: } [\text{FD\_DISTINCT}] : [f] : [c_{lhs}] : [c_{rhs}] : [v_{lhs}] \longrightarrow \text{int32 (distinct RHS count)}$$
3. **Violating LHS Level:**
   $$\text{Key: } [\text{FD\_VIOLATION}] : [f] : [c_{lhs}] : [c_{rhs}] \longrightarrow \text{int32 (violating LHS count)}$$

---

## 6.2 State Transition Mechanics

```mermaid
flowchart TD
    Op["Incoming Operation: (lhsValue=x, rhsValue=y)"] --> UpdatePair["Update Pair Count (x, y)"]
    
    UpdatePair --> Pair01["Pair Count 0 ↔ 1<br/>(Distinct RHS Count ±1)"]
    UpdatePair --> PairGt1["Pair Count > 1<br/>(No RHS Count Change)"]
    
    Pair01 --> RHS12["RHS 1 ↔ 2<br/>(Violation ±1)"]
    Pair01 --> RHSGt2["RHS > 2<br/>(No Change)"]
    
    RHS12 --> Flush["Flush Atomic RocksDB Batch"]
    RHSGt2 --> Flush
    PairGt1 --> Flush
```

### Constant-Cost Guarantee
An incoming record updates **one pair count**. Only when a pair count crosses $0 \leftrightarrow 1$ does it update a **distinct RHS count**. Only when a distinct RHS count crosses $1 \leftrightarrow 2$ does it update the **partition violation counter**.

---

## 6.3 Master Global Aggregation

$$\text{GlobalFDViolations}(A \rightarrow B) = \sum_{p=0}^{P-1} \text{ViolatingLHS}_p(A \rightarrow B)$$

$$A \rightarrow B \text{ is Valid} \iff \text{GlobalFDViolations}(A \rightarrow B) = 0$$