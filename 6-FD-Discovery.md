# 6. Unary Functional Dependency (FD) Engine

## 6.1 Hierarchical Key Space for $O(1)$ Updates

To evaluate $A \rightarrow B$ without scanning historical rows, `FdsHandler.java` maintains three nested state levels:

1. **Pair Count Level:**

   ```text
   Key: [FD_PAIR] : [file_id] : [lhs_column_id] : [rhs_column_id]
        : [lhs_value] : [rhs_value] -> int32 (row count)
   ```

2. **Distinct RHS Level:**

   ```text
   Key: [FD_DISTINCT] : [file_id] : [lhs_column_id] : [rhs_column_id]
        : [lhs_value] -> int32 (distinct RHS count)
   ```

3. **Violating LHS Level:**

   ```text
   Key: [FD_VIOLATION] : [file_id] : [lhs_column_id] : [rhs_column_id]
        -> int32 (violating LHS count)
   ```

The three key spaces form a hierarchy: pair counts identify which LHS/RHS combinations are present, distinct-RHS counts track how many different RHS values are associated with each LHS value, and the violation count records how many LHS values determine more than one RHS value.

---

## 6.2 State Transition Mechanics

```mermaid
flowchart TD
    Op["Incoming Operation: (lhsValue = x, rhsValue = y)"] --> UpdatePair["Update Pair Count (x, y)"]
    UpdatePair --> PairBoundary{"Did pair count cross 0 ↔ 1?"}
    PairBoundary -->|"No"| Flush["Flush Atomic RocksDB Batch"]
    PairBoundary -->|"Yes"| UpdateDistinct["Update Distinct RHS Count"]
    UpdateDistinct --> RHSBoundary{"Did distinct RHS count cross 1 ↔ 2?"}
    RHSBoundary -->|"No"| Flush
    RHSBoundary -->|"Yes"| UpdateViolation["Update FD Violation Count"]
    UpdateViolation --> Flush
```

### Constant-Cost Update Logic

An incoming FD record updates one pair count for each relevant RHS column. Only when a pair count crosses the $0 \leftrightarrow 1$ boundary is the corresponding distinct-RHS count changed. The FD violation count is updated only when the distinct-RHS count crosses the $1 \leftrightarrow 2$ boundary.

This avoids rescanning historical rows when an insertion or deletion arrives.

---

## 6.3 Master Global Aggregation

Each consumer partition reports the number of violating LHS values for an FD candidate. The Master maintains the latest reported count for every partition and calculates the global violation total:

$\text{GlobalFDViolations}(A \rightarrow B) = \sum_{p=0}^{P-1} \text{ViolatingLHS}_p(A \rightarrow B)$

The functional dependency holds when the global violation count is zero:

$A \rightarrow B \text{ is valid} \iff \text{GlobalFDViolations}(A \rightarrow B) = 0$
