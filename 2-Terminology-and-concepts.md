# I-LinkMonitor: Key Terminologies & Mathematical Concepts

This document provides a concise reference for the core concepts, data dependency types, state layouts, and architectural terminology used across the **I-LinkMonitor** codebase.

---

## 1. Primary Data Dependencies

### Data Dependency
A structural relationship between dataset columns derived from the values present in the data. Data dependencies define data quality rules and schema invariants.

### Unary Dependency
A dependency involving exactly one attribute on the source or Left-Hand Side (LHS). I-LinkMonitor specifically targets unary UCCs, unary FDs, and unary INDs to ensure linear, constant-cost $O(1)$ partition state transitions.

---

## 2. Unary Unique Column Constraint (UCC)

### Definition & Meaning
A column $A$ satisfies a **Unary Unique Column Constraint (UCC)** if every value in $A$ occurs at most once. In relational databases, UCCs identify primary key candidates or candidate keys.

$$\text{UCC}(A) \iff \forall v \in \text{dom}(A),\ \text{frequency}_A(v) \le 1$$

### Key Terms
* **Frequency:** The total number of active rows containing a specific `(file, column, value)` tuple.
* **UCC Violation:** A distinct value $v$ in column $A$ whose frequency is strictly greater than 1 ($\text{frequency}_A(v) > 1$).
* **Violation Count:** The total number of distinct violating values in a column (not the total number of duplicate rows).
* **$1 \rightarrow 2$ Boundary:** The exact transition point where an insertion causes a unique value to become a duplicate, increasing the column's violation count by $+1$.
* **$2 \rightarrow 1$ Boundary:** The transition point where a deletion reduces a duplicate value back to uniqueness, decreasing the column's violation count by $-1$.

### Global Validity Rule
A UCC holds globally if and only if the sum of all partition-local violation counts equals zero:

$$\text{GlobalViolations}(A) = \sum_{p=0}^{P-1} \text{PartitionViolations}_p(A) = 0$$

---

## 3. Unary Functional Dependency (FD)

### Definition & Meaning
A **Functional Dependency (FD)**, written $A \rightarrow B$, states that the value of Left-Hand Side (LHS) attribute $A$ uniquely determines the value of Right-Hand Side (RHS) attribute $B$. If two rows share the same $A$ value, they must share the same $B$ value.

$$A \rightarrow B \iff \forall x \in \text{dom}(A),\ |\{B.r \mid r \in R \land A.r = x\}| \le 1$$

### Key Terms
* **LHS / RHS:** Left-Hand Side (determining attribute $A$) and Right-Hand Side (determined attribute $B$).
* **Pair Count:** The number of active rows containing a specific $(x, y)$ value combination for $(A=x, B=y)$.
* **Distinct-RHS Count:** The number of distinct $B$ values associated with a single LHS value $x$.
* **Violating LHS Value:** An LHS value $x$ mapped to more than one distinct RHS value ($\text{distinctRHS}(x) > 1$).
* **FD Violation Count:** The number of violating LHS values for a candidate pair $A \rightarrow B$.

### Global Validity Rule
An FD $A \rightarrow B$ holds globally when every partition reports zero violating LHS values:

$$\text{GlobalFDViolations}(A \rightarrow B) = \sum_{p=0}^{P-1} \text{ViolatingLHS}_p(A \rightarrow B) = 0$$

---

## 4. Unary Inclusion Dependency (IND)

### Definition & Meaning
An **Inclusion Dependency (IND)**, written $A \subseteq B$, states that all distinct values present in source attribute $A$ are included in target attribute $B$. INDs represent foreign key relationships between tables.

$$A \subseteq B \iff \text{dom}(A) \subseteq \text{dom}(B)$$

### Key Terms
* **Source & Target:** Source attribute $A$ (contained set) and Target attribute $B$ (containing set).
* **Distinct Count ($\text{distinct}(A)$):** The number of distinct values present in column $A$.
* **Shared Count ($\text{shared}(A, B)$):** The number of distinct values present in **both** attribute $A$ and attribute $B$.
* **Vacuous Inclusion:** An empty source column ($\text{distinct}(A) = 0$) is vacuously included in every target attribute $B$.
* **Cross-File IND:** An IND where source $A$ and target $B$ originate from different CSV files.

### Global Validity Rule
An IND $A \subseteq B$ holds globally when the global sum of distinct source values equals the global sum of shared values between $A$ and $B$:

$$\sum_{p=0}^{P-1} \text{distinct}_p(A) = \sum_{p=0}^{P-1} \text{shared}_p(A, B)$$

---

## 5. Subsystem & Storage Architecture Terms

### Stream & Workload Terms
* **Workload Log:** A sequence of operations representing insertions (`op=i`, $+1$) and deletions (`op=d`, $-1$).
* **Change Data Capture (CDC):** Streaming data changes incrementally rather than replaying entire dataset snapshots.
* **Intra-Batch Cancellation:** A producer optimization that removes inverse operations ($+1$ insert and $-1$ delete for the same entity) occurring within the same batch window prior to sending to Kafka.

### Kafka Infrastructure
* **Kafka Key:** A routing key attached to events. UCC/IND messages use the raw `value` string as key; FD messages use `fileId:lhsColumnId:lhsValue`. This guarantees all events for a specific key land on the exact same consumer partition without requiring inter-worker locks.
* **`InvertedIndexDelta`:** Protobuf message carrying signed column frequency changes for a specific value (Topic: `debezium.ucc_ind`).
* **`FdRecord`:** Protobuf message carrying LHS-to-RHS row associations (Topic: `debezium.fds`).

### RocksDB State Storage
* **State Store:** Embedded RocksDB key-value database attached locally to each Kafka partition worker thread.
* **Key Prefixes (`StateKeys`):** Numeric byte prefixes separating key spaces inside RocksDB:
  * `0x01` **COUNT** — Value frequency `(file, column, value)`
  * `0x02` **VIOLATION** — UCC column duplicate violation count
  * `0x03` **MEMBERSHIP** — Attribute set containing a specific value
  * `0x04` **INTERSECTION** — Pairwise shared-value count for `(A, B)`
  * `0x05` **DISTINCT** — Column distinct-value count
  * `0x06` **FD PAIR** — Row count for `(lhsValue, rhsValue)`
  * `0x07` **FD VIOLATION** — Count of violating LHS values for $A \rightarrow B$
  * `0x08` **FD DISTINCT** — Distinct RHS count per LHS value
* **Atomic WriteBatch:** A single atomic flush committing updated RocksDB counter states along with the processed Kafka partition offset.

### Master Aggregator
* **Master Node:** The central Java service (`kafka-master`) that receives catalog registrations, stores compact partition counter summaries via gRPC, and aggregates global validity.
* **Incremental Aggregation:** Updating global totals by applying only the difference ($\Delta$) reported by a partition, avoiding full rescan operations.
* **Snapshot Version:** A monotonically increasing counter incremented by the Master whenever a dependency verdict flips (from valid to invalid or vice versa).