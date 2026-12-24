# 2. Key Terminologies & Mathematical Concepts

This document provides a concise reference for the core dependency definitions, RocksDB key layouts, and streaming terminology used across **I-LinkMonitor**.

---

## 1. Primary Data Dependencies

### Data Dependency
A structural relationship between dataset columns derived from the values present in the data, defining data quality rules and schema invariants.

### Unary Dependency
A dependency involving exactly one attribute on the source or Left-Hand Side (LHS). I-LinkMonitor targets unary UCCs, unary INDs, and unary FDs over live insert/delete streams.

### Optimistic Start
Every candidate dependency starts **valid** at the Master on an empty dataset (zero duplicates or conflicts). Rules flip to *violated* when counter-examples arrive and flip **back to valid** if deletes later remove all violations.

---

## 2. Unary Unique Column Combination (UCC)

### Definition & Meaning
A column $A$ satisfies a **Unary Unique Column Combination (UCC)** if every value in $A$ occurs at most once. In relational databases, UCCs identify primary key candidates.

$$\text{UCC}(A) \iff \forall v \in \text{dom}(A),\ \text{frequency}_A(v) \le 1$$

### Key Terms
* **Frequency:** The active row count for a specific `(file_id, column_id, value)` tuple.
* **UCC Violation:** A distinct value $v$ in column $A$ whose frequency is strictly greater than 1 ($`\text{frequency}_A(v) > 1`$).
* **Violation Count:** The number of distinct violating values in a column (not the total number of duplicate rows).
* **Boundary Transitions ($`1 \leftrightarrow 2`$):** Crossing $`oldCount \le 1 \land newCount > 1`$ increments the column's violation count by `+1`; crossing $`oldCount > 1 \land newCount \le 1`$ decrements it by `-1`.

### Global Validity Rule

$$\text{GlobalViolations}(A) = \sum_{p=0}^{P-1} \text{PartitionViolations}_p(A) = 0$$

---

## 3. Unary Functional Dependency (FD)

### Definition & Meaning
A **Functional Dependency (FD)**, written $A \rightarrow B$, states that the value of Left-Hand Side (LHS) attribute $A$ uniquely determines the value of Right-Hand Side (RHS) attribute $B$.

$$A \rightarrow B \iff \forall x \in \text{dom}(A),\ |\{B.r \mid r \in R \land A.r = x\}| \le 1$$

### Key Terms
* **LHS / RHS:** Left-Hand Side (determining attribute $A$) and Right-Hand Side (determined attribute $B$).
* **Pair Count:** The active row count for a specific $(x, y)$ value pair under $(A=x, B=y)$.
* **Distinct-RHS Count:** The number of distinct $B$ values associated with a single LHS value $x$.
* **Violating LHS Value:** An LHS value $x$ mapped to more than one distinct RHS value ($`\text{distinctRHS}(x) > 1`$).
* **FD Violation Count:** The number of violating LHS values for candidate $A \rightarrow B$.

### Global Validity Rule

$$\text{GlobalFDViolations}(A \rightarrow B) = \sum_{p=0}^{P-1} \text{ViolatingLHS}_p(A \rightarrow B) = 0$$

---

## 4. Unary Inclusion Dependency (IND)

### Definition & Meaning
An **Inclusion Dependency (IND)**, written $A \subseteq B$, states that all distinct values present in source attribute $A$ are included in target attribute $B$ (foreign key candidates).

$$A \subseteq B \iff \text{dom}(A) \subseteq \text{dom}(B)$$

### Key Terms
* **Source & Target:** Source attribute $A$ (contained set) and Target attribute $B$ (containing set).
* **Distinct Count ($`\text{distinct}(A)`$):** Number of distinct active values in column $A$.
* **Shared Count ($`\text{shared}(A, B)`$):** Number of distinct values present in **both** attribute $A$ and attribute $B$.
* **Vacuous Inclusion:** An empty source column ($`\text{distinct}(A) = 0`$) holds vacuously for every target attribute $B$.
* **Cross-File IND:** An IND where source $A$ and target $B$ belong to different CSV files.

### Global Validity Rule

$$\sum_{p=0}^{P-1} \text{distinct}_p(A) = \sum_{p=0}^{P-1} \text{shared}_p(A, B)$$

---

## 5. Subsystem & Storage Architecture Terms

### Stream & Workload Terms
* **Workload Log:** Double-quoted (`QuoteMode.ALL`), semicolon-separated (`;`) Change Data Capture (CDC) CSV with a prepended `op` column (`"i"` = insert / `+1`, `"d"` = delete carrying the full row / `-1`). `TableStream` strips `op` so it is never profiled as a data column.
* **Round-Robin Batching:** Producer interleaves `--batchSize` (default `1000`) records across all CSV streams so cross-table INDs update dynamically rather than waiting for one file to finish.
* **Intra-Batch Cancellation:** Producer folds `InvertedIndexDelta` updates within a batch (`deltas[value][columnId]`); matching `+1` and `-1` operations cancel to `0` and are suppressed before publishing to Kafka.

### Kafka Infrastructure
* **Kafka Key:** Routing key ensuring key-coherence across partitions:
  * `debezium.ucc_ind` (`InvertedIndexDelta`): Key = raw `value` string.
  * `debezium.fds` (`FdRecord`): Key = `"<file_id>:<lhs_col_id>:<lhs_value>"`.
* **Fixed Partition Ownership (`assign()`):** Consumer workers call `consumer.assign()` (never group `subscribe()`) so Kafka rebalances cannot detach a partition from its local disk directory (`stateDir/<topic>-<partition>`). Consumer auto-topic creation is disabled so partition counts always match the Producer.

### RocksDB State Storage & Consumer Engine
* **Shared `debezium.ucc_ind` Engine:** `CompositeTopicHandler` parses each `InvertedIndexDelta` once and invokes `FrequencyProcessor.process()` to emit a `FrequencyTransition(oldCount, newCount)` shared by both `IndHandler` and `UccHandler`.
* **Batch Prefetch (`multiGet`):** Before evaluating a poll batch, `CompositeTopicHandler#prepareBatch` (`IndHandler#prepareMessages`) and `FdsHandler#prepareBatch` prefetch all required RocksDB keys in a single `multiGet` call.
* **Key Prefixes (`StateKeys` & `FdsKeys`):** Byte prefixes isolating RocksDB key spaces per partition:
  * `0x01` **Count:** `[0x01 | (file_id, col_id) | value]` → `int32` row count
  * `0x02` **UCC Violation:** `[0x02 | (file_id, col_id)]` → `int32` violating values (`count > 1`)
  * `0x03` **IND Membership:** `[0x03 | value]` → sorted list of `int64` `(file_id, col_id)` attributes
  * `0x04` **IND Intersection:** `[0x04 | attr_small | attr_large]` → `int32` shared distinct values
  * `0x05` **IND Distinct:** `[0x05 | attr]` → `int32` distinct values in `attr`
  * `0x06` **FD Pair:** `[0x06 | file | lhs | rhs | lhs_len | lhs_val | rhs_val]` → `int32` pair count (length-prefixed `lhs_len` prevents `("ab","c")` vs `("a","bc")` collisions)
  * `0x07` **FD Violation:** `[0x07 | file | lhs | rhs]` → `int32` violating LHS values
  * `0x08` **FD Distinct:** `[0x08 | file | lhs | rhs | lhs_val]` → `int32` distinct RHS values
* **Atomic `WriteBatch` (`WriteContext#flush`):** Writes RocksDB state mutations and the partition's recovery offset atomically together (`consumer.commitAsync` updates Kafka solely for lag tracking).

### Master Aggregator & Frontend
* **Catalog Registration (`CatalogServiceImpl`):** Producer registers file names, column names, integer IDs (`file_id`, `column_id`), and `--dependencies` with the Master over gRPC before streaming data.
* **Incremental Snapshots (`UnreportedChanges`):** Partitions send a full summary on startup and incremental changes (only changed keys with their new absolute counts) every `--reportInterval` (default `500 ms`) or immediately when caught up.
* **Delta Resolution (`applyReported`):** Master computes `diff = reported - previousForPartition`, rechecks only affected candidates, and increments snapshot `version` whenever a dependency verdict flips.
* **Live Polling (`proxy.ts`):** React 19 UI polls the Bun gRPC-to-HTTP proxy every `1000 ms`, skipping re-renders when `version` is unchanged (listing INDs up to `IND_LIST_LIMIT = 10,000` unless filtered by file).
