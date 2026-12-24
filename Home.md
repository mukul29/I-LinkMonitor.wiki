# I-LinkMonitor: Incremental & Distributed Dependency Discovery

> **Real-time Big Data Profiling:** Incremental, partition-coherent discovery of **Unary UCCs**, **Unary INDs**, and **Unary FDs** over streaming inserts and deletes.

**Authors:** Mukul Joshi, Nihal Satish, Yash Gupta, Sayyam Sancheti  
**Institution:** Department of Mathematics and Computer Science, Philipps-Universität Marburg  
**Supervisor:** Prof. Dr. Thorsten Papenbrock  

---

## 1. Abstract

**I-LinkMonitor** is a distributed, incremental data-profiling pipeline engineered to continuously discover unary integrity constraints—specifically **Unary Unique Column Combinations (UCCs)**, **Unary Inclusion Dependencies (INDs)**, and **Unary Functional Dependencies (FDs)**—over live streams of relational row insertions (`op=i`) and deletions (`op=d`).

Traditional static profilers (such as Metanome, HyFD, BINDER, and SPIDER) analyze static dataset snapshots and must re-scan unchanged data whenever rows change. I-LinkMonitor eliminates full-table rescans through a stateful, partition-isolated streaming architecture:

1. **Key-coherent Kafka partitioning** routes every event sharing a semantic key (`value` for UCC/IND; `<file_id>:<lhs_col_id>:<lhs_value>` for FD) to the same fixed consumer partition without inter-worker locks.
2. **Embedded RocksDB partition state** performs batched `multiGet` prefetches and constant-cost boundary checks (`WriteContext#flush` commits state deltas and recovery offsets atomically).
3. **Incremental gRPC Master aggregation** tracks partition deltas (`UnreportedChanges`) using an **Optimistic Start** model—every candidate rule starts **valid**, flips to *violated* when counter-examples arrive, and flips **back to valid** if deletes later remove all violations—serving live updates to a React 19 dashboard.

---

## 2. Motivation, Quick Primer & Scope

### Motivation & Objective
* **Motivation:** Static profilers waste compute by re-scanning unchanged data whenever rows are inserted or deleted, while naive distributed state requires heavy cross-node locking.
* **Objective:** Build a distributed, incremental profiling pipeline that continuously tracks **Unary UCCs**, **Unary INDs**, and **Unary FDs** over a live stream of row operations—scaling across multiple threads and LAN machines while displaying live results on a web dashboard.

### Quick Primer
Assume tables `Students(StudentID, Name, ZipCode, City)` and `Enrollments(StudentID, Course)`:

| Dependency Type | Plain-English Meaning | Example | When Does It Break (Violation)? |
| --- | --- | --- | --- |
| **Unary UCC** *(Unique Column Combination)* | A single column where **every value is unique** (no duplicates). | `Students.StudentID` | A `StudentID` appears in **more than 1 row** (`count > 1`). |
| **Unary IND** *(Inclusion Dependency)* | Every distinct value in column `A` **also exists** in column `B` ($`A \subseteq B`$, like a Foreign Key). | `Enrollments.StudentID ⊆ Students.StudentID` | `Enrollments` has a `StudentID` that is **not** in `Students`. |
| **Unary FD** *(Functional Dependency)* | Knowing column `A` **uniquely determines** column `B` ($`A \rightarrow B`$). | `ZipCode → City` | The same `ZipCode` maps to **2 or more** different `City` values. |

> **Core Idea (Optimistic Start):** An empty table has zero duplicates or conflicts, so every candidate rule starts **valid** at the Master. As inserts and deletes stream in, rules flip to *violated* when counter-examples appear—and flip **back to valid** if deletes later remove all violations.

### Project Scope
* **In Scope:** Unary UCC, IND, and FD discovery over insert (`op=i`) and delete (`op=d`) streams; deterministic workload replay; selective dependency runs (`--dependencies`); single-machine multi-threading and multi-machine LAN execution (`--partitionRange`); live React UI.
* **Out of Scope:** Multi-column (*n*-ary) dependencies, automatic data cleaning/repair, multi-broker Kafka replication.

---

## 3. Pipeline Overview

```mermaid
flowchart LR
  CSV["Raw CSVs"] --> WG["workload-generator"]
  WG --> WL["Workload CSVs (op=i / op=d)"]
  WL --> P["kafka-producer"]
  P -->|"1. Register Catalog via gRPC"| M["kafka-master"]
  P -->|"2. debezium.ucc_ind (Key: value)"| K["Kafka Partitions"]
  P -->|"2. debezium.fds (Key: file:lhsCol:lhsVal)"| K
  K --> C["kafka-consumer threads + RocksDB"]
  C -->|"3. Partition Snapshots via gRPC"| M
  M -->|"4. Combine & Final Check"| PX["Bun Proxy"]
  PX --> UI["React 19 Frontend"]
```

---

## 4. Formal Research Questions

* **RQ1 (Exact Streaming Aggregation):** How can unary UCCs, FDs, and INDs be modeled as additive partition metrics such that local counts guarantee exact global validity?
* **RQ2 (Constant-Cost Statefulness):** How can embedded key-value state layouts be structured to achieve $`O(1)`$ local state updates per insertion or deletion?
* **RQ3 (Zero-Lock Partition Isolation):** How can Kafka key-partitioning invariants be constructed to eliminate inter-worker communication during record ingestion?
* **RQ4 (Stream Convergence & Correctness):** How can a central Master node maintain valid dependency snapshots without retaining raw dataset tuples in memory?

---

## 5. Summary of Key Contributions & Results

* **End-to-End Streaming Pipeline:** Java 21 modules (`workload-generator`, `kafka-producer`, `kafka-consumer`, `kafka-master`), Apache Kafka 3.8.0 (KRaft), RocksDB 9.11.2, Protobuf 4.33.5 / gRPC 1.82.2, Bun proxy, and React 19 UI.
* **Shared & Specialized CDC Protocols:** `InvertedIndexDelta` (`debezium.ucc_ind`) with intra-batch `+1`/`-1` cancellation shared by UCC and IND (halving Kafka traffic and RocksDB count writes), alongside row-oriented `FdRecord` (`debezium.fds`).
* **Partition-Local Algorithms:**
  * **UCC:** Tracks duplicate value frequency boundary transitions ($`1 \leftrightarrow 2`$) per column.
  * **FD:** Implements a 3-tiered, length-prefixed RocksDB key space tracking pair counts, distinct RHS counts, and violating LHS counts per partition.
  * **IND:** Tracks partition-local distinct source counts vs. target-shared intersection counts: $`\text{distinct}(A) = \text{shared}(A, B)`$.
* **Incremental Master Engine:** Evaluates global validity via delta updates (`applyReported`) without storing raw tuples.
* **Multi-Core Scaling (`TPCH-inserts`, 2.86M ops, 16 partitions):** Delivers **`3.47×` (UCC)**, **`5.53×` (IND)**, and **`4.60×` (FD)** speedup scaling from 1 to 16 consumer threads (see [[9. Experimental Setup & Evaluation|9-Experimental-Evaluation]]).

---

## 6. Wiki Navigation

* [[1. Foundations: What & Why|1-Foundations]]
* [[2. Terminology & Concepts|2-Terminology-and-concepts]]
* [[3. System Architecture & Streaming Pipeline|3-System-Architecture]]
* [[4. Workload Generation and CDC|4-Workload-Generation-and-CDC]]
* [[5. Unary UCC Discovery Engine|5-UCC-Discovery]]
* [[6. Unary FD Discovery Engine|6-FD-Discovery]]
* [[7. Unary IND Discovery Engine|7-IND-Discovery]]
* [[8. Implementation & Commit History|8-Implementation-and-Commits]]
* [[9. Experimental Setup & Evaluation|9-Experimental-Evaluation]]
* [[10. Setup, Execution & Replay Guide|10-Setup-Execution-Guide]]
* [[11. References|11-References]]
* [[12. Conclusion & Future Work|12-Conclusion-and-Future-Work]]
