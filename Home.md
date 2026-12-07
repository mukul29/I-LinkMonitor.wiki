# I-LinkMonitor: Incremental & Distributed Dependency Discovery

**Authors:** Mukul Joshi, Nihal Satish, Yash Gupta, Sayyam Sancheti  
**Institution:** Department of Mathematics and Computer Science, Philipps-Universität Marburg  
**Supervisor:** Prof. Dr. Thorsten Papenbrock  

---

## 1. Abstract

**I-LinkMonitor** is an incremental, distributed data-profiling system engineered to discover unary integrity constraints—specifically **Unique Column Constraints (UCCs)**, **Functional Dependencies (FDs)**, and **Inclusion Dependencies (INDs)**—from real-time streams of relational data insertions and deletions.

Traditional dependency profiling algorithms (such as TANE, FastFD, and SPIDER) evaluate static dataset snapshots and require complete $O(N)$ or $O(N^2)$ re-computations whenever data is modified. I-LinkMonitor eliminates full-table rescans through a stateful streaming architecture:
1. **Partition-local exact state counting** using embedded RocksDB key-value stores inside Kafka consumer workers.
2. **Global threshold evaluation** via a lightweight gRPC Master node that aggregates partition violation and sharing totals.

This stateful streaming model evaluates dependency updates in **constant time ($O(1)$)** per record transition.

---

## 2. Motivation & Problem Statement

Modern data pipelines continuously process streams of updates. If a database table receives millions of row updates daily:
* **The Static Profiling Bottleneck:** Re-running batch algorithms on every insert/delete takes hours and stalls real-time reporting.
* **The Distributed Lock Bottleneck:** Synchronizing state across multiple worker machines using global locks creates heavy network congestion.

I-LinkMonitor addresses these issues by leveraging Kafka key-based hash partitioning, ensuring that all record events sharing the same semantic key stream to the same worker process. Workers update local RocksDB counters in memory without lock contention.

```mermaid
flowchart TD
    CSV["CSV Dataset"] --> WG["Workload Generator<br/>(Insert / Delete Operations)"]
    WG --> KP["Kafka Producer<br/>(Intra-Batch Cancellation)"]
    
    KP -->|Key: value string| T1["debezium.ucc_ind<br/>(InvertedIndexDelta Stream)"]
    KP -->|Key: file:col:lhsVal| T2["debezium.fds<br/>(FdRecord Stream)"]
    
    T1 --> KC["Kafka Consumer Workers<br/>(Local RocksDB Partition State)"]
    T2 --> KC
    
    KC -->|gRPC Partition Summaries| KM["Kafka Master Node<br/>(Global Verdict Aggregation)"]
    
    KM --> BP["Bun HTTP Proxy"] --> FE["React 19 Dashboard"]
```

---

## 3. Formal Research Questions

* **RQ1 (Exact Streaming Aggregation):** How can unary UCCs, FDs, and INDs be modeled as additive partition metrics such that local counts guarantee exact global validity?
* **RQ2 (Constant-Cost Statefulness):** How can embedded key-value state layouts be structured to achieve $O(1)$ state transitions per insertion or deletion?
* **RQ3 (Zero-Lock Partition Isolation):** How can Kafka key-partitioning invariants be constructed to eliminate inter-worker communication during record ingestion?
* **RQ4 (Stream Convergence & Correctness):** How can a central Master node maintain valid dependency snapshots without retaining raw dataset tuples in memory?

---

## 4. Summary of Key Contributions

* **Multi-Module Streaming Pipeline:** An integrated system combining Java 21 backend microservices, gRPC binary protocols, RocksDB JNI storage, and a React 19 web dashboard.
* **Custom Protobuf Protocols:** Specialized stream payloads (`InvertedIndexDelta` and `FdRecord`) designed for value-routed and LHS-routed Kafka channels.
* **$O(1)$ Partition-Local Algorithms:**
  * **UCC:** Tracks duplicate value frequency boundary transitions ($1 \leftrightarrow 2$) per column.
  * **FD:** Implements a 3-tiered key space tracking pair counts, distinct RHS counts, and violating LHS counts per partition.
  * **IND:** Computes exact partition-local distinct source counts vs. target-shared counts ($\text{distinct}(A) = \text{shared}(A, B)$).
* **Incremental Master Engine:** Evaluates global validity by summing compact partition summaries without storing raw record values.