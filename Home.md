Welcome to the I-LinkMonitor wiki!

# I-LinkMonitor: Incremental & Distributed Dependency Discovery

**Authors:** Mukul Joshi, Nihal Satish, Yash Gupta, Sayyam Sancheti
**Institution/Course:** Informatik/Phillips Universitat Marburg 
**Repository:** 

---

## Abstract

**I-LinkMonitor** is an incremental, distributed system engineered to discover unary data dependencies—specifically **Unique Column Constraints (UCCs)**, **Functional Dependencies (FDs)**, and **Inclusion Dependencies (INDs)**—from streaming CSV row operations (inserts and deletes). 

Traditional dependency profiling algorithms require full static dataset re-computations whenever data changes. I-LinkMonitor solves this limitation through a stateful streaming architecture:

By decoupling partition-local exact counting (maintained via local RocksDB key-value stores) from global threshold evaluation (aggregated centrally by a gRPC Master), I-LinkMonitor evaluates dependency validity in real-time with constant-cost updates per record transition.

---

## Key System Highlights

* **Incremental Streaming Updates:** Supports both row insertions (`+1`) and row deletions (`-1`) without re-scanning historical dataset rows.
* **Partition-Safe Exact Aggregation:**
  * **UCC:** Tracks duplicate value frequency boundary crossings ($1 \leftrightarrow 2$) per column.
  * **FD:** Evaluates $(LHS \rightarrow RHS)$ pair counts and distinct RHS counts per LHS value.
  * **IND:** Computes exact partition-local distinct source counts vs. target-shared value counts ($\sum \text{distinct}(A) = \sum \text{shared}(A, B)$).
* **High-Performance Storage & Messaging:** Built with Apache Kafka 3.8, RocksDB JNI 9.11, Java 21, Protocol Buffers 4.33, and gRPC 1.82.