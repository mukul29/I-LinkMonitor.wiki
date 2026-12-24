# 1. Foundations: What & Why

## 1.1 What is Data Profiling in Big Data?

Data profiling automatically analyzes raw datasets to discover their hidden structural rules—such as which columns act as unique IDs, which columns reference other tables, and which columns functionally determine others.

In **Big Data**, datasets are large and constantly changing (rows are inserted and deleted continuously), making full table rescans on every modification prohibitively slow. **I-LinkMonitor** solves this by incrementally profiling **Unary UCCs**, **Unary INDs**, and **Unary FDs** over a live stream of inserts (`op=i`) and deletes (`op=d`).

> **Core Idea (Optimistic Start):** An empty table has zero duplicates or conflicts, so every candidate rule starts **valid** at the Master. As inserts and deletes stream in, rules flip to *violated* when counter-examples appear—and flip **back to valid** if deletes later remove all violations.

---

## 1.2 Core Concepts: Dual-Audience Perspective

Assume tables `Students(StudentID, Name, ZipCode, City)` and `Enrollments(StudentID, Course)`:

### 1. Unary Unique Column Combination (UCC)
* **The Intuitive Explanation:** Every student in `Students` must have a unique `StudentID`. If two rows get assigned the same `StudentID` (`count > 1`), uniqueness breaks. A UCC holds when **no value in a column appears more than once**.
* **The Formal Definition:** A column $A$ satisfies a Unary Unique Column Combination $\text{UCC}(A)$ if and only if no distinct value occurs more than once:

$$\text{UCC}(A) \iff \forall v,\ \text{frequency}_A(v) \le 1$$

---

### 2. Unary Functional Dependency (FD)
* **The Intuitive Explanation:** Think of a postal address lookup: `ZipCode → City`. Knowing `ZipCode` uniquely determines `City`. An FD $A \rightarrow B$ breaks if the same `ZipCode` maps to **2 or more** different `City` values.
* **The Formal Definition:** A directed functional dependency $A \rightarrow B$ holds if every distinct value in left-hand side (LHS) column $A$ maps to at most one distinct value in right-hand side (RHS) column $B$:

$$A \rightarrow B \iff \forall x,\ |\{B.r : A.r = x\}| \le 1$$

---

### 3. Unary Inclusion Dependency (IND)
* **The Intuitive Explanation:** Every `StudentID` in `Enrollments` must exist in `Students` (`Enrollments.StudentID ⊆ Students.StudentID`, like a Foreign Key). An IND $A \subseteq B$ breaks if `Enrollments` contains a `StudentID` that is **not** in `Students`.
* **The Formal Definition:** A unary inclusion dependency $A \subseteq B$ holds if every distinct value present in source column $A$ is also present in target column $B$ (an empty column $A$ holds vacuously):

$$A \subseteq B \iff \text{distinct}(A) = \text{shared}(A, B)$$

---

## 1.3 Related Work & Project Scope

### Related Work Comparison

| Approach | Examples | Strength | Gap Addressed by I-LinkMonitor |
| --- | --- | --- | --- |
| **Static / Batch Profilers** | Metanome, HyFD, BINDER, SPIDER | High accuracy on static snapshots | Must re-scan the entire dataset when rows change |
| **Incremental Profilers** | Dynamic inverted-index & diff-set algorithms | Updates dependencies without full rescans | Mostly single-node; hard to scale across machines |
| **I-LinkMonitor** | — | Key-coherent Kafka partitioning + RocksDB + gRPC delta Master | Scales across threads & LAN nodes with live UI updates |

### Project Scope
* **In Scope:** Unary UCC, IND, and FD discovery over insert (`op=i`) and delete (`op=d`) streams; deterministic workload replay; selective dependency runs (`--dependencies`); single-machine multi-threading and multi-machine LAN execution; live React UI.
* **Out of Scope:** Multi-column (*n*-ary) dependencies, automatic data cleaning/repair, multi-broker Kafka replication.

---

## 1.4 Infrastructure Technologies (Tech Used & Why)

### Complete Tech Stack

| Layer | Technology | Role |
| --- | --- | --- |
| **Core Language & Build** | Java 21, Maven | Producer, Consumer, Master, Workload Generator |
| **Streaming Backbone** | Apache Kafka 3.8.0 (KRaft, Docker) | Partitioned event streaming (`debezium.ucc_ind`, `debezium.fds`) |
| **Local State Store** | RocksDB 9.11.2 (`rocksdbjni`) | Fast embedded key-value store per partition |
| **Serialization & RPC** | Protocol Buffers 4.33.5, gRPC 1.82.2 | Compact binary messages & consumer-to-master RPC |
| **Performance & CLI** | FastUtil 8.5.18, JCommander 3.0, Lombok | Low-overhead primitive collections & CLI flags |
| **Frontend & Proxy** | React 19, TypeScript, Vite 8, Bun | Live dependency dashboard + gRPC-to-HTTP proxy |

### Why Apache Kafka? (Topics, Partitions & Pros)
* **Topics:** Named streams where the Producer writes events and Consumers read them. I-LinkMonitor uses two topics: `debezium.ucc_ind` (for Unary UCC & Unary IND) and `debezium.fds` (for Unary FD).
* **Partitions:** Each topic is split into parallel lanes called **partitions** (e.g., 6, 16, or 24 partitions). Different consumer threads or different machines on a LAN can process separate partitions concurrently.
* **Why KRaft & Key-Based Routing:**
  1. **Key-based routing:** Messages with the same Kafka key *always* land in the exact same partition, preserving sequential order for inserts (`+1`) and deletes (`-1`).
  2. **Horizontal scaling:** Add threads (`--threads`) or LAN machines (`--partitionRange`) to process partitions in parallel without cross-partition coordination.
  3. **Decoupling & durability:** Producer and Consumers operate independently at their own speeds without losing events, running without ZooKeeper overhead in Kafka 3.8.0 KRaft mode.

### Why Embedded RocksDB?
Standard Java in-memory maps (`HashMap`) hit `OutOfMemoryError` on large streams, while external databases like PostgreSQL add network round-trip latency. Embedded **RocksDB 9.11.2 (`rocksdbjni`)** provides:
* **In-Process Native Speed:** Reads and writes directly to local disk storage (`stateDir/<topic>-<partition>`) with a per-partition `256 MB` block cache and no network hops.
* **Batched Prefetching (`multiGet`):** Fetches all required keys for a Kafka poll batch in one call instead of thousands of individual disk reads.
* **Atomic Commits (`WriteBatch`):** Writes state mutations and the partition's recovery offset atomically together (`WriteContext#flush`).

### Why gRPC + Protocol Buffers?
* **Smaller message size:** Protocol Buffers 4.33.5 packs payloads into compact binary bytes instead of verbose JSON/text with repeated column strings. Long file and column names are mapped once to small integer IDs (`file_id`, `column_id`) via the Master catalog.
* **Faster strongly typed RPC:** gRPC 1.82.2 over HTTP/2 enforces `.proto` contracts for **Producer → Master**, **Consumer → Master**, and **Master → Frontend** communication.
