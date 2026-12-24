# 12. Conclusion and Future Work

## 12.1 Conclusion

**I-LinkMonitor** demonstrates that Big Data profiling (**Unary UCC**, **Unary IND**, and **Unary FD**) can execute incrementally over live insert/delete streams without full table rescans. On `2.86M` TPC-H operations (`TPCH-inserts`, 16 Kafka partitions), partition-parallel processing scales up to **`3.47×` (UCC)**, **`5.53×` (IND)**, and **`4.60×` (FD)** on a single 8-core/16-thread machine, while key-coherent Kafka partitioning, compact Protobuf/gRPC messaging, and RocksDB batch prefetching keep every partition isolated and accurate.

---

## 12.2 Future Work

### 1. Beyond Unary (*n*-ary / Composite Dependencies)
* **Composite UCCs & FDs (`{A, B}`, `{A, B} → C`):** Move from single-column checks to lattice-based multi-column discovery (e.g., composite keys like `(L_ORDERKEY, L_LINENUMBER)` in TPC-H `lineitem`), pruning supersets once a minimal rule holds and expanding only when violations appear.
* **Composite INDs (`(A, B) ⊆ (C, D)`):** Key Kafka messages by hashed multi-column tuple strings to discover composite foreign keys incrementally without cross-partition joins.
* **Approximate / Relaxed Profiling:** Track violation counts (`> 0`) to surface *near*-dependencies (e.g., `99.9%` valid FDs/UCCs) on noisy real-world Big Data streams.

### 2. System & Performance Optimizations (From Codebase & Benchmark Analysis)
* **Shared RocksDB Block Cache (`StateStore.java`):** Currently every topic partition allocates an independent `256 MB` `LRUCache` (`2 × P` caches when running all 3 dependencies). Sharing one process-wide `LRUCache` and adding a `--blockCacheMb` flag would allow **UCC + IND + FD** to run concurrently within `16 GB` RAM.
* **Accelerating FD Throughput (`651.2 s` at 16T):** Apply producer-side batch folding to `FdRecord` (similar to `InvertedIndexDelta`), skip already-broken `(lhs → rhs)` pairs on append-only streams (`deleteRate = 0`), and explore column-pair pruning.
* **Topic-Scoped Master State ([`PartitionSummaryServiceImpl.java`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java)):** Key `partitionStates` by `(topic, partitionId)` rather than `partitionId` alone so `debezium.ucc_ind` and `debezium.fds` can scale with independent partition counts.

### 3. Experiments, Production CDC & Team Lead Alignment
* **Team Lead Review:** Align on research priorities (e.g., *n*-ary expansion vs. RocksDB/FD optimization) with the Team Lead.
* **Remaining Benchmarks:** Execute the **multi-system LAN tests** (see [[9. Experimental Setup & Evaluation|9-Experimental-Evaluation]]) and **mixed insert/delete runs** (`--deleteRate 0.2`) to measure violation recovery under churn.
* **Master Checkpointing & Live Debezium CDC:** Persist Master snapshots for crash recovery and plug live database CDC streams (PostgreSQL/MySQL via Debezium) directly into the existing Kafka topics.
