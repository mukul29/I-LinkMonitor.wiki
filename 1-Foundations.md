# 1. Foundations: What & Why

## 1.1 Core Concepts: Dual-Audience Perspective

### 1. Unary Unique Column Constraint (UCC)
*  **The Intuitive Explanation:** Imagine a school registration system. Every student must have a unique `Student_ID`. If two students get assigned the ID `1042`, the system breaks. A UCC ensures that **no value in a column appears more than once**.
*  **The Formal Definition:** A column $A$ satisfies a Unary Unique Column Constraint $\text{UCC}(A)$ if and only if no distinct value occurs more than once:
$$\text{UCC}(A) \iff \forall v,\ \text{frequency}_A(v) \le 1$$

---

### 2. Unary Functional Dependency (FD)
* **The Intuitive Explanation:** Think of a postal address lookup. If you enter the Zip Code `35037`, the City *must* be `"Marburg"`. The Zip Code strictly determines the City name. An FD $A \rightarrow B$ means that **if two rows share the same value in Column $A$, they MUST share the same value in Column $B$**.
* **The Formal Definition:** A directed functional dependency $A \rightarrow B$ holds if every distinct value in left-hand side (LHS) column $A$ maps to exactly one distinct value in right-hand side (RHS) column $B$:
$$A \rightarrow B \iff \forall x,\ |\{B.r : A.r = x\}| \le 1$$

---

### 3. Unary Inclusion Dependency (IND)
* **The Intuitive Explanation:** Imagine a store catalog. Every `Product_ID` listed on a customer sales receipt *must* exist in the store's master inventory list. An IND $A \subseteq B$ means **every single value present in Column $A$ can be found inside Column $B$**.
* **The Formal Definition:** A unary inclusion dependency $A \subseteq B$ holds if every distinct value present in source column $A$ is also present in target column $B$:
$$A \subseteq B \iff \text{distinct}(A) = \text{shared}(A, B)$$

---

## 1.2 Infrastructure Technologies

### Why Apache Kafka?
Kafka acts as a high-speed routing highway. Rather than sending data randomly:
1. **Key-Based Partition Routing:** Kafka hashes every message key. All records for value `"London"` stream to the exact same partition worker.
2. **Sequential Ordering:** Inserts ($+1$) and deletes ($-1$) for the same entity arrive in chronological order.
3. **KRaft Mode:** Runs without ZooKeeper overhead using high-performance consensus in Kafka 3.8.

### Why Embedded RocksDB?
Standard Java in-memory maps (`HashMap`) crash with `OutOfMemoryError` on large streams, while relational databases like PostgreSQL add network latency. Embedded **RocksDB (JNI 9.11)** provides:
* **In-Process C++ Speed:** Reads and writes directly to local NVMe storage from the Java process without network overhead.
* **Atomic Batch Commits (`WriteBatch`):** Writes state mutation deltas and the current Kafka partition offset together in one atomic operation.