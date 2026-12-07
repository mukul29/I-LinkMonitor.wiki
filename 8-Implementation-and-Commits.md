# 6. Implementation & Commit History

## 6.1 75-Commit Chronological Phases

| Phase | Commit Range | Major Engineering Deliverables |
| :--- | :--- | :--- |
| **Phase A: Base Pipeline** | `b0132c1` – `e538959` | Initial repository structure, Maven multi-module POMs, Docker KRaft setup, CSV streaming. |
| **Phase B: Stateful UCC Engine** | `dd246189` – `80801ae` | RocksDB state stores, atomic offset writes, `InvertedIndexDelta` message layout, violation tracking. |
| **Phase C: gRPC Master** | `6d9b450` – `7c7bce0` | Protobuf definitions (`master_messages.proto`), Catalog Service, Partition Summary Service implementation. |
| **Phase D: Stateful IND Engine** | `553ffea` – `0f7dc35` | Attribute ID packing/unpacking, `FrequencyProcessor`, distinct/shared counter tracking, membership state. |
| **Phase E: Constant-Cost FD Engine** | `e16559d` – `297fcced` | `FdRecord` processing, 3-level RocksDB key space, $O(1)$ RHS boundary transitions, matrix frontend. |
| **Phase F: Tuning & Scalability** | `f68ca15` – `4318e958` | Batch prefetching, RocksDB tuning, JCommander CLI, multi-machine partition ranges, Bun proxy. |

---

## 6.2 Codebase Class Inventory

The system contains **59 Java source classes**:
* **Master (12 classes):** `MasterNode`, `PartitionSummaryServiceImpl`, `CatalogServiceImpl`, `Catalog`, `PartitionState`, `FdRef`, `IndPairRef`.
* **Producer (8 classes):** `Producer`, `TableStream`, `CatalogClient`, `InvertedIndexDeltaSerializer`, `ProtobufSerializer`.
* **Consumer (37 classes):** `Consumer`, `ConsumerWorker`, `StateStore`, `WriteContext`, `UccHandler`, `FdsHandler`, `IndHandler`, `FrequencyProcessor`, `PartitionStateLoader`.
* **Workload Generator (2 classes):** `WorkloadGenerator`, `WorkloadCommand`.