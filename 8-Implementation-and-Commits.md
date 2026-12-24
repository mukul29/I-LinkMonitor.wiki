# 8. Implementation & Commit History

## 8.1 75-Commit Chronological Phases

| Phase | Commit Range | Major Engineering Deliverables |
| :--- | :--- | :--- |
| **Phase A: Base Pipeline** | `b0132c1` – `e538959` | Initial repository structure, Maven multi-module POMs, Docker KRaft setup, CSV streaming. |
| **Phase B: Stateful UCC Engine** | `dd246189` – `80801ae` | RocksDB state stores, atomic offset writes, `InvertedIndexDelta` message layout, violation tracking. |
| **Phase C: gRPC Master** | `6d9b450` – `7c7bce0` | Protobuf definitions (`master_messages.proto`), Catalog Service, Partition Summary Service implementation. |
| **Phase D: Stateful IND Engine** | `553ffea` – `0f7dc35` | Attribute ID packing/unpacking, `FrequencyProcessor`, distinct/shared counter tracking, membership state. |
| **Phase E: Constant-Cost FD Engine** | `e16559d` – `297fcced` | `FdRecord` processing, 3-level RocksDB key space, $`O(1)`$ RHS boundary transitions, matrix frontend. |
| **Phase F: Tuning & Scalability** | `f68ca15` – `4318e958` | Batch prefetching, RocksDB tuning, JCommander CLI, multi-machine partition ranges, Bun proxy. |

---

## 8.2 Codebase Class Inventory

The backend contains **59 Java source classes** alongside the **TypeScript/React 19 frontend** and **Bun gRPC-to-HTTP proxy**:
* **Master (12 classes):** `MasterNode`, `PartitionSummaryServiceImpl`, `CatalogServiceImpl`, `Catalog`, `PartitionState`, `FdRef`, `IndPairRef`.
* **Producer (8 classes):** `Producer`, `TableStream`, `CatalogClient`, `InvertedIndexDeltaSerializer`, `ProtobufSerializer`.
* **Consumer (37 classes):** `Consumer`, `ConsumerWorker`, `StateStore`, `WriteContext`, `UccHandler`, `FdsHandler`, `IndHandler`, `FrequencyProcessor`, `PartitionStateLoader`, `CompositeTopicHandler`, `StateKeys`, `IndWriteContext`, `FdsWriteContext`, `FdsKeys`.
* **Workload Generator (2 classes):** `WorkloadGenerator`, `WorkloadCommand`.
* **Frontend & Proxy:** Bun proxy (`proxy.ts`) + React components (`IndView.tsx`, `FdView.tsx`, `UccView.tsx`).

---

## 8.3 Pipeline Module & Symbol Map

| Stage / Engine | Key Classes, Methods & Files |
| :--- | :--- |
| **Workload Generation** | [`WorkloadGenerator#generate`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/workload-generator/src/main/java/com/linkmonitor/workload/WorkloadGenerator.java#L92-L162) · [`TableStream`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java#L53-L92) |
| **Producer & CDC Schemas** | [`Producer#buildCatalog`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L158-L181) · [`Producer#flushBatch`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L43-L136) · [`Producer#emitFdEvents`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L93-L136) · [`Producer#main`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L290-L309) · [`link_event.proto`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/protobuf/link_event.proto#L22-L35) |
| **Consumer Core & Shared Engine** | [`ConsumerWorker#run`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L128-L180) · [`ConsumerWorker#reportDue`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L273-L314) · [`CompositeTopicHandler`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/CompositeTopicHandler.java#L34-L71) · [`FrequencyProcessor`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/FrequencyProcessor.java#L19-L25) · [`WriteContext#flush`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java#L115-L129) · [`StateKeys`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/StateKeys.java#L15-L32) |
| **UCC Handler** | [`UccHandler#handle`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ucc/UccHandler.java#L24-L70) |
| **IND Handler** | [`IndHandler`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ind/IndHandler.java) · [`IndWriteContext`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ind/IndWriteContext.java) |
| **FD Handler** | [`FdsHandler`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsHandler.java) · [`FdsWriteContext`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsWriteContext.java) · [`FdsKeys`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsKeys.java) |
| **Master Aggregation** | [`PartitionSummaryServiceImpl`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L167-L420) (`recheckFds`, `recheckUccs`, `recheckInds`) |
| **Frontend & Proxy** | [`proxy.ts`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/server/proxy.ts#L22-L52) · [`IndView.tsx`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/src/components/IndView.tsx) · [`FdView.tsx`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/src/components/FdView.tsx) · [`UccView.tsx`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/frontend/src/components/UccView.tsx) |
