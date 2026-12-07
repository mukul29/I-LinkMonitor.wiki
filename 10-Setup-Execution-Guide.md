# 10. Setup, Reproduction & Execution Guide

## 10.1 Prerequisites
* **Java Development Kit:** JDK 21+
* **Build Tool:** Apache Maven 3.9+
* **Container Runtime:** Docker & Docker Compose
* **Frontend Runtime:** Bun 1.0+ or Node.js 20+

---

## 10.2 Execution Guide

### 1. Start Infrastructure
Start Kafka broker in KRaft mode:
```bash
cd src/modules/kafka
docker-compose up -d
```

---

### 2. Build Backend Modules
Compile and package all Java modules into runnable shaded JAR files:
```bash
mvn clean package -DskipTests
```

---

### 3. Start Master Aggregator Node
Launch the central gRPC Master service to receive partition reports and calculate dependency verdicts:
```bash
java -jar src/modules/kafka-master/target/kafka-master-1.0-SNAPSHOT-shaded.jar \
  --port 50051
```

---

### 4. Register Catalog & Replay Workload
Register file metadata with the Master and stream workload operations to Kafka:
```bash
java -jar src/modules/kafka-producer/target/kafka-producer-1.0-SNAPSHOT-shaded.jar \
  --bootstrapServers localhost:9092 \
  --masterTarget localhost:50051 \
  --dataDir ./data/workload \
  --dependencies ALL
```

---

### 5. Launch Consumer Partition Workers
Start stateful consumer instances assigned to handle Kafka partitions `0` through `5`:
```bash
java -jar src/modules/kafka-consumer/target/kafka-consumer-1.0-SNAPSHOT-shaded.jar \
  --bootstrapServers localhost:9092 \
  --masterTarget localhost:50051 \
  --partitions 0-5
```

---

### 6. Launch React & Bun Frontend
Start the local proxy server and Vite development server:
```bash
cd src/modules/frontend
bun install
bun run dev
```

The interactive web dashboard will be available at `http://localhost:5173`.