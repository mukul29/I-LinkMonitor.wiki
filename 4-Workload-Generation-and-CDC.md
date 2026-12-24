# 4. Workload Generation and Change Data Capture (CDC)

## 4.1 Overview

I-LinkMonitor uses a workload-based approach to simulate changes in relational datasets. Instead of repeatedly processing complete CSV snapshots, the system generates a sequence of insertions and deletions that represent changes to the dataset over time.

The **Workload Generator** converts the original CSV files into replayable operation logs. The Kafka Producer subsequently transforms these operations into CDC messages for UCC, IND and FD discovery.

The implementation consists of two main classes:

| Class | Responsibility |
|---|---|
| `WorkloadGenerator.java` | Reads CSV datasets, generates insert/delete operations and writes workload files. |
| `WorkloadCommand.java` | Defines and parses workload generation parameters using JCommander. |

**Figure 4.1: Workload generation and CDC pipeline**

```mermaid
flowchart TD
    A["Original CSV Datasets"] --> B["Workload Generator"]
    B --> C["Generated Workload CSV"]
    C --> D["Kafka Producer"]
    D --> E{"CDC Transformation"}
    E --> F["InvertedIndexDelta"]
    E --> G["FdRecord"]
    F --> H["debezium.ucc_ind"]
    G --> I["debezium.fds"]
    H --> J["Kafka Consumer Workers"]
    I --> J
    J --> K["Incremental Dependency Discovery"]
    K --> L["Master Aggregation"]
```

## 4.2 CSV Processing and Workload Generation

The workload generator recursively discovers CSV files in the configured input directory. It supports semicolon-separated CSV files (`;`), UTF-8 encoding, double-quoted output (`QuoteMode.ALL`), and nested directories.

Each input file produces a corresponding workload file, preserving the original directory structure.

### 4.2.1 Header Handling

The generator supports both CSV formats:

**With headers:** Original column names are preserved, and a leading `"op"` column is prepended (`"op";"Col1";"Col2";...`).

Example input:

```csv
id;country;city
1;UK;London
2;US;Paris
```

Generated workload (`QuoteMode.ALL`):

```csv
"op";"id";"country";"city"
"i";"1";"UK";"London"
"i";"2";"US";"Paris"
```

**Without headers:** When `--hasHeader false` is specified, the first record is treated as data. Synthetic column names are generated using the convention `Attr_1`, `Attr_2`, and so on.

The generator rejects an input file that already contains an `op` column, since it is intended to process original datasets rather than previously generated workloads.

The implementation uses Apache Commons CSV for parsing and writing. It first counts the actual CSV records and then reads the file again to generate the workload. This allows deletion distances to be calculated correctly, including when quoted fields contain line breaks.

### 4.2.2 Insert and Delete Operations

Every original row is initially written as an insertion:

- `i` represents an insertion.
- `d` represents a deletion.

A deletion contains the complete original row values rather than only a row identifier.

For example:

```csv
"op";"id";"country";"city"
"i";"1";"UK";"London"
"i";"2";"US";"Paris"
"d";"1";"UK";"London"
```

After replaying these operations, the logical dataset contains only the second row.

This approach allows the Kafka Producer to process deletions without maintaining an additional row lookup table.

### 4.2.3 Delete Scheduling

The generator uses probability-based scheduling to determine which inserted rows will later be deleted.

Three parameters control this process:

| Parameter | Default | Description |
|---|---:|---|
| `--deleteRate` | 0.1 | Probability that an eligible inserted row receives a delete. |
| `--maxGap` | 500000 | Maximum distance between insertion and deletion, measured in source records. |
| `--seed` | 42 | Random seed used for reproducible scheduling. |

For every source record, the generator:

1. Writes the current row as an insertion.
2. Determines whether a deletion should be scheduled.
3. Calculates a random gap.
4. Stores the original row in a pending-delete map.
5. Emits any deletions that become due after the current record.

The scheduling calculations are:

$$
room = totalRows - currentLine
$$

A deletion is scheduled only when:

$$
room > 0
$$

and the random probability check succeeds:

$$
random.nextDouble() < deleteRate
$$

The deletion gap is:

$$
gap = 1 + random.nextInt(\min(maxGap, room))
$$

The deletion is scheduled for:

$$
deleteDue = currentLine + gap
$$

The gap is always positive, ensuring that a deletion occurs strictly after its corresponding insertion. It is also restricted to the remaining records, so deletions cannot be scheduled beyond the end of the file.

The generator maintains a pending map containing the original rows and their scheduled deletion positions. Multiple deletions may become due at the same record; they are all emitted after the current insertion.

**Figure 4.2: Delete scheduling process**

```mermaid
flowchart TD
    A["Read Source Record"] --> B["Write Insert Operation"]
    B --> C{"Eligible for Deletion?"}
    C -->|"No"| F["Check Pending Deletes"]
    C -->|"Yes: random check succeeds"| D["Calculate Random Gap"]
    D --> E["Store Original Row in Pending Map"]
    E --> F
    F --> G{"Deletion Due at Current Record?"}
    G -->|"Yes"| H["Write Scheduled Delete Operations"]
    G -->|"No"| I["Continue to Next Record"]
    H --> I
    I --> J{"More Records?"}
    J -->|"Yes"| A
    J -->|"No"| K["Finish Workload Generation"]
```

The delete rate represents a probability, not an exact percentage of rows that must be deleted. The final number of deletions depends on the random scheduling process.

### 4.2.4 Reproducibility and Output

The generator initializes a separate random number generator for every input file:

```java
Random rng = new Random(command.seed + fileIndex);
```

Because files are processed in sorted filename order, identical input files and generation parameters produce the same workload.

This makes it possible to reproduce experiments and compare different Kafka partition counts, producer batch sizes and consumer configurations using the same operation sequence.

By default, the output directory is a sibling of the input directory, named `<input-directory-name>-workload`. The output location can also be specified using `--outputDir`.

The generator reports the number of source rows, insertions, deletions, total operations, widest deletion gap and generation time.

## 4.3 Transformation of Workload Operations into CDC Messages

The generated workload contains an `op` column that identifies whether a row is being inserted (`"i"`) or deleted (`"d"`). When the Producer's `TableStream` reads the workload, it strips `op` (so `op` is never profiled as a data column) and converts `"i" → +1` / `"d" → -1` (for `InvertedIndexDelta`) or `is_delete = false / true` (for `FdRecord`).

The signed operation delta is represented as:

$$
\Delta =
\begin{cases}
+1 & \text{Insertion (op = "i")}\\
-1 & \text{Deletion (op = "d")}
\end{cases}
$$

The `op` column is transport metadata and is excluded from the dataset attributes registered in the Master.

I-LinkMonitor uses two different CDC message formats because UCC/IND and FD discovery require different information.

### 4.3.1 UCC and IND: InvertedIndexDelta

UCC and IND discovery share the same Protobuf message:

```protobuf
message InvertedIndexDelta {
    string value = 1;
    int32 file_id = 2;
    map<int32, int32> column_deltas = 3;
}
```

The message contains:

- `value`: The attribute value being updated.
- `file_id`: The identifier of the source file.
- `column_deltas`: Column IDs associated with their signed frequency changes.

The producer groups updates by value and column within a batch.

For example, consider the row:

```csv
i;London;Paris;London
```

The resulting updates are conceptually:

| Value | Column | Delta |
|---|---|---:|
| London | A | +1 |
| Paris | B | +1 |
| London | C | +1 |

The updates for `London` can be combined into one `InvertedIndexDelta` message:

```text
value = London
file_id = 1

column_deltas:
    A -> +1
    C -> +1
```

The Kafka key is the raw value string:

```text
Kafka key = value
```

Consequently, identical values across different columns and files are routed to the same Kafka partition.

This routing property allows the consumer to maintain shared frequency and membership information for UCC and IND discovery.

### 4.3.2 FD: FdRecord

Functional Dependency discovery requires the relationship between each LHS value and its corresponding RHS values.

For this purpose, the producer creates an `FdRecord` for every LHS column in every workload row.

The message is defined as:

```protobuf
message FdRecord {
    int32 file_id = 1;
    int32 lhs_column_id = 2;
    string lhs_value = 3;
    map<int32, string> rhs_columns = 4;
    bool is_delete = 5;
}
```

The message contains:

- `file_id`: Source file identifier.
- `lhs_column_id`: Left-hand-side column identifier.
- `lhs_value`: Value of the LHS attribute.
- `rhs_columns`: Other column IDs and their corresponding row values.
- `is_delete`: Indicates whether the operation removes or adds the row association.

For example, consider:

```text
A = x
B = y
C = z
```

The producer creates the following logical records:

| LHS | LHS Value | RHS Values |
|---|---|---|
| A | x | B = y, C = z |
| B | y | A = x, C = z |
| C | z | A = x, B = y |

For an insertion, `is_delete` is `false`; for a deletion, it is `true`.

The Kafka key is:

```text
fileId:lhsColumnId:lhsValue
```

For example:

```text
1:3:London
```

This guarantees that all records sharing the same file, LHS column and LHS value are processed by the same Kafka partition. Therefore, the consumer can maintain the associated RHS values locally.

### 4.3.3 Kafka Topic Routing

The two CDC message types are published to separate Kafka topics:

| Kafka Topic | Message | Purpose |
|---|---|---|
| `debezium.ucc_ind` | `InvertedIndexDelta` | UCC and IND discovery |
| `debezium.fds` | `FdRecord` | FD discovery |

**Figure 4.3: CDC message creation and Kafka routing**

```mermaid
flowchart TD
    A["Workload Row"] --> B["Read op and Attribute Values"]
    B --> C{"Operation Type"}
    C -->|"Insert"| D["Assign Delta +1"]
    C -->|"Delete"| E["Assign Delta -1"]
    D --> F["Producer CDC Processing"]
    E --> F
    F --> G{"Dependency Profile"}
    G -->|"UCC / IND"| H["InvertedIndexDelta"]
    G -->|"FD"| I["FdRecord"]
    H --> J["Kafka Key: Value"]
    I --> K["Kafka Key: File + LHS Column + LHS Value"]
    J --> L["debezium.ucc_ind"]
    K --> M["debezium.fds"]
```

The topic names contain the term `debezium`, but these are custom Protobuf CDC messages generated by I-LinkMonitor rather than messages received from a running Debezium database connector.

## 4.4 Producer Batch Processing and Cancellation

The Kafka Producer reads workload files in batches, using round-robin scheduling across the available file streams.

For UCC and IND messages, insertions and deletions for the same value, file and column can cancel within a batch.

For example:

```text
Insert London in column A: +1
Delete London in column A: -1
Insert Paris in column A: +1
```

The resulting net changes are:

| Value | Net Delta |
|---|---:|
| London | 0 |
| Paris | +1 |

The producer suppresses zero-valued deltas before publishing messages.

This optimization reduces Kafka traffic without changing the logical effect of the batch.

The deletion scheduling process is independent of Kafka batch size because deletion gaps are measured in source records rather than batches. Changing batch size affects message grouping and cancellation opportunities, but not the generated logical operation sequence.

## 4.5 Summary

The Workload Generator converts static CSV datasets into reproducible operation logs containing insertions and deletions. Its probability-based scheduler uses a configurable delete rate, maximum row gap and random seed to generate controlled dataset changes.

The Kafka Producer transforms these operations into two specialized CDC representations:

- `InvertedIndexDelta` for UCC and IND discovery.
- `FdRecord` for FD discovery.

Kafka key-based partitioning ensures that equal values and identical FD LHS contexts are consistently routed to the same partition. The consumer workers then use these events to update their local dependency state, which is subsequently aggregated by the Master.

This workload-based CDC approach enables I-LinkMonitor to evaluate changing datasets incrementally without repeatedly processing complete dataset snapshots.

## 4.6 Implementation References

* **Workload Generator:** [`WorkloadGenerator#generate`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/workload-generator/src/main/java/com/linkmonitor/workload/WorkloadGenerator.java#L92-L162)
* **Producer Workload Reader:** [`TableStream`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java#L53-L92)
* **Producer Batching & CDC Emission:** [`Producer#flushBatch`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L43-L136) · [`Producer#emitFdEvents`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L93-L136)
* **Protobuf Message Definitions:** [`link_event.proto`](https://github.com/mukul29/I-LinkMonitor/blob/HEAD/src/modules/kafka-producer/src/main/protobuf/link_event.proto#L22-L35)