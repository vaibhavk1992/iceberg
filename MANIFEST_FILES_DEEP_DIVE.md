# Iceberg Manifest Files: Deep Dive

**Date:** 2026-05-30  
**Topics:** Manifest structure, Manifest lists, Data file tracking, Snapshot management

> 📊 **Related Reading:** For understanding the differences between statistics at different levels (Manifest List vs Manifest File vs Parquet File), see [STATISTICS_HIERARCHY.md](STATISTICS_HIERARCHY.md)

---

## Table of Contents

1. [Overview & Architecture](#overview--architecture)
2. [Manifest File Structure](#manifest-file-structure)
3. [How Data Files Link to Manifests](#how-data-files-link-to-manifests)
4. [Manifest Entry Statuses](#manifest-entry-statuses)
5. [Manifest Lists (Snapshot Files)](#manifest-lists-snapshot-files)
6. [Complete Write Flow](#complete-write-flow)
7. [Complete Read Flow](#complete-read-flow)
8. [Test Cases Explained](#test-cases-explained)
9. [Real-World Examples](#real-world-examples)
10. [Best Practices](#best-practices)

---

## Overview & Architecture

### The Three-Level Hierarchy

Iceberg uses a three-level metadata structure:

```
┌─────────────────────────────────────────────────────────────┐
│                    ICEBERG TABLE                            │
└─────────────────────────────────────────────────────────────┘
                            │
        ┌──────────────────┴──────────────────┐
        ▼                                      ▼
┌───────────────────┐              ┌───────────────────┐
│ Table Metadata    │              │ Table Metadata    │
│ (v1.metadata.json)│              │ (v2.metadata.json)│
└───────────────────┘              └───────────────────┘
        │                                      │
        │ Points to current snapshot          │
        └──────────────────┬──────────────────┘
                           ▼
              ┌──────────────────────┐
              │  Snapshot / Manifest │
              │  List (Avro)         │
              │  snap-12345.avro     │
              └──────────────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        ▼                  ▼                   ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│ Manifest 1   │  │ Manifest 2   │  │ Manifest 3   │
│ (Avro)       │  │ (Avro)       │  │ (Avro)       │
│ 00001.avro   │  │ 00002.avro   │  │ 00003.avro   │
└──────────────┘  └──────────────┘  └──────────────┘
        │                  │                   │
    ┌───┴───┬───┬──┐   ┌──┴──┬───┐       ┌───┴───┬───┐
    ▼       ▼   ▼  ▼   ▼     ▼   ▼       ▼       ▼   ▼
  Data   Data Data... Data  Data...    Data    Data...
  File   File File    File  File       File    File
  .prq   .prq .prq    .prq  .prq       .prq    .prq
```

### Key Concepts

```
┌────────────────────────────────────────────────────────────┐
│ Component          │ Format │ Contains                     │
├────────────────────┼────────┼──────────────────────────────┤
│ Table Metadata     │ JSON   │ - Schema                     │
│ (metadata.json)    │        │ - Partition specs            │
│                    │        │ - Sort orders                │
│                    │        │ - Snapshot list              │
│                    │        │ - Current snapshot pointer   │
├────────────────────┼────────┼──────────────────────────────┤
│ Manifest List      │ Avro   │ - List of ManifestFile refs  │
│ (snapshot file)    │        │ - Partition summaries        │
│                    │        │ - File counts (added/deleted)│
│                    │        │ - Sequence numbers           │
├────────────────────┼────────┼──────────────────────────────┤
│ Manifest File      │ Avro   │ - List of ManifestEntry      │
│                    │        │ - Each entry has:            │
│                    │        │   - Status (ADDED/EXISTING/  │
│                    │        │     DELETED)                 │
│                    │        │   - DataFile or DeleteFile   │
│                    │        │   - Snapshot ID              │
│                    │        │   - Sequence numbers         │
├────────────────────┼────────┼──────────────────────────────┤
│ Data File          │ Parquet│ - Actual row data            │
│                    │ ORC    │ - Column statistics          │
│                    │ Avro   │ - Bloom filters (optional)   │
└────────────────────────────────────────────────────────────┘
```

---

## Manifest File Structure

### Avro Schema

Manifest files are stored as Avro files with this structure:

```java
// From ManifestEntry interface
Schema MANIFEST_ENTRY_SCHEMA = new Schema(
    // Entry metadata
    required(0, "status", IntegerType.get()),           // 0=EXISTING, 1=ADDED, 2=DELETED
    optional(1, "snapshot_id", LongType.get()),         // Snapshot that added/modified this
    optional(3, "sequence_number", LongType.get()),     // Data sequence number
    optional(4, "file_sequence_number", LongType.get()),// File sequence number
    
    // The actual file reference
    required(2, "data_file", DATA_FILE_STRUCT)          // See below
);

// From DataFile interface (field IDs start at 100)
StructType DATA_FILE_STRUCT = StructType.of(
    optional(134, "content", IntegerType.get()),                    // 0=data, 1=pos deletes, 2=eq deletes
    required(100, "file_path", StringType.get()),                   // Full path to data file
    required(101, "file_format", StringType.get()),                 // parquet, orc, avro
    optional(141, "spec_id", IntegerType.get()),                    // Partition spec ID
    required(102, "partition", PartitionType),                      // Partition values
    required(103, "record_count", LongType.get()),                  // Number of rows
    required(104, "file_size_in_bytes", LongType.get()),           // File size
    
    // Statistics (the metrics we discussed earlier!)
    optional(108, "column_sizes", MapType<int, long>),             // Column ID -> size in bytes
    optional(109, "value_counts", MapType<int, long>),             // Column ID -> total values
    optional(110, "null_value_counts", MapType<int, long>),        // Column ID -> null count
    optional(137, "nan_value_counts", MapType<int, long>),         // Column ID -> NaN count
    optional(125, "lower_bounds", MapType<int, ByteBuffer>),       // Column ID -> min value
    optional(128, "upper_bounds", MapType<int, ByteBuffer>),       // Column ID -> max value
    
    // Additional metadata
    optional(131, "key_metadata", BinaryType.get()),                // Encryption key
    optional(132, "split_offsets", ListType<Long>),                // Split points
    optional(135, "equality_ids", ListType<Integer>),              // Equality delete column IDs
    optional(140, "sort_order_id", IntegerType.get()),             // Sort order
    optional(142, "first_row_id", LongType.get())                  // First row ID
);
```

### Physical File Example

```
Manifest File: /table/metadata/00001-abc123.avro

Contents (Avro records):
┌────────────────────────────────────────────────────────────┐
│ ManifestEntry #1                                           │
├────────────────────────────────────────────────────────────┤
│ status: 1 (ADDED)                                          │
│ snapshot_id: 5678                                          │
│ sequence_number: 1                                         │
│ file_sequence_number: 1                                    │
│ data_file:                                                 │
│   file_path: "/table/data/00001-data.parquet"            │
│   file_format: "PARQUET"                                   │
│   partition: {data_bucket: 0}                              │
│   record_count: 1000000                                    │
│   file_size_in_bytes: 52428800  # 50 MB                   │
│   column_sizes: {1: 8000000, 2: 20000000, ...}           │
│   value_counts: {1: 1000000, 2: 1000000, ...}            │
│   null_value_counts: {1: 0, 2: 5000, ...}                │
│   lower_bounds: {1: <bytes>, 2: <bytes>, ...}            │
│   upper_bounds: {1: <bytes>, 2: <bytes>, ...}            │
└────────────────────────────────────────────────────────────┘
┌────────────────────────────────────────────────────────────┐
│ ManifestEntry #2                                           │
├────────────────────────────────────────────────────────────┤
│ status: 1 (ADDED)                                          │
│ snapshot_id: 5678                                          │
│ ... (similar structure)                                    │
│ data_file:                                                 │
│   file_path: "/table/data/00002-data.parquet"            │
│   ...                                                      │
└────────────────────────────────────────────────────────────┘
... more entries ...
```

---

## How Data Files Link to Manifests

### The Linkage Flow

```
┌─────────────────────────────────────────────────────────────┐
│               WRITE OPERATION                               │
└─────────────────────────────────────────────────────────────┘

Step 1: Write Data File
  ┌──────────────────────────────────────┐
  │ Write Parquet file                   │
  │ - Rows written                       │
  │ - Statistics collected               │
  │ - Bloom filters written (optional)   │
  │                                      │
  │ Returns: DataFile object             │
  │   - file_path: "s3://..."           │
  │   - record_count: 1000000            │
  │   - file_size_in_bytes: 52428800    │
  │   - column_sizes: {...}             │
  │   - value_counts: {...}             │
  │   - null_value_counts: {...}        │
  │   - lower_bounds: {...}             │
  │   - upper_bounds: {...}             │
  └──────────────────────────────────────┘
                 ↓
Step 2: Create Manifest Entry
  ┌──────────────────────────────────────┐
  │ ManifestEntry entry = new Entry()    │
  │ entry.status = ADDED                 │
  │ entry.snapshot_id = <current>        │
  │ entry.file = dataFile  ← LINK HERE!  │
  └──────────────────────────────────────┘
                 ↓
Step 3: Write to Manifest File
  ┌──────────────────────────────────────┐
  │ ManifestWriter writer =              │
  │   ManifestFiles.write(...)           │
  │ writer.add(dataFile)                 │
  │ writer.close()                       │
  │                                      │
  │ Creates: manifest.avro               │
  │   Contains: serialized entries       │
  └──────────────────────────────────────┘
                 ↓
Step 4: Reference in Snapshot
  ┌──────────────────────────────────────┐
  │ Snapshot contains list of manifests  │
  │ manifests: [                         │
  │   "/metadata/manifest-001.avro",    │
  │   "/metadata/manifest-002.avro"     │
  │ ]                                    │
  └──────────────────────────────────────┘
```

### Code Example from Tests

From `TestManifestWriter.java`:

```java
// Step 1: Create DataFile objects (representing actual Parquet files)
DataFile file1 = DataFiles.builder(spec)
    .withPath("/path/to/data-a.parquet")
    .withFileSizeInBytes(52428800)  // 50 MB
    .withPartitionPath("data_bucket=0")
    .withRecordCount(1000000)
    .withMetrics(new Metrics(
        1000000L,                    // row count
        columnSizes,                 // Map<Integer, Long>
        valueCounts,                 // Map<Integer, Long>
        nullValueCounts,             // Map<Integer, Long>
        nanValueCounts,              // Map<Integer, Long>
        lowerBounds,                 // Map<Integer, ByteBuffer>
        upperBounds                  // Map<Integer, ByteBuffer>
    ))
    .build();

DataFile file2 = DataFiles.builder(spec)
    .withPath("/path/to/data-b.parquet")
    // ... similar structure ...
    .build();

// Step 2: Write manifest file
File manifestFile = new File(temp, "manifest-00001.avro");
OutputFile outputFile = Files.localOutput(manifestFile);

ManifestWriter<DataFile> writer = 
    ManifestFiles.write(formatVersion, spec, outputFile, snapshotId);

// Step 3: Add files to manifest (creates manifest entries internally)
writer.add(file1);  // Creates ManifestEntry with status=ADDED
writer.add(file2);

writer.close();

// Step 4: Get ManifestFile reference
ManifestFile manifest = writer.toManifestFile();
// manifest.path() = "/path/to/manifest-00001.avro"
// manifest.addedFilesCount() = 2
// manifest.addedRowsCount() = 2000000

// Step 5: Add to snapshot (done by commit operation)
table.newAppend()
    .appendManifest(manifest)
    .commit();
```

---

## Manifest Entry Statuses

### Three Status Types

```java
enum Status {
    EXISTING(0),  // File was in a previous snapshot, carried forward
    ADDED(1),     // File newly added in this snapshot
    DELETED(2)    // File deleted in this snapshot
}
```

### Status Transitions

```
┌─────────────────────────────────────────────────────────────┐
│                  STATUS LIFECYCLE                           │
└─────────────────────────────────────────────────────────────┘

Initial Commit (Snapshot 1):
  file-a.parquet → ManifestEntry(ADDED, snapshot_id=1)
  file-b.parquet → ManifestEntry(ADDED, snapshot_id=1)

Later Read/Compact (Snapshot 2 - no changes to these files):
  file-a.parquet → ManifestEntry(EXISTING, snapshot_id=1)
  file-b.parquet → ManifestEntry(EXISTING, snapshot_id=1)
  file-c.parquet → ManifestEntry(ADDED, snapshot_id=2)

Delete Operation (Snapshot 3):
  file-a.parquet → ManifestEntry(DELETED, snapshot_id=1)
  file-b.parquet → ManifestEntry(EXISTING, snapshot_id=1)
  file-c.parquet → ManifestEntry(EXISTING, snapshot_id=2)
```

### Why Three Statuses?

```
Purpose: Track file changes across snapshots

ADDED:
  - New file in current snapshot
  - Used to update statistics
  - Helps identify recent changes
  
EXISTING:
  - File from previous snapshot
  - Unchanged in current snapshot
  - Carried forward for completeness
  
DELETED:
  - File removed in current snapshot
  - Kept temporarily for time travel
  - Eventually removed during cleanup
```

### Example from Test

```java
// From TestManifestWriter.java
ManifestFile manifest = writeManifest(
    "manifest.avro",
    manifestEntry(Status.ADDED, null, newFile(10)),      // New file, 10 rows
    manifestEntry(Status.ADDED, null, newFile(20)),      // New file, 20 rows
    manifestEntry(Status.EXISTING, null, newFile(15)),   // Existing, 15 rows
    manifestEntry(Status.EXISTING, null, newFile(10)),   // Existing, 10 rows
    manifestEntry(Status.DELETED, null, newFile(5)),     // Deleted, 5 rows
    manifestEntry(Status.DELETED, null, newFile(2))      // Deleted, 2 rows
);

// Verify counts
assertThat(manifest.addedFilesCount()).isEqualTo(2);
assertThat(manifest.addedRowsCount()).isEqualTo(30);      // 10 + 20
assertThat(manifest.existingFilesCount()).isEqualTo(2);
assertThat(manifest.existingRowsCount()).isEqualTo(25);   // 15 + 10
assertThat(manifest.deletedFilesCount()).isEqualTo(2);
assertThat(manifest.deletedRowsCount()).isEqualTo(7);     // 5 + 2
```

---

## Manifest Lists (Snapshot Files)

### Structure

A manifest list is a snapshot file that references multiple manifests:

```
┌─────────────────────────────────────────────────────────────┐
│  Snapshot File: snap-5678-1-abc123.avro                    │
├─────────────────────────────────────────────────────────────┤
│ ManifestFile #1:                                            │
│   manifest_path: "/metadata/00001-manifest.avro"           │
│   manifest_length: 15728640  # 15 MB                       │
│   partition_spec_id: 0                                      │
│   content: 0 (DATA)                                         │
│   sequence_number: 1                                        │
│   min_sequence_number: 1                                    │
│   added_snapshot_id: 5678                                   │
│   added_files_count: 100                                    │
│   existing_files_count: 0                                   │
│   deleted_files_count: 0                                    │
│   added_rows_count: 100000000                              │
│   partitions: [                                            │
│     {contains_null: false, contains_nan: false,            │
│      lower_bound: <bytes>, upper_bound: <bytes>}          │
│   ]                                                         │
├─────────────────────────────────────────────────────────────┤
│ ManifestFile #2:                                            │
│   manifest_path: "/metadata/00002-manifest.avro"           │
│   ... (similar structure)                                   │
└─────────────────────────────────────────────────────────────┘
```

### Partition Summaries

```
Purpose: Enable manifest-level filtering

Instead of reading all manifests, Iceberg can:
1. Read the manifest list
2. Check partition summaries
3. Skip manifests whose partitions don't match the query

Example:
  Query: WHERE date = '2024-01-15'
  
  Manifest 1: partitions cover dates 2024-01-01 to 2024-01-10
    → SKIP (no overlap with query)
  
  Manifest 2: partitions cover dates 2024-01-10 to 2024-01-20
    → READ (overlaps with 2024-01-15)
  
  Manifest 3: partitions cover dates 2024-01-20 to 2024-01-31
    → SKIP (no overlap with query)
```

---

## Complete Write Flow

### Scenario: Insert 10 Million Rows

```
┌─────────────────────────────────────────────────────────────┐
│              COMPLETE WRITE OPERATION                       │
└─────────────────────────────────────────────────────────────┘

User Code:
  spark.sql("INSERT INTO users VALUES ...")

↓ Spark writes data files ↓

Step 1: Write Data Files (Parquet)
  ┌──────────────────────────────────────┐
  │ Write data-00001.parquet             │
  │   - 2M rows, 128 MB                  │
  │   - Collect statistics               │
  │   → DataFile object created          │
  └──────────────────────────────────────┘
  ┌──────────────────────────────────────┐
  │ Write data-00002.parquet             │
  │   - 2M rows, 128 MB                  │
  │   → DataFile object created          │
  └──────────────────────────────────────┘
  ... repeat for 5 total files ...

  Result: 5 DataFile objects in memory

↓ Iceberg creates manifest ↓

Step 2: Write Manifest File
  ┌──────────────────────────────────────┐
  │ Create manifest-00001.avro           │
  │                                      │
  │ For each DataFile:                   │
  │   - Wrap in ManifestEntry(ADDED)    │
  │   - Write to Avro file              │
  │                                      │
  │ Result:                              │
  │   - 5 entries in manifest           │
  │   - 10M total rows                   │
  │   - Partition summaries calculated  │
  └──────────────────────────────────────┘

↓ Iceberg creates snapshot ↓

Step 3: Write Snapshot File (Manifest List)
  ┌──────────────────────────────────────┐
  │ Create snap-12345-1-abc.avro         │
  │                                      │
  │ ManifestFile entry:                  │
  │   manifest_path: "manifest-00001"   │
  │   added_files_count: 5               │
  │   added_rows_count: 10000000         │
  │   partition_spec_id: 0               │
  │   partitions: [summary data]         │
  └──────────────────────────────────────┘

↓ Update table metadata ↓

Step 4: Update metadata.json
  ┌──────────────────────────────────────┐
  │ Create v2.metadata.json              │
  │                                      │
  │ {                                    │
  │   "current-snapshot-id": 12345,     │
  │   "snapshots": [                    │
  │     {                               │
  │       "snapshot-id": 12345,         │
  │       "manifest-list":              │
  │         "snap-12345-1-abc.avro"    │
  │     }                               │
  │   ]                                 │
  │ }                                    │
  └──────────────────────────────────────┘

↓ Atomic commit ↓

Step 5: Atomic Swap
  ┌──────────────────────────────────────┐
  │ Catalog (Hive/Glue/Nessie):          │
  │   UPDATE table metadata              │
  │   SET location = 'v2.metadata.json'  │
  │   WHERE current = 'v1.metadata.json' │
  │                                      │
  │ If SUCCESS: Commit complete ✅       │
  │ If CONFLICT: Retry with new version  │
  └──────────────────────────────────────┘
```

---

## Complete Read Flow

### Scenario: SELECT * FROM users WHERE id = 12345

```
┌─────────────────────────────────────────────────────────────┐
│              COMPLETE READ OPERATION                        │
└─────────────────────────────────────────────────────────────┘

Step 1: Read Table Metadata
  ┌──────────────────────────────────────┐
  │ Read v2.metadata.json                │
  │   → current-snapshot-id: 12345       │
  │   → manifest-list: snap-12345.avro   │
  └──────────────────────────────────────┘

Step 2: Read Snapshot (Manifest List)
  ┌──────────────────────────────────────┐
  │ Read snap-12345-1-abc.avro           │
  │                                      │
  │ Contains 3 manifests:                │
  │   - manifest-00001.avro              │
  │   - manifest-00002.avro              │
  │   - manifest-00003.avro              │
  │                                      │
  │ Apply partition filter:              │
  │   (Query doesn't have partition      │
  │    filter, so read all)              │
  └──────────────────────────────────────┘

Step 3: Read Manifests
  ┌──────────────────────────────────────┐
  │ For each manifest:                   │
  │   Read manifest-00001.avro           │
  │     → 150 data files                 │
  │   Read manifest-00002.avro           │
  │     → 200 data files                 │
  │   Read manifest-00003.avro           │
  │     → 100 data files                 │
  │                                      │
  │ Total: 450 data files                │
  └──────────────────────────────────────┘

Step 4: Apply File-Level Filters
  ┌──────────────────────────────────────┐
  │ For each DataFile entry:             │
  │   Check statistics:                  │
  │     - id column lower_bound          │
  │     - id column upper_bound          │
  │                                      │
  │ Filter: WHERE id = 12345             │
  │                                      │
  │ Result:                              │
  │   - 445 files: 12345 NOT in bounds  │
  │     → SKIP                           │
  │   - 5 files: 12345 might be present │
  │     → READ                           │
  └──────────────────────────────────────┘

Step 5: Read Data Files
  ┌──────────────────────────────────────┐
  │ For 5 selected files:                │
  │   - Read Parquet footer              │
  │   - Apply row-group filters          │
  │   - Read matching row groups         │
  │   - Apply column filters             │
  │   - Return matching rows             │
  │                                      │
  │ Result: Rows where id = 12345        │
  └──────────────────────────────────────┘
```

### Performance Breakdown

```
Without Manifests (Hypothetical):
  - Read all 450 data files
  - Scan 450 × 128 MB = 57.6 GB
  - Time: ~5 minutes

With Manifests (Actual):
  - Read 1 snapshot file: ~10 KB (instant)
  - Read 3 manifests: ~15 MB total (1 second)
  - Filter to 5 files using statistics
  - Read 5 × 128 MB = 640 MB
  - Time: ~5 seconds

Speedup: 60x faster! 🚀
```

---

## Test Cases Explained

### Test 1: Writing Manifest with Statistics

From `TestManifestWriter.java:41-64`:

```java
@TestTemplate
public void testManifestStats() throws IOException {
    ManifestFile manifest = writeManifest(
        "manifest.avro",
        manifestEntry(Status.ADDED, null, newFile(10)),
        manifestEntry(Status.ADDED, null, newFile(20)),
        manifestEntry(Status.ADDED, null, newFile(5)),
        manifestEntry(Status.ADDED, null, newFile(5)),
        manifestEntry(Status.EXISTING, null, newFile(15)),
        manifestEntry(Status.EXISTING, null, newFile(10)),
        manifestEntry(Status.EXISTING, null, newFile(1)),
        manifestEntry(Status.DELETED, null, newFile(5)),
        manifestEntry(Status.DELETED, null, newFile(2))
    );

    assertThat(manifest.hasAddedFiles()).isTrue();
    assertThat(manifest.addedFilesCount()).isEqualTo(4);
    assertThat(manifest.addedRowsCount()).isEqualTo(40);      // 10+20+5+5
    assertThat(manifest.hasExistingFiles()).isTrue();
    assertThat(manifest.existingFilesCount()).isEqualTo(3);
    assertThat(manifest.existingRowsCount()).isEqualTo(26);   // 15+10+1
    assertThat(manifest.hasDeletedFiles()).isTrue();
    assertThat(manifest.deletedFilesCount()).isEqualTo(2);
    assertThat(manifest.deletedRowsCount()).isEqualTo(7);     // 5+2
}
```

**What it tests:**
- Manifest correctly aggregates file counts by status
- Row counts are properly summed per status
- Manifest metadata is accurate for query planning

### Test 2: Reading Manifest Entries

From `TestManifestReader.java:52-60`:

```java
@TestTemplate
public void testManifestReaderWithEmptyInheritableMetadata() throws IOException {
    ManifestFile manifest = writeManifest(1000L, manifestEntry(Status.EXISTING, 1000L, FILE_A));
    
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO)) {
        ManifestEntry<DataFile> entry = Iterables.getOnlyElement(reader.entries());
        assertThat(entry.status()).isEqualTo(Status.EXISTING);
        assertThat(entry.file().location()).isEqualTo(FILE_A.location());
        assertThat(entry.snapshotId()).isEqualTo(1000L);
    }
}
```

**What it tests:**
- Manifest can be read back correctly
- Entry status is preserved
- File reference (location) is intact
- Snapshot ID tracking works

### Test 3: Data File Positions

From `TestManifestReader.java:127-136`:

```java
@TestTemplate
public void testDataFilePositions() throws IOException {
    ManifestFile manifest = writeManifest(1000L, FILE_A, FILE_B, FILE_C);
    
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO)) {
        long expectedPos = 0L;
        for (DataFile file : reader) {
            assertThat(file.pos()).as("Position should match").isEqualTo(expectedPos);
            expectedPos += 1;
        }
    }
}
```

**What it tests:**
- Each data file has a unique position in the manifest
- Positions are sequential (0, 1, 2, ...)
- Used for split planning and task distribution

---

## Real-World Examples

### Example 1: Daily Partitioned Table

```
Table: events
Partitions: date (daily)
Write pattern: Daily batch ingestion

Day 1 (2024-01-01):
  Writes 100 data files
  ├─ data-00001.parquet (partition=2024-01-01)
  ├─ data-00002.parquet (partition=2024-01-01)
  └─ ... 98 more files ...
  
  Creates manifest-00001.avro:
    - 100 entries, all status=ADDED
    - partition summary: date=2024-01-01
  
  Creates snapshot-12345.avro:
    - References manifest-00001.avro
    - added_files_count: 100

Day 2 (2024-01-02):
  Writes 100 new data files
  ├─ data-00101.parquet (partition=2024-01-02)
  └─ ... 99 more files ...
  
  Creates manifest-00002.avro:
    - 100 entries, all status=ADDED
    - partition summary: date=2024-01-02
  
  Creates snapshot-12346.avro:
    - References TWO manifests:
      1. manifest-00001.avro (existing, from Day 1)
      2. manifest-00002.avro (new, from Day 2)

Query: SELECT * FROM events WHERE date = '2024-01-01'
  1. Read snapshot-12346.avro
  2. Check partition summaries:
     - manifest-00001: date=2024-01-01 ✓ READ
     - manifest-00002: date=2024-01-02 ✗ SKIP
  3. Read only manifest-00001.avro
  4. Read 100 data files from 2024-01-01
  
  Result: Skipped reading manifest-00002 entirely!
```

### Example 2: Compaction

```
Before Compaction:
  Snapshot has 1 manifest with 1000 small files
  ├─ manifest-00001.avro
  │  ├─ data-00001.parquet (10 MB, 100K rows)
  │  ├─ data-00002.parquet (10 MB, 100K rows)
  │  └─ ... 998 more small files ...

Compaction Operation:
  1. Read 1000 small files
  2. Merge into 10 large files:
     ├─ compacted-00001.parquet (128 MB, 10M rows)
     ├─ compacted-00002.parquet (128 MB, 10M rows)
     └─ ... 8 more files ...
  
  3. Write new manifest:
     ├─ manifest-00002.avro
     │  ├─ entry(ADDED, compacted-00001.parquet)
     │  ├─ entry(ADDED, compacted-00002.parquet)
     │  ├─ ... 8 more ADDED entries ...
     │  ├─ entry(DELETED, data-00001.parquet)
     │  ├─ entry(DELETED, data-00002.parquet)
     │  └─ ... 998 more DELETED entries ...

After Compaction:
  New snapshot references manifest-00002.avro
  - 10 ADDED entries (new large files)
  - 1000 DELETED entries (old small files)
  
  Queries now only scan 10 files instead of 1000!
```

---

## Best Practices

### 1. Manifest Sizing

```
Optimal Manifest Size:
  - Target: 10-100 MB per manifest
  - Contains: 100-10,000 file entries
  
Too Small (<1 MB, <10 files):
  - Too many manifests to read
  - Overhead from reading many small files
  
Too Large (>1 GB, >100K files):
  - Takes too long to read single manifest
  - Can't skip at manifest level
  
Iceberg Configuration:
  write.metadata.target-file-size-bytes = 104857600  # 100 MB
```

### 2. Manifest Rewriting

```
When to Rewrite Manifests:

1. Too Many Small Manifests:
   - After many small commits
   - Solution: Merge into fewer large manifests
   - Command: rewriteManifests()

2. Too Many DELETED Entries:
   - After many deletes
   - Manifests bloated with old entries
   - Solution: Rewrite without deleted entries
   - Command: rewriteManifests()

3. Partition Evolution:
   - Changed partition spec
   - Old manifests have old partition format
   - Solution: Rewrite with new spec
```

### 3. Snapshot Retention

```
Keep Snapshots for Time Travel:
  - Default: Keep last 5 snapshots
  - Allows queries like: SELECT * FROM table VERSION AS OF 'snapshot-id'

Cleanup Old Snapshots:
  - expire_snapshots() removes old snapshots
  - Also removes unreferenced manifests
  - Also schedules unreferenced data files for deletion

Configuration:
  history.expire.max-snapshot-age-ms = 432000000  # 5 days
  history.expire.min-snapshots-to-keep = 5
```

### 4. Manifest Caching

```
Iceberg Caches Manifests:
  - Manifest list cached in memory
  - Individual manifests cached when read
  - Reduces repeated I/O

Cache Configuration:
  io.manifest.cache-enabled = true
  io.manifest.cache.max-content-length = 8388608  # 8 MB
  io.manifest.cache.max-total-bytes = 104857600   # 100 MB
```

---

## Summary

### Key Takeaways

1. **Three-Level Hierarchy:**
   - Table Metadata → Snapshot (Manifest List) → Manifests → Data Files

2. **Manifests Are Avro Files:**
   - Contain ManifestEntry records
   - Each entry references a DataFile
   - Include statistics for query planning

3. **Entry Statuses Track Changes:**
   - ADDED: New in this snapshot
   - EXISTING: Carried from previous
   - DELETED: Removed in this snapshot

4. **Manifests Enable Fast Queries:**
   - Partition-level pruning at manifest list
   - File-level pruning at manifest
   - Row-group pruning at data file

5. **Statistics Are Key:**
   - Stored in data files
   - Copied to manifest entries
   - Used for aggressive pruning

### File Layout Summary

```
/table/
├── data/
│   ├── 00001-data.parquet          ← Actual data
│   ├── 00002-data.parquet
│   └── ...
└── metadata/
    ├── v1.metadata.json            ← Table metadata
    ├── v2.metadata.json
    ├── snap-12345-1-abc.avro       ← Snapshot (manifest list)
    ├── manifest-00001-def.avro     ← Manifest file
    ├── manifest-00002-ghi.avro
    └── ...
```

---

## Related Documentation

- **[STATISTICS_HIERARCHY.md](STATISTICS_HIERARCHY.md)** - Detailed comparison of statistics at Manifest List vs Manifest File vs Parquet levels
- **[PARQUET_REFERENCE_GUIDE.md](PARQUET_REFERENCE_GUIDE.md)** - Complete guide to Parquet format, Bloom filters, and dictionary encoding
- **[FILTER_PUSHDOWN_REFERENCE.md](FILTER_PUSHDOWN_REFERENCE.md)** - Filter pushdown and predicate evaluation in Iceberg

---

**End of Manifest Files Deep Dive**