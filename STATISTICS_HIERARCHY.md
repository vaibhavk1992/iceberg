# Statistics Hierarchy: Parquet vs Manifest vs Manifest List

**Question:** Why do Parquet files, Manifest files, and Manifest Lists all have upper/lower bounds?

**Answer:** Different granularity levels for multi-stage query optimization!

> 📖 **Related Reading:** 
> - [MANIFEST_FILES_DEEP_DIVE.md](MANIFEST_FILES_DEEP_DIVE.md) - Complete architecture of manifests and how they link to data files
> - [PARQUET_REFERENCE_GUIDE.md](PARQUET_REFERENCE_GUIDE.md) - Deep dive into Parquet statistics and Bloom filters

---

## Visual Hierarchy

```
┌─────────────────────────────────────────────────────────────────┐
│                    MANIFEST LIST                                │
│  (Snapshot File - Partition-level aggregation)                  │
├─────────────────────────────────────────────────────────────────┤
│ Partition Summary (per partition field):                        │
│   - contains_null: boolean                                      │
│   - contains_nan: boolean                                       │
│   - lower_bound: ByteBuffer  ← PARTITION VALUE min             │
│   - upper_bound: ByteBuffer  ← PARTITION VALUE max             │
│                                                                 │
│ Scope: ALL FILES across a manifest                             │
│ Example: date column partition from 2024-01-01 to 2024-01-31  │
└─────────────────────────────────────────────────────────────────┘
                              ↓ References
┌─────────────────────────────────────────────────────────────────┐
│                    MANIFEST FILE                                │
│  (Per-file aggregation from Parquet footer)                     │
├─────────────────────────────────────────────────────────────────┤
│ Per DataFile entry - Column Statistics (per column):            │
│   - column_sizes: Map<ColumnId, Long>                          │
│   - value_counts: Map<ColumnId, Long>                          │
│   - null_value_counts: Map<ColumnId, Long>                     │
│   - nan_value_counts: Map<ColumnId, Long>                      │
│   - lower_bounds: Map<ColumnId, ByteBuffer>  ← COLUMN min      │
│   - upper_bounds: Map<ColumnId, ByteBuffer>  ← COLUMN max      │
│                                                                 │
│ Scope: ALL ROWS in ONE data file                               │
│ Example: user_id column from 1000 to 5000 in data-001.parquet │
└─────────────────────────────────────────────────────────────────┘
                              ↓ References
┌─────────────────────────────────────────────────────────────────┐
│                    PARQUET FILE                                 │
│  (Per row-group statistics in footer)                           │
├─────────────────────────────────────────────────────────────────┤
│ Per ColumnChunk (per row group per column):                     │
│   - min_value: <value>           ← ROW GROUP COLUMN min        │
│   - max_value: <value>           ← ROW GROUP COLUMN max        │
│   - null_count: long                                            │
│   - distinct_count: long (optional)                             │
│                                                                 │
│ Scope: ROWS in ONE row group (typically 1M rows, 128MB)        │
│ Example: user_id from 1000 to 1500 in row group 0             │
└─────────────────────────────────────────────────────────────────┘
```

---

## Key Differences Table

| Level | Granularity | Bounds Cover | Purpose | File Format |
|-------|-------------|--------------|---------|-------------|
| **Manifest List** | **Per Manifest** | **Partition values** across all files in manifest | Skip entire manifests based on partition filters | Avro |
| **Manifest File** | **Per Data File** | **All columns** across entire data file (all row groups) | Skip data files based on column filters | Avro |
| **Parquet File** | **Per Row Group** | **All columns** in one row group | Skip row groups within a file | Parquet Footer |

---

## Detailed Comparison

### 1. Manifest List - Partition-Level Bounds

**Stored In:** Snapshot file (manifest list)  
**Format:** Avro  
**Scope:** Aggregates partition values across **all data files in a manifest**

```java
// From ManifestFile.java
Types.StructType PARTITION_SUMMARY_TYPE = Types.StructType.of(
    required(509, "contains_null", BooleanType.get(),
        "True if any file has a null partition value"),
    optional(518, "contains_nan", BooleanType.get(),
        "True if any file has a nan partition value"),
    optional(510, "lower_bound", BinaryType.get(),
        "Partition lower bound for all files"),    // ← Partition level!
    optional(511, "upper_bound", BinaryType.get(),
        "Partition upper bound for all files")     // ← Partition level!
);
```

**Example:**

```
Table: events partitioned by date

Manifest List Entry:
  manifest_path: "/metadata/manifest-00001.avro"
  partitions: [
    {
      contains_null: false,
      contains_nan: false,
      lower_bound: <bytes for 2024-01-01>,  ← Min partition value
      upper_bound: <bytes for 2024-01-31>   ← Max partition value
    }
  ]

What it means:
  - This manifest contains files for dates 2024-01-01 through 2024-01-31
  - If query is: WHERE date = '2024-02-15'
  - Skip this entire manifest without reading it! ✅
```

**Only partition columns have bounds here!** Non-partition columns don't appear in partition summaries.

---

### 2. Manifest File - Full File-Level Bounds

**Stored In:** Manifest file  
**Format:** Avro  
**Scope:** Statistics for **all rows in one data file** (aggregated from all row groups)

```java
// From DataFile.java
Types.NestedField LOWER_BOUNDS = optional(
    125, "lower_bounds",
    MapType.ofRequired(126, 127, IntegerType.get(), BinaryType.get()),
    "Map of column id to lower bound");  // ← ALL columns!

Types.NestedField UPPER_BOUNDS = optional(
    128, "upper_bounds", 
    MapType.ofRequired(129, 130, IntegerType.get(), BinaryType.get()),
    "Map of column id to upper bound");  // ← ALL columns!
```

**Example:**

```
Data File Entry in Manifest:
  file_path: "/table/data/00001-data.parquet"
  record_count: 2000000
  lower_bounds: {
    1 -> <bytes for 1000>,      // user_id min across ENTIRE FILE
    2 -> <bytes for "Alice">,   // name min
    3 -> <bytes for 18>,        // age min
    4 -> <bytes for "2024-01-01"> // date min (even though it's partition col)
  }
  upper_bounds: {
    1 -> <bytes for 5000>,      // user_id max across ENTIRE FILE
    2 -> <bytes for "Zoe">,     // name max
    3 -> <bytes for 65>,        // age max
    4 -> <bytes for "2024-01-05">
  }

What it means:
  - This file has user_id from 1000 to 5000
  - This file has age from 18 to 65
  - If query is: WHERE user_id = 9999
  - Skip this file without opening it! ✅
```

**How are these computed?**  
Iceberg reads the Parquet footer and aggregates min/max across **all row groups**:

```
Parquet file has 16 row groups:
  Row Group 0:  user_id min=1000, max=1200
  Row Group 1:  user_id min=1150, max=1400
  ...
  Row Group 15: user_id min=4800, max=5000

Manifest stores:
  lower_bounds[user_id] = MIN(1000, 1150, ..., 4800) = 1000
  upper_bounds[user_id] = MAX(1200, 1400, ..., 5000) = 5000
```

---

### 3. Parquet File - Row Group-Level Bounds

**Stored In:** Parquet file footer  
**Format:** Parquet metadata  
**Scope:** Statistics for **one row group** (typically ~1M rows, 128MB)

```
// From Parquet format spec
message Statistics {
  optional binary max;           // ← Max for this row group only
  optional binary min;           // ← Min for this row group only
  optional i64 null_count;
  optional i64 distinct_count;
  optional binary max_value;
  optional binary min_value;
}
```

**Example:**

```
Parquet File: 00001-data.parquet (256 MB, 4M rows, 2 row groups)

Row Group 0 (0-2M rows, 128 MB):
  Column: user_id
    min_value: 1000
    max_value: 3000
    null_count: 0
  Column: name
    min_value: "Alice"
    max_value: "Mike"
  Column: age
    min_value: 18
    max_value: 45

Row Group 1 (2M-4M rows, 128 MB):
  Column: user_id
    min_value: 2500
    max_value: 5000
    null_count: 0
  Column: name
    min_value: "Nancy"
    max_value: "Zoe"
  Column: age
    min_value: 25
    max_value: 65

Query: WHERE user_id = 1500
  - Read footer (instant)
  - Row Group 0: 1500 in [1000, 3000] → READ ✅
  - Row Group 1: 1500 NOT in [2500, 5000] → SKIP ❌
  - Only read 1 of 2 row groups!
```

---

## Multi-Stage Query Planning Example

**Query:** `SELECT * FROM events WHERE date = '2024-01-15' AND user_id = 12345`

### Stage 1: Manifest List Filtering (Partition Pruning)

```
Read: snap-12345.avro (manifest list)

Contains 12 manifests:

Manifest 1:
  partition_summary.lower_bound: 2024-01-01
  partition_summary.upper_bound: 2024-01-10
  → date=2024-01-15 NOT in range → SKIP ❌

Manifest 2:
  partition_summary.lower_bound: 2024-01-10
  partition_summary.upper_bound: 2024-01-20
  → date=2024-01-15 IS in range → READ ✅

Manifest 3-12:
  → All outside date range → SKIP ❌

Result: Read only Manifest 2 (11 manifests skipped!)
```

### Stage 2: Manifest File Filtering (File Pruning)

```
Read: manifest-00002.avro

Contains 500 data files:

File 1:
  lower_bounds[user_id]: 10000
  upper_bounds[user_id]: 20000
  → user_id=12345 IS in range → READ ✅

File 2:
  lower_bounds[user_id]: 30000
  upper_bounds[user_id]: 40000
  → user_id=12345 NOT in range → SKIP ❌

... repeat for 500 files ...

Result: 497 files skipped, 3 files to read
```

### Stage 3: Parquet Row Group Filtering (Row Group Pruning)

```
For each of 3 selected files, read Parquet footer:

File 1: data-00045.parquet
  Row Group 0:
    user_id: [10000, 11000] → 12345 NOT in range → SKIP ❌
  Row Group 1:
    user_id: [11000, 13000] → 12345 IS in range → READ ✅
  Row Group 2:
    user_id: [13000, 15000] → 12345 NOT in range → SKIP ❌

Result: Read only 1 row group from 1 file (instead of 6 row groups across 3 files)
```

---

## The Critical Differences

### 1. **What Do The Bounds Describe?**

| Level | Bounds Describe |
|-------|-----------------|
| Manifest List | **Partition column values** across all files in a manifest |
| Manifest File | **All column values** across all row groups in one file |
| Parquet File | **All column values** in one row group |

### 2. **Which Columns Have Bounds?**

| Level | Columns with Bounds |
|-------|---------------------|
| Manifest List | **Only partition columns** |
| Manifest File | **All columns** (including partition columns) |
| Parquet File | **All columns** (including partition columns) |

### 3. **How Are Bounds Computed?**

| Level | Computation |
|-------|-------------|
| Manifest List | `MIN/MAX` of partition values across all files in manifest |
| Manifest File | `MIN/MAX` of column values from **aggregating all row group stats** |
| Parquet File | `MIN/MAX` of column values **within one row group** |

### 4. **When Are They Used?**

| Level | Query Planning Stage | Speed |
|-------|---------------------|-------|
| Manifest List | **Stage 1:** Manifest-level pruning | Fastest (read ~10KB snapshot file) |
| Manifest File | **Stage 2:** File-level pruning | Fast (read ~15MB manifests) |
| Parquet File | **Stage 3:** Row group-level pruning | Medium (read file footers) |

---

## Example: All Three Levels Together

```
Table Structure:
  - Partitioned by: date (daily)
  - Columns: date, user_id, name, age

Data:
  - 1000 data files
  - 10 manifests (100 files each)
  - Each file: 2 row groups

Query: WHERE date = '2024-01-15' AND user_id = 12345
```

### Level 1: Manifest List (Partition Bounds)

```
{
  "manifest_path": "/metadata/manifest-001.avro",
  "partitions": [{
    "contains_null": false,
    "lower_bound": <2024-01-01>,   // ← Only partition column (date)
    "upper_bound": <2024-01-10>    // ← Only partition column (date)
  }]
}

Check: date=2024-01-15 in [2024-01-01, 2024-01-10]? NO
Action: SKIP entire manifest (100 files) without reading it!
```

### Level 2: Manifest File (Full File Bounds)

```
{
  "file_path": "/data/00001.parquet",
  "lower_bounds": {
    "date": <2024-01-15>,     // ← Redundant with partition, but included
    "user_id": <10000>,       // ← All columns have bounds
    "name": <"Alice">,
    "age": <18>
  },
  "upper_bounds": {
    "date": <2024-01-15>,
    "user_id": <20000>,       // ← Check against filter
    "name": <"Zoe">,
    "age": <65>
  }
}

Check: user_id=12345 in [10000, 20000]? YES
Action: Must read this file
```

### Level 3: Parquet Footer (Row Group Bounds)

```
Row Group 0:
  Column Statistics for user_id:
    min_value: 10000
    max_value: 11500

Check: user_id=12345 in [10000, 11500]? NO
Action: SKIP this row group

Row Group 1:
  Column Statistics for user_id:
    min_value: 11500
    max_value: 15000

Check: user_id=12345 in [11500, 15000]? YES
Action: READ this row group
```

---

## Why This Hierarchy?

### Performance Benefits

```
Without Hierarchy (read all data):
  - Read 1000 files × 256 MB = 256 GB
  - Time: ~30 minutes

With Hierarchy:
  Stage 1 (Manifest List):
    - Read 1 snapshot file: 10 KB
    - Filter from 10 manifests to 1
    - Time: <1 second

  Stage 2 (Manifest):
    - Read 1 manifest: 15 MB
    - Filter from 100 files to 3
    - Time: 1 second

  Stage 3 (Parquet):
    - Read 3 file footers: 300 KB
    - Filter from 6 row groups to 1
    - Time: 1 second

  Stage 4 (Read Data):
    - Read 1 row group: 128 MB
    - Time: 2 seconds

Total: ~4 seconds vs 30 minutes = 450x faster! 🚀
```

---

## Summary

### The Three Levels Serve Different Purposes:

1. **Manifest List (Partition Summary):**
   - **What:** Min/max partition values
   - **Why:** Skip entire manifests based on partitions
   - **Example:** "This manifest only has data from January"

2. **Manifest File (Data File Summary):**
   - **What:** Min/max for ALL columns in entire file
   - **Why:** Skip data files without opening them
   - **Example:** "This file has user_ids from 1000 to 5000"

3. **Parquet Footer (Row Group Summary):**
   - **What:** Min/max for ALL columns in one row group
   - **Why:** Skip row groups within a file
   - **Example:** "Row group 0 has user_ids from 1000 to 1500"

### Key Insight:

**The same column can have bounds at all three levels, each at different granularity:**

```
user_id column bounds:

Manifest List: NO (not a partition column)
Manifest File: [1000, 5000]  ← Entire file
  ↓ aggregated from
Parquet Footer:
  Row Group 0: [1000, 1500]  ← Finer granularity
  Row Group 1: [1500, 2500]
  Row Group 2: [2500, 3500]
  Row Group 3: [3500, 5000]
```

**This multi-level filtering is what makes Iceberg queries so fast!** 🎯

---

**See Also:**
- PARQUET_REFERENCE_GUIDE.md - Details on Parquet statistics
- MANIFEST_FILES_DEEP_DIVE.md - Complete manifest architecture