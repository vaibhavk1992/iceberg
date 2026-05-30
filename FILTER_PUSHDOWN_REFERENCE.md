# Iceberg DataSource V2 Filter Pushdown Reference

This document explains **exactly** which filters get fully pushed to Iceberg vs which require post-scan filtering in Spark.

## TL;DR Decision Tree

```
                     Spark Filter
                          │
                          ▼
        ┌─────────────────────────────────┐
        │ Can convert to Iceberg expr?    │
        │ (SparkV2Filters.convert)        │
        └─────────┬───────────────────────┘
                  │
         ┌────────┴────────┐
         │                 │
        YES               NO
         │                 │
         ▼                 ▼
    Convertible      NOT Pushed
         │           (Spark only)
         ▼
┌────────────────────┐
│ Is table           │
│ partitioned?       │
└────┬───────────────┘
     │
     ├─── NO (unpartitioned) ──┐
     │                         │
     ▼                         ▼
┌────────────────────┐    Partially Pushed
│ Does filter align  │    (File pruning +
│ with partitions?   │     Row filtering)
│ (selectsPartitions)│
└────┬───────────────┘
     │
     ├─── YES ──────┐
     │              │
     ▼              ▼
Fully Pushed    Partially Pushed
(Iceberg only)  (File pruning +
                 Row filtering)
```

---

## Part 1: Supported Filters (Can Convert to Iceberg)

### ✅ Fully Supported Predicates

These filters can be converted from Spark DSv2 to Iceberg expressions:

| Filter Type | Spark DSv2 Name | Iceberg Operation | Example |
|-------------|----------------|-------------------|---------|
| **Comparison** | `=` | `EQ` | `col = 5` |
| | `<=>` | `EQ` (null-safe) | `col <=> null` |
| | `<>` or `!=` | `NOT_EQ` | `col <> 5` |
| | `>` | `GT` | `col > 5` |
| | `>=` | `GT_EQ` | `col >= 5` |
| | `<` | `LT` | `col < 5` |
| | `<=` | `LT_EQ` | `col <= 5` |
| **Set Operations** | `IN` | `IN` | `col IN (1, 2, 3)` |
| | `NOT IN` | `NOT_IN + NOT_NULL` | `col NOT IN (1, 2, 3)` |
| **Null Checks** | `IS_NULL` | `IS_NULL` | `col IS NULL` |
| | `IS_NOT_NULL` | `NOT_NULL` | `col IS NOT NULL` |
| **String** | `STARTS_WITH` | `STARTS_WITH` | `col LIKE 'abc%'` |
| **NaN Checks** | `=` (with NaN) | `IS_NAN` | `col = NaN` |
| | `<>` (with NaN) | `NOT_NAN` | `col <> NaN` |
| **Logical** | `AND` | `AND` | `(col1 = 5) AND (col2 > 10)` |
| | `OR` | `OR` | `(col1 = 5) OR (col2 > 10)` |
| | `NOT` | `NOT` | `NOT (col = 5)` |
| **Constants** | `ALWAYS_TRUE` | `TRUE` | `1=1` |
| | `ALWAYS_FALSE` | `FALSE` | `1=0` |

### ✅ Supported Transform Functions

These Iceberg transform functions are recognized in filters:

| Function | Usage | Example |
|----------|-------|---------|
| `years()` | Extract year from timestamp/date | `iceberg.years(ts) = 2024` |
| `months()` | Extract month | `iceberg.months(ts) = 3` |
| `days()` | Extract day | `iceberg.days(ts) = 15` |
| `hours()` | Extract hour | `iceberg.hours(ts) = 10` |
| `bucket(N, col)` | Hash bucket (N buckets) | `iceberg.bucket(10, id) = 5` |
| `truncate(W, col)` | Truncate to width W | `iceberg.truncate(100, amount) = 1000` |

### ❌ Unsupported Filters

These filters **CANNOT** be converted and will be evaluated **ONLY by Spark**:

- **LIKE with wildcards** (except prefix): `col LIKE '%abc%'`, `col LIKE '%abc'`
- **RLIKE / REGEXP**: `col RLIKE 'pattern'`
- **Complex expressions**: `col1 + col2 > 10`
- **Subqueries**: `col IN (SELECT ...)`
- **User-defined functions (UDFs)**: `my_udf(col) > 5`
- **Column-to-column comparisons**: `col1 > col2`
- **CAST operations**: `CAST(col AS INT) > 5` (unless optimized away by Spark)

---

## Part 2: Fully Pushed vs Partially Pushed

Once a filter is **convertible**, whether it's **fully** or **partially** pushed depends on:

1. **Is the table partitioned?**
2. **Does the filter align with the partition spec?**

### Decision Logic (from SparkScanBuilder.java lines 177-183)

```java
if (expr == null                                     // Can't convert?
    || unpartitioned()                               // Unpartitioned table?
    || !ExpressionUtil.selectsPartitions(expr, table, caseSensitive)) {  // Not partition-aligned?
    postScanFilters.add(predicate);  // ⚠️ Spark MUST also evaluate
} else {
    LOG.info("Evaluating completely on Iceberg side: {}", predicate);  // ✅ Fully pushed
}
```

### What is `selectsPartitions()`?

From `ExpressionUtil.java` (lines 196-218):

```java
/**
 * Returns whether an expression selects whole partitions.
 *
 * Example: ts < '2021-03-09T10:00:00' selects whole partitions in an hourly spec [hours(ts)],
 * but does NOT select whole partitions in a daily spec [days(ts)].
 */
public static boolean selectsPartitions(Expression expr, Table table, boolean caseSensitive) {
    return table.specs().values().stream()
        .allMatch(spec -> selectsPartitions(expr, spec, caseSensitive));
}

// Check if inclusive and strict projections are equivalent
// If they match, the filter selects whole partitions
public static boolean selectsPartitions(Expression expr, PartitionSpec spec, boolean caseSensitive) {
    return equivalent(
        Projections.inclusive(spec, caseSensitive).project(expr),
        Projections.strict(spec, caseSensitive).project(expr),
        spec.partitionType(),
        caseSensitive);
}
```

**Translation:** A filter "selects partitions" if:
- It can **eliminate entire partitions** without reading row-level data
- The filter boundary **aligns perfectly** with partition boundaries

---

## Part 3: Examples by Category

### Category 1: ✅ Fully Pushed (Partition-Aligned)

**Characteristics:**
- Convertible to Iceberg expression: ✅
- Table is partitioned: ✅
- Filter aligns with partition columns: ✅

**Result:**
- `pushedPredicates`: Contains filter
- `postScanFilters`: **Empty** (no Spark filtering needed)

**Examples:**

```sql
-- Table partitioned by: region, date

-- Filter on exact partition column
WHERE region = 'US'
✅ Fully pushed - eliminates entire partitions

-- Filter on both partition columns
WHERE region = 'US' AND date = '2024-01-15'
✅ Fully pushed - eliminates entire partitions

-- Filter on transformed partition column
-- (if partitioned by days(ts))
WHERE iceberg.days(ts) = 19000
✅ Fully pushed - filter aligns with partition transform
```

### Category 2: ⚠️ Partially Pushed (File-Level Pruning)

**Characteristics:**
- Convertible to Iceberg expression: ✅
- Either:
  - Table is unpartitioned, OR
  - Filter does NOT align with partition columns

**Result:**
- `pushedPredicates`: Contains filter
- `postScanFilters`: **Contains filter** (Spark must also filter)

**Examples:**

```sql
-- Table partitioned by: region, date

-- Filter on NON-partition column
WHERE amount > 1000
⚠️ Iceberg: Uses Parquet footer (amount_min/max) to skip files
⚠️ Spark: Filters rows where amount <= 1000

-- Range filter on partition column (may not align with boundaries)
WHERE date > '2024-01-15'
⚠️ Iceberg: Eliminates partitions before 2024-01-15
⚠️ Spark: May need to filter rows on boundary partitions

-- Unpartitioned table - ANY filter
WHERE region = 'US'
⚠️ Iceberg: Uses Parquet footer stats (if available) to skip files
⚠️ Spark: Filters all rows

-- Transform doesn't match partition spec
-- (if partitioned by days(ts), but filter uses hours)
WHERE iceberg.hours(ts) = 10
⚠️ Iceberg: File-level pruning
⚠️ Spark: Row-level filtering
```

### Category 3: ❌ Not Pushed (Spark Only)

**Characteristics:**
- Cannot convert to Iceberg expression: ❌

**Result:**
- `pushedPredicates`: **Empty**
- `postScanFilters`: Contains filter

**Examples:**

```sql
-- Complex LIKE
WHERE name LIKE '%smith%'
❌ Spark only - Iceberg can't evaluate

-- REGEX
WHERE name RLIKE '^[A-Z].*'
❌ Spark only

-- UDF
WHERE my_custom_udf(amount) > 100
❌ Spark only

-- Expression
WHERE amount + tax > 1000
❌ Spark only

-- Column comparison
WHERE amount > threshold
❌ Spark only
```

---

## Part 4: Mixed Filters

When you have **multiple filters**, each is evaluated independently:

```sql
-- Table partitioned by: region, date

SELECT * FROM sales
WHERE region = 'US'           -- ✅ Fully pushed (partition-aligned)
  AND date = '2024-01-15'     -- ✅ Fully pushed (partition-aligned)
  AND amount > 1000           -- ⚠️ Partially pushed (non-partition column)
  AND name LIKE '%smith%';    -- ❌ Not pushed (unsupported)

Result:
  pushedPredicates:    [region='US', date='2024-01-15', amount>1000]
  postScanFilters:     [amount>1000, name LIKE '%smith%']

Execution:
  1. Iceberg partition pruning:  region='US' AND date='2024-01-15'
     → Eliminates all other partitions

  2. Iceberg file pruning:        amount>1000
     → Within selected partitions, skip files where amount_max <= 1000

  3. Spark row filtering:         amount>1000 AND name LIKE '%smith%'
     → For remaining files, filter individual rows
```

---

## Part 5: Special Cases

### NOT IN - Special Handling

```sql
WHERE col NOT IN (1, 2, 3)
```

Iceberg translates this to:
```java
notNull(col) AND notIn(col, 1, 2, 3)
```

**Why?** Spark uses 3-value SQL logic where `NULL NOT IN (...)` returns `NULL` (unknown).
Iceberg uses 2-value logic, so we explicitly add `notNull()`.

### Null-Safe Equality

```sql
WHERE col <=> 5    -- null-safe equality
```

Iceberg treats this the same as regular `=`, but allows `NULL` on right side.

### Transform Alignment

```sql
-- Table partitioned by: days(ts)

-- Filter using same transform - FULLY PUSHED
WHERE iceberg.days(ts) = 19000
✅ Fully pushed

-- Filter using different transform - PARTIALLY PUSHED
WHERE iceberg.hours(ts) < 456000
⚠️ Partially pushed (file + row filtering)

-- Filter on raw column - PARTIALLY PUSHED
WHERE ts < '2024-01-15T10:00:00'
⚠️ Partially pushed (Iceberg can project to days for partition pruning,
   but still needs row-level filtering for time component)
```

---

## Part 6: Performance Implications

### Fully Pushed (Best Performance)
```
Query: WHERE region = 'US' AND date = '2024-01-15'
Table: 1000 partitions, 1M rows per partition

Without Iceberg:
  ❌ Read 1000 partitions × 1M rows = 1B rows
  ❌ Filter in Spark

With Iceberg (Fully Pushed):
  ✅ Read 1 partition × 1M rows = 1M rows (99.9% reduction!)
  ✅ No Spark filtering needed
```

### Partially Pushed (Good Performance)
```
Query: WHERE region = 'US' AND amount > 1000
Table: 1000 partitions, 100 files per partition, 10K rows per file

Without Iceberg:
  ❌ Read 1 partition × 100 files = 100 files × 10K rows = 1M rows
  ❌ Filter in Spark

With Iceberg (Partially Pushed):
  ✅ Partition pruning: 1 partition (same as fully pushed)
  ✅ File pruning: Skip 30 files (amount_max <= 1000)
  ✅ Read 70 files × 10K rows = 700K rows (30% reduction!)
  ⚠️ Spark filters rows where amount <= 1000 → Final: ~400K rows
```

### Not Pushed (Spark Only)
```
Query: WHERE name LIKE '%smith%'
Table: 1M rows

Without Iceberg:
  ❌ Read 1M rows
  ❌ Filter in Spark

With Iceberg (Not Pushed):
  ❌ Read 1M rows (no benefit)
  ❌ Filter in Spark
```

---

## Part 7: Quick Reference Table

| Filter | Partitioned Table (Partition Col) | Partitioned Table (Non-Partition) | Unpartitioned Table |
|--------|----------------------------------|----------------------------------|---------------------|
| `col = value` | ✅ Fully pushed | ⚠️ Partial (file + row) | ⚠️ Partial (file + row) |
| `col > value` | ✅ Fully pushed* | ⚠️ Partial (file + row) | ⚠️ Partial (file + row) |
| `col IN (...)` | ✅ Fully pushed | ⚠️ Partial (file + row) | ⚠️ Partial (file + row) |
| `col IS NULL` | ✅ Fully pushed | ⚠️ Partial (file + row) | ⚠️ Partial (file + row) |
| `col LIKE 'abc%'` | ✅ Fully pushed | ⚠️ Partial (file + row) | ⚠️ Partial (file + row) |
| `col LIKE '%abc%'` | ❌ Spark only | ❌ Spark only | ❌ Spark only |
| `udf(col)` | ❌ Spark only | ❌ Spark only | ❌ Spark only |

*May be partially pushed if range crosses partition boundaries

---

## Summary: The Decision Flow

```
1. Can convert to Iceberg expression? (SparkV2Filters.convert)
   NO  → ❌ Not pushed (Spark only)
   YES → Continue to step 2

2. Is table partitioned?
   NO  → ⚠️ Partially pushed (file pruning + row filtering)
   YES → Continue to step 3

3. Does filter align with partition columns? (selectsPartitions)
   NO  → ⚠️ Partially pushed (file pruning + row filtering)
   YES → ✅ Fully pushed (Iceberg only, no Spark filtering)
```

**Key Insight:**
- **Fully pushed** = Can eliminate **entire partitions**
- **Partially pushed** = Can skip **some files**, but needs **row-level filtering**
- **Not pushed** = Iceberg can't help at all

---

## Code References

- **Filter conversion**: `SparkV2Filters.java` (lines 72-110, 127-310)
- **Push decision logic**: `SparkScanBuilder.java` (lines 151-195, especially 177-183)
- **Partition selection**: `ExpressionUtil.java` (lines 196-218)
- **Parquet stats evaluation**: `InclusiveMetricsEvaluator.java` (lines 40-78, 202-271)