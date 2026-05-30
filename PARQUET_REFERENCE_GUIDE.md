# Parquet & Iceberg: Complete Reference Guide

**Author:** Research Session with Claude  
**Date:** February 2026  
**Topics:** Parquet file format, Bloom filters, Dictionary encoding, Compression, Iceberg integration

> 📝 **Note:** This is a comprehensive 1609-line reference guide. If your markdown previewer is having trouble:
> - **Quick version:** See [PARQUET_QUICK_REFERENCE.md](PARQUET_QUICK_REFERENCE.md) (~150 lines)
> - **Split version:** See [PARQUET_REFERENCE_INDEX.md](PARQUET_REFERENCE_INDEX.md) (4 parts)
> - **GitHub/Web:** Preview works fine online
> - **Local IDE:** Use "Open Preview in External Browser" or increase preview limits

---

## Table of Contents

1. [Parquet File Structure](#parquet-file-structure)
2. [Three Filtering Mechanisms](#three-filtering-mechanisms)
3. [Bloom Filter Examples & Use Cases](#bloom-filter-examples--use-cases)
4. [Dictionary Encoding Deep Dive](#dictionary-encoding-deep-dive)
5. [Compression in Parquet](#compression-in-parquet)
6. [Dictionary Threshold & Fallback](#dictionary-threshold--fallback)
7. [Row Groups & Column Chunks](#row-groups--column-chunks)
8. [Data Storage & Reconstruction](#data-storage--reconstruction)
9. [Iceberg Integration](#iceberg-integration)
10. [Configuration Reference](#configuration-reference)
11. [Performance Optimization](#performance-optimization)
12. [Troubleshooting & Monitoring](#troubleshooting--monitoring)

---

## Parquet File Structure

### Physical Layout

```
┌═══════════════════════════════════════════════════════════┐
│                    PARQUET FILE                           │
├═══════════════════════════════════════════════════════════┤
│  4-byte magic: "PAR1"                                     │
├───────────────────────────────────────────────────────────┤
│  ╔═══════════════════════════════════════════════════╗   │
│  ║ ROW GROUP 0 (Data Only)                          ║   │
│  ╠═══════════════════════════════════════════════════╣   │
│  ║   Column Chunk 0: user_id                         ║   │
│  ║     ├─ Dictionary Page (optional)                 ║   │
│  ║     ├─ Data Page 1                                ║   │
│  ║     ├─ Data Page 2                                ║   │
│  ║     └─ Data Page N                                ║   │
│  ║   Column Chunk 1: name                            ║   │
│  ║   Column Chunk 2: age                             ║   │
│  ║   ... more column chunks                          ║   │
│  ╚═══════════════════════════════════════════════════╝   │
│                                                           │
│  ╔═══════════════════════════════════════════════════╗   │
│  ║ ROW GROUP 1 (Data Only)                          ║   │
│  ╚═══════════════════════════════════════════════════╝   │
│                                                           │
│  ... more row groups ...                                  │
│                                                           │
├───────────────────────────────────────────────────────────┤
│  BLOOM FILTER DATA (Separate section, Parquet 1.12+)     │
│    └─ One Bloom filter per column chunk (if enabled)     │
├───────────────────────────────────────────────────────────┤
│  FILE METADATA (Single Footer for Entire File)           │
│  ┌─────────────────────────────────────────────────────┐ │
│  │ Schema                                              │ │
│  │ Row Group Metadata (for each row group):           │ │
│  │   - num_rows, total_byte_size, file_offset         │ │
│  │   - Column Chunk Metadata (for each column):       │ │
│  │       - encoding, compression                      │ │
│  │       - dict_page_offset, data_page_offset         │ │
│  │       - bloom_filter_offset                        │ │
│  │       - Statistics (min, max, null_count)          │ │
│  └─────────────────────────────────────────────────────┘ │
│  4-byte footer length                                     │
│  4-byte magic: "PAR1"                                     │
└═══════════════════════════════════════════════════════════┘
```

### Key Concepts

- **Row Groups**: Horizontal partitions containing ALL columns for a subset of rows
- **Column Chunks**: One column's data within a row group
- **Pages**: Smallest unit of data (dictionary page or data pages)
- **Footer**: Single metadata section at end containing info for ALL row groups
- **Bloom Filters**: Optional probabilistic data structure for filtering

---

## Three Filtering Mechanisms

### 1. Statistics (Always Enabled)

**Location:** Footer metadata
**Size:** Tiny (~100-500 bytes per column chunk)
**When Used:** Every column, automatically

```
Statistics per Column Chunk:
├─ min_value: Minimum value in chunk
├─ max_value: Maximum value in chunk
├─ null_count: Number of null values
└─ distinct_count: Approximate distinct count (optional)
```

**Example:**
```
Column: user_id
Statistics:
  min: 101
  max: 110
  null_count: 0
  distinct_count: 10

Query: WHERE user_id = 500
  → 500 > max (110)
  → Skip entire row group without reading data!
```

**Best For:**
- Range queries (>, <, >=, <=, BETWEEN)
- Quick elimination of row groups
- Always useful, no overhead

### 2. Dictionary Encoding (Auto-Enabled)

**Location:** Dictionary page in column chunk data
**Size:** Depends on cardinality (typically KB to MB)
**When Used:** Low-cardinality columns (automatically determined)

```
How It Works:
1. Unique values stored in dictionary
2. Data pages store integer indices
3. Falls back to PLAIN if dictionary > threshold (default 1 MB)
```

**Example:**
```
Column: country = [US, UK, US, CA, US, UK, US, CA, UK, US]

Dictionary: [0: "US", 1: "UK", 2: "CA"]
Indices: [0, 1, 0, 2, 0, 1, 0, 2, 1, 0]

Storage:
  Original: 30 bytes (10 strings)
  Dictionary: 9 bytes (3 unique strings)
  Indices: 10 bytes (10 integers)
  Total: 19 bytes (37% savings)
```

**Best For:**
- Low-cardinality columns (countries, statuses, categories)
- Repeated values
- Exact-match filtering (WHERE country = 'US')

### 3. Bloom Filters (Disabled by Default)

**Location:** Separate Bloom filter section before footer
**Size:** Configurable (default 1 MB per column chunk)
**When Used:** Must be explicitly enabled

```
How It Works:
1. Probabilistic data structure using hash functions
2. Can definitively say "value NOT in chunk" (no false negatives)
3. May say "value MIGHT be in chunk" (possible false positives)
```

**Example:**
```
Column: user_id with Bloom filter (1 MB, FPP=0.01)

Query: WHERE user_id = 12345
  → Hash(12345) → check bits [1234, 5678, 9012]
  → All bits = 1 → MIGHT EXIST → Read row group

Query: WHERE user_id = 99999
  → Hash(99999) → check bits [3456, 7890, 2345]
  → Bit 3456 = 0 → DEFINITELY NOT PRESENT → Skip row group
```

**Best For:**
- High-cardinality columns (user_id, email, session_id)
- Equality queries (=, IN)
- Worth the storage overhead (~20% file size increase)

---

## Bloom Filter Examples & Use Cases

### Understanding Iceberg Expression Syntax

Iceberg provides static methods in `Expressions.java` to create filter predicates. This syntax may seem backwards at first, but it reads as: **"operation(columnName, value)"**

```java
// Import statement
import static org.apache.iceberg.expressions.Expressions.*;

// Method Call                           SQL Equivalent
equal("user_id", 123)                → WHERE user_id = 123
notEqual("status", "deleted")        → WHERE status != 'deleted'
greaterThan("age", 18)               → WHERE age > 18
lessThanOrEqual("price", 100.0)      → WHERE price <= 100.0
isNull("email")                      → WHERE email IS NULL
notNull("email")                     → WHERE email IS NOT NULL
isNaN("temperature")                 → WHERE temperature IS NaN
notNaN("temperature")                → WHERE temperature IS NOT NaN
startsWith("name", "John")           → WHERE name STARTS WITH 'John'
in("status", Set.of("active", "pending")) → WHERE status IN ('active', 'pending')

// Combining expressions
and(equal("status", "active"),       → WHERE status = 'active'
    greaterThan("age", 18))          →   AND age > 18

or(equal("country", "US"),           → WHERE country = 'US'
   equal("country", "UK"))           →   OR country = 'UK'
```

**Key Point:** The syntax `notNull("required")` reads as: *"apply notNull check to the column named 'required'"*

---

### Sample Data for Examples

Let's use a simple `users` table:

```
┌─────┬────────┬──────────────────┬──────────────┐
│ id  │ name   │ email            │ phone        │
├─────┼────────┼──────────────────┼──────────────┤
│ 1   │ Alice  │ alice@email.com  │ 555-1234     │
│ 2   │ Bob    │ bob@email.com    │ NULL         │
│ 3   │ Carol  │ NULL             │ 555-5678     │
│ 4   │ Dave   │ dave@email.com   │ 555-9999     │
│ 5   │ Eve    │ eve@email.com    │ 555-0000     │
└─────┴────────┴──────────────────┴──────────────┘

Parquet File:
- 1 row group containing all 5 rows
- Bloom filters enabled for: id, email, phone
- Dictionary encoding disabled (for test isolation)
```

---

### Example 1: `notNull("email")` - Bloom Filter CANNOT Help ❌

```java
// Create filter expression
Expression filter = notNull("email");

// Create Bloom filter checker
ParquetBloomRowGroupFilter bloomFilter =
    new ParquetBloomRowGroupFilter(schema, filter);

// Check if row group should be read
boolean shouldRead = bloomFilter.shouldRead(parquetSchema, rowGroup, bloomReader);

// Result: shouldRead = TRUE (ROWS_MIGHT_MATCH)
```

**SQL Query:** `WHERE email IS NOT NULL`

**Expected Matches from Data:**
- ✅ Row 1: Alice has email
- ✅ Row 2: Bob has email
- ❌ Row 3: Carol has NULL email
- ✅ Row 4: Dave has email
- ✅ Row 5: Eve has email

**What Bloom Filter Contains:**
```
Bloom filter for "email" column:
  Hash("alice@email.com") → bits [1234, 5678, ...]
  Hash("bob@email.com")   → bits [2345, 6789, ...]
  Hash("dave@email.com")  → bits [3456, 7890, ...]
  Hash("eve@email.com")   → bits [4567, 8901, ...]
  (NULL values are NOT stored)
```

**Why Bloom Filter Returns TRUE:**
- Query asks: *"Are there any non-NULL emails?"*
- Bloom filter can answer: *"Does this specific email exist?"*
- These are **different questions**!
- Bloom filter only stores hashes of actual values, not metadata about NULL presence
- Must return TRUE (might match) and let data read determine actual matches

**Code Flow:**
1. `notNull("email")` creates `UnboundPredicate(NOT_NULL, "email")`
2. Constructor binds to field ID: `BoundPredicate(NOT_NULL, fieldId=3)`
3. `shouldRead()` creates `BloomEvalVisitor`
4. Visitor pattern dispatches to `notNull(ref)` method
5. Method immediately returns `ROWS_MIGHT_MATCH` without checking Bloom filter

```java
// From ParquetBloomRowGroupFilter.java:168-171
@Override
public <T> Boolean notNull(BoundReference<T> ref) {
    // bloom filter only contain non-nulls and cannot eliminate based on isNull or NotNull
    return ROWS_MIGHT_MATCH;  // Always returns TRUE
}
```

---

### Example 2: `isNull("phone")` - Bloom Filter CANNOT Help ❌

```java
Expression filter = isNull("phone");
ParquetBloomRowGroupFilter bloomFilter =
    new ParquetBloomRowGroupFilter(schema, filter);
boolean shouldRead = bloomFilter.shouldRead(parquetSchema, rowGroup, bloomReader);

// Result: shouldRead = TRUE (ROWS_MIGHT_MATCH)
```

**SQL Query:** `WHERE phone IS NULL`

**Expected Matches:**
- ❌ Row 1: Alice has phone
- ✅ Row 2: Bob has NULL phone (MATCH!)
- ❌ Row 3: Carol has phone
- ❌ Row 4: Dave has phone
- ❌ Row 5: Eve has phone

**What Bloom Filter Contains:**
```
Bloom filter for "phone" column:
  Hash("555-1234") → bits [...]
  Hash("555-5678") → bits [...]
  Hash("555-9999") → bits [...]
  Hash("555-0000") → bits [...]
  (Bob's NULL phone is NOT in Bloom filter)
```

**Why Bloom Filter Returns TRUE:**
- Query asks: *"Are there any NULL phones?"*
- Bloom filter only knows: *"These specific phone numbers exist"*
- Cannot determine if NULL values exist
- Must return TRUE

---

### Example 3: `equal("email", "bob@email.com")` - Bloom Filter CAN Help! ✅

```java
Expression filter = equal("email", "bob@email.com");
ParquetBloomRowGroupFilter bloomFilter =
    new ParquetBloomRowGroupFilter(schema, filter);
boolean shouldRead = bloomFilter.shouldRead(parquetSchema, rowGroup, bloomReader);

// Result: shouldRead = TRUE (Bloom filter found match)
```

**SQL Query:** `WHERE email = 'bob@email.com'`

**Expected Matches:**
- ❌ Row 1: Alice
- ✅ Row 2: Bob (MATCH!)
- ❌ Row 3: Carol
- ❌ Row 4: Dave
- ❌ Row 5: Eve

**What Bloom Filter Does:**
1. Hash the search value: `hash("bob@email.com")`
2. Check if all required bits are set in Bloom filter
3. Result: **FOUND** (or false positive)
4. Return TRUE → Must read row group

**Code Flow:**
```java
// From ParquetBloomRowGroupFilter.java:210-220
@Override
public <T> Boolean eq(BoundReference<T> ref, Literal<T> lit) {
    int id = ref.fieldId();
    if (!fieldsWithBloomFilter.contains(id)) {
        return ROWS_MIGHT_MATCH;  // No Bloom filter for this column
    }

    BloomFilter bloom = loadBloomFilter(id);  // Load from cache or file
    Type type = types.get(id);
    T value = lit.value();  // "bob@email.com"
    return shouldRead(parquetPrimitiveTypes.get(id), value, bloom, type);
}
```

**This is where Bloom filters provide value!** They can definitively say if a value is NOT present.

---

### Example 4: `equal("email", "notexist@email.com")` - Bloom Filter Skips Row Group! ✅

```java
Expression filter = equal("email", "notexist@email.com");
ParquetBloomRowGroupFilter bloomFilter =
    new ParquetBloomRowGroupFilter(schema, filter);
boolean shouldRead = bloomFilter.shouldRead(parquetSchema, rowGroup, bloomReader);

// Result: shouldRead = FALSE (ROWS_CANNOT_MATCH)
```

**SQL Query:** `WHERE email = 'notexist@email.com'`

**Expected Matches:** None (this email doesn't exist in our data)

**What Bloom Filter Does:**
1. Hash the search value: `hash("notexist@email.com")`
2. Check if all required bits are set in Bloom filter
3. Result: **NOT FOUND** (at least one bit is 0)
4. Return FALSE → **SKIP THIS ROW GROUP!** 🎉

**Performance Impact:**
- Without Bloom filter: Must read entire row group (5 rows + decompression + decoding)
- With Bloom filter: Skip row group entirely (just read metadata)
- For large files (millions of rows per row group): **Massive savings!**

---

### Example 5: `in("status", Set.of("active", "pending", "approved"))` - Bloom Filter CAN Help! ✅

```java
Expression filter = in("status", Set.of("active", "pending", "approved"));
ParquetBloomRowGroupFilter bloomFilter =
    new ParquetBloomRowGroupFilter(schema, filter);
boolean shouldRead = bloomFilter.shouldRead(parquetSchema, rowGroup, bloomReader);
```

**SQL Query:** `WHERE status IN ('active', 'pending', 'approved')`

**What Bloom Filter Does:**
```java
// From ParquetBloomRowGroupFilter.java:229-242
@Override
public <T> Boolean in(BoundReference<T> ref, Set<T> literalSet) {
    int id = ref.fieldId();
    if (!fieldsWithBloomFilter.contains(id)) {
        return ROWS_MIGHT_MATCH;
    }

    BloomFilter bloom = loadBloomFilter(id);
    Type type = types.get(id);

    // Check each value in the set
    for (T e : literalSet) {
        if (shouldRead(parquetPrimitiveTypes.get(id), e, bloom, type)) {
            return ROWS_MIGHT_MATCH;  // Found at least one → must read
        }
    }

    return ROWS_CANNOT_MATCH;  // None found → skip row group!
}
```

**Process:**
1. Check Bloom filter for "active" → NOT FOUND
2. Check Bloom filter for "pending" → NOT FOUND
3. Check Bloom filter for "approved" → NOT FOUND
4. Return FALSE → **SKIP ROW GROUP** (none of the values exist)

**Optimization:** If ANY value is found, returns immediately (short-circuit evaluation)

---

### Example 6: Range Query `greaterThan("age", 18)` - Bloom Filter CANNOT Help ❌

```java
Expression filter = greaterThan("age", 18);
ParquetBloomRowGroupFilter bloomFilter =
    new ParquetBloomRowGroupFilter(schema, filter);
boolean shouldRead = bloomFilter.shouldRead(parquetSchema, rowGroup, bloomReader);

// Result: shouldRead = TRUE (ROWS_MIGHT_MATCH)
```

**SQL Query:** `WHERE age > 18`

**Why Bloom Filter Returns TRUE:**
- Bloom filters use **hash-based lookups**
- Hashes destroy ordering information
- Cannot answer: *"Are there values > 18?"*
- Can only answer: *"Does exact value 18 exist?"*

**Better Alternative:** Use **Statistics filtering** for range queries
```
Statistics for age column:
  min: 20
  max: 45

Query: WHERE age > 18
  → min (20) > 18 → TRUE → Read row group

Query: WHERE age > 50
  → max (45) < 50 → FALSE → Skip row group!
```

---

### Visual Comparison: What Bloom Filters Can and Cannot Do

```
┌────────────────────────────────────────────────────────────────────┐
│                   BLOOM FILTER CAPABILITIES                        │
├────────────────────────────────────────────────────────────────────┤
│                                                                    │
│  ✅ CAN HELP (Returns true/false):      ❌ CANNOT HELP (Always true): │
│                                                                    │
│  equal("col", value)                    notNull("col")            │
│  in("col", [v1, v2, v3])                isNull("col")             │
│                                         notNaN("col")             │
│                                         isNaN("col")              │
│                                         greaterThan("col", val)   │
│                                         lessThan("col", val)      │
│                                         notEqual("col", val)      │
│                                         notIn("col", values)      │
│                                         startsWith("col", "abc")  │
│                                                                    │
│  Use Cases:                             Better Alternatives:       │
│  - High-cardinality columns             - Statistics (ranges)     │
│  - User IDs, emails, UUIDs              - Dictionary (low-card)   │
│  - Exact-match lookups                  - Full table scan         │
│  - Point queries                                                  │
│                                                                    │
└────────────────────────────────────────────────────────────────────┘
```

---

### Real-World Performance Example

**Scenario:** Query on large production table

```java
// Table: user_events
// Size: 1 billion rows (1000 row groups, 1 million rows each)
// Query: Find events for specific user

Expression filter = equal("user_id", "user_12345");
```

**Without Bloom Filter:**
```
Time to scan 1000 row groups:
  - Read 1000 row groups × 100 MB each = 100 GB
  - Decompress and decode all data
  - Filter in-memory for user_id = "user_12345"

Total time: ~30 minutes (on fast cloud storage)
I/O cost: 100 GB read
```

**With Bloom Filter (FPP = 0.01):**
```
Time to check 1000 Bloom filters:
  - Read 1000 Bloom filters × 1 MB each = 1 GB
  - Check hash for "user_12345" in each
  - Skip 990 row groups (user not present)
  - Read 10 row groups (true matches + false positives)

Breakdown:
  - Bloom filter overhead: 1 GB (1 second)
  - Data read: 10 row groups × 100 MB = 1 GB

Total time: ~2 minutes
I/O cost: 2 GB read
Savings: 98% I/O reduction, 15x faster! 🚀
```

**False Positive Impact:**
- Expected true matches: 1 row group
- False positives (1% FPP × 999 row groups): ~10 extra row groups
- Trade-off: Acceptable overhead for massive I/O savings

---

### Step-by-Step: Complete Flow for `equal("user_id", 123)`

#### Step 1: Create Expression
```java
Expression filter = equal("user_id", 123);
// Creates: UnboundPredicate(Operation.EQ, "user_id", 123)
```

#### Step 2: Create Bloom Filter Checker
```java
ParquetBloomRowGroupFilter bloomFilter =
    new ParquetBloomRowGroupFilter(schema, filter);
```

**Inside constructor:**
1. `Binder.bind()` converts "user_id" to field ID (e.g., field ID = 5)
2. Creates: `BoundPredicate(Operation.EQ, fieldId=5, value=123)`
3. Stores bound expression for evaluation

#### Step 3: Check Row Group
```java
boolean shouldRead = bloomFilter.shouldRead(parquetSchema, rowGroup, bloomReader);
```

**Inside `shouldRead()`:**

1. Creates `BloomEvalVisitor` instance
2. Calls `eval(fileSchema, rowGroup, bloomReader)`:

```java
// Build metadata maps
for (ColumnChunkMetaData meta : rowGroup.getColumns()) {
    int id = getFieldId(meta);  // Get Iceberg field ID

    if (hasBloomFilter(meta)) {
        fieldsWithBloomFilter.add(id);  // Track: field 5 has Bloom filter
    }

    columnMetaMap.put(id, meta);
    types.put(id, icebergType);
}

// Check if filter references columns with Bloom filters
Set<Integer> filterRefs = getReferencedFields(expr);  // Returns: [5]
Set<Integer> overlap = intersection(fieldsWithBloomFilter, filterRefs);  // Returns: [5]

if (overlap.isEmpty()) {
    return ROWS_MIGHT_MATCH;  // No Bloom filter available
}

// Evaluate expression using visitor pattern
return ExpressionVisitors.visitEvaluator(expr, this);
```

3. Visitor pattern detects `EQ` operation, dispatches to `eq()` method:

```java
@Override
public <T> Boolean eq(BoundReference<T> ref, Literal<T> lit) {
    int id = ref.fieldId();  // id = 5

    if (!fieldsWithBloomFilter.contains(id)) {
        return ROWS_MIGHT_MATCH;  // Shouldn't happen (we checked above)
    }

    BloomFilter bloom = loadBloomFilter(id);  // Load Bloom filter for field 5
    Type type = types.get(id);  // Get Iceberg type (INTEGER)
    T value = lit.value();  // value = 123

    return shouldRead(parquetPrimitiveTypes.get(id), value, bloom, type);
}
```

4. `shouldRead()` hashes value and checks Bloom filter:

```java
private <T> boolean shouldRead(PrimitiveType primitiveType, T value,
                                BloomFilter bloom, Type type) {
    long hashValue;
    switch (primitiveType.getPrimitiveTypeName()) {
        case INT32:
            switch (type.typeId()) {
                case INTEGER:
                    hashValue = bloom.hash(((Number) value).intValue());  // hash(123)
                    return bloom.findHash(hashValue);  // Check if hash exists

                    // Returns:
                    //   true  → Hash found (value might exist)
                    //   false → Hash not found (value definitely doesn't exist)
            }
    }
}
```

#### Step 4: Result Interpretation

```java
if (shouldRead == false) {
    // Bloom filter says: value 123 definitely NOT in this row group
    // Action: SKIP row group entirely → Save I/O! 🎉
}

if (shouldRead == true) {
    // Bloom filter says: value 123 MIGHT be in this row group
    // Reasons:
    //   1. True positive: value actually exists
    //   2. False positive: hash collision (1% probability with FPP=0.01)
    // Action: READ row group and filter data
}
```

---

### Memory and Performance Characteristics

**Bloom Filter Size Calculation:**
```
Given:
- NDV (number of distinct values) = 1,000,000
- FPP (false positive probability) = 0.01 (1%)

Bloom filter size = (NDV × ln(FPP)) / ln(2)²
                  = (1,000,000 × ln(0.01)) / 0.48
                  ≈ 9,585,058 bits
                  ≈ 1.2 MB per column chunk
```

**Lookup Performance:**
- Hash computation: O(1) - microseconds
- Bit checks: O(k) where k = number of hash functions (typically 7-10)
- Total lookup time: <1 millisecond

**Trade-offs:**
- ✅ Pros: Massive I/O savings (90-99% for point queries)
- ✅ Pros: Fast lookups (microseconds)
- ❌ Cons: File size increase (10-20%)
- ❌ Cons: Write overhead (compute hashes during write)
- ❌ Cons: False positives (configurable via FPP)

---

### Best Practices

1. **Enable Bloom Filters For:**
   - High-cardinality columns (user_id, email, session_id, UUID)
   - Columns frequently used in equality filters
   - Columns where point queries are common

2. **Don't Enable Bloom Filters For:**
   - Low-cardinality columns (use dictionary encoding instead)
   - Columns only used in range queries (use statistics)
   - Columns never used in WHERE clauses

3. **Configuration:**
```java
// Per-column configuration
write.parquet.bloom-filter-enabled.column.user_id=true
write.parquet.bloom-filter-fpp.column.user_id=0.01        // 1% false positive rate
write.parquet.bloom-filter-ndv.column.user_id=1000000     // Hint: 1M distinct values
write.parquet.bloom-filter-max-bytes=1048576              // Max 1 MB per column
```

4. **Testing:**
```bash
# Verify Bloom filters are written
parquet-tools meta data_file.parquet | grep -A 5 "Bloom filter"

# Check file size impact
ls -lh data_file.parquet

# Monitor false positive rate in production
# Track: (rows_read - rows_matched) / rows_read
```

---

### Real Test Case from Apache Iceberg

From `TestBloomRowGroupFilter.java`:

```java
@Test
public void testIntegerEq() {
    // Test data: 50 rows with id values [30, 31, 32, ..., 79]

    for (int i = INT_MIN_VALUE - 20; i < INT_MAX_VALUE + 20; i++) {
        boolean shouldRead =
            new ParquetBloomRowGroupFilter(SCHEMA, equal("id", i))
                .shouldRead(parquetSchema, rowGroupMetadata, bloomStore);

        if (i >= INT_MIN_VALUE && i <= INT_MAX_VALUE) {
            // Values 30-79: Bloom filter finds them (or false positive)
            assertThat(shouldRead).as("Should read: integer within range").isTrue();
        } else {
            // Values outside [30,79]: Bloom filter definitively says NOT PRESENT
            assertThat(shouldRead).as("Should not read: integer outside range").isFalse();
        }
    }
}
```

**This demonstrates:**
- Bloom filter correctly returns `false` for values outside data range
- Bloom filter correctly returns `true` for values inside data range
- Row group pruning works: queries for non-existent values skip the entire row group

---

## Dictionary Encoding Deep Dive

### How Dictionary Encoding Works

```
┌══════════════════════════════════════════════════════════┐
│          Writing with Dictionary Encoding                │
└══════════════════════════════════════════════════════════┘

Step 1: Collect Unique Values
  Row 0: "active"   → Dictionary: {active: 0}
  Row 1: "active"   → Already in dict, use index 0
  Row 2: "pending"  → Dictionary: {active: 0, pending: 1}
  Row 3: "active"   → Already in dict, use index 0

Step 2: Check Size
  Dictionary size: 13 bytes
  Threshold: 1 MB (default)
  Decision: 13B < 1MB → USE DICTIONARY ✓

Step 3: Write Dictionary Page
  Encoding: PLAIN
  Values: [0 → "active", 1 → "pending", 2 → "inactive"]

Step 4: Write Data Page
  Encoding: RLE_DICTIONARY
  Bit-packed indices: [0, 0, 1, 0, 2, ...]
```

### Real-World Example

```
Column: status (1 million rows)
Distribution:
  - "active": 700,000 rows
  - "pending": 200,000 rows
  - "inactive": 100,000 rows

WITHOUT Dictionary:
  700,000 × 6 bytes = 4,200,000 bytes
  200,000 × 7 bytes = 1,400,000 bytes
  100,000 × 8 bytes =   800,000 bytes
  Total: 6,400,000 bytes (6.4 MB)

WITH Dictionary:
  Dictionary: 21 bytes (3 unique values)
  Indices: 250,000 bytes (1M values, 2 bits each)
  Total: 250,021 bytes (250 KB)

  Savings: 96%! 🎉
```

### When Dictionary Works Best

```
✅ EXCELLENT:
  ├─ Low cardinality (< 10,000 unique values)
  ├─ Repeated values
  ├─ String columns (strings large, indices small)
  └─ Examples: country, status, category, type, grade

❌ POOR:
  ├─ High cardinality (> 100,000 unique values)
  ├─ Mostly unique values
  ├─ Dictionary exceeds threshold (1 MB default)
  └─ Examples: user_id, email, timestamp, UUID

⚖️ DEPENDS:
  ├─ Medium cardinality (1,000 - 100,000 unique)
  ├─ Depends on value sizes and repetition
  └─ Examples: product_id, city, user_agent
```

---

## Compression in Parquet

### Compression vs Encoding

```
┌══════════════════════════════════════════════════════════┐
│              Two Separate Optimizations                  │
└══════════════════════════════════════════════════════════┘

ENCODING (First):
  └─ How data is represented (dictionary, RLE, bit-packing)
  └─ Parquet-specific

COMPRESSION (Second):
  └─ How bytes are compressed (Snappy, GZIP, ZSTD)
  └─ Generic algorithms

Pipeline:
  Raw Data → Encoding → Compression → Stored Bytes
```

### Compression Algorithms

```
┌──────────┬──────────┬───────────┬─────────────────────┐
│ Codec    │ Speed    │ Ratio     │ Use Case            │
├──────────┼──────────┼───────────┼─────────────────────┤
│ SNAPPY   │ Very Fast│ Medium    │ Default (balanced)  │
│          │ (1.0x)   │ (2-3x)    │ Good for analytics  │
├──────────┼──────────┼───────────┼─────────────────────┤
│ GZIP     │ Slow     │ Good      │ Storage-optimized   │
│          │ (4x)     │ (3-5x)    │ Cold data, archives │
├──────────┼──────────┼───────────┼─────────────────────┤
│ ZSTD     │ Fast     │ Good      │ Modern default      │
│          │ (1.5x)   │ (3-5x)    │ Best balance        │
├──────────┼──────────┼───────────┼─────────────────────┤
│ LZ4      │ Very Fast│ Medium    │ Speed critical      │
│          │ (0.8x)   │ (2x)      │ Real-time streaming │
├──────────┼──────────┼───────────┼─────────────────────┤
│ BROTLI   │ Very Slow│ Excellent │ Long-term archive   │
│          │ (10x)    │ (5-7x)    │ Write once, read few│
└──────────┴──────────┴───────────┴─────────────────────┘
```

### Complete Pipeline Example

```
Original Data: country column (1M rows)
  [US, UK, US, CA, US, UK, US, CA, UK, US, ...]
  Size: 3 MB

↓ Dictionary Encoding (96% reduction)
  Dictionary: [US, UK, CA]
  Indices: [0, 1, 0, 2, 0, 1, 0, 2, 1, 0, ...]
  Size: 250 KB

↓ Bit Packing (part of encoding)
  2 bits per index (can represent 0-2)
  Size: 125 KB

↓ Snappy Compression (68% reduction)
  Compressed bytes
  Size: 80 KB

Final: 3 MB → 80 KB (98.7% total reduction!)
```

### Multiplicative Effect

```
Dictionary + Compression = MULTIPLICATIVE (not additive)

Example:
  Dictionary: 12x reduction
  Snappy: 3x reduction
  Combined: 36x reduction (12 × 3 = 36, not 12 + 3 = 15)
```

---

## Dictionary Threshold & Fallback

### Configuration

```java
// Default dictionary threshold
DEFAULT_DICTIONARY_PAGE_SIZE = 1048576  // 1 MB

// Practical limits
Minimum: 1 KB (not recommended)
Default: 1 MB (good balance)
Maximum: 2 GB (Integer.MAX_VALUE)
Recommended Maximum: 10-50 MB
```

### Auto-Fallback Mechanism

```
┌══════════════════════════════════════════════════════════┐
│              Dictionary Writer State Machine             │
└══════════════════════════════════════════════════════════┘

State: Building Dictionary
  ├─ Accumulate unique values
  ├─ Store indices for each row
  ├─ Check size before adding new value
  └─ If size > threshold → TRIGGER FALLBACK

Fallback Process:
  1. Create PlainValuesWriter
  2. Replay ALL previous values as raw data
  3. Free dictionary and indices
  4. Set flag: dictionaryTooBig = true
  5. All subsequent values use PLAIN encoding

Post-Fallback:
  └─ No more dictionary operations
  └─ Write values directly (PLAIN encoding)
```

### Fallback Example

```
Column: email (high cardinality)
Threshold: 1 MB

Row 0-44,999: Dictionary encoding
  Dictionary size: 1,048,550 bytes (1 MB - 26 bytes)
  Indices: [0, 1, 2, ..., 44998]

Row 45,000: New email arrives
  Email size: 23 bytes
  Check: 1,048,550 + 23 = 1,048,573 > 1 MB ❌

  FALLBACK TRIGGERED!
  ├─ Create PlainValuesWriter
  ├─ Replay all 44,999 previous emails as raw strings
  ├─ Write current email (45,000)
  ├─ Free dictionary (1 MB memory freed)
  └─ Set flag: dictionaryTooBig = true

Row 45,001+: PLAIN encoding
  Write emails directly, no dictionary
```

### Memory During Fallback

```
BEFORE FALLBACK:
  Dictionary: 1 MB
  Indices: 90 KB
  Raw values: 1 MB (kept for fallback)
  Total: 2.1 MB

DURING FALLBACK (spike):
  PlainWriter: 1 MB (replaying)
  Dictionary: 1 MB (not yet freed)
  Peak: 3 MB

AFTER FALLBACK:
  PlainWriter: 1 MB (growing)
  Dictionary: FREED
  Total: 1 MB
```

---

## Row Groups & Column Chunks

### What Are Row Groups?

**Row groups are HORIZONTAL partitions containing ALL columns for a subset of rows.**

```
WRONG: ❌ "Column user_id in Row Group 1"
RIGHT: ✓ "Rows 0-999 in Row Group 0"

Each row group contains ALL columns for its rows.
```

### How Rows Are Divided into Row Groups

Row groups are created based on **total uncompressed data size**, not a fixed number of rows:

```
┌─────────────────────────────────────────────────────────┐
│         How Rows Become Row Groups                      │
└─────────────────────────────────────────────────────────┘

INPUT: Stream of rows
  Row 0: {user_id: 101, name: "Alice", age: 25, ...}
  Row 1: {user_id: 102, name: "Bob", age: 30, ...}
  Row 2: {user_id: 103, name: "Carol", age: 35, ...}
  ...
  Row N

CONFIGURATION:
  Row Group Size Threshold: 128 MB (default in Iceberg)

PROCESS:
  ┌─────────────────────────────────────────────┐
  │ Writer Memory Buffer                        │
  ├─────────────────────────────────────────────┤
  │ Accumulate rows in columnar format:         │
  │   - Column 'user_id': [101, 102, 103, ...]  │
  │   - Column 'name': ["Alice", "Bob", ...]    │
  │   - Column 'age': [25, 30, 35, ...]         │
  │                                             │
  │ Track total size across ALL columns         │
  └─────────────────────────────────────────────┘
           ↓
  Check: Total size ≥ 128 MB?
           ↓
     ┌────┴────┐
     │   NO    │ → Add more rows
     └─────────┘
           ↓
     ┌────┴────┐
     │   YES   │ → Flush Row Group 0
     └─────────┘
           ↓
  Write Row Group 0 to file
  Clear buffer
  Start Row Group 1
```

**Key Points:**
- **Size-based, not count-based:** Division happens when buffered data reaches threshold
- **All columns included:** Each row group contains ALL columns for its rows
- **Variable row counts:** Different row groups can have different numbers of rows
- **Memory management:** Threshold also limits memory usage (~128 MB buffer)

### Row Group Creation Examples

```
Configuration:
  Row Group Size: 128 MB (default in Iceberg)

Process:
  1. Writer accumulates data in memory
  2. Tracks total size across all columns
  3. When size ≥ threshold → Flush row group
  4. Clear buffers and start new row group

Result:
  Number of Row Groups ≈ File Size / Row Group Size

  Examples:
    512 MB file / 128 MB = 4 row groups
    1 GB file / 128 MB = 8 row groups
    10 GB file / 128 MB = 78 row groups

Detailed Example with Row Sizes:
  Schema:
    user_id (LONG):    8 bytes
    name (STRING):    20 bytes (avg)
    email (STRING):   25 bytes (avg)
    age (INT):         4 bytes
    country (STRING): 10 bytes (avg)
  Total per row: ~67 bytes

  Row Group Threshold: 128 MB = 134,217,728 bytes
  Rows per row group ≈ 134,217,728 / 67 ≈ 2,000,000 rows

Variable Row Counts:
  Row Group 0: 1,000,000 rows (134 bytes/row avg) = 128 MB
  Row Group 1: 1,500,000 rows (89 bytes/row avg)  = 128 MB
  Row Group 2: 600,000 rows (223 bytes/row avg)   = 128 MB
  
  Note: Row count varies based on actual data sizes!
```

### Row Group Structure

```
ROW GROUP 0: Rows 0-1,249,999 (all columns)
├─ Column Chunk: user_id
│  ├─ Dictionary Page (optional)
│  └─ Data Pages
├─ Column Chunk: name
│  ├─ Dictionary Page
│  └─ Data Pages
├─ Column Chunk: age
│  ├─ Dictionary Page
│  └─ Data Pages
└─ ... all other columns

Each row group is self-contained with all columns!
```

### Iceberg File Sizing

```
Default Configuration:
  Target file size: 512 MB
  Row group size: 128 MB
  Expected row groups per file: 4

Typical Iceberg Table:
  File 1: data-00001.parquet (512 MB, 4 row groups)
  File 2: data-00002.parquet (512 MB, 4 row groups)
  File 3: data-00003.parquet (512 MB, 4 row groups)
  ... many small files ...

Why small files?
  ├─ Better parallelism (1000 files = 1000 Spark tasks)
  ├─ Efficient updates (rewrite 512 MB vs 10 GB)
  ├─ Better filtering (skip entire files)
  └─ Manageable memory usage
```

---

## Data Storage & Reconstruction

### Columnar Storage

```
Original Table:
┌─────────┬───────┬─────┬──────────────────┬─────────┐
│ user_id │ name  │ age │      email       │ country │
├─────────┼───────┼─────┼──────────────────┼─────────┤
│   101   │ Alice │  25 │ alice@example.com│   US    │
│   102   │ Bob   │  30 │ bob@example.com  │   UK    │
│   103   │ Carol │  35 │ carol@example.com│   US    │
└─────────┴───────┴─────┴──────────────────┴─────────┘

Stored Columnar:
user_id:  [101, 102, 103]  ← Position 0, 1, 2
name:     [Alice, Bob, Carol]  ← Position 0, 1, 2
age:      [25, 30, 35]  ← Position 0, 1, 2
email:    [alice@..., bob@..., carol@...]  ← Position 0, 1, 2
country:  [US, UK, US]  ← Position 0, 1, 2

Key: Position alignment!
  Position 1 in ALL columns = Row 1
```

### Record Reconstruction

```
Query: SELECT * WHERE user_id = 102

Step 1: Filter on user_id column
  [101, 102, 103]
   ↑    ↑    ↑
  Pos0 Pos1 Pos2

  102 found at Position 1 ✓

Step 2: Read Position 1 from ALL columns
  user_id[1]  → 102
  name[1]     → "Bob"
  age[1]      → 30
  email[1]    → "bob@example.com"
  country[1]  → "UK"

Step 3: Materialize Record
  {user_id: 102, name: "Bob", age: 30,
   email: "bob@example.com", country: "UK"}

This is what you SEE!
```

### Reading Process Flow

```
1. Open file → Read footer (one seek to end)
2. Parse footer → Get all row group metadata
3. Apply filters to row groups:
   ├─ Statistics filter (min/max)
   ├─ Dictionary filter (if dict enabled)
   └─ Bloom filter (if enabled)
4. For matching row groups:
   ├─ Read filter column (e.g., user_id)
   ├─ Find matching positions
   └─ Read those positions from ALL needed columns
5. Reconstruct records from column values
6. Return to query engine
```

---

## Iceberg Integration

### Iceberg Table Properties

```sql
-- Create table with Bloom filters
CREATE TABLE users (
  user_id BIGINT,
  email STRING,
  name STRING,
  country STRING
) USING iceberg
TBLPROPERTIES (
  -- Bloom filters
  'write.parquet.bloom-filter-enabled.column.user_id' = 'true',
  'write.parquet.bloom-filter-enabled.column.email' = 'true',
  'write.parquet.bloom-filter-fpp.column.user_id' = '0.01',
  'write.parquet.bloom-filter-ndv.column.user_id' = '1000000',
  'write.parquet.bloom-filter-max-bytes' = '1048576',

  -- File sizing
  'write.target-file-size-bytes' = '536870912',  -- 512 MB
  'write.parquet.row-group-size-bytes' = '134217728',  -- 128 MB

  -- Compression
  'write.parquet.compression-codec' = 'zstd',
  'write.parquet.compression-level' = '3'
);
```

### Default Mechanisms in Spark

```
When writing Parquet from Spark:

[1] Statistics: ✅ Always enabled
    └─ Cannot disable, part of format

[2] Dictionary: ✅ Auto-enabled (default)
    └─ Falls back if > 1 MB threshold

[3] Bloom Filters: ❌ Disabled by default
    └─ Must explicitly enable (Spark 3.3+)
```

### Enabling Bloom Filters in Spark

```scala
// Spark 3.3+ only
df.write
  .format("parquet")
  .option("parquet.bloom.filter.enabled#user_id", "true")
  .option("parquet.bloom.filter.enabled#email", "true")
  .option("parquet.bloom.filter.expected.ndv#user_id", "1000000")
  .option("parquet.bloom.filter.max.bytes", "1048576")
  .save("/output")
```

### Iceberg Write Example

```java
// Java API
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.data.GenericRecord;

FileAppender<GenericRecord> writer = Parquet.write(outputFile)
    .schema(schema)
    .set("write.parquet.bloom-filter-enabled.column.user_id", "true")
    .set("write.parquet.bloom-filter-enabled.column.email", "true")
    .set("write.parquet.bloom-filter-fpp.column.user_id", "0.01")
    .set("write.parquet.compression-codec", "zstd")
    .build();

for (GenericRecord record : records) {
    writer.add(record);
}
writer.close();
```

---

## Configuration Reference

### Parquet Properties

```
┌─────────────────────────────────────┬──────────────┬─────────┐
│ Property                            │ Default      │ Unit    │
├─────────────────────────────────────┼──────────────┼─────────┤
│ parquet.block.size                  │ 134217728    │ bytes   │
│ (Row group size)                    │ (128 MB)     │         │
├─────────────────────────────────────┼──────────────┼─────────┤
│ parquet.page.size                   │ 1048576      │ bytes   │
│                                     │ (1 MB)       │         │
├─────────────────────────────────────┼──────────────┼─────────┤
│ parquet.dictionary.page.size        │ 1048576      │ bytes   │
│ (Dictionary threshold)              │ (1 MB)       │         │
├─────────────────────────────────────┼──────────────┼─────────┤
│ parquet.enable.dictionary           │ true         │ boolean │
├─────────────────────────────────────┼──────────────┼─────────┤
│ parquet.compression                 │ snappy       │ codec   │
├─────────────────────────────────────┼──────────────┼─────────┤
│ parquet.bloom.filter.max.bytes      │ 1048576      │ bytes   │
│                                     │ (1 MB)       │         │
└─────────────────────────────────────┴──────────────┴─────────┘
```

### Iceberg Properties

```
┌─────────────────────────────────────┬──────────────┬─────────┐
│ Property                            │ Default      │ Unit    │
├─────────────────────────────────────┼──────────────┼─────────┤
│ write.target-file-size-bytes        │ 536870912    │ bytes   │
│                                     │ (512 MB)     │         │
├─────────────────────────────────────┼──────────────┼─────────┤
│ write.parquet.row-group-size-bytes  │ 134217728    │ bytes   │
│                                     │ (128 MB)     │         │
├─────────────────────────────────────┼──────────────┼─────────┤
│ write.parquet.compression-codec     │ zstd         │ codec   │
├─────────────────────────────────────┼──────────────┼─────────┤
│ write.parquet.bloom-filter-         │ 1048576      │ bytes   │
│   max-bytes                         │ (1 MB)       │         │
├─────────────────────────────────────┼──────────────┼─────────┤
│ write.parquet.bloom-filter-fpp.     │ 0.01         │ decimal │
│   column.{name}                     │ (1%)         │         │
└─────────────────────────────────────┴──────────────┴─────────┘
```

### Spark Configuration

```scala
// Row group and file sizing
spark.conf.set("parquet.block.size", "134217728")  // 128 MB
spark.conf.set("parquet.page.size", "1048576")  // 1 MB

// Dictionary
spark.conf.set("parquet.enable.dictionary", "true")
spark.conf.set("parquet.dictionary.page.size", "1048576")  // 1 MB

// Compression
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
spark.conf.set("parquet.compression.codec.zstd.level", "3")

// Bloom filters (Spark 3.3+)
// Set per-column via write options
```

---

## Performance Optimization

### When to Use Each Filter

```
┌─────────────┬──────────────┬────────────────────────┐
│ Filter      │ Best For     │ Query Types            │
├─────────────┼──────────────┼────────────────────────┤
│ Statistics  │ All columns  │ Range (>, <, BETWEEN)  │
│             │              │ Always beneficial      │
├─────────────┼──────────────┼────────────────────────┤
│ Dictionary  │ Low          │ Equality (=, IN)       │
│             │ cardinality  │ Huge space savings     │
│             │ (< 10K)      │                        │
├─────────────┼──────────────┼────────────────────────┤
│ Bloom       │ High         │ Equality (=, IN)       │
│ Filters     │ cardinality  │ Worth storage cost     │
│             │ (> 100K)     │                        │
└─────────────┴──────────────┴────────────────────────┘
```

### Column Type Recommendations

```
✅ Enable Bloom Filters:
  ├─ user_id (high cardinality, frequent lookups)
  ├─ email (high cardinality, exact matches)
  ├─ session_id (high cardinality, filtering)
  └─ order_id (high cardinality, joins)

✅ Rely on Dictionary:
  ├─ country (low cardinality, ~200 values)
  ├─ status (low cardinality, enum-like)
  ├─ category (low cardinality, repeated)
  └─ type (low cardinality, classification)

✅ Statistics Only:
  ├─ timestamp (range queries common)
  ├─ date (range queries)
  ├─ price (numeric ranges)
  └─ age (numeric ranges)
```

### File Size Trade-offs

```
Row Group Size:

Small (64 MB):
  ✅ Better filtering granularity
  ✅ Less wasted I/O when filtering works
  ❌ More metadata overhead
  ❌ More row groups to check

Default (128 MB):
  ✅ Good balance
  ✅ Recommended for most workloads

Large (256 MB):
  ✅ Better compression ratios
  ✅ Less metadata
  ❌ Coarser filtering
  ❌ More wasted I/O

File Size:

Small (256 MB):
  ✅ Good for frequent updates
  ✅ Better parallelism

Default (512 MB):
  ✅ Good balance
  ✅ Recommended for most workloads

Large (1-2 GB):
  ✅ Less metadata
  ✅ Better compression
  ❌ Poor parallelism
  ❌ Expensive updates
```

---

## Troubleshooting & Monitoring

### Check What Was Written

```scala
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.hadoop.fs.Path

val path = new Path("/path/to/file.parquet")
val reader = ParquetFileReader.open(ParquetIO.file(path))

reader.getRowGroups.forEach { rowGroup =>
  println(s"Row Group: ${rowGroup.getRowCount} rows")

  rowGroup.getColumns.forEach { column =>
    val colPath = column.getPath.mkString(".")
    val stats = column.getStatistics
    val encoding = column.getEncodingStats.asScala
      .map(_.getEncoding.name()).mkString(", ")
    val bloomOffset = column.getBloomFilterOffset

    println(s"  Column: $colPath")
    println(s"    Statistics: min=${stats.getMin}, max=${stats.getMax}")
    println(s"    Encoding: $encoding")
    println(s"    Dictionary: ${encoding.contains("DICTIONARY")}")
    println(s"    Bloom Filter: ${if (bloomOffset > 0) "YES" else "NO"}")
  }
}
```

### Enable Parquet Logging

```scala
// See when dictionary fallback happens
spark.sparkContext.setLogLevel("INFO")

// Look for log messages:
// "Dictionary size X exceeded threshold Y. Falling back to PLAIN."
```

### Monitor File Sizes

```bash
# Check file and row group distribution
parquet-tools meta data.parquet

# View schema
parquet-tools schema data.parquet

# Sample data
parquet-tools head -n 10 data.parquet
```

### Common Issues

```
Issue: Bloom filters not working
Cause: Not enabled in table properties
Fix: Set write.parquet.bloom-filter-enabled.column.{name}=true

Issue: Dictionary fallback causing slow writes
Cause: High cardinality column, frequent replays
Fix: Lower dictionary threshold or disable for that column

Issue: Poor compression ratios
Cause: Wrong codec or disabled dictionary
Fix: Use ZSTD for better compression, enable dictionary

Issue: Out of memory during write
Cause: Too many columns with large dictionaries
Fix: Reduce dictionary threshold or row group size

Issue: Slow queries despite filters
Cause: Row groups too large
Fix: Reduce row group size for better filtering granularity
```

---

## Quick Reference Commands

### Spark Write with Optimizations

```scala
df.write
  .format("iceberg")
  .mode("append")
  .option("write.parquet.compression-codec", "zstd")
  .option("write.parquet.row-group-size-bytes", "134217728")
  .option("write.target-file-size-bytes", "536870912")
  .save("db.table")
```

### Iceberg Table Properties

```sql
ALTER TABLE db.table SET TBLPROPERTIES (
  'write.parquet.bloom-filter-enabled.column.user_id' = 'true',
  'write.parquet.bloom-filter-fpp.column.user_id' = '0.01',
  'write.parquet.compression-codec' = 'zstd',
  'write.target-file-size-bytes' = '536870912'
);
```

### Inspect Parquet File

```bash
# Metadata
parquet-tools meta file.parquet

# Schema
parquet-tools schema file.parquet

# Row group details
parquet-tools rowcount file.parquet

# Column statistics
parquet-tools column-index file.parquet
```

---

## Summary Cheat Sheet

### Storage Size Formula

```
Final Size = Raw Size
           × Dictionary Factor (0.05 - 1.0)
           × Compression Factor (0.2 - 0.5)

Example: 1 GB raw data
  × 0.1 (90% dict reduction for low-cardinality)
  × 0.3 (70% compression with ZSTD)
  = 30 MB final size
```

### Decision Tree

```
Choosing Filter Strategy:

Is cardinality < 10,000?
├─ YES → Use Dictionary (auto-enabled)
│  └─ Space savings: 50-99%
│
└─ NO → Cardinality > 100,000?
   ├─ YES → Enable Bloom Filter
   │  └─ Storage cost: ~20% increase
   │  └─ Query benefit: Skip row groups
   │
   └─ NO (medium cardinality) → Rely on Statistics
      └─ Always enabled, no cost
```

### Best Practices

```
✅ DO:
  ├─ Use default row group size (128 MB)
  ├─ Use default file size (512 MB for Iceberg)
  ├─ Enable Bloom filters for high-cardinality join/filter columns
  ├─ Let dictionary encoding work automatically
  ├─ Use ZSTD compression for good balance
  └─ Keep statistics enabled (always)

❌ DON'T:
  ├─ Disable dictionary encoding globally
  ├─ Create files > 2 GB
  ├─ Enable Bloom filters on low-cardinality columns
  ├─ Use GZIP unless storage is critical
  └─ Set dictionary threshold too high (OOM risk)

⚙️ TUNE:
  ├─ Bloom filter FPP based on query patterns
  ├─ Row group size based on query selectivity
  ├─ File size based on update patterns
  └─ Compression codec based on workload
```

---

## Additional Resources

### Test Files in Iceberg Repo

```
Test examples:
  parquet/src/test/java/org/apache/iceberg/parquet/
    ├─ TestBloomRowGroupFilter.java (1210+ lines)
    │  └─ Comprehensive Bloom filter tests
    ├─ TestDictionaryEncoders.java
    │  └─ Dictionary encoding tests
    └─ TestParquetWriter.java
       └─ End-to-end write tests

Run tests:
  ./gradlew :iceberg-parquet:test --tests TestBloomRowGroupFilter
```

### Documentation

- Parquet Format Spec: https://parquet.apache.org/docs/
- Iceberg Spec: https://iceberg.apache.org/spec/
- Parquet Java: https://github.com/apache/parquet-mr
- Iceberg: https://github.com/apache/iceberg

---

**End of Guide**

*This reference was created from a detailed exploration of Parquet internals, Iceberg integration, and production best practices.*