# Apache Iceberg Parquet & Bloom Filter Exploration - Documentation Summary

**Exploration Date:** February-March 2026
**Focus Areas:** Parquet file format, Bloom filters, Dictionary encoding, Compression, Iceberg integration

---

## 📚 Documentation Files Created

### 1. PARQUET_REFERENCE_GUIDE.md (54 KB)
**Location:** `/PARQUET_REFERENCE_GUIDE.md`

**Complete reference guide covering:**

#### Core Topics:
- ✅ Parquet file structure and physical layout
- ✅ Three filtering mechanisms (Statistics, Dictionary, Bloom filters)
- ✅ **NEW: Bloom Filter Examples & Use Cases** (Added during final session)
- ✅ Dictionary encoding deep dive
- ✅ Compression algorithms and interactions
- ✅ Dictionary threshold and fallback mechanisms
- ✅ Row groups and column chunks
- ✅ Data storage and reconstruction
- ✅ Iceberg integration

#### Key Sections:
1. **Parquet File Structure** - Visual diagrams of file layout
2. **Three Filtering Mechanisms** - How Statistics, Dictionary, and Bloom filters work
3. **Bloom Filter Examples & Use Cases** ⭐ NEW
   - Iceberg Expression syntax explained
   - Sample data with 6 detailed examples
   - What Bloom filters CAN and CANNOT do
   - Real-world performance example (98% I/O reduction)
   - Complete step-by-step code flow
   - Memory and performance characteristics
   - Best practices and configuration
4. **Dictionary Encoding** - How it works, when it helps
5. **Compression** - Algorithms, compression + dictionary multiplicative effect
6. **Dictionary Threshold** - Auto-fallback mechanism with state machine
7. **Row Groups** - How data is partitioned
8. **Data Reconstruction** - How columnar data becomes rows
9. **Configuration Reference** - All properties and defaults
10. **Performance Optimization** - Guidelines and trade-offs
11. **Troubleshooting** - Common issues and solutions

**Best For:**
- Understanding Parquet internals
- Bloom filter implementation details
- Performance tuning and optimization
- Quick reference for configurations

---

### 2. CLAUDE.md (3.9 KB)
**Location:** `/CLAUDE.md`

**Project-specific guidance for Claude Code containing:**

#### Build System:
- Common Gradle commands
- Test execution patterns
- Code style (Spotless, Checkstyle)

#### Testing:
- Docker requirements
- Test parallelism configuration
- Integration test commands

#### Module Architecture:
- Core library modules (api, core, parquet, orc, arrow, data)
- Engine integration modules (spark, flink, mr)
- Storage backend modules (aws, azure, gcp)
- Bundle modules (shaded runtime jars)

#### Version Configuration:
- Default versions (Spark 3.4, Flink 2.1, Scala 2.12)
- Building with different versions

**Best For:**
- Getting started with development
- Understanding project structure
- Running builds and tests
- Quick command reference

---

### 3. FILTER_PUSHDOWN_REFERENCE.md (13 KB)
**Location:** `/FILTER_PUSHDOWN_REFERENCE.md`

**Note:** Created in a previous session (not this exploration)

**Covers:**
- Spark DataSource V2 filter pushdown
- Which filters get pushed to Iceberg vs Spark
- Partition pruning vs data file scanning
- Filter conversion logic

**Best For:**
- Understanding Spark-Iceberg filter integration
- Query optimization
- Debugging filter pushdown issues

---

## 🔍 Key Files Explored

### Parquet Module
```
parquet/src/main/java/org/apache/iceberg/parquet/
├── Parquet.java                      ← Main API entry point (1600+ lines)
├── ReadConf.java                     ← Reader configuration and filter chaining
├── ParquetBloomRowGroupFilter.java   ← Bloom filter implementation (352 lines)
├── ParquetMetricsRowGroupFilter.java ← Statistics-based filtering
└── ParquetDictionaryRowGroupFilter.java ← Dictionary-based filtering

parquet/src/test/java/org/apache/iceberg/parquet/
└── TestBloomRowGroupFilter.java      ← Comprehensive test suite (1210+ lines)
```

### Core Module
```
core/src/main/java/org/apache/iceberg/
├── TableProperties.java              ← Configuration constants
└── puffin/
    ├── Puffin.java                   ← Puffin file format API
    ├── PuffinFormat.java             ← File format specification
    └── PuffinReader.java             ← Reader implementation
```

### API Module
```
api/src/main/java/org/apache/iceberg/expressions/
└── Expressions.java                  ← Filter expression builders
```

---

## 🎯 Key Concepts Explained

### 1. Parquet File Format
**Visual Structure:**
```
┌─────────────────────────────────┐
│  Magic: "PAR1"                  │
├─────────────────────────────────┤
│  ROW GROUP 0                    │
│    Column Chunks (data)         │
├─────────────────────────────────┤
│  ROW GROUP 1                    │
├─────────────────────────────────┤
│  BLOOM FILTER SECTION           │
│    Per-column Bloom filters     │
├─────────────────────────────────┤
│  FOOTER METADATA                │
│    - Schema                     │
│    - Statistics                 │
│    - Column offsets             │
│    - Bloom filter offsets       │
├─────────────────────────────────┤
│  Footer length + Magic          │
└─────────────────────────────────┘
```

### 2. Three Filtering Mechanisms

| Filter Type | Location | Size | When Used | Best For |
|-------------|----------|------|-----------|----------|
| **Statistics** | Footer metadata | ~100-500 bytes | Always | Range queries (>, <, BETWEEN) |
| **Dictionary** | Column chunk data | KB to MB | Auto-enabled | Low-cardinality (status, country) |
| **Bloom Filter** | Bloom filter section | Configurable (default 1 MB) | Opt-in | High-cardinality (user_id, email) |

### 3. Bloom Filter Capabilities

#### ✅ Can Help:
- `equal("user_id", 123)` - Exact match
- `in("status", Set.of("active", "pending"))` - Set membership

#### ❌ Cannot Help:
- `notNull("email")` - NULL checks
- `isNull("phone")` - NULL checks
- `greaterThan("age", 18)` - Range queries
- `notEqual("status", "deleted")` - Negation
- `startsWith("name", "John")` - Pattern matching

### 4. Where Bloom Filters Are Stored

#### Parquet-Native Bloom Filters (TestBloomRowGroupFilter uses this):
- Stored **inside Parquet file**
- Written during data write
- Read via `ParquetFileReader.getBloomFilterDataReader()`
- Single file management

#### Puffin Statistics Files:
- Stored in **separate .puffin files**
- Can be computed after data write
- Currently used for NDV sketches and deletion vectors
- **NOT currently used for Bloom filters**

---

## 🚀 Performance Impact Examples

### Bloom Filter Row Group Pruning

**Without Bloom Filter:**
```
Query: WHERE user_id = 12345
Table: 1 billion rows, 1000 row groups
- Read all 1000 row groups = 100 GB
- Time: ~30 minutes
```

**With Bloom Filter (FPP=0.01):**
```
Query: WHERE user_id = 12345
- Check 1000 Bloom filters = 1 GB
- Skip 990 row groups (user not present)
- Read 10 row groups (1 true + ~10 false positives) = 1 GB
- Time: ~2 minutes
- Savings: 98% I/O reduction, 15x faster! 🚀
```

### Dictionary Encoding Compression

**Example: Country Column**
```
Raw data: [US, UK, US, CA, US, UK, US, CA, UK, US]
- Original: 30 bytes (10 strings)

With Dictionary:
- Dictionary: 9 bytes ("US", "UK", "CA")
- Indices: 10 bytes ([0,1,0,2,0,1,0,2,1,0])
- Total: 19 bytes (37% savings)

With Dictionary + Compression (ZSTD):
- Compressed indices: 2-3 bytes
- Total: ~12 bytes (60% savings)
```

---

## 📊 Configuration Quick Reference

### Enable Bloom Filters

```properties
# Table-level defaults
write.parquet.bloom-filter-max-bytes=1048576  # Default: 1 MB

# Per-column configuration
write.parquet.bloom-filter-enabled.column.user_id=true
write.parquet.bloom-filter-fpp.column.user_id=0.01        # 1% false positive
write.parquet.bloom-filter-ndv.column.user_id=1000000     # Hint: 1M distinct values
```

### Dictionary Encoding

```properties
# Auto-enabled, controlled by threshold
write.parquet.dict-size-bytes=1048576  # Default: 1 MB threshold
# Falls back to PLAIN encoding if dictionary exceeds threshold
```

### Compression

```properties
write.parquet.compression=zstd           # Default: zstd
# Options: none, snappy, gzip, lzo, brotli, lz4, zstd
write.parquet.compression-level=3        # Codec-specific level
```

### Row Groups

```properties
write.parquet.row-group-size-bytes=134217728  # Default: 128 MB
write.parquet.page-size-bytes=1048576         # Default: 1 MB
```

---

## 🧪 Running Tests

### Run Bloom Filter Tests
```bash
# All Bloom filter tests
./gradlew :iceberg-parquet:test --tests TestBloomRowGroupFilter

# Specific test
./gradlew :iceberg-parquet:test --tests TestBloomRowGroupFilter.testIntegerEq

# With debug logging
./gradlew :iceberg-parquet:test --tests TestBloomRowGroupFilter --debug
```

### Run Spark Integration Tests
```bash
# Spark 3.4 Bloom filter tests
./gradlew :iceberg-spark-3.4_2.12:test --tests TestSparkReaderWithBloomFilter

# All Spark 3.4 tests
./gradlew :iceberg-spark-3.4_2.12:test
```

### Build All Modules
```bash
# Full build with tests
./gradlew build

# Build without tests (faster)
./gradlew build -x test -x integrationTest
```

---

## 💡 Key Learnings

### 1. Expression Syntax Clarification
The confusing syntax `notNull("required")` means:
- **SQL equivalent:** `WHERE required IS NOT NULL`
- **Reading:** "Apply notNull check to column named 'required'"
- **Pattern:** `operation(columnName, optionalValue)`

### 2. Bloom Filter Limitations
Bloom filters are **hash-based** and only answer: *"Does this exact value exist?"*

They **cannot** answer:
- "Are there any non-null values?" (IS NOT NULL)
- "Are there values > 10?" (range queries)
- "Are there values NOT equal to X?" (negation)

Use **Statistics** for range queries instead!

### 3. Filter Chaining in ReadConf
All three filters work together with **AND logic**:

```java
// From ReadConf.java:106-112
boolean shouldRead =
    statsFilter.shouldRead(typeWithIds, rowGroup)
    && dictFilter.shouldRead(typeWithIds, rowGroup, dictionaryReader)
    && bloomFilter.shouldRead(typeWithIds, rowGroup, bloomFilterReader);
```

All must return `true` for row group to be read.

### 4. Dictionary Threshold Auto-Fallback
Dictionary encoding automatically falls back to PLAIN encoding when:
- Dictionary size exceeds threshold (default 1 MB)
- High cardinality detected
- Memory pressure

**State Machine:**
```
DICTIONARY_BUILDING → DICTIONARY_ENCODING
                    ↓ (threshold exceeded)
                    → PLAIN_ENCODING (fallback)
```

### 5. Parquet vs Puffin Bloom Filters
- **Parquet-native:** Stored in Parquet file, used by TestBloomRowGroupFilter
- **Puffin:** Separate statistics files, **not currently used for Bloom filters**
- Puffin currently used for: NDV sketches, deletion vectors

---

## 🔗 Related Documentation

### External Resources
- [Apache Parquet Documentation](https://parquet.apache.org/docs/)
- [Parquet Format Specification](https://github.com/apache/parquet-format)
- [Bloom Filter Specification](https://github.com/apache/parquet-format/blob/master/BloomFilter.md)
- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
- [Puffin Format Specification](format/puffin-spec.md)

### Iceberg-Specific
- `format/puffin-spec.md` - Puffin file format specification
- `format/spec.md` - Iceberg table format specification
- `docs/docs/spark-configuration.md` - Spark configuration properties

---

## 📝 Quick Start Checklist

### To Use Bloom Filters:

1. **Enable Bloom filters during write:**
   ```java
   Parquet.write(outputFile)
       .schema(schema)
       .set("write.parquet.bloom-filter-enabled.column.user_id", "true")
       .set("write.parquet.bloom-filter-fpp.column.user_id", "0.01")
       .build();
   ```

2. **Query will automatically use Bloom filters:**
   ```java
   Expression filter = equal("user_id", 12345);
   // Bloom filter automatically checked during read
   ```

3. **Verify Bloom filters are written:**
   ```bash
   parquet-tools meta data_file.parquet | grep -A 5 "Bloom filter"
   ```

4. **Monitor performance:**
   - Track row groups skipped
   - Measure I/O reduction
   - Adjust FPP if needed

---

## 🎓 Next Steps

### For Further Exploration:

1. **Read Test Cases:**
   - `TestBloomRowGroupFilter.java` - Comprehensive test suite
   - `TestSparkReaderWithBloomFilter.java` - Spark integration

2. **Understand Implementation:**
   - `ParquetBloomRowGroupFilter.java` - Core filtering logic
   - `Parquet.java` - Configuration and setup
   - `ReadConf.java` - Filter chaining

3. **Experiment:**
   - Create test data with various cardinalities
   - Measure performance with/without Bloom filters
   - Test different FPP settings
   - Compare file sizes

4. **Production Considerations:**
   - Identify high-cardinality columns
   - Calculate storage vs performance trade-offs
   - Set appropriate FPP based on workload
   - Monitor false positive rates

---

## 📧 Document Maintenance

These documents were created during interactive exploration with Claude Code. To update:

1. **PARQUET_REFERENCE_GUIDE.md** - Add new sections as features evolve
2. **CLAUDE.md** - Update as project structure changes
3. **EXPLORATION_SUMMARY.md** (this file) - Add new explorations

For questions or corrections, refer to the source code and official documentation.

---

**Generated:** March 2026
**Iceberg Version:** 1.7.x (estimated based on codebase)
**Last Updated:** March 8, 2026