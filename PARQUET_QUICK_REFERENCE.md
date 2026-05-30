# Parquet & Iceberg: Quick Reference

**Condensed version of PARQUET_REFERENCE_GUIDE.md for fast preview**

---

## 🎯 Three Filtering Mechanisms

| Filter | Location | Size | Best For | Query Types |
|--------|----------|------|----------|-------------|
| **Statistics** | Footer | Tiny (~500B) | All columns | Range (>, <, BETWEEN) |
| **Dictionary** | Column Chunk | KB to MB | Low-cardinality | Equality (=, IN) |
| **Bloom Filter** | Separate section | ~1MB | High-cardinality | Equality (=, IN) |

### Statistics (Always Enabled)
```
min, max, null_count, distinct_count per column chunk
→ Skip row groups where value is outside [min, max]
```

### Dictionary Encoding (Auto-Enabled)
```
Unique values → dictionary, data → indices
Fallback to PLAIN if dict > 1MB threshold
→ 90%+ space savings for low-cardinality columns
```

### Bloom Filters (Disabled by Default)
```
Probabilistic: Can say "NOT PRESENT" definitively
→ Skip row groups for non-existent high-cardinality values
```

---

## ✅ What Bloom Filters CAN Do

```java
// ✅ HELPS - Returns true/false
equal("user_id", 12345)
in("email", Set.of("a@x.com", "b@x.com"))

// ❌ CANNOT HELP - Always returns true
notNull("email")
isNull("phone")
greaterThan("age", 18)
lessThan("price", 100)
```

---

## ⚙️ Configuration

### Enable Bloom Filters
```sql
CREATE TABLE users (...) TBLPROPERTIES (
  'write.parquet.bloom-filter-enabled.column.user_id' = 'true',
  'write.parquet.bloom-filter-fpp.column.user_id' = '0.01',
  'write.parquet.bloom-filter-ndv.column.user_id' = '1000000',
  'write.parquet.bloom-filter-max-bytes' = '1048576'
);
```

### File Sizing
```sql
'write.target-file-size-bytes' = '536870912',  -- 512 MB
'write.parquet.row-group-size-bytes' = '134217728'  -- 128 MB
```

### Compression
```sql
'write.parquet.compression-codec' = 'zstd',
'write.parquet.compression-level' = '3'
```

---

## 🎨 Parquet File Structure

```
┌────────────────────────────────┐
│ PAR1 (magic)                   │
├────────────────────────────────┤
│ ROW GROUP 0                    │
│   Column Chunk 0               │
│     ├─ Dictionary Page         │
│     ├─ Data Page 1             │
│     └─ Data Page N             │
│   Column Chunk 1               │
│   ...                          │
├────────────────────────────────┤
│ ROW GROUP 1                    │
├────────────────────────────────┤
│ BLOOM FILTER DATA              │
├────────────────────────────────┤
│ FILE METADATA (Footer)         │
│   - Schema                     │
│   - Row Group Metadata         │
│   - Statistics (min/max/null)  │
│   - Bloom filter offsets       │
├────────────────────────────────┤
│ PAR1 (magic)                   │
└────────────────────────────────┘
```

---

## 🚀 Performance Example

**Without Bloom Filter:**
```
Table: 1B rows (1000 row groups × 1M rows each)
Query: WHERE user_id = "user_12345"

→ Read 1000 row groups × 100 MB = 100 GB
→ Time: ~30 minutes
```

**With Bloom Filter (FPP=0.01):**
```
→ Check 1000 Bloom filters = 1 GB
→ Skip 990 row groups (not present)
→ Read 10 row groups (true + false positives) = 1 GB
→ Time: ~2 minutes

Savings: 98% I/O reduction, 15x faster! 🎉
```

---

## 📊 Decision Tree

```
Is cardinality < 10,000?
├─ YES → Use Dictionary (auto)
│  └─ Space savings: 50-99%
│
└─ NO → Cardinality > 100,000?
   ├─ YES → Enable Bloom Filter
   │  └─ Storage cost: ~20% increase
   │  └─ Query benefit: Skip row groups
   │
   └─ NO → Rely on Statistics
      └─ Always enabled, no cost
```

---

## ✅ Best Practices

### Enable Bloom Filters For:
- High-cardinality columns (user_id, email, UUID)
- Frequent equality filters
- Join columns

### Rely on Dictionary For:
- Low-cardinality columns (country, status, type)
- Repeated values
- String columns

### Use Statistics For:
- Range queries (timestamp, date, price, age)
- All numeric columns
- Always enabled by default

---

## 🔧 Troubleshooting

### Check What Was Written
```bash
# Metadata
parquet-tools meta file.parquet | grep -A 5 "Bloom filter"

# Check encoding
parquet-tools meta file.parquet | grep "Encoding"

# File size
ls -lh file.parquet
```

### Common Issues

**Bloom filters not working**
```
Cause: Not enabled in table properties
Fix: Set write.parquet.bloom-filter-enabled.column.{name}=true
```

**Dictionary fallback causing slow writes**
```
Cause: High cardinality column
Fix: Lower threshold or disable for that column
```

**Poor compression ratios**
```
Cause: Wrong codec or disabled dictionary
Fix: Use ZSTD, enable dictionary
```

---

## 📖 Full Documentation

For detailed explanations, examples, and test cases, see:
- **Full Guide:** [PARQUET_REFERENCE_GUIDE.md](PARQUET_REFERENCE_GUIDE.md) (1609 lines)
- **Index:** [PARQUET_REFERENCE_INDEX.md](PARQUET_REFERENCE_INDEX.md) (split into 4 parts)

---

**Quick reference created from PARQUET_REFERENCE_GUIDE.md**  
**Date:** February 2026