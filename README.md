# Spark Cassandra SSTable Data Source

Apache Spark DataSource V2 plugin for reading Cassandra 3.11 SSTables directly.

## Features

- **Format `cassandra-sstable`**: `spark.read.format("cassandra-sstable").load(path)`
- **Merged reads**: Multiple SSTables are merged by partition key. Latest timestamp wins, tombstones are resolved — same result as `SELECT *` from Cassandra.
- **Metadata columns**: `__write_time`, `__ttl`, `__expires_at`, `__partition_token`, `__is_deleted`, `__deleted_at`, `__kind` for multi-node reconciliation.
- **Token-range partitioning**: Optional `numPartitions` splits the token ring for parallel reads.

## Usage

```python
df = spark.read \
    .format("cassandra-sstable") \
    .option("numPartitions", "4") \
    .load("/path/to/keyspace/table-uuid/")

df.printSchema()
df.show()
```

### Options

| Option | Default | Description |
|--------|---------|-------------|
| `path` | (required) | SSTable directory path (e.g. `<keyspace>/<table>-<uuid>/`) |
| `numPartitions` | `1` | Number of Spark partitions (splits token ring) |

### Metadata Columns

Each row includes virtual metadata columns (prefixed with `__`):

| Column | Type | Description |
|--------|------|-------------|
| `__write_time` | long | Row write timestamp (microseconds) |
| `__ttl` | int | Row TTL (seconds). NULL if no TTL. |
| `__expires_at` | long | Expiration timestamp (microseconds). NULL if no TTL. |
| `__partition_token` | long | Murmur3 partition token |
| `__is_deleted` | boolean | True if the row has a deletion |
| `__deleted_at` | long | Deletion timestamp (microseconds) |
| `__kind` | string | `"row"` or `"static_row"` |
| `__sstable_files` | string | Source SSTable file(s). NULL after merge. |

## Build

```bash
docker build -t csstds-build .
# Extract JAR:
docker run --rm -v $(pwd)/target:/output csstds-build \
  sh -c "cp /spark-cassandra-sstable.jar /output/"
```

## Docker Test

```bash
# Start Cassandra
docker compose up -d cassandra

# Wait for ready, then init data + flush
docker compose exec -T cassandra cqlsh -f /docker-entrypoint-initdb.d/01_schema.cql
docker compose exec -T cassandra nodetool disableautocompaction demo
# ... insert data and flush (see run_test.sh)

# Run Spark test
docker compose run --rm spark-test
```

## Architecture

```
spark.read.format("cassandra-sstable").load("/sstable-dir/")
     │
     ├── CassandraSSTableDataSource (TableProvider + DataSourceRegister)
     │       inferSchema() → reads Statistics.db
     │
     ├── CassandraSSTableTable (SupportsRead)
     │
     ├── CassandraSSTableScan (Scan + Batch)
     │       planInputPartitions() → splits token ring into N ranges
     │
     ├── CassandraSSTableReaderFactory (PartitionReaderFactory)
     │       creates MergedRowScanner per Spark partition
     │
     └── MergedRowScanner
             ├── Opens all SSTables in directory
             ├── K-way merge partitions by token
             ├── Rows.merge() for same clustering key
             ├── hasLiveData() filter (tombstone + TTL resolution)
             └── Outputs InternalRow with metadata
```

### Merge Logic

Since `CompactionController` requires `ColumnFamilyStore` (not available offline), the merge is implemented manually:

1. Each SSTable scanner yields partitions in token order
2. Peekable scanners are sorted; partitions with the same token are collected
3. Rows within the same partition are merged via `Rows.merge()` (latest timestamp wins)
4. `Row.hasLiveData(nowInSec)` filters out dead rows (shadowed by tombstones or TTL-expired)
5. Partition-level deletion is checked against row liveness

**Key implementation detail**: Scanners are advanced AFTER all rows from the current partition are consumed, because Cassandra's `ISSTableScanner` may reuse the `UnfilteredRowIterator` object internally.

## Compatibility

- Cassandra 3.11.x (SSTable format `mc`/`big`)
- Spark 3.5.x with Scala 2.12
- Java 8 (build), Java 11/17 (runtime)

## Limitations

- Read-only
- Collection types (set/list/map) are returned as string representations
- Range tombstones are not yet handled (skipped in MVP)
- `__sstable_files` is NULL after merge (source tracking not available)
- SSTableReader reference leak warnings (cosmetic, does not affect correctness)

## Multi-Node Extension (Future)

For multi-node reads, use multiple `load()` paths and union:

```python
df1 = spark.read.format("cassandra-sstable").load("/node1/data/demo/users-xxx/")
df2 = spark.read.format("cassandra-sstable").load("/node2/data/demo/users-yyy/")
df = df1.unionByName(df2)
# Deduplicate by (partition_key, clustering) keeping max(__write_time)
```

## License

Apache License 2.0
