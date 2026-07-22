package com.github.cassandrasstable.spark;

import java.io.File;
import java.io.IOException;
import java.util.Map;

import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableProvider;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.sources.DataSourceRegister;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

import com.github.cassandrasstable.spark.sstable.CassandraInitializer;
import com.github.cassandrasstable.spark.sstable.SchemaLoader;
import com.github.cassandrasstable.spark.sstable.SSTableSchema;

/**
 * Spark DataSource V2 entry point.
 * <p>Usage:
 * <pre>
 *   spark.read.format("cassandra-sstable")
 *        .option("numPartitions", "4")
 *        .load("/path/to/keyspace-table-uuid/")
 * </pre>
 * <p>Options:
 * <ul>
 *   <li>{@code path} (required) — SSTable directory path (e.g. the {@code <ks>/<table>-<uuid>/} dir)
 *   <li>{@code numPartitions} (default 1) — number of Spark partitions (splits token ring)
 * </ul>
 */
public class CassandraSSTableDataSource implements TableProvider, DataSourceRegister {

    public static final String OPTION_NUM_PARTITIONS = "numPartitions";

    @Override
    public String shortName() {
        return "cassandra-sstable";
    }

    @Override
    public StructType inferSchema(CaseInsensitiveStringMap options) {
        String path = getRequiredPath(options);
        CassandraInitializer.ensureInitialized();
        try {
            SchemaLoader loader = new SchemaLoader(new File(path));
            SSTableSchema schema = new SSTableSchema(loader.cfMetaData());
            return schema.sparkSchema();
        } catch (IOException e) {
            throw new IllegalArgumentException("failed to infer schema from " + path, e);
        }
    }

    @Override
    public Transform[] inferPartitioning(CaseInsensitiveStringMap options) {
        return new Transform[0];
    }

    @Override
    public Table getTable(StructType schema, Transform[] partitioning, Map<String, String> properties) {
        return new CassandraSSTableTable(schema, properties);
    }

    static String getRequiredPath(CaseInsensitiveStringMap options) {
        String path = options.get("path");
        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException(
                    "path is required. Usage: spark.read.format(\"cassandra-sstable\").load(\"/path/to/sstable-dir\")");
        }
        return path;
    }
}
