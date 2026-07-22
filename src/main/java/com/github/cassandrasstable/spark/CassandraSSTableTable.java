package com.github.cassandrasstable.spark;

import java.util.Collections;
import java.util.Map;

import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Spark Table for Cassandra SSTable reading.
 */
public class CassandraSSTableTable implements SupportsRead {

    private final StructType schema;
    private final String directory;
    private final int numPartitions;

    public CassandraSSTableTable(StructType schema, Map<String, String> properties) {
        this.schema = schema;
        this.directory = properties.getOrDefault("path", "");
        if (this.directory.isEmpty()) {
            throw new IllegalArgumentException("path is required in table properties");
        }
        String npStr = properties.getOrDefault(CassandraSSTableDataSource.OPTION_NUM_PARTITIONS, "1");
        this.numPartitions = Math.max(1, Integer.parseInt(npStr));
    }

    @Override
    public String name() {
        return "cassandra-sstable";
    }

    @Override
    public StructType schema() {
        return schema;
    }

    @Override
    public Transform[] partitioning() {
        return new Transform[0];
    }

    @Override
    public Map<String, String> properties() {
        return Collections.singletonMap("path", directory);
    }

    @Override
    public java.util.Set<TableCapability> capabilities() {
        return Collections.singleton(TableCapability.BATCH_READ);
    }

    @Override
    public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
        return new CassandraSSTableScanBuilder(schema, directory, numPartitions);
    }
}
