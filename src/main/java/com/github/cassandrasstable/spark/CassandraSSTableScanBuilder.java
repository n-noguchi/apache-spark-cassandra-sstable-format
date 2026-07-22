package com.github.cassandrasstable.spark;

import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.StructType;

/**
 * ScanBuilder for Cassandra SSTable.
 */
public class CassandraSSTableScanBuilder implements ScanBuilder {

    private final StructType schema;
    private final String directory;
    private final int numPartitions;

    public CassandraSSTableScanBuilder(StructType schema, String directory, int numPartitions) {
        this.schema = schema;
        this.directory = directory;
        this.numPartitions = numPartitions;
    }

    @Override
    public Scan build() {
        return new CassandraSSTableScan(schema, directory, numPartitions);
    }
}
