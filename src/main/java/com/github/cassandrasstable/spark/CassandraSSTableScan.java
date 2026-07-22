package com.github.cassandrasstable.spark;

import java.math.BigInteger;

import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.StructType;

/**
 * Scan + Batch implementation for Cassandra SSTable.
 * <p>Splits the Murmur3 token ring into {@code numPartitions} ranges.
 * Each Spark task opens all SSTables, scans only its assigned token range,
 * and merges the results via {@code CompactionIterator}.
 */
public class CassandraSSTableScan implements Scan, Batch {

    private final StructType schema;
    private final String directory;
    private final int numPartitions;

    public CassandraSSTableScan(StructType schema, String directory, int numPartitions) {
        this.schema = schema;
        this.directory = directory;
        this.numPartitions = Math.max(1, numPartitions);
    }

    @Override
    public StructType readSchema() {
        return schema;
    }

    @Override
    public Batch toBatch() {
        return this;
    }

    @Override
    public InputPartition[] planInputPartitions() {
        CassandraSSTableInputPartition[] partitions = new CassandraSSTableInputPartition[numPartitions];
        if (numPartitions == 1) {
            partitions[0] = new CassandraSSTableInputPartition(directory, true, 0L, 0L);
            return partitions;
        }

        BigInteger min = BigInteger.valueOf(Long.MIN_VALUE);
        BigInteger max = BigInteger.valueOf(Long.MAX_VALUE);
        BigInteger range = max.subtract(min);
        BigInteger step = range.divide(BigInteger.valueOf(numPartitions));

        for (int i = 0; i < numPartitions; i++) {
            long start = min.add(step.multiply(BigInteger.valueOf(i))).longValue();
            long end = (i == numPartitions - 1)
                    ? Long.MAX_VALUE
                    : min.add(step.multiply(BigInteger.valueOf(i + 1))).longValue() - 1;
            partitions[i] = new CassandraSSTableInputPartition(directory, false, start, end);
        }
        return partitions;
    }

    @Override
    public PartitionReaderFactory createReaderFactory() {
        return new CassandraSSTableReaderFactory();
    }
}
