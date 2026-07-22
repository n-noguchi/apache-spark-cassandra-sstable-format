package com.github.cassandrasstable.spark;

import java.io.IOException;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.read.PartitionReader;

import com.github.cassandrasstable.spark.sstable.MergedRowScanner;

/**
 * PartitionReader that wraps {@link MergedRowScanner} and produces Spark {@link InternalRow}s.
 * <p>Each {@code next()} call pulls one merged row from the scanner.
 * The Object[] from the scanner is already in Spark internal format (UTF8String, Long, etc.).
 */
public class CassandraSSTablePartitionReader implements PartitionReader<InternalRow> {

    private final MergedRowScanner scanner;
    private InternalRow currentRow;

    public CassandraSSTablePartitionReader(MergedRowScanner scanner) {
        this.scanner = scanner;
    }

    @Override
    public boolean next() throws IOException {
        if (!scanner.hasNext()) {
            return false;
        }
        Object[] values = scanner.next();
        currentRow = new GenericInternalRow(values);
        return true;
    }

    @Override
    public InternalRow get() {
        return currentRow;
    }

    @Override
    public void close() {
        scanner.close();
    }
}
