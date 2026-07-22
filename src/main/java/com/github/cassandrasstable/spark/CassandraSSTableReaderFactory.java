package com.github.cassandrasstable.spark;

import java.io.File;
import java.io.IOException;

import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;

import com.github.cassandrasstable.spark.sstable.CassandraInitializer;
import com.github.cassandrasstable.spark.sstable.MergedRowScanner;
import com.github.cassandrasstable.spark.sstable.SchemaLoader;
import com.github.cassandrasstable.spark.sstable.SSTableSchema;

/**
 * Factory that creates a PartitionReader for each Spark partition.
 * <p>On the executor side, this reconstructs the SchemaLoader from the
 * SSTable directory, then creates a MergedRowScanner for the token range.
 */
public class CassandraSSTableReaderFactory implements PartitionReaderFactory {

    private static final long serialVersionUID = 1L;

    @Override
    public PartitionReader<org.apache.spark.sql.catalyst.InternalRow> createReader(InputPartition partition) {
        CassandraSSTableInputPartition p = (CassandraSSTableInputPartition) partition;

        CassandraInitializer.ensureInitialized();

        SchemaLoader loader;
        SSTableSchema schema;
        MergedRowScanner scanner;
        try {
            loader = new SchemaLoader(new File(p.getDirectory()));
            schema = new SSTableSchema(loader.cfMetaData());
            scanner = new MergedRowScanner(
                    loader.cfMetaData(),
                    loader.descriptors(),
                    schema,
                    p.isFullScan(),
                    p.getTokenStart(),
                    p.getTokenEnd());
        } catch (IOException e) {
            throw new RuntimeException("failed to open SSTable scanner for " + p, e);
        }

        return new CassandraSSTablePartitionReader(scanner);
    }
}
