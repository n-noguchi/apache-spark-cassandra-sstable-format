package com.github.cassandrasstable.spark;

import java.io.Serializable;

import org.apache.spark.sql.connector.read.InputPartition;

/**
 * Serializable partition descriptor holding the SSTable directory and token range.
 * <p>Sent from driver to executor. Each executor reconstructs the SchemaLoader
 * from {@code directory} and creates a MergedRowScanner for the token range.
 */
public class CassandraSSTableInputPartition implements InputPartition, Serializable {

    private static final long serialVersionUID = 1L;

    private final String directory;
    private final boolean fullScan;
    private final long tokenStart;
    private final long tokenEnd;

    public CassandraSSTableInputPartition(String directory, boolean fullScan,
                                          long tokenStart, long tokenEnd) {
        this.directory = directory;
        this.fullScan = fullScan;
        this.tokenStart = tokenStart;
        this.tokenEnd = tokenEnd;
    }

    public String getDirectory() {
        return directory;
    }

    public boolean isFullScan() {
        return fullScan;
    }

    public long getTokenStart() {
        return tokenStart;
    }

    public long getTokenEnd() {
        return tokenEnd;
    }

    @Override
    public String toString() {
        return "CassandraSSTableInputPartition{dir=" + directory
                + ", fullScan=" + fullScan
                + ", token=[" + tokenStart + ".." + tokenEnd + "]}";
    }
}
