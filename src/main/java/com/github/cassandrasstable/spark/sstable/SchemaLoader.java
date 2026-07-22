package com.github.cassandrasstable.spark.sstable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;

import org.apache.cassandra.config.CFMetaData;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.utils.FBUtilities;

/**
 * SSTable ディレクトリを解析し、CFMetaData と SSTable Descriptor 一覧を保持する。
 * <p>CFMetaData 復元ロジックは Cassandra 標準ツールと同じ。サーバー接続不要（オフライン）。
 */
public final class SchemaLoader {

    private final File directory;
    private final CFMetaData cfMetaData;
    private final List<Descriptor> descriptors;

    public SchemaLoader(File directory) throws IOException {
        if (!directory.isDirectory()) {
            throw new IllegalArgumentException("not a directory: " + directory);
        }
        this.directory = directory;
        this.descriptors = findDataDescriptors(directory);
        if (this.descriptors.isEmpty()) {
            throw new IllegalArgumentException("no *-Data.db in " + directory);
        }
        this.cfMetaData = metadataFromSSTable(descriptors.get(0), keyspaceName(directory), tableName(directory));
    }

    public File directory() {
        return directory;
    }

    public CFMetaData cfMetaData() {
        return cfMetaData;
    }

    public List<Descriptor> descriptors() {
        return Collections.unmodifiableList(descriptors);
    }

    private static List<Descriptor> findDataDescriptors(File dir) {
        File[] files = dir.listFiles((d, name) -> name.endsWith("-Data.db"));
        if (files == null) {
            return Collections.emptyList();
        }
        List<Descriptor> list = new ArrayList<>();
        for (File db : files) {
            list.add(Descriptor.fromFilename(db.getAbsolutePath()));
        }
        list.sort(Comparator
                .comparingInt((Descriptor d) -> d.generation)
                .thenComparing(d -> d.version.toString()));
        return list;
    }

    private static String keyspaceName(File dir) {
        File parent = dir.getParentFile();
        return parent != null ? parent.getName() : dir.getName();
    }

    private static String tableName(File dir) {
        String n = dir.getName();
        int idx = n.indexOf('-');
        return idx > 0 ? n.substring(0, idx) : n;
    }

    public static String sstableFileName(Descriptor d) {
        return d.version + "-" + d.generation + "-big-Data.db";
    }

    private static CFMetaData metadataFromSSTable(Descriptor desc, String ksName, String cfName) throws IOException {
        EnumSet<MetadataType> types = EnumSet.of(MetadataType.STATS, MetadataType.HEADER);
        Map<MetadataType, MetadataComponent> md = desc.getMetadataSerializer().deserialize(desc, types);
        SerializationHeader.Component header = (SerializationHeader.Component) md.get(MetadataType.HEADER);
        IPartitioner partitioner = FBUtilities.newPartitioner(desc);
        CFMetaData.Builder b = CFMetaData.Builder.create(ksName, cfName).withPartitioner(partitioner);
        header.getStaticColumns().forEach((k, v) -> {
            ColumnIdentifier id = ColumnIdentifier.getInterned(UTF8Type.instance.getString(k), true);
            b.addStaticColumn(id, v);
        });
        header.getRegularColumns().forEach((k, v) -> {
            ColumnIdentifier id = ColumnIdentifier.getInterned(UTF8Type.instance.getString(k), true);
            b.addRegularColumn(id, v);
        });
        b.addPartitionKey("partition_key", header.getKeyType());
        for (int i = 0; i < header.getClusteringTypes().size(); i++) {
            b.addClusteringColumn("clustering" + (i > 0 ? i : ""), header.getClusteringTypes().get(i));
        }
        return b.build();
    }
}
