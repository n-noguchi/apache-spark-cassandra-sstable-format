package com.github.cassandrasstable.spark.sstable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import org.apache.cassandra.config.CFMetaData;
import org.apache.cassandra.config.ColumnDefinition;
import org.apache.cassandra.db.marshal.AbstractType;

/**
 * Spark 用のカラム構成を定義する。
 * <p>出力順序:
 * <ol>
 *   <li>partition key カラム
 *   <li>clustering key カラム
 *   <li>regular カラム（アルファベット順）
 *   <li>static カラム（アルファベット順）
 *   <li>仮想メタデータカラム（__ で始まる）
 * </ol>
 * <p>マージ済みデータ（Cassandra SELECT 相当）にメタデータを付与する。
 */
public final class SSTableSchema {

    public enum ColumnCategory {
        PARTITION_KEY, CLUSTERING_KEY, REGULAR, STATIC, META
    }

    public static final class ColumnDef {
        public final int index;
        public final String name;
        public final ColumnCategory category;
        public final AbstractType<?> cassandraType;
        public final DataType sparkType;
        public final MetaColumn metaColumn;

        ColumnDef(int index, String name, ColumnCategory category,
                  AbstractType<?> cassandraType, DataType sparkType, MetaColumn metaColumn) {
            this.index = index;
            this.name = name;
            this.category = category;
            this.cassandraType = cassandraType;
            this.sparkType = sparkType;
            this.metaColumn = metaColumn;
        }
    }

    /** 仮想メタデータカラム定義。 */
    public enum MetaColumn {
        WRITE_TIME("__write_time", DataTypes.LongType),
        TTL("__ttl", DataTypes.IntegerType),
        EXPIRES_AT("__expires_at", DataTypes.LongType),
        PARTITION_TOKEN("__partition_token", DataTypes.LongType),
        IS_DELETED("__is_deleted", DataTypes.BooleanType),
        DELETED_AT("__deleted_at", DataTypes.LongType),
        KIND("__kind", DataTypes.StringType),
        SSTABLE_FILES("__sstable_files", DataTypes.StringType);

        public final String name;
        public final DataType sparkType;

        MetaColumn(String name, DataType sparkType) {
            this.name = name;
            this.sparkType = sparkType;
        }

        public int ordinalIndex() {
            return ordinal();
        }
    }

    public static final String KIND_ROW = "row";
    public static final String KIND_STATIC_ROW = "static_row";

    private final List<ColumnDef> columns;
    private final StructType sparkSchema;

    public SSTableSchema(CFMetaData cfm) {
        List<ColumnDef> list = new ArrayList<>();
        int idx = 0;

        // partition key
        for (ColumnDefinition cd : cfm.partitionKeyColumns()) {
            list.add(new ColumnDef(idx++, cd.name.toString(), ColumnCategory.PARTITION_KEY,
                    cd.type, SparkTypeMapper.toSparkType(cd.type), null));
        }
        // clustering key
        for (ColumnDefinition cd : cfm.clusteringColumns()) {
            list.add(new ColumnDef(idx++, cd.name.toString(), ColumnCategory.CLUSTERING_KEY,
                    cd.type, SparkTypeMapper.toSparkType(cd.type), null));
        }
        // regular (alphabetical)
        List<ColumnDefinition> regs = new ArrayList<>();
        for (ColumnDefinition cd : cfm.allColumns()) {
            if (cd.kind == ColumnDefinition.Kind.REGULAR) regs.add(cd);
        }
        Collections.sort(regs, (a, b) -> a.name.toString().compareTo(b.name.toString()));
        for (ColumnDefinition cd : regs) {
            list.add(new ColumnDef(idx++, cd.name.toString(), ColumnCategory.REGULAR,
                    cd.type, SparkTypeMapper.toSparkType(cd.type), null));
        }
        // static (alphabetical)
        List<ColumnDefinition> sts = new ArrayList<>();
        for (ColumnDefinition cd : cfm.allColumns()) {
            if (cd.kind == ColumnDefinition.Kind.STATIC) sts.add(cd);
        }
        Collections.sort(sts, (a, b) -> a.name.toString().compareTo(b.name.toString()));
        for (ColumnDefinition cd : sts) {
            list.add(new ColumnDef(idx++, cd.name.toString(), ColumnCategory.STATIC,
                    cd.type, SparkTypeMapper.toSparkType(cd.type), null));
        }
        // meta columns
        for (MetaColumn mc : MetaColumn.values()) {
            list.add(new ColumnDef(idx++, mc.name, ColumnCategory.META, null, mc.sparkType, mc));
        }
        this.columns = Collections.unmodifiableList(list);
        this.sparkSchema = buildStructType();
    }

    private StructType buildStructType() {
        StructField[] fields = new StructField[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            ColumnDef c = columns.get(i);
            fields[i] = new StructField(c.name, c.sparkType, true, Metadata.empty());
        }
        return new StructType(fields);
    }

    public List<ColumnDef> columns() {
        return columns;
    }

    public int columnCount() {
        return columns.size();
    }

    public StructType sparkSchema() {
        return sparkSchema;
    }

    public int metaIndex(MetaColumn mc) {
        for (ColumnDef c : columns) {
            if (c.category == ColumnCategory.META && c.metaColumn == mc) return c.index;
        }
        throw new IllegalStateException("meta column not found: " + mc);
    }

    public ColumnDef findColumn(String name, ColumnCategory cat) {
        for (ColumnDef c : columns) {
            if (c.category == cat && c.name.equals(name)) return c;
        }
        return null;
    }
}
