package com.github.cassandrasstable.spark.sstable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.unsafe.types.UTF8String;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.DateType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;

/**
 * Cassandra 型 ↔ Spark 型 のマッピングと値変換。
 * <p>Cassandra {@code AbstractType.compose()} で得られた Java オブジェクトを
 * Spark InternalRow 用の内部表現に変換する。
 * <p>Collection 型 (set/list/map) は現状文字列表現で返す（Phase 2 で ArrayType/MapType 対応予定）。
 */
public final class SparkTypeMapper {

    private SparkTypeMapper() {}

    /**
     * Cassandra {@link AbstractType} を Spark {@link DataType} に変換する。
     */
    public static DataType toSparkType(AbstractType<?> t) {
        if (t instanceof UTF8Type || t instanceof AsciiType) return DataTypes.StringType;
        if (t instanceof UUIDType || t instanceof TimeUUIDType) return DataTypes.StringType;
        if (t instanceof InetAddressType) return DataTypes.StringType;
        if (t instanceof BooleanType) return DataTypes.BooleanType;
        if (t instanceof ByteType) return DataTypes.ByteType;
        if (t instanceof ShortType) return DataTypes.ShortType;
        if (t instanceof Int32Type) return DataTypes.IntegerType;
        if (t instanceof LongType || t instanceof CounterColumnType) return DataTypes.LongType;
        if (t instanceof IntegerType) return DataTypes.createDecimalType(38, 0);
        if (t instanceof FloatType) return DataTypes.FloatType;
        if (t instanceof DoubleType) return DataTypes.DoubleType;
        if (t instanceof DecimalType) return DataTypes.createDecimalType(38, 18);
        if (t instanceof BytesType) return DataTypes.BinaryType;
        if (t instanceof TimestampType) return DataTypes.TimestampType;
        if (t instanceof DateType || t instanceof SimpleDateType) return DataTypes.DateType;
        if (t instanceof TimeType) return DataTypes.LongType; // nanoseconds of day
        if (t instanceof DurationType) return DataTypes.StringType;
        // Collection 型は文字列表現で返す（Phase 2 で ArrayType/MapType 対応）
        if (t instanceof org.apache.cassandra.db.marshal.CollectionType) {
            return DataTypes.StringType;
        }
        return DataTypes.StringType;
    }

    /**
     * Cassandra compose() で得られた Java オブジェクトを Spark InternalRow 用の値に変換する。
     */
    public static Object toSparkValue(Object cassandraValue, AbstractType<?> cassandraType) {
        if (cassandraValue == null) return null;

        if (cassandraType instanceof UTF8Type || cassandraType instanceof AsciiType
                || cassandraType instanceof UUIDType || cassandraType instanceof TimeUUIDType
                || cassandraType instanceof InetAddressType
                || cassandraType instanceof DurationType) {
            return UTF8String.fromString(String.valueOf(cassandraValue));
        }
        if (cassandraType instanceof BooleanType) return cassandraValue;
        if (cassandraType instanceof ByteType) return ((Number) cassandraValue).byteValue();
        if (cassandraType instanceof ShortType) return ((Number) cassandraValue).shortValue();
        if (cassandraType instanceof Int32Type) return ((Number) cassandraValue).intValue();
        if (cassandraType instanceof LongType || cassandraType instanceof CounterColumnType) {
            return ((Number) cassandraValue).longValue();
        }
        if (cassandraType instanceof IntegerType) {
            BigInteger bi = (BigInteger) cassandraValue;
            return Decimal.apply(new BigDecimal(bi), 38, 0);
        }
        if (cassandraType instanceof FloatType) return ((Number) cassandraValue).floatValue();
        if (cassandraType instanceof DoubleType) return ((Number) cassandraValue).doubleValue();
        if (cassandraType instanceof DecimalType) {
            BigDecimal bd = (BigDecimal) cassandraValue;
            return Decimal.apply(bd, 38, 18);
        }
        if (cassandraType instanceof BytesType) {
            ByteBuffer bb = (ByteBuffer) cassandraValue;
            byte[] arr = new byte[bb.remaining()];
            bb.slice().get(arr);
            return arr;
        }
        if (cassandraType instanceof TimestampType) {
            Date d = (Date) cassandraValue;
            return d.getTime() * 1000L; // ms → µs for Spark TimestampType
        }
        if (cassandraType instanceof DateType || cassandraType instanceof SimpleDateType) {
            Date d = (Date) cassandraValue;
            return (int) (d.getTime() / (24 * 60 * 60 * 1000)); // days since epoch
        }
        if (cassandraType instanceof TimeType) {
            return ((Number) cassandraValue).longValue();
        }
        // Collection 型は文字列表現
        if (cassandraType instanceof MapType) {
            return collectionToString(cassandraValue, cassandraType);
        }
        if (cassandraType instanceof SetType) {
            return collectionToString(cassandraValue, cassandraType);
        }
        if (cassandraType instanceof ListType) {
            return collectionToString(cassandraValue, cassandraType);
        }
        if (cassandraType instanceof org.apache.cassandra.db.marshal.CollectionType) {
            return collectionToString(cassandraValue, cassandraType);
        }
        // Fallback: stringify
        return UTF8String.fromString(String.valueOf(cassandraValue));
    }

    @SuppressWarnings("rawtypes")
    private static UTF8String collectionToString(Object value, AbstractType<?> type) {
        if (type instanceof MapType) {
            MapType mt = (MapType) type;
            Map<?, ?> map = (Map<?, ?>) value;
            StringBuilder sb = new StringBuilder("{");
            boolean first = true;
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if (!first) sb.append(", ");
                first = false;
                sb.append(mt.getKeysType().compose(wrap(e.getKey())))
                  .append("=")
                  .append(mt.getValuesType().compose(wrap(e.getValue())));
            }
            return UTF8String.fromString(sb.append("}").toString());
        }
        if (type instanceof SetType) {
            SetType st = (SetType) type;
            Set<?> set = (Set<?>) value;
            StringBuilder sb = new StringBuilder("{");
            boolean first = true;
            for (Object e : set) {
                if (!first) sb.append(", ");
                first = false;
                sb.append(e);
            }
            return UTF8String.fromString(sb.append("}").toString());
        }
        if (type instanceof ListType) {
            List<?> list = (List<?>) value;
            StringBuilder sb = new StringBuilder("[");
            boolean first = true;
            for (Object e : list) {
                if (!first) sb.append(", ");
                first = false;
                sb.append(e);
            }
            return UTF8String.fromString(sb.append("]").toString());
        }
        return UTF8String.fromString(String.valueOf(value));
    }

    private static ByteBuffer wrap(Object o) {
        if (o instanceof byte[]) return ByteBuffer.wrap((byte[]) o);
        if (o instanceof ByteBuffer) return (ByteBuffer) o;
        return ByteBuffer.wrap(new byte[0]);
    }

    /**
     * UTF8String 変換のヘルパー。
     */
    public static Object toUTF8String(Object value) {
        if (value == null) return null;
        if (value instanceof String) return UTF8String.fromString((String) value);
        return UTF8String.fromString(String.valueOf(value));
    }
}
