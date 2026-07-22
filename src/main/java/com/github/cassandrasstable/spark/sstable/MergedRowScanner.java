package com.github.cassandrasstable.spark.sstable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.spark.unsafe.types.UTF8String;

import org.apache.cassandra.config.CFMetaData;
import org.apache.cassandra.config.ColumnDefinition;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import com.github.cassandrasstable.spark.sstable.SSTableSchema.ColumnDef;
import com.github.cassandrasstable.spark.sstable.SSTableSchema.MetaColumn;

/**
 * 複数 SSTable をマージし、Cassandra SELECT 相当のデータを生成するスキャナ。
 * <p>パーティション単位で K-way merge を行い、同一パーティション内の行は
 * {@link Rows#merge} で最新タイムスタンプ勝ちでマージする。
 * tombstone・TTL を適用し、生存行のみを出力する。
 */
public final class MergedRowScanner implements Iterator<Object[]>, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(MergedRowScanner.class);

    private final CFMetaData cfm;
    private final SSTableSchema schema;
    private final int nowInSec;
    private final List<SSTableReader> openedReaders;
    private final List<ISSTableScanner> scanners;

    private Object[] nextRow;
    private boolean closed;

    private final List<PeekableScanner> peekables;
    private Iterator<Object[]> currentPartitionOutput;

    public MergedRowScanner(CFMetaData cfm, List<Descriptor> descriptors, SSTableSchema schema) throws IOException {
        this(cfm, descriptors, schema, true);
    }

    public MergedRowScanner(CFMetaData cfm, List<Descriptor> descriptors, SSTableSchema schema,
                            boolean fullScan) throws IOException {
        this(cfm, descriptors, schema, fullScan, Long.MIN_VALUE, Long.MAX_VALUE);
    }

    public MergedRowScanner(CFMetaData cfm, List<Descriptor> descriptors, SSTableSchema schema,
                            boolean fullScan, long tokenStart, long tokenEnd) throws IOException {
        this.cfm = cfm;
        this.schema = schema;
        this.nowInSec = FBUtilities.nowInSeconds();
        this.openedReaders = new ArrayList<>();
        this.scanners = new ArrayList<>();

        List<AbstractBounds<PartitionPosition>> boundsList = null;
        if (!fullScan) {
            IPartitioner partitioner = cfm.partitioner;
            Token startToken = partitioner.getTokenFactory().fromString(Long.toString(tokenStart));
            Token endToken = partitioner.getTokenFactory().fromString(Long.toString(tokenEnd));
            boundsList = new ArrayList<>();
            boundsList.add(new Bounds<>(startToken.minKeyBound(), endToken.maxKeyBound()));
        }

        for (Descriptor desc : descriptors) {
            SSTableReader reader = SSTableReader.openNoValidation(desc, cfm);
            openedReaders.add(reader);
            ISSTableScanner scanner;
            if (boundsList != null) {
                scanner = reader.getScanner(boundsList.iterator());
            } else {
                scanner = reader.getScanner();
            }
            scanners.add(scanner);
        }

        this.peekables = new ArrayList<>();
        for (ISSTableScanner s : scanners) {
            PeekableScanner ps = new PeekableScanner(s);
            if (ps.advance()) {
                peekables.add(ps);
            }
        }

        LOG.debug("MergedRowScanner initialized: sstables={}, nowInSec={}", descriptors.size(), nowInSec);
        advance();
    }

    @Override
    public boolean hasNext() {
        return nextRow != null;
    }

    @Override
    public Object[] next() {
        if (nextRow == null) throw new NoSuchElementException();
        Object[] ret = nextRow;
        advance();
        return ret;
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        for (PeekableScanner ps : peekables) {
            ps.close();
        }
        openedReaders.clear();
    }

    private void advance() {
        nextRow = null;
        while (nextRow == null) {
            if (currentPartitionOutput != null && currentPartitionOutput.hasNext()) {
                nextRow = currentPartitionOutput.next();
                return;
            }
            currentPartitionOutput = null;
            if (peekables.isEmpty()) return;

            // Sort by partition key token
            peekables.sort((a, b) -> a.current.partitionKey().compareTo(b.current.partitionKey()));

            // Get the first (smallest token) partition key
            DecoratedKeyInfo firstInfo = DecoratedKeyInfo.from(peekables.get(0).current);

            // Collect all scanners with the same partition key (by token)
            // IMPORTANT: do NOT advance scanners yet — the UnfilteredRowIterator
            // may be reused internally by the scanner. Consume rows first.
            List<UnfilteredRowIterator> samePartition = new ArrayList<>();
            List<PeekableScanner> consumed = new ArrayList<>();
            for (int i = peekables.size() - 1; i >= 0; i--) {
                PeekableScanner ps = peekables.get(i);
                DecoratedKeyInfo otherInfo = DecoratedKeyInfo.from(ps.current);
                if (firstInfo.tokenEquals(otherInfo)) {
                    samePartition.add(ps.current);
                    consumed.add(ps);
                    peekables.remove(i);
                }
            }

            // Merge partition — consumes all rows from the iterators
            currentPartitionOutput = mergePartition(firstInfo, samePartition);

            // NOW advance the consumed scanners (after rows are fully read)
            for (PeekableScanner ps : consumed) {
                ps.current = null;
                if (ps.advance()) {
                    peekables.add(ps);
                }
            }
        }
    }

    private Iterator<Object[]> mergePartition(DecoratedKeyInfo pkInfo, List<UnfilteredRowIterator> sources) {
        if (sources.isEmpty()) return Collections.emptyIterator();

        // Track partition-level deletion
        DeletionTime partitionDeletion = sources.get(0).partitionLevelDeletion();
        for (int i = 1; i < sources.size(); i++) {
            DeletionTime dt = sources.get(i).partitionLevelDeletion();
            if (dt.markedForDeleteAt() > partitionDeletion.markedForDeleteAt()) {
                partitionDeletion = dt;
            }
        }

        TreeMap<org.apache.cassandra.db.Clustering, Row> mergedRows =
                new TreeMap<>(cfm.comparator);

        for (UnfilteredRowIterator uri : sources) {
            while (uri.hasNext()) {
                Unfiltered u = uri.next();
                if (u.kind() == Unfiltered.Kind.ROW) {
                    Row row = (Row) u;
                    org.apache.cassandra.db.Clustering ck = row.clustering();
                    Row existing = mergedRows.get(ck);
                    if (existing == null) {
                        mergedRows.put(ck, row);
                    } else {
                        mergedRows.put(ck, Rows.merge(existing, row, nowInSec));
                    }
                }
            }
        }

        boolean partitionDeleted = !partitionDeletion.isLive();

        List<Object[]> output = new ArrayList<>();
        for (Row row : mergedRows.values()) {
            boolean isStatic = row.isStatic();

            if (!isStatic && partitionDeleted) {
                long deletionTs = partitionDeletion.markedForDeleteAt();
                if (row.primaryKeyLivenessInfo().timestamp() <= deletionTs) {
                    continue;
                }
            }

            if (!hasLiveData(row, nowInSec)) {
                continue;
            }

            output.add(buildRow(pkInfo, partitionDeletion, row));
        }

        for (UnfilteredRowIterator uri : sources) {
            try { uri.close(); } catch (Exception ignore) {}
        }

        return output.iterator();
    }

    private boolean hasLiveData(Row row, int nowInSec) {
        try {
            return row.hasLiveData(nowInSec);
        } catch (Throwable t) {
            return hasLiveDataFallback(row, nowInSec);
        }
    }

    private boolean hasLiveDataFallback(Row row, int nowInSec) {
        for (ColumnData cd : row) {
            if (cd instanceof Cell) {
                if (((Cell) cd).isLive(nowInSec)) return true;
            } else if (cd instanceof ComplexColumnData) {
                for (Cell cell : (ComplexColumnData) cd) {
                    if (cell.isLive(nowInSec)) return true;
                }
            }
        }
        return false;
    }

    private Object[] buildRow(DecoratedKeyInfo pkInfo, DeletionTime partitionDeletion, Row row) {
        Object[] r = new Object[schema.columnCount()];
        boolean isStatic = row.isStatic();

        fillPartitionKey(r, pkInfo);
        if (!isStatic) {
            fillClustering(r, row);
        }

        for (ColumnData cd : row) {
            ColumnDefinition cdef = cd.column();
            String name = cdef.name.toString();
            ColumnDef schemaCol = isStatic
                    ? schema.findColumn(name, SSTableSchema.ColumnCategory.STATIC)
                    : schema.findColumn(name, SSTableSchema.ColumnCategory.REGULAR);
            if (schemaCol == null) continue;

            if (cd instanceof ComplexColumnData) {
                r[schemaCol.index] = decodeCollection((ComplexColumnData) cd, cdef);
            } else if (cd instanceof Cell) {
                Cell cell = (Cell) cd;
                if (!cell.isTombstone()) {
                    r[schemaCol.index] = decodeCell(cell, cdef);
                }
            }
        }

        setMeta(r, pkInfo, partitionDeletion, row, isStatic);
        return r;
    }

    private void fillPartitionKey(Object[] r, DecoratedKeyInfo pkInfo) {
        List<ColumnDefinition> pks = cfm.partitionKeyColumns();
        ByteBuffer keyBytes = pkInfo.keyBytes;
        if (pks.size() == 1) {
            ColumnDefinition pk = pks.get(0);
            ColumnDef col = schema.findColumn(pk.name.toString(), SSTableSchema.ColumnCategory.PARTITION_KEY);
            if (col != null) {
                ByteBuffer dup = keyBytes.duplicate();
                Object value = pk.type.compose(dup);
                r[col.index] = SparkTypeMapper.toSparkValue(value, pk.type);
            }
        } else {
            AbstractType<?> keyValidator = cfm.getKeyValidator();
            if (keyValidator instanceof CompositeType) {
                CompositeType ct = (CompositeType) keyValidator;
                ByteBuffer[] components = ct.split(keyBytes.duplicate());
                for (int i = 0; i < pks.size() && i < components.length; i++) {
                    ColumnDefinition pk = pks.get(i);
                    ColumnDef col = schema.findColumn(pk.name.toString(), SSTableSchema.ColumnCategory.PARTITION_KEY);
                    if (col != null) {
                        Object value = pk.type.compose(components[i]);
                        r[col.index] = SparkTypeMapper.toSparkValue(value, pk.type);
                    }
                }
            }
        }
    }

    private void fillClustering(Object[] r, Row row) {
        try {
            org.apache.cassandra.db.Clustering clustering = row.clustering();
            if (clustering == null) return;
            List<ColumnDefinition> cks = cfm.clusteringColumns();
            for (int i = 0; i < cks.size() && i < clustering.size(); i++) {
                ColumnDefinition cd = cks.get(i);
                ColumnDef col = schema.findColumn(cd.name.toString(), SSTableSchema.ColumnCategory.CLUSTERING_KEY);
                if (col != null) {
                    ByteBuffer v = clustering.get(i);
                    if (v != null) {
                        Object value = cd.type.compose(v.duplicate());
                        r[col.index] = SparkTypeMapper.toSparkValue(value, cd.type);
                    }
                }
            }
        } catch (Throwable t) {
            LOG.debug("cannot read clustering", t);
        }
    }

    private Object decodeCell(Cell cell, ColumnDefinition cdef) {
        ByteBuffer v = cell.value();
        if (v == null) return null;
        try {
            Object composed = cdef.type.compose(v.duplicate());
            return SparkTypeMapper.toSparkValue(composed, cdef.type);
        } catch (RuntimeException e) {
            return UTF8String.fromString(cdef.type.getString(v));
        }
    }

    @SuppressWarnings("rawtypes")
    private Object decodeCollection(ComplexColumnData ccd, ColumnDefinition cdef) {
        AbstractType<?> type = cdef.type;

        if (type instanceof MapType) {
            MapType mt = (MapType) type;
            Map<Object, Object> map = new LinkedHashMap<>();
            for (Cell cell : ccd) {
                if (cell.isTombstone()) continue;
                ByteBuffer keyBb = cell.path().get(0);
                Object key = mt.getKeysType().compose(keyBb.duplicate());
                Object val = mt.getValuesType().compose(cell.value().duplicate());
                map.put(key, val);
            }
            return SparkTypeMapper.toSparkValue(map, type);
        } else if (type instanceof SetType) {
            SetType st = (SetType) type;
            Set<Object> set = new LinkedHashSet<>();
            for (Cell cell : ccd) {
                if (cell.isTombstone()) continue;
                set.add(st.getElementsType().compose(cell.path().get(0).duplicate()));
            }
            return SparkTypeMapper.toSparkValue(set, type);
        } else if (type instanceof ListType) {
            ListType lt = (ListType) type;
            List<Object> list = new ArrayList<>();
            for (Cell cell : ccd) {
                if (cell.isTombstone()) continue;
                list.add(lt.getElementsType().compose(cell.value().duplicate()));
            }
            return SparkTypeMapper.toSparkValue(list, type);
        }
        return null;
    }

    private void setMeta(Object[] r, DecoratedKeyInfo pkInfo, DeletionTime partitionDeletion,
                         Row row, boolean isStatic) {
        r[schema.metaIndex(MetaColumn.KIND)] = UTF8String.fromString(
                isStatic ? SSTableSchema.KIND_STATIC_ROW : SSTableSchema.KIND_ROW);

        if (pkInfo.tokenValue != null) {
            r[schema.metaIndex(MetaColumn.PARTITION_TOKEN)] = pkInfo.tokenValue;
        }

        LivenessInfo liveness = row.primaryKeyLivenessInfo();
        long timestamp = liveness.timestamp();
        r[schema.metaIndex(MetaColumn.WRITE_TIME)] = timestamp;
        int ttl = liveness.ttl();
        if (ttl != Cell.NO_TTL) {
            r[schema.metaIndex(MetaColumn.TTL)] = ttl;
            r[schema.metaIndex(MetaColumn.EXPIRES_AT)] = timestamp + (long) ttl * 1_000_000L;
        }

        DeletionTime deletion = row.deletion().time();
        if (!deletion.isLive()) {
            r[schema.metaIndex(MetaColumn.IS_DELETED)] = true;
            r[schema.metaIndex(MetaColumn.DELETED_AT)] = deletion.markedForDeleteAt();
        }

        r[schema.metaIndex(MetaColumn.SSTABLE_FILES)] = null;
    }

    // ── inner classes ──

    /** ISSTableScanner を peek 可能にするラッパー。 */
    private static final class PeekableScanner {
        final ISSTableScanner scanner;
        UnfilteredRowIterator current;

        PeekableScanner(ISSTableScanner scanner) {
            this.scanner = scanner;
        }

        boolean advance() {
            if (scanner.hasNext()) {
                current = scanner.next();
                return true;
            }
            current = null;
            return false;
        }

        void close() {
            try { scanner.close(); } catch (Exception ignore) {}
        }
    }

    /** パーティションキー情報の不変スナップショット（行反復前に取得）。 */
    private static final class DecoratedKeyInfo {
        final byte[] keyArray;
        final ByteBuffer keyBytes;
        final Long tokenValue;

        private DecoratedKeyInfo(byte[] keyArray, Long tokenValue) {
            this.keyArray = keyArray;
            this.keyBytes = ByteBuffer.wrap(keyArray);
            this.tokenValue = tokenValue;
        }

        static DecoratedKeyInfo from(UnfilteredRowIterator partition) {
            ByteBuffer rawKey = partition.partitionKey().getKey();
            byte[] arr = ByteBufferUtil.getArray(rawKey);
            Long tokenVal = null;
            try {
                Object tv = partition.partitionKey().getToken().getTokenValue();
                if (tv instanceof Long) tokenVal = (Long) tv;
                else if (tv instanceof Number) tokenVal = ((Number) tv).longValue();
            } catch (Throwable ignore) {}
            return new DecoratedKeyInfo(arr, tokenVal);
        }

        boolean tokenEquals(DecoratedKeyInfo other) {
            if (tokenValue != null && other.tokenValue != null) {
                return tokenValue.equals(other.tokenValue);
            }
            // Fallback: compare key bytes
            return java.util.Arrays.equals(keyArray, other.keyArray);
        }
    }
}
