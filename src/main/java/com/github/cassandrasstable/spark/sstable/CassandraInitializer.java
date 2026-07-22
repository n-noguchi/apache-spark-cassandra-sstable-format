package com.github.cassandrasstable.spark.sstable;

import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.cassandra.config.DatabaseDescriptor;

/**
 * Cassandra 内部 API の初期化を1回だけ行う。
 * <p>{@code DatabaseDescriptor.toolInitialization()} を呼ぶことで SSTable のパースに
 * 必要な Partitioner 等が設定される（サーバー起動はしない）。
 * cassandra.yaml はクラスパス（JAR 内リソース）から自動ロードされる。
 */
public final class CassandraInitializer {

    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);

    public static void ensureInitialized() {
        if (INITIALIZED.compareAndSet(false, true)) {
            DatabaseDescriptor.toolInitialization();
        }
    }

    private CassandraInitializer() {}
}
