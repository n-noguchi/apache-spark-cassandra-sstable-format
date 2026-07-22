#!/usr/bin/env python3
"""
test_read.py — Spark で Cassandra SSTable を読み込み、結果を検証する。

期待される結果（マージ済み・tombstone 解決済み）:
  user_id=1 → email='alice_new@example.com', name='Alice Updated' （上書き最新版）
  user_id=2 → 存在しない（row tombstone）
  user_id=3 → email=NULL（cell tombstone）
  user_id=4 → そのまま
  user_id=5 → TTL=86400 付き
"""

import glob
import sys
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def main():
    spark = SparkSession.builder \
        .appName("CassandraSSTableTest") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # SSTable ディレクトリを検索
    candidates = glob.glob("/var/lib/cassandra/data/demo/users-*")
    candidates = [c for c in candidates if os.path.isdir(c)]
    if not candidates:
        print("ERROR: No SSTable directory found for demo.users", file=sys.stderr)
        sys.exit(1)

    sstable_dir = candidates[0]
    print(f"\n{'='*60}")
    print(f"SSTable directory: {sstable_dir}")
    sstable_files = glob.glob(os.path.join(sstable_dir, "*-Data.db"))
    print(f"SSTable files: {len(sstable_files)}")
    for f in sstable_files:
        print(f"  {os.path.basename(f)}")
    print(f"{'='*60}\n")

    # データソースから読み込み
    df = spark.read.format("cassandra-sstable").load(sstable_dir)

    print("=== Schema ===")
    df.printSchema()

    # 全件表示（partition_key 順）
    print("\n=== Data ===")
    df.orderBy("partition_key").show(50, truncate=False)

    row_count = df.count()
    print(f"Row count: {row_count}")

    # ── 検証 ──
    print(f"\n{'='*60}")
    print("Verification")
    print(f"{'='*60}")

    passed = 0
    failed = 0

    def check(desc, condition):
        nonlocal passed, failed
        status = "PASS" if condition else "FAIL"
        print(f"  [{status}] {desc}")
        if condition:
            passed += 1
        else:
            failed += 1

    # user_id=1: 上書き最新版
    u1 = df.filter(col("partition_key") == 1).collect()
    check("user_id=1 exists (1 row)", len(u1) == 1)
    if u1:
        r = u1[0]
        check("user_id=1 email='alice_new@example.com'", r['email'] == 'alice_new@example.com')
        check("user_id=1 name='Alice Updated'", r['name'] == 'Alice Updated')
        check("user_id=1 age=31", r['age'] == 31)
        check("user_id=1 __write_time is not null", r['__write_time'] is not None)
        check("user_id=1 __kind='row'", r['__kind'] == 'row')
        check("user_id=1 __is_deleted is false/null", r['__is_deleted'] is False or r['__is_deleted'] is None)
        print(f"    __write_time={r['__write_time']}, __partition_token={r['__partition_token']}")

    # user_id=2: row tombstone → 存在しない
    u2 = df.filter(col("partition_key") == 2).collect()
    check("user_id=2 absent (row tombstone)", len(u2) == 0)

    # user_id=3: cell tombstone → email=NULL, 行は存在
    u3 = df.filter(col("partition_key") == 3).collect()
    check("user_id=3 exists (cell tombstone)", len(u3) == 1)
    if u3:
        r = u3[0]
        check("user_id=3 email is NULL (cell tombstone)", r['email'] is None)
        check("user_id=3 name='Carol'", r['name'] == 'Carol')
        check("user_id=3 age=28", r['age'] == 28)

    # user_id=4: 通常行
    u4 = df.filter(col("partition_key") == 4).collect()
    check("user_id=4 exists", len(u4) == 1)
    if u4:
        r = u4[0]
        check("user_id=4 email='dave@example.com'", r['email'] == 'dave@example.com')

    # user_id=5: TTL 付き
    u5 = df.filter(col("partition_key") == 5).collect()
    check("user_id=5 exists (TTL row)", len(u5) == 1)
    if u5:
        r = u5[0]
        check("user_id=5 __ttl=86400", r['__ttl'] == 86400)
        check("user_id=5 __expires_at is not null", r['__expires_at'] is not None)
        print(f"    __write_time={r['__write_time']}, __ttl={r['__ttl']}, __expires_at={r['__expires_at']}")

    # 総合判定
    print(f"\n{'='*60}")
    print(f"Results: {passed} passed, {failed} failed")
    print(f"{'='*60}")
    if failed > 0:
        sys.exit(1)

    spark.stop()

if __name__ == "__main__":
    main()
