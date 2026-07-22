#!/bin/bash
# 02_init_data.sh — Cassandra コンテナ内で実行される初期化スクリプト
#
# 複数 SSTable にまたがるパーティションを意図的に作成し、
# マージ・tombstone 解決ロジックを検証する。
#
# 期待される結果（Spark で読んだ時）:
#   user_id=1 → email='alice_new@example.com', name='Alice Updated', age=31 （上書き最新版）
#   user_id=2 → 存在しない（row tombstone で削除）
#   user_id=3 → email=NULL（cell tombstone）、name='Carol', age=28
#   user_id=4 → そのまま（通常行）
#   user_id=5 → TTL=86400 付き

set -e

echo "[init] Disabling auto-compaction to preserve separate SSTables..."
nodetool disableautocompaction demo

echo "[init] Inserting initial data (→ SSTable 1)..."
cqlsh -e "
USE demo;
INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (1, '2025-01-01 00:00:00', 'alice@example.com', 'Alice', 30, {'admin','user'});

INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (2, '2025-01-01 00:00:00', 'bob@example.com', 'Bob', 25, {'user'});

INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (3, '2025-01-01 00:00:00', 'carol@example.com', 'Carol', 28, {'user'});

INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (4, '2025-01-01 00:00:00', 'dave@example.com', 'Dave', 35, {'user'});
"

echo "[init] Flushing (creates SSTable 1)..."
nodetool flush demo

echo "[init] Inserting overwrites and tombstones (→ SSTable 2)..."
cqlsh -e "
USE demo;

-- user_id=1 の上書き（同じ PK+CK、より新しい timestamp）
INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (1, '2025-01-01 00:00:00', 'alice_new@example.com', 'Alice Updated', 31, {'admin'});

-- user_id=2 の行削除（row tombstone）
DELETE FROM users WHERE user_id = 2 AND created_at = '2025-01-01 00:00:00';

-- user_id=3 の email 削除（cell tombstone）
DELETE email FROM users WHERE user_id = 3 AND created_at = '2025-01-01 00:00:00';

-- user_id=5 を TTL 付きで追加
INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (5, '2025-01-01 00:00:00', 'eve@example.com', 'Eve', 22, {'user'})
USING TTL 86400;
"

echo "[init] Flushing (creates SSTable 2)..."
nodetool flush demo

echo "[init] SSTables created:"
ls -la /var/lib/cassandra/data/demo/users-*/

echo "[init] Writing completion marker..."
touch /var/lib/cassandra/.init_complete
echo "[init] Done!"
