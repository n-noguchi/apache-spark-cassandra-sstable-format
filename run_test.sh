#!/usr/bin/env bash
# run_test.sh — Cassandra起動 → データ投入 → SSTable生成 → Spark検証
set -e
cd "$(dirname "$0")"

echo "=== [1/4] Starting Cassandra ==="
docker compose up -d cassandra

echo "=== [2/4] Waiting for Cassandra healthy ==="
timeout 120 bash -c '
  while ! docker compose ps --format json cassandra 2>/dev/null | grep -q healthy; do
    sleep 3
    echo "  ...waiting"
  done
' || true
# Fallback: poll cqlsh directly
for i in $(seq 1 30); do
  if docker compose exec -T cassandra cqlsh -e "describe keyspaces" >/dev/null 2>&1; then
    echo "  Cassandra is ready!"
    break
  fi
  sleep 3
done

echo "=== [3/4] Initializing data (schema + seed + flush) ==="
docker compose exec -T cassandra cqlsh -f /docker-entrypoint-initdb.d/01_schema.cql

# Disable auto-compaction to preserve separate SSTables
docker compose exec -T cassandra nodetool disableautocompaction demo

# SSTable 1: initial data
docker compose exec -T cassandra cqlsh -e "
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
docker compose exec -T cassandra nodetool flush demo
echo "  SSTable 1 created"

# SSTable 2: overwrites and tombstones
docker compose exec -T cassandra cqlsh -e "
USE demo;
INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (1, '2025-01-01 00:00:00', 'alice_new@example.com', 'Alice Updated', 31, {'admin'});
DELETE FROM users WHERE user_id = 2 AND created_at = '2025-01-01 00:00:00';
DELETE email FROM users WHERE user_id = 3 AND created_at = '2025-01-01 00:00:00';
INSERT INTO users (user_id, created_at, email, name, age, tags)
VALUES (5, '2025-01-01 00:00:00', 'eve@example.com', 'Eve', 22, {'user'})
USING TTL 86400;
"
docker compose exec -T cassandra nodetool flush demo
echo "  SSTable 2 created"

# List SSTables
echo "  SSTables:"
docker compose exec -T cassandra bash -c "ls /var/lib/cassandra/data/demo/users-*/ 2>/dev/null || echo '  (checking...)'" || true

echo "=== [4/4] Running Spark test ==="
docker compose run --rm --profile test spark-test
TEST_EXIT=$?

echo "=== Cleaning up ==="
docker compose down -v

echo "=== Done (exit code: $TEST_EXIT) ==="
exit $TEST_EXIT
