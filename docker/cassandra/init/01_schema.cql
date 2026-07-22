-- 検証用スキーマ定義
-- Cassandra コンテナの /docker-entrypoint-initdb.d/ にマウントされ、初回起動時に自動実行される

CREATE KEYSPACE IF NOT EXISTS demo
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE demo;

CREATE TABLE IF NOT EXISTS users (
    user_id      int,
    created_at   timestamp,
    email        text,
    name         text,
    age          int,
    tags         set<text>,
    PRIMARY KEY (user_id, created_at)
) WITH CLUSTERING ORDER BY (created_at DESC)
  AND gc_grace_seconds = 0;
