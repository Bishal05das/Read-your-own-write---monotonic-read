CREATE ROLE repl_user WITH REPLICATION LOGIN PASSWORD 'replpass';

CREATE TABLE IF NOT EXISTS messages (
    id BIGSERIAL PRIMARY KEY,
    user_id TEXT NOT NULL,
    content TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS user_read_guarantee (
    user_id TEXT PRIMARY KEY,
    required_lsn pg_lsn NOT NULL,
    last_seen_lsn pg_lsn,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO messages (user_id, content)
VALUES
  ('alice', 'seed message from alice'),
  ('bob', 'seed message from bob');
