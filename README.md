# PostgreSQL Read-Consistency Lab in Go

This lab gives you practical hands-on experience with:

- read-your-own-writes
- time-based leader reads
- LSN-based safe replica routing
- avoiding slow replicas
- monotonic reads
- multiple replicas with different lag

## Architecture

- `pg-primary` on port `5432`
- `pg-replica1` on port `5433`
- `pg-replica2` on port `5434`
- Go API on port `8080`

The Go API writes to the primary and uses LSN-aware routing for reads.

## 1. Start PostgreSQL containers

```bash
docker compose up -d
```

Check that they are running:

```bash
docker ps
```

## 2. Verify roles

Primary:

```bash
docker exec -it pg-primary psql -U appuser -d appdb -c "SELECT pg_is_in_recovery();"
```

Replica1:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_is_in_recovery();"
```

Replica2:

```bash
docker exec -it pg-replica2 psql -U appuser -d appdb -c "SELECT pg_is_in_recovery();"
```

Expected:

- primary => `f`
- replicas => `t`

## 3. Run the Go API

```bash
go mod tidy
go run ./cmd/app
```

The API runs on `http://localhost:8080`.

## 4. Endpoints

### Write a message

```bash
curl -X POST http://localhost:8080/write-message \
  -H "Content-Type: application/json" \
  -d '{"user_id":"alice","content":"hello after a write"}'
```

This writes on the primary, reads the current WAL LSN, and stores it in `user_read_guarantee`.

### Read your own messages

```bash
curl "http://localhost:8080/my-messages?user_id=alice"
```

The handler:

1. loads the user's `required_lsn`
2. checks each replica's `pg_last_wal_replay_lsn()`
3. uses a replica only if that replica has replayed at least that LSN
4. otherwise falls back to the primary

### Public feed

```bash
curl "http://localhost:8080/public-messages"
```

This tries to use the freshest replica for general reads.

### See replica safety

```bash
curl "http://localhost:8080/replica-status?user_id=alice"
```

## 5. Practical experiments

---

### Experiment A: Read-your-own-writes problem

Pause replay on replica1:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_wal_replay_pause();"
```

Now write new data:

```bash
curl -X POST http://localhost:8080/write-message \
  -H "Content-Type: application/json" \
  -d '{"user_id":"alice","content":"I should always see this immediately"}'
```

Now call:

```bash
curl "http://localhost:8080/my-messages?user_id=alice"
```

Observe:

- if replica1 is behind, API avoids it
- if replica2 is caught up, API may choose replica2
- if both are behind, API uses primary

That is the practical fix for read-your-own-writes.

Resume replay:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_wal_replay_resume();"
```

---

### Experiment B: Direct stale read from a paused replica

Pause replica1 again:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_wal_replay_pause();"
```

Write on primary:

```bash
docker exec -it pg-primary psql -U appuser -d appdb -c "INSERT INTO messages(user_id, content) VALUES ('alice', 'written while replica1 is paused');"
```

Read directly from replica1:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT id, user_id, content FROM messages WHERE user_id='alice' ORDER BY id DESC LIMIT 5;"
```

You may not see the latest row.

Read from primary:

```bash
docker exec -it pg-primary psql -U appuser -d appdb -c "SELECT id, user_id, content FROM messages WHERE user_id='alice' ORDER BY id DESC LIMIT 5;"
```

You will see it.

---

### Experiment C: Check LSN manually

On primary:

```bash
docker exec -it pg-primary psql -U appuser -d appdb -c "SELECT pg_current_wal_lsn();"
```

On replica1:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_last_wal_replay_lsn();"
```

Compare on replica1:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_last_wal_replay_lsn() >= 'YOUR_LSN_HERE'::pg_lsn;"
```

If `false`, replica1 is not safe for that user's read.

---

### Experiment D: Avoid slow replicas

Pause replica1, keep replica2 normal.

Then call:

```bash
curl "http://localhost:8080/replica-status?user_id=alice"
```

You should see one replica marked unsafe and the other safe.

The API sorts replicas by freshness and chooses a safe one first.

---

### Experiment E: Monotonic reads

The lab stores both:

- `required_lsn` => for read-your-own-writes
- `last_seen_lsn` => to avoid moving backward in time

When a safe replica is used for `my-messages`, the app updates `last_seen_lsn`.
Later it avoids replicas behind that point.

This is a practical approximation of monotonic reads.

## 6. Useful SQL commands

Primary replication status:

```bash
docker exec -it pg-primary psql -U appuser -d appdb -c "SELECT application_name, state, sync_state, write_lsn, flush_lsn, replay_lsn FROM pg_stat_replication;"
```

Replica replay delay:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT now() - pg_last_xact_replay_timestamp() AS replication_delay;"
```

Replay pause/resume:

```bash
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_wal_replay_pause();"
docker exec -it pg-replica1 psql -U appuser -d appdb -c "SELECT pg_wal_replay_resume();"
```

## 7. What each solution means in this lab

### 1. Read your own data from leader

Force `/my-messages` to always use the primary. That is the simplest version.
Current lab is smarter: it uses a replica only if safe.

### 2. Time-based approach

You can add a small rule in Go such as:

- if user wrote in last 30 seconds => force primary

This lab does not enforce that by default because LSN-based routing is stronger.

### 3. Track last write

This is the main solution in the lab.

The API stores `required_lsn` per user.
A replica is safe only if:

```sql
pg_last_wal_replay_lsn() >= required_lsn
```

### 4. Avoid slow replicas

The API checks replay delay and rejects obviously stale replicas.

### 5. Multiple devices

In production, the user's consistency metadata should be stored centrally, often in Redis.
This lab stores it in PostgreSQL table `user_read_guarantee` so every API instance can see it.

## 8. Production ideas you can add later

- Redis for user consistency metadata
- sticky sessions per user
- request-scoped "must read from leader" flag
- consistency levels per endpoint
- Prometheus metrics for replica lag and leader fallbacks
- retry/wait briefly for a replica to catch up before falling back

## 9. Reset the lab

```bash
docker compose down -v
```

Then restart:

```bash
docker compose up -d
```
