#!/bin/bash
set -e

DATA_DIR=/var/lib/postgresql/data
PRIMARY_HOST=${PRIMARY_HOST:-pg-primary}
REPL_USER=${REPL_USER:-repl_user}
REPL_PASSWORD=${REPL_PASSWORD:-replpass}

if [ ! -s "$DATA_DIR/PG_VERSION" ]; then
  echo "Waiting for primary at $PRIMARY_HOST..."
  until PGPASSWORD=apppass pg_isready -h "$PRIMARY_HOST" -p 5432 -U appuser; do
    sleep 2
  done

  rm -rf "$DATA_DIR"/*

  echo "Taking base backup from primary..."
  PGPASSWORD="$REPL_PASSWORD" pg_basebackup \
    -h "$PRIMARY_HOST" \
    -D "$DATA_DIR" \
    -U "$REPL_USER" \
    -Fp -Xs -P -R

  echo "hot_standby = on" >> "$DATA_DIR/postgresql.auto.conf"
  echo "host all all 0.0.0.0/0 scram-sha-256" >> "$DATA_DIR/pg_hba.conf"
  chown -R postgres:postgres "$DATA_DIR"
  chmod 700 "$DATA_DIR"
fi

exec docker-entrypoint.sh postgres
