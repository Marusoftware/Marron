#!/usr/bin/env bash
# Exercise backup and non-destructive restore with databases owned by this check.
set -euo pipefail
umask 077

usage() {
  cat <<'EOF'
Usage: DATABASE_URL=postgresql://... scripts/postgres-backup-restore-check.sh

Creates a unique fixture database, backs it up, restores it into another unique
database, compares the fixture data, verifies a write in the restored database,
and removes only the two databases created by this command.  DATABASE_URL is
read from the environment and is never printed.
EOF
}

fail() {
  printf 'postgres-backup-restore-check: %s\n' "$*" >&2
  exit 1
}

connection_for_database() {
  local database=$1
  local uri_without_query=${DATABASE_URL%%\?*}
  local query=''
  local authority
  if [[ $DATABASE_URL == *\?* ]]; then
    query="?${DATABASE_URL#*\?}"
  fi
  [[ $uri_without_query =~ ^(postgres(ql)?://[^/]+)(/[^/]*)?$ ]] \
    || fail 'DATABASE_URL must be a PostgreSQL connection URI'
  authority=${BASH_REMATCH[1]}
  printf '%s/%s%s' "$authority" "$database" "$query"
}

database_exists() {
  local database=$1
  psql -X -Atq --set=ON_ERROR_STOP=1 "$DATABASE_URL" \
    -v database="$database" <<'SQL'
SELECT 1 FROM pg_database WHERE datname = :'database';
SQL
}

create_database() {
  local database=$1
  [[ -z $(database_exists "$database") ]] || fail "test database unexpectedly exists: $database"
  psql -X -q --set=ON_ERROR_STOP=1 "$DATABASE_URL" \
    -v database="$database" <<'SQL'
CREATE DATABASE :"database";
SQL
}

[[ ${1:-} != --help && ${1:-} != -h ]] || { usage; exit 0; }
[[ $# -eq 0 ]] || { usage >&2; exit 2; }
[[ -n ${DATABASE_URL:-} ]] || fail 'DATABASE_URL must be set'
command -v psql >/dev/null 2>&1 || fail 'psql is required'
command -v mktemp >/dev/null 2>&1 || fail 'mktemp is required'

script_directory=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
backup_script="$script_directory/postgres-backup.sh"
restore_script="$script_directory/postgres-restore.sh"
[[ -x $backup_script ]] || fail "backup script is not executable: $backup_script"
[[ -x $restore_script ]] || fail "restore script is not executable: $restore_script"

# This prefix is also a cleanup guard: the trap will never drop an arbitrary DB.
suffix="$(date +%s)_${RANDOM}_$$"
fixture_database="marron_backup_it_fixture_${suffix}"
restored_database="marron_backup_it_restore_${suffix}"
[[ ${#fixture_database} -le 63 && ${#restored_database} -le 63 ]] || fail 'generated database name is too long'
fixture_created=0
restored_created=0
work_directory=$(mktemp -d)

cleanup() {
  local status=$?
  trap - EXIT HUP INT TERM
  # The flags are set only after CREATE DATABASE succeeds.  DROP DATABASE is
  # limited to names generated above, never a caller-supplied name.
  if [[ $restored_created -eq 1 ]]; then
    psql -X -q --set=ON_ERROR_STOP=1 "$DATABASE_URL" \
      -v database="$restored_database" <<'SQL' || true
DROP DATABASE IF EXISTS :"database";
SQL
  fi
  if [[ $fixture_created -eq 1 ]]; then
    psql -X -q --set=ON_ERROR_STOP=1 "$DATABASE_URL" \
      -v database="$fixture_database" <<'SQL' || true
DROP DATABASE IF EXISTS :"database";
SQL
  fi
  rm -rf -- "$work_directory"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

create_database "$fixture_database"
fixture_created=1
fixture_url=$(connection_for_database "$fixture_database")
psql -X -q --set=ON_ERROR_STOP=1 "$fixture_url" <<'SQL'
CREATE TABLE backup_fixture (
  id integer PRIMARY KEY,
  label text NOT NULL,
  payload jsonb NOT NULL
);
INSERT INTO backup_fixture (id, label, payload) VALUES
  (1, 'alpha', '{"enabled": true, "rank": 1}'),
  (2, 'bravo', '{"enabled": false, "rank": 2}'),
  (3, 'café', '{"tags": ["backup", "restore"]}');
SQL

expected=$(psql -X -Atq --set=ON_ERROR_STOP=1 "$fixture_url" -c \
  "SELECT count(*) || ':' || md5(coalesce(string_agg(id || ':' || label || ':' || payload::text, '|' ORDER BY id), '')) FROM backup_fixture")
DATABASE_URL="$fixture_url" "$backup_script" "$work_directory/fixture.dump"
DATABASE_URL="$DATABASE_URL" "$restore_script" "$work_directory/fixture.dump" "$restored_database"
restored_created=1
restored_url=$(connection_for_database "$restored_database")
actual=$(psql -X -Atq --set=ON_ERROR_STOP=1 "$restored_url" -c \
  "SELECT count(*) || ':' || md5(coalesce(string_agg(id || ':' || label || ':' || payload::text, '|' ORDER BY id), '')) FROM backup_fixture")
[[ $actual == "$expected" ]] || fail 'restored fixture does not match source fixture'

psql -X -q --set=ON_ERROR_STOP=1 "$restored_url" -c \
  "INSERT INTO backup_fixture (id, label, payload) VALUES (4, 'usable', '{\"verified\": true}')"
usable_count=$(psql -X -Atq --set=ON_ERROR_STOP=1 "$restored_url" -c 'SELECT count(*) FROM backup_fixture')
[[ $usable_count == 4 ]] || fail 'restored database did not accept and retain a write'

printf 'Backup and non-destructive restore check passed.\n'
