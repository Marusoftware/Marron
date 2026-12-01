#!/usr/bin/env bash
# Verify and restore a backup only into a database that does not yet exist.
set -euo pipefail
umask 077

usage() {
  cat <<'EOF'
Usage: DATABASE_URL=postgresql://... scripts/postgres-restore.sh BACKUP.dump TARGET_DATABASE

DATABASE_URL must connect to a maintenance database on the target PostgreSQL
server (for example, the database configured in compose.yaml).  The backup's
sidecar manifest is verified before a new TARGET_DATABASE is created.  Existing
databases are never dropped or overwritten.  DATABASE_URL is never printed.
EOF
}

fail() {
  printf 'postgres-restore: %s\n' "$*" >&2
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

[[ ${1:-} != --help && ${1:-} != -h ]] || { usage; exit 0; }
[[ $# -eq 2 ]] || { usage >&2; exit 2; }
[[ -n ${DATABASE_URL:-} ]] || fail 'DATABASE_URL must be set'
command -v psql >/dev/null 2>&1 || fail 'psql is required'
command -v pg_restore >/dev/null 2>&1 || fail 'pg_restore is required'
command -v sha256sum >/dev/null 2>&1 || fail 'sha256sum is required'

backup=$1
target_database=$2
manifest="${backup}.sha256"
target_created=0
cleanup() {
  local status=$?
  trap - EXIT HUP INT TERM
  # A failed restore may remove only the database created by this invocation.
  # No cleanup is attempted before CREATE DATABASE succeeds.
  if [[ $status -ne 0 && $target_created -eq 1 ]]; then
    psql -X -q --set=ON_ERROR_STOP=1 "$DATABASE_URL" \
      -v target_database="$target_database" <<'SQL' || true
DROP DATABASE IF EXISTS :"target_database";
SQL
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
[[ -f $backup ]] || fail "backup file does not exist: $backup"
[[ -f $manifest ]] || fail "manifest file does not exist: $manifest"
[[ $target_database =~ ^[A-Za-z_][A-Za-z0-9_]{0,62}$ ]] || fail 'target database must be a PostgreSQL identifier'

expected_file=$(awk -F= '$1 == "file" { print substr($0, 6); found++ } END { if (found != 1) exit 1 }' "$manifest") \
  || fail 'manifest has no single file entry'
expected_format=$(awk -F= '$1 == "format" { print substr($0, 8); found++ } END { if (found != 1) exit 1 }' "$manifest") \
  || fail 'manifest has no single format entry'
expected_checksum=$(awk -F= '$1 == "sha256" { print substr($0, 8); found++ } END { if (found != 1) exit 1 }' "$manifest") \
  || fail 'manifest has no single SHA-256 entry'
[[ $expected_format == pg_dump-custom ]] || fail 'manifest does not describe a custom-format pg_dump backup'
[[ $expected_file == "$(basename -- "$backup")" ]] || fail 'manifest does not belong to this backup file'
[[ $expected_checksum =~ ^[[:xdigit:]]{64}$ ]] || fail 'manifest contains an invalid SHA-256 checksum'
actual_checksum=$(sha256sum -- "$backup" | awk '{print $1}')
[[ $actual_checksum == "$expected_checksum" ]] || fail 'backup checksum does not match manifest'

# Check that the archive is readable before changing server state.
pg_restore --list "$backup" >/dev/null

exists=$(psql -X -Atq --set=ON_ERROR_STOP=1 "$DATABASE_URL" \
  -v target_database="$target_database" <<'SQL'
SELECT 1 FROM pg_database WHERE datname = :'target_database';
SQL
)
[[ -z $exists ]] || fail "refusing to restore into existing database: $target_database"

# CREATE DATABASE is intentionally separate from pg_restore.  A concurrent
# creator makes CREATE DATABASE fail rather than replacing their database.
psql -X -q --set=ON_ERROR_STOP=1 "$DATABASE_URL" \
  -v target_database="$target_database" <<'SQL'
CREATE DATABASE :"target_database";
SQL
target_created=1

target_url=$(connection_for_database "$target_database")
connected_database=$(psql -X -Atq --set=ON_ERROR_STOP=1 "$target_url" -c 'SELECT current_database()')
[[ $connected_database == "$target_database" ]] || fail 'target connection did not select the newly created database'

pg_restore --exit-on-error --no-owner --no-privileges --dbname="$target_url" "$backup"
trap - EXIT HUP INT TERM
printf 'Backup restored into newly created database: %s\n' "$target_database"
