#!/usr/bin/env bash
# Create an atomic PostgreSQL custom-format backup and its SHA-256 manifest.
set -euo pipefail
umask 077

usage() {
  cat <<'EOF'
Usage: DATABASE_URL=postgresql://... scripts/postgres-backup.sh OUTPUT.dump

Creates OUTPUT.dump (pg_dump custom format) and OUTPUT.dump.sha256.  The output
and manifest must not already exist.  DATABASE_URL is read from the environment
and is never printed.
EOF
}

fail() {
  printf 'postgres-backup: %s\n' "$*" >&2
  exit 1
}

[[ ${1:-} != --help && ${1:-} != -h ]] || { usage; exit 0; }
[[ $# -eq 1 ]] || { usage >&2; exit 2; }
[[ -n ${DATABASE_URL:-} ]] || fail 'DATABASE_URL must be set'
command -v pg_dump >/dev/null 2>&1 || fail 'pg_dump is required'
command -v sha256sum >/dev/null 2>&1 || fail 'sha256sum is required'

output=$1
manifest="${output}.sha256"
directory=$(dirname -- "$output")
filename=$(basename -- "$output")

[[ -d $directory ]] || fail "output directory does not exist: $directory"
[[ -n $filename && $filename != . && $filename != .. ]] || fail 'output must name a file'
[[ $filename != *$'\n'* && $filename != *$'\r'* ]] || fail 'output filename must not contain a newline'
[[ ! -e $output && ! -L $output ]] || fail "refusing to overwrite existing output: $output"
[[ ! -e $manifest && ! -L $manifest ]] || fail "refusing to overwrite existing manifest: $manifest"

dump_tmp=$(mktemp "$directory/.${filename}.tmp.XXXXXX")
manifest_tmp=''
published_dump=0
cleanup() {
  rm -f -- "$dump_tmp"
  [[ -z $manifest_tmp ]] || rm -f -- "$manifest_tmp"
  # Only remove a path after this process successfully published it.
  [[ $published_dump -eq 0 ]] || rm -f -- "$output"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# pg_dump writes to a private temporary file.  ln(1) publishes without replacing
# an existing file, so a concurrent invocation cannot overwrite a backup.
pg_dump --format=custom --file="$dump_tmp" --no-owner --no-privileges "$DATABASE_URL"
chmod 600 -- "$dump_tmp"
checksum=$(sha256sum -- "$dump_tmp" | awk '{print $1}')
[[ $checksum =~ ^[[:xdigit:]]{64}$ ]] || fail 'could not calculate SHA-256 checksum'

manifest_tmp=$(mktemp "$directory/.${filename}.sha256.tmp.XXXXXX")
chmod 600 -- "$manifest_tmp"
{
  printf '%s\n' '# Marron PostgreSQL backup manifest v1'
  printf '%s\n' 'format=pg_dump-custom'
  printf 'file=%s\n' "$filename"
  printf 'sha256=%s\n' "$checksum"
} >"$manifest_tmp"

ln -- "$dump_tmp" "$output" || fail "refusing to overwrite existing output: $output"
published_dump=1
ln -- "$manifest_tmp" "$manifest" || fail "refusing to overwrite existing manifest: $manifest"

rm -f -- "$dump_tmp" "$manifest_tmp"
published_dump=0
trap - EXIT HUP INT TERM
printf 'Backup created: %s\nManifest created: %s\n' "$output" "$manifest"
