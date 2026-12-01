#!/usr/bin/env bash
# Prepare private host-side files mounted read-only by the Core container.
set -euo pipefail
umask 077

script_directory=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
repository_root=$(cd -- "$script_directory/.." && pwd -P)
secret_directory="$repository_root/.secrets"

mkdir -p -- "$secret_directory"
chmod 700 -- "$secret_directory"
for name in bootstrap-username bootstrap-password; do
  secret_file="$secret_directory/$name"
  [[ -e $secret_file ]] || : >"$secret_file"
  [[ -f $secret_file && ! -L $secret_file ]] || {
    printf 'prepare-bootstrap-secrets: refusing non-regular file: %s\n' "$secret_file" >&2
    exit 1
  }
  # Only the owner can traverse .secrets on the host. The file's read bit for
  # other users is needed by the non-root container UID on the bind mount.
  chmod 644 -- "$secret_file"
done

printf 'Prepared private bootstrap secret files under %s/.secrets\n' "$repository_root"
