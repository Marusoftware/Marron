#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${ROOT}/target/license-compliance/images"
PROJECT_NAME="${COMPOSE_PROJECT_NAME:-$(basename -- "${ROOT}" | tr '[:upper:]' '[:lower:]')}"

for command_name in docker syft; do
  if ! command -v "${command_name}" >/dev/null 2>&1; then
    echo "Required command '${command_name}' is missing." >&2
    if [[ "${command_name}" == "syft" ]]; then
      echo "Install Syft from https://github.com/anchore/syft/releases." >&2
    else
      echo "Install Docker Engine and make its daemon available to the current user." >&2
    fi
    exit 2
  fi
done

SYFT_VERSION="$(syft version | sed -nE 's/^[[:space:]]*Version:[[:space:]]*([0-9]+\.[0-9]+\.[0-9]+).*$/\1/p' | head -1)"
if [[ -z "${SYFT_VERSION}" ]] || ! python3 - "${SYFT_VERSION}" <<'PY'
import sys
try:
    current = tuple(int(part) for part in sys.argv[1].split("."))
except ValueError:
    raise SystemExit(1)
raise SystemExit(0 if current >= (1, 58, 0) else 1)
PY
then
  echo "Syft 1.58.0 or newer is required. Detected '${SYFT_VERSION:-unknown}'." >&2
  exit 2
fi

mkdir -p "${OUT}"
PROJECT_VERSION="$(python3 -c 'import sys,tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["package"]["version"])' "${ROOT}/Cargo.toml")"
SOURCE_FINGERPRINT="$(PYTHONPATH="${ROOT}/scripts" python3 -c 'import license_compliance; print(license_compliance.container_source_fingerprint())')"
COMPOSE_ARGS=(--project-name "${PROJECT_NAME}" -f "${ROOT}/compose.yaml")
COMPOSE_CONFIG="$(docker compose "${COMPOSE_ARGS[@]}" config --format json)"
image_for_service() {
  local service="$1"
  printf '%s' "${COMPOSE_CONFIG}" | python3 -c '
import json,sys
data=json.load(sys.stdin)
service=data["services"][sys.argv[1]]
print(service.get("image") or (data.get("name", "marron") + "-" + sys.argv[1]))
' "${service}"
}
CORE_IMAGE="$(image_for_service core)"
WEB_IMAGE="$(image_for_service web)"
DB_IMAGE="$(image_for_service db)"

stamp_sbom() {
  local sbom_path="$1" scope="$2" image_ref="$3" image_id="$4"
  python3 - "${sbom_path}" "${PROJECT_VERSION}" "${scope}" "${image_ref}" "${image_id}" "${SOURCE_FINGERPRINT}" <<'PY'
import datetime
import json
import sys

path, version, scope, image_ref, image_id, source_fingerprint = sys.argv[1:]
with open(path, encoding="utf-8") as handle:
    bom = json.load(handle)
metadata = bom.setdefault("metadata", {})
metadata["timestamp"] = datetime.datetime.now(datetime.timezone.utc).replace(
    microsecond=0
).isoformat().replace("+00:00", "Z")
component = metadata.setdefault("component", {})
properties = component.setdefault("properties", [])
values = {
    "marron:target-version": version,
    "marron:dependency-scope": scope,
    "marron:source-image": image_ref,
    "marron:image-id": image_id,
    "marron:source-tree-sha256": source_fingerprint,
}
for key, value in values.items():
    properties[:] = [item for item in properties if item.get("name") != key]
    properties.append({"name": key, "value": value})
with open(path, "w", encoding="utf-8") as handle:
    json.dump(bom, handle, ensure_ascii=False, indent=2)
    handle.write("\n")
PY
}

echo "Building Marron application images from the checked-in Dockerfiles..."
docker compose "${COMPOSE_ARGS[@]}" build --pull core web
docker compose "${COMPOSE_ARGS[@]}" pull db

for service in core web db; do
  case "${service}" in
    core) image_ref="${CORE_IMAGE}" ;;
    web) image_ref="${WEB_IMAGE}" ;;
    db) image_ref="${DB_IMAGE}" ;;
  esac
  image_id="$(docker image inspect "${image_ref}" --format '{{.Id}}' 2>/dev/null || true)"
  if [[ -z "${image_id}" ]]; then
    echo "Could not resolve built image '${image_ref}' for compose service '${service}'." >&2
    exit 1
  fi
  echo "Scanning compose service ${service} (${image_ref}, ${image_id})..."
  sbom_path="${OUT}/${service}.cdx.json"
  syft "${image_id}" -o cyclonedx-json="${sbom_path}"
  stamp_sbom "${sbom_path}" "runtime-image:${service}" "${image_ref}" "${image_id}"
done

declare -A base_image_scopes=()
for dockerfile in "${ROOT}/Dockerfile" "${ROOT}/frontend/Dockerfile"; do
  mapfile -t stage_images < <(
    awk 'toupper($1) == "FROM" { if ($2 ~ /^--platform=/) print $3; else print $2 }' "${dockerfile}"
  )
  for ((index = 0; index < ${#stage_images[@]}; index++)); do
    image="${stage_images[$index]}"
    if [[ "${image}" == *'$'* ]]; then
      echo "Unresolved ARG/variable in FROM reference '${image}' in ${dockerfile}. Pin or resolve the image before scanning." >&2
      exit 2
    fi
    if (( index == ${#stage_images[@]} - 1 )); then
      scope="runtime-base-image-reference"
    else
      scope="build-only-base-image"
    fi
    if [[ "${base_image_scopes[${image}]:-}" != "runtime-base-image-reference" ]]; then
      base_image_scopes["${image}"]="${scope}"
    fi
  done
done

# Builder and final-stage base images are derived from the Dockerfiles so a
# later base-image change cannot silently bypass the inventory.
while IFS= read -r image; do
  [[ -n "${image}" ]] || continue
  safe_name="${image//[:\/]/_}"
  docker pull "${image}"
  echo "Scanning Dockerfile base image ${image}..."
  image_id="$(docker image inspect "${image}" --format '{{.Id}}')"
  sbom_path="${OUT}/base-${safe_name}.cdx.json"
  syft "${image_id}" -o cyclonedx-json="${sbom_path}"
  scope="${base_image_scopes[${image}]}"
  stamp_sbom "${sbom_path}" "${scope}" "${image}" "${image_id}"
done < <(printf '%s\n' "${!base_image_scopes[@]}" | sort)

FINAL_SOURCE_FINGERPRINT="$(PYTHONPATH="${ROOT}/scripts" python3 -c 'import license_compliance; print(license_compliance.container_source_fingerprint())')"
if [[ "${FINAL_SOURCE_FINGERPRINT}" != "${SOURCE_FINGERPRINT}" ]]; then
  echo "Container build inputs changed while images were being scanned. Discard these SBOMs and rerun the scan." >&2
  exit 1
fi

echo "Container SBOMs written to ${OUT}"
