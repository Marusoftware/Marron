#!/usr/bin/env python3
"""Local license policy, CycloneDX SBOM, and third-party notice tooling."""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import fnmatch
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

try:
    import yaml
except ImportError:  # pragma: no cover - exercised by the missing-tool message
    yaml = None


ROOT = Path(__file__).resolve().parents[1]
POLICY_FILE = ROOT / "config" / "license-policy.json"
EXCEPTIONS_FILE = ROOT / "config" / "license-exceptions.json"
DENY_FILE = ROOT / "deny.toml"
FRONTEND = ROOT / "frontend"
OUTPUT_ROOT = ROOT / "target" / "license-compliance"
UTC = dt.timezone.utc
STATUS_ORDER = {"allowed": 0, "review": 1, "unknown": 2, "forbidden": 3}
SPDX_TOKEN = re.compile(r"\s*(\(|\)|[A-Za-z0-9][A-Za-z0-9.+:-]*)")
PURL_TYPE = re.compile(r"^[a-z][a-z0-9.+-]*$")
LICENSE_TEXT_NAMES = {
    "license", "license.txt", "license.md", "licence", "licence.txt", "licence.md",
    "copying", "copying.txt", "copying.md", "notice", "notice.txt", "notice.md",
    "license-mit", "license-apache", "copying.lesser",
}
SPDX_ALIASES = {
    "Apache 2.0": "Apache-2.0",
    "Expat": "MIT",
    "MIT/X11": "MIT",
    "X11": "MIT",
}


class ComplianceError(RuntimeError):
    pass


def utc_now() -> dt.datetime:
    return dt.datetime.now(UTC).replace(microsecond=0)


def utc_text(value: dt.datetime | None = None) -> str:
    return (value or utc_now()).isoformat().replace("+00:00", "Z")


def load_json(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ComplianceError(f"Cannot read {path}: {exc}") from exc


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def command_output(command: list[str], *, cwd: Path = ROOT, env: dict[str, str] | None = None) -> str:
    try:
        completed = subprocess.run(
            command,
            cwd=cwd,
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
    except FileNotFoundError as exc:
        raise ComplianceError(f"Required command is unavailable: {command[0]}") from exc
    if completed.returncode != 0:
        details = (completed.stderr or completed.stdout).strip()
        raise ComplianceError(
            f"Command failed ({completed.returncode}): {' '.join(command)}\n{details[-5000:]}"
        )
    return completed.stdout


def check_commands(names: list[str]) -> list[str]:
    return [name for name in names if shutil.which(name) is None]


def print_tool_help(missing: list[str]) -> None:
    if not missing:
        return
    print("Missing required tools: " + ", ".join(missing), file=sys.stderr)
    print("Install the local audit tools with:", file=sys.stderr)
    print("  Rust: cargo install cargo-deny --version 0.22.3 --locked", file=sys.stderr)
    print("  Python: python3 -m pip install --user PyYAML", file=sys.stderr)
    print("  Frontend package manager: corepack enable && corepack prepare pnpm@10.30.3 --activate", file=sys.stderr)
    print("SBOM tools are documented separately in docs/license-compliance.md.", file=sys.stderr)


def cargo_metadata() -> dict[str, Any]:
    if yaml is None:
        raise ComplianceError("PyYAML is required. Install it with 'python3 -m pip install --user PyYAML'.")
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(OUTPUT_ROOT / "cargo-target")
    raw = command_output(
        [
            "cargo", "metadata", "--manifest-path", str(ROOT / "Cargo.toml"),
            "--format-version", "1", "--all-features", "--locked", "--offline",
        ],
        env=env,
    )
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ComplianceError(f"cargo metadata returned invalid JSON: {exc}") from exc


def cargo_graph(metadata: dict[str, Any]) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    packages = {package["id"]: package for package in metadata.get("packages", [])}
    nodes = {node["id"]: node for node in metadata.get("resolve", {}).get("nodes", [])}
    return packages, nodes


def cargo_runtime_ids(metadata: dict[str, Any]) -> set[str]:
    packages, nodes = cargo_graph(metadata)
    root_id = metadata.get("resolve", {}).get("root")
    if not root_id or root_id not in nodes:
        raise ComplianceError("cargo metadata did not identify the root package")
    included: set[str] = set()
    visited: set[str] = set()
    pending = [root_id]
    while pending:
        current = pending.pop()
        if current in visited:
            continue
        visited.add(current)
        for dependency in nodes.get(current, {}).get("deps", []):
            package_id = dependency.get("pkg")
            if not package_id or package_id == root_id:
                continue
            kinds = dependency.get("dep_kinds") or [{"kind": None}]
            # The root package's dev-dependencies are used for tests only.
            if not any(kind.get("kind") in (None, "normal") for kind in kinds):
                continue
            package = packages.get(package_id, {})
            if any("proc-macro" in target.get("kind", []) for target in package.get("targets", [])):
                continue
            included.add(package_id)
            pending.append(package_id)
    return included


def cargo_shortest_path(metadata: dict[str, Any], target_id: str) -> list[str]:
    packages, nodes = cargo_graph(metadata)
    root_id = metadata.get("resolve", {}).get("root")
    if not root_id or target_id not in packages:
        return []
    previous: dict[str, str | None] = {root_id: None}
    pending = [root_id]
    while pending:
        current = pending.pop(0)
        if current == target_id:
            break
        for dependency in nodes.get(current, {}).get("deps", []):
            package_id = dependency.get("pkg")
            if package_id and package_id not in previous:
                previous[package_id] = current
                pending.append(package_id)
    if target_id not in previous:
        return []
    path = []
    current: str | None = target_id
    while current is not None:
        package = packages.get(current, {})
        path.append(f"{package.get('name', current)}@{package.get('version', '?')}")
        current = previous[current]
    return list(reversed(path))


def tokenize_spdx(expression: str) -> list[str]:
    tokens: list[str] = []
    position = 0
    while position < len(expression):
        match = SPDX_TOKEN.match(expression, position)
        if not match:
            if expression[position:].strip() == "":
                break
            raise ValueError(f"Unexpected SPDX syntax at: {expression[position:position + 32]!r}")
        token = match.group(1)
        tokens.append(token)
        position = match.end()
    return tokens


class SpdxParser:
    def __init__(self, expression: str):
        self.tokens = tokenize_spdx(expression)
        self.index = 0

    def peek(self) -> str | None:
        return self.tokens[self.index] if self.index < len(self.tokens) else None

    def take(self) -> str:
        token = self.peek()
        if token is None:
            raise ValueError("Unexpected end of SPDX expression")
        self.index += 1
        return token

    def parse(self) -> Any:
        node = self.parse_or()
        if self.peek() is not None:
            raise ValueError(f"Unexpected SPDX token: {self.peek()}")
        return node

    def parse_or(self) -> Any:
        node = self.parse_and()
        while (self.peek() or "").upper() == "OR":
            self.take()
            node = ("OR", node, self.parse_and())
        return node

    def parse_and(self) -> Any:
        node = self.parse_with()
        while (self.peek() or "").upper() == "AND":
            self.take()
            node = ("AND", node, self.parse_with())
        return node

    def parse_with(self) -> Any:
        node = self.parse_atom()
        if (self.peek() or "").upper() == "WITH":
            self.take()
            if node[0] != "ID":
                raise ValueError("SPDX WITH must follow one license identifier")
            exception = self.take()
            if exception in {"(", ")"} or exception.upper() in {"AND", "OR", "WITH"}:
                raise ValueError("SPDX WITH must be followed by one exception identifier")
            node = ("WITH", node, ("ID", exception))
        return node

    def parse_atom(self) -> Any:
        token = self.take()
        if token == "(":
            node = self.parse_or()
            if self.take() != ")":
                raise ValueError("Missing closing parenthesis in SPDX expression")
            return ("GROUP", node)
        if token == ")" or token.upper() in {"AND", "OR", "WITH"}:
            raise ValueError(f"Unexpected SPDX operator: {token}")
        return ("ID", token)


def normalize_legacy_spdx_expression(expression: str) -> str:
    """Normalize unambiguous slash-separated SPDX choices used by old Cargo manifests."""
    if "/" not in expression:
        return expression
    parts = [part.strip() for part in re.split(r"\s*/\s*", expression)]
    if len(parts) < 2 or any(not part for part in parts):
        return expression
    try:
        for part in parts:
            SpdxParser(part).parse()
    except ValueError:
        return expression
    return " OR ".join(parts)


def normalize_license(value: Any) -> str | None:
    if isinstance(value, str):
        value = value.strip()
        return value or None
    if isinstance(value, dict):
        candidate = value.get("type") or value.get("name")
        return normalize_license(candidate)
    if isinstance(value, list):
        items = [normalize_license(item) for item in value]
        items = [item for item in items if item]
        return " OR ".join(items) if items else None
    return None


def is_forbidden_identifier(identifier: str, policy: dict[str, Any]) -> bool:
    upper = identifier.upper()
    for family in policy.get("forbidden_families", ["GPL", "AGPL", "SSPL"]):
        family = str(family).upper()
        if upper == family or upper.startswith(family + "-"):
            return True
    return False


def combine_status(operator: str, left: str, right: str) -> str:
    if operator == "OR":
        return min((left, right), key=lambda value: STATUS_ORDER[value])
    return max((left, right), key=lambda value: STATUS_ORDER[value])


def evaluate_spdx(expression: str | None, policy: dict[str, Any]) -> tuple[str, str]:
    if not expression:
        return "unknown", "No license metadata was supplied"
    original_expression = expression.strip()
    aliases = policy.get("aliases", SPDX_ALIASES)
    expression = aliases.get(original_expression, original_expression)
    expression = normalize_legacy_spdx_expression(expression)
    allowed = set(policy.get("allowed", []))
    review = set(policy.get("review", []))
    try:
        tree = SpdxParser(expression).parse()
    except ValueError as exc:
        # Legacy Cargo expressions such as MIT/Apache-2.0 are ambiguous but
        # have historically represented a choice. Keep them under review.
        return "unknown", f"Invalid or non-standard SPDX expression: {exc}"

    def visit(node: Any) -> tuple[str, str]:
        if node[0] == "GROUP":
            return visit(node[1])
        if node[0] == "ID":
            identifier = node[1]
            if is_forbidden_identifier(identifier, policy):
                return "forbidden", identifier
            if identifier in allowed:
                return "allowed", identifier
            if identifier in review:
                return "review", identifier
            return "review", f"Unapproved identifier {identifier}"
        if node[0] == "WITH":
            base = node[1][1]
            exception = node[2][1]
            full_expression = f"{base} WITH {exception}"
            status, detail = visit(node[1])
            if status == "forbidden":
                return status, f"{detail} WITH {exception}"
            if full_expression in allowed:
                return "allowed", full_expression
            if status == "allowed":
                return "review", f"Unapproved SPDX exception clause {full_expression}"
            return status, f"{detail} WITH {exception}"
        left_status, left_detail = visit(node[1])
        right_status, right_detail = visit(node[2])
        status = combine_status(node[0], left_status, right_status)
        if node[0] == "OR" and status == "allowed":
            detail = f"permitted alternative in ({left_detail} OR {right_detail})"
        else:
            detail = f"{left_detail} {node[0]} {right_detail}"
        return status, detail

    status, detail = visit(tree)
    if original_expression != expression:
        detail = f"normalized legacy license expression {original_expression!r} as {expression}: {detail}"
    return status, detail


def evaluate_cargo_packages(
    metadata: dict[str, Any], policy: dict[str, Any], exceptions: list[dict[str, str]],
    runtime_ids: set[str],
) -> list[dict[str, Any]]:
    packages, _nodes = cargo_graph(metadata)
    findings: list[dict[str, Any]] = []
    for package_id, package in packages.items():
        if not package.get("source"):
            continue
        expression = normalize_license(package.get("license"))
        status, detail = evaluate_spdx(expression, policy)
        exception = find_exception(
            exceptions, "cargo", package["name"], package["version"], expression or ""
        )
        if exception:
            status = "allowed"
            detail = f"explicit exception: {exception['reason']}"
        if status == "allowed":
            continue
        path = cargo_shortest_path(metadata, package_id)
        findings.append({
            "name": package["name"],
            "version": package["version"],
            "license": expression,
            "status": status,
            "detail": detail,
            "dependency_scope": "runtime" if package_id in runtime_ids else "development/build-or-target-specific",
            "dependency_type": "direct" if len(path) == 2 else "transitive" if len(path) > 2 else "locked-or-unresolved",
            "dependency_path": path,
            "metadata_error": "Cargo package metadata has no SPDX license expression" if not expression else None,
        })
    findings.sort(key=lambda item: (STATUS_ORDER[item["status"]], item["name"], item["version"]))
    return findings


def validate_exceptions(exceptions: dict[str, Any]) -> list[dict[str, str]]:
    entries = exceptions.get("exceptions", [])
    if not isinstance(entries, list):
        raise ComplianceError("config/license-exceptions.json must contain an 'exceptions' array")
    validated: list[dict[str, str]] = []
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise ComplianceError(f"License exception #{index + 1} must be an object")
        required = ("ecosystem", "name", "version", "license", "reason")
        values = {key: str(entry.get(key, "")).strip() for key in required}
        missing = [key for key, value in values.items() if not value]
        if missing:
            raise ComplianceError(f"License exception #{index + 1} is missing: {', '.join(missing)}")
        if values["ecosystem"] not in {"cargo", "npm"} and not PURL_TYPE.fullmatch(values["ecosystem"]):
            raise ComplianceError(f"License exception #{index + 1} has invalid ecosystem {values['ecosystem']!r}")
        if any(character in values["version"] for character in "*<>=|, "):
            raise ComplianceError(f"License exception #{index + 1} must name one exact version")
        if values["ecosystem"] in {"cargo", "npm"} and values["version"].startswith(("^", "~")):
            raise ComplianceError(f"License exception #{index + 1} must use an exact {values['ecosystem']} version")
        validated.append(values)
    return validated


def find_exception(
    exceptions: list[dict[str, str]], ecosystem: str, name: str, version: str, license_expression: str
) -> dict[str, str] | None:
    for entry in exceptions:
        if (
            entry["ecosystem"] == ecosystem
            and entry["name"] == name
            and entry["version"] == version
            and entry["license"] == license_expression
        ):
            return entry
    return None


def validate_npm_exceptions(
    exceptions: list[dict[str, str]], records: list[dict[str, Any]]
) -> list[str]:
    errors: list[str] = []
    for entry in exceptions:
        if entry["ecosystem"] != "npm":
            continue
        matches = [record for record in records
                   if record["name"] == entry["name"] and record["version"] == entry["version"]]
        if len(matches) != 1:
            errors.append(f"Exception does not match exactly one npm package: {entry['name']}@{entry['version']}")
        elif matches[0].get("license") != entry["license"]:
            errors.append(
                f"Exception license mismatch for npm {entry['name']}@{entry['version']}: "
                f"recorded {entry['license']!r}, package metadata declares {matches[0].get('license')!r}"
            )
    return errors


def parse_pnpm_package_key(key: str) -> tuple[str, str] | None:
    key = key.strip().strip("'\"")
    if key.startswith("/"):
        key = key[1:]
    # Peer-qualified snapshot keys put additional @ characters after the
    # package version, so determine the package identity before that suffix.
    base_key = key.split("(", 1)[0]
    split_at = base_key.rfind("@")
    if split_at <= 0 or split_at == len(base_key) - 1:
        return None
    name, version = base_key[:split_at], base_key[split_at + 1:]
    # The packages section contains the base package version. Peer suffixes
    # belong to snapshots and are deliberately not part of this identity.
    return name, version


def parse_pnpm_lock(path: Path) -> dict[str, Any]:
    if yaml is None:
        raise ComplianceError("PyYAML is required. Install it with 'python3 -m pip install --user PyYAML'.")
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ComplianceError(f"Could not parse {path}: {exc}") from exc
    if not isinstance(data, dict) or not isinstance(data.get("packages"), dict):
        raise ComplianceError(f"{path} does not contain a pnpm packages section")
    return data


def pnpm_package_records(lock: dict[str, Any]) -> list[dict[str, Any]]:
    packages: list[dict[str, Any]] = []
    for raw_key, metadata in lock.get("packages", {}).items():
        parsed = parse_pnpm_package_key(str(raw_key))
        if not parsed:
            continue
        name, version = parsed
        packages.append({"name": name, "version": version, "lock_key": str(raw_key), "metadata": metadata or {}})
    return packages


def snapshot_key_lookup(lock: dict[str, Any]) -> dict[tuple[str, str], list[str]]:
    lookup: dict[tuple[str, str], list[str]] = {}
    for key in (lock.get("snapshots") or {}):
        parsed = parse_pnpm_package_key(str(key))
        if parsed:
            lookup.setdefault(parsed, []).append(str(key))
    return lookup


def resolve_snapshot(name: str, reference: Any, lookup: dict[tuple[str, str], list[str]]) -> str | None:
    if isinstance(reference, dict):
        reference = reference.get("version") or reference.get("specifier")
    if not isinstance(reference, str):
        return None
    reference = reference.strip()
    exact_peer_key = f"{name}@{reference}"
    if any(exact_peer_key in keys for keys in lookup.values()):
        return exact_peer_key
    exact = lookup.get((name, reference))
    if exact:
        return exact[0] if len(exact) == 1 else None
    # Resolve a base version only when it has one unambiguous snapshot.
    candidates = [key for (candidate_name, version), keys in lookup.items()
                  if candidate_name == name and reference.startswith(version) for key in keys]
    return candidates[0] if len(candidates) == 1 else None


def pnpm_runtime_and_dev(lock: dict[str, Any]) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    snapshots = lock.get("snapshots") or {}
    importer = (lock.get("importers") or {}).get(".", {})
    lookup = snapshot_key_lookup(lock)

    def walk(sections: tuple[str, ...]) -> set[tuple[str, str]]:
        pending: list[str] = []
        for section in sections:
            for name, reference in (importer.get(section) or {}).items():
                key = resolve_snapshot(str(name), reference, lookup)
                if key:
                    pending.append(key)
        visited: set[str] = set()
        result: set[tuple[str, str]] = set()
        while pending:
            key = pending.pop()
            if key in visited:
                continue
            visited.add(key)
            parsed = parse_pnpm_package_key(key)
            if parsed:
                result.add(parsed)
            node = snapshots.get(key) or {}
            if isinstance(node, dict):
                for section in ("dependencies", "optionalDependencies"):
                    for name, reference in (node.get(section) or {}).items():
                        child = resolve_snapshot(str(name), reference, lookup)
                        if child:
                            pending.append(child)
        return result

    runtime = walk(("dependencies", "optionalDependencies"))
    development = walk(("devDependencies",)) - runtime
    return runtime, development


def pnpm_shortest_path(lock: dict[str, Any], target: tuple[str, str]) -> list[str]:
    snapshots = lock.get("snapshots") or {}
    importer = (lock.get("importers") or {}).get(".", {})
    lookup = snapshot_key_lookup(lock)
    pending: list[tuple[str, list[str]]] = []
    for section in ("dependencies", "devDependencies", "optionalDependencies"):
        for name, reference in (importer.get(section) or {}).items():
            key = resolve_snapshot(str(name), reference, lookup)
            if key:
                pending.append((key, [f"{name}@{target_version_from_reference(reference)}"]))
    visited: set[str] = set()
    while pending:
        key, path = pending.pop(0)
        if key in visited:
            continue
        visited.add(key)
        identity = parse_pnpm_package_key(key)
        if identity == target:
            return path
        node = snapshots.get(key) or {}
        if not isinstance(node, dict):
            continue
        for section in ("dependencies", "optionalDependencies"):
            for name, reference in (node.get(section) or {}).items():
                child = resolve_snapshot(str(name), reference, lookup)
                if child:
                    pending.append((child, path + [f"{name}@{target_version_from_reference(reference)}"]))
    return []


def target_version_from_reference(reference: Any) -> str:
    if isinstance(reference, dict):
        reference = reference.get("version") or reference.get("specifier") or "?"
    return str(reference).split("(", 1)[0]


def cache_root() -> Path:
    base = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache"))
    return base / "marron-license-compliance" / "npm"


def package_metadata_cache_path(name: str, version: str) -> Path:
    digest = hashlib.sha256(f"{name}@{version}".encode()).hexdigest()
    return cache_root() / f"{digest}.json"


def local_npm_package_metadata(name: str, version: str) -> dict[str, Any] | None:
    store = FRONTEND / "node_modules" / ".pnpm"
    if not store.is_dir():
        return None
    for candidate in store.glob("*/node_modules/**/package.json"):
        try:
            package = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if package.get("name") == name and str(package.get("version")) == version:
            return package
    return None


def fetch_npm_package_metadata(
    record: dict[str, Any], *, allow_network: bool
) -> tuple[dict[str, Any], str | None]:
    name, version = record["name"], record["version"]
    cache_path = package_metadata_cache_path(name, version)
    if cache_path.is_file():
        try:
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
            return record | {"registry_metadata": cached}, None
        except (OSError, json.JSONDecodeError):
            pass
    local = local_npm_package_metadata(name, version)
    if local is not None:
        return record | {"registry_metadata": local}, None
    if not allow_network:
        return record, "no cached registry or installed package metadata"

    encoded_name = urllib.parse.quote(name, safe="@")
    encoded_version = urllib.parse.quote(version, safe="")
    url = f"https://registry.npmjs.org/{encoded_name}/{encoded_version}"
    request = urllib.request.Request(url, headers={"User-Agent": "Marron-License-Compliance/1.0"})
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            metadata = json.loads(response.read().decode("utf-8"))
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(json.dumps(metadata, ensure_ascii=False), encoding="utf-8")
        return record | {"registry_metadata": metadata}, None
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
        return record, f"registry metadata unavailable: {exc}"


def enrich_npm_records(
    records: list[dict[str, Any]], *, allow_network: bool
) -> list[dict[str, Any]]:
    enriched: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(fetch_npm_package_metadata, record, allow_network=allow_network)
                   for record in records]
        for future in concurrent.futures.as_completed(futures):
            record, error = future.result()
            if error:
                record["metadata_error"] = error
            metadata = record.get("registry_metadata") or {}
            record["license"] = normalize_license(metadata.get("license"))
            if not record["license"] and metadata.get("licenses"):
                record["license"] = normalize_license(metadata.get("licenses"))
            record["homepage"] = metadata.get("homepage")
            repository = metadata.get("repository")
            if isinstance(repository, dict):
                repository = repository.get("url")
            record["repository"] = repository
            enriched.append(record)
    enriched.sort(key=lambda item: (item["name"], item["version"]))
    return enriched


def build_cargo_deny_config(
    exceptions: list[dict[str, str]], cargo_packages: dict[str, dict[str, Any]]
) -> tuple[str, list[str]]:
    config = DENY_FILE.read_text(encoding="utf-8")
    validation_errors: list[str] = []
    for entry in exceptions:
        if entry["ecosystem"] != "cargo":
            continue
        matches = [package for package in cargo_packages.values()
                   if package.get("name") == entry["name"] and package.get("version") == entry["version"]]
        if len(matches) != 1:
            validation_errors.append(
                f"Exception does not match exactly one Cargo package: {entry['name']}@{entry['version']}"
            )
            continue
        actual = normalize_license(matches[0].get("license"))
        if actual != entry["license"]:
            validation_errors.append(
                f"Exception license mismatch for {entry['name']}@{entry['version']}: "
                f"recorded {entry['license']!r}, manifest declares {actual!r}"
            )
            continue
        config += (
            "\n[[licenses.exceptions]]\n"
            f"name = {json.dumps(entry['name'])}\n"
            f"version = {json.dumps('=' + entry['version'])}\n"
            f"allow = [{json.dumps(entry['license'])}]\n"
        )
    return config, validation_errors


def syft_license_expressions(component: dict[str, Any]) -> list[str]:
    expressions: list[str] = []
    for choice in component.get("licenses") or []:
        expression = choice.get("expression") if isinstance(choice, dict) else None
        if not expression and isinstance(choice, dict):
            license_data = choice.get("license") or {}
            if isinstance(license_data, dict):
                expression = license_data.get("id") or license_data.get("name")
        if expression:
            normalized = str(expression).strip()
            # Syft uses a content digest as a fallback identifier when it
            # cannot map a license text to a known SPDX or named license.
            if re.fullmatch(r"sha256:[0-9a-fA-F]{64}", normalized):
                continue
            if normalized.upper() in {"AND", "OR", "WITH"}:
                continue
            expressions.append(normalized)
    return sorted(set(item for item in expressions if item))


def purl_ecosystem(purl: str) -> str:
    if purl.startswith("pkg:deb/"):
        return "deb"
    if purl.startswith("pkg:apk/"):
        return "apk"
    return purl.split(":", 1)[0].removeprefix("pkg:") or "container"


def dockerfile_base_image_scopes() -> dict[str, str]:
    scopes: dict[str, str] = {}
    for dockerfile in (ROOT / "Dockerfile", FRONTEND / "Dockerfile"):
        if not dockerfile.is_file():
            continue
        stages: list[str] = []
        for line in dockerfile.read_text(encoding="utf-8").splitlines():
            match = re.match(r"^\s*FROM\s+(?:(?:--platform=\S+)\s+)?(\S+)", line, re.IGNORECASE)
            if match:
                stages.append(match.group(1))
        for index, image in enumerate(stages):
            if "$" in image:
                raise ComplianceError(
                    f"Unresolved build argument in FROM reference {image!r} in {dockerfile.relative_to(ROOT)}"
                )
            scope = "runtime-base-image-reference" if index == len(stages) - 1 else "build-only-base-image"
            if scopes.get(image) != "runtime-base-image-reference":
                scopes[image] = scope
    return scopes


def container_source_paths(root: Path = ROOT) -> list[Path]:
    """Return the files that can affect the checked-in container build contexts."""
    fixed_paths = (
        "Dockerfile", "frontend/Dockerfile", ".dockerignore", "frontend/.dockerignore",
        "compose.yaml", "Cargo.toml", "Cargo.lock",
        "frontend/package.json", "frontend/pnpm-lock.yaml",
    )
    paths = {root / item for item in fixed_paths if (root / item).is_file()}
    ignored_directories = {".git", "node_modules", "dist", ".svelte-kit", "target", "__pycache__"}
    for context_directory in (root / "src", root / "migrations", root / "frontend"):
        if not context_directory.is_dir():
            continue
        for candidate in context_directory.rglob("*"):
            if not candidate.is_file():
                continue
            relative_parts = candidate.relative_to(context_directory).parts
            if any(part in ignored_directories for part in relative_parts):
                continue
            if candidate.name.startswith("npm-debug.log"):
                continue
            paths.add(candidate)
    return sorted(paths, key=lambda path: path.relative_to(root).as_posix())


def container_source_fingerprint(root: Path = ROOT) -> str:
    """Hash container build inputs so a checkout with new mtimes stays verifiable."""
    digest = hashlib.sha256()
    for path in container_source_paths(root):
        digest.update(path.relative_to(root).as_posix().encode("utf-8"))
        digest.update(b"\0")
        digest.update(format(path.stat().st_mode & 0o777, "o").encode("ascii"))
        digest.update(b"\0")
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        digest.update(b"\0")
    return digest.hexdigest()


def container_audit_status(
    missing: list[str], runtime_findings: list[dict[str, Any]],
    build_findings: list[dict[str, Any]], exception_errors: list[str],
) -> str:
    return "fail" if missing or runtime_findings or build_findings or exception_errors else "pass"


def load_container_audit(
    policy: dict[str, Any], exceptions: list[dict[str, str]], project_version: str
) -> dict[str, Any]:
    image_dir = OUTPUT_ROOT / "images"
    runtime_files = {
        "core": ("core.cdx.json", "runtime-image:core"),
        "web": ("web.cdx.json", "runtime-image:web"),
        "db": ("db.cdx.json", "runtime-image:db"),
    }
    base_scopes = dockerfile_base_image_scopes()
    current_source_fingerprint = container_source_fingerprint()
    auxiliary_files = {
        f"base-{image.replace(':', '_').replace('/', '_')}": (
            f"base-{image.replace(':', '_').replace('/', '_')}.cdx.json", scope
        )
        for image, scope in base_scopes.items()
    }
    expected = runtime_files | auxiliary_files
    missing = [name for name, (filename, _scope) in expected.items() if not (image_dir / filename).is_file()]
    image_reports: dict[str, Any] = {}
    runtime_findings: list[dict[str, Any]] = []
    build_findings: list[dict[str, Any]] = []
    all_scanned_packages: list[dict[str, Any]] = []
    image_exception_errors: list[str] = []
    runtime_package_count = 0
    build_package_count = 0
    for image_name, (filename, expected_scope) in expected.items():
        path = image_dir / filename
        if not path.is_file():
            continue
        try:
            bom = load_bom(path)
        except ComplianceError as exc:
            missing.append(f"{image_name} (invalid SBOM: {exc})")
            continue
        metadata = bom.get("metadata") or {}
        metadata_component = metadata.get("component") or {}
        properties = {item.get("name"): item.get("value") for item in metadata_component.get("properties", [])}
        scope = properties.get("marron:dependency-scope", expected_scope)
        source_image = properties.get("marron:source-image")
        image_id = properties.get("marron:image-id")
        timestamp = metadata.get("timestamp")
        stale = properties.get("marron:source-tree-sha256") != current_source_fingerprint
        if properties.get("marron:target-version") != project_version:
            stale = True
        if scope != expected_scope or not source_image or not image_id:
            stale = True

        components = [component for component in bom.get("components", []) if component.get("purl")]
        if scope.startswith("runtime-image:"):
            runtime_package_count += len(components)
        elif scope == "build-only-base-image":
            build_package_count += len(components)
        dependency_nodes = {node.get("ref"): node for node in bom.get("dependencies", []) if node.get("ref")}
        referenced = {
            child for node in dependency_nodes.values()
            for child in node.get("dependsOn", [])
        }
        component_by_ref = {component.get("bom-ref"): component for component in components if component.get("bom-ref")}
        reverse_dependencies: dict[str, list[dict[str, Any]]] = {}
        for parent_ref, node in dependency_nodes.items():
            for child_ref in node.get("dependsOn", []):
                parent = component_by_ref.get(parent_ref)
                if parent:
                    reverse_dependencies.setdefault(child_ref, []).append(parent)

        image_findings: list[dict[str, Any]] = []
        for component in components:
            name = str(component.get("name") or "unknown")
            version = str(component.get("version") or "")
            purl = str(component.get("purl") or "")
            ecosystem = purl_ecosystem(purl)
            expressions = syft_license_expressions(component)
            if not expressions:
                expressions = [""]
            all_scanned_packages.append({
                "image": image_name,
                "scope": scope,
                "ecosystem": ecosystem,
                "name": name,
                "version": version,
                "licenses": expressions,
            })
            license_results = []
            for expression in expressions:
                if expression:
                    status, detail = evaluate_spdx(expression, policy)
                else:
                    status, detail = "unknown", "Syft did not identify a license expression"
                exception = find_exception(exceptions, ecosystem, name, version, expression)
                if exception:
                    status = "allowed"
                    detail = f"explicit exception: {exception['reason']}"
                license_results.append({"license": expression or None, "status": status, "detail": detail})
            overall_status = max((item["status"] for item in license_results), key=lambda value: STATUS_ORDER[value])
            if overall_status == "allowed":
                continue
            parents = reverse_dependencies.get(component.get("bom-ref"), [])
            finding = {
                "image": image_name,
                "source_image": source_image,
                "scope": scope,
                "name": name,
                "version": version or None,
                "ecosystem": ecosystem,
                "purl": purl,
                "status": overall_status,
                "license_evidence": license_results,
                "dependency_type": "transitive-image-package" if component.get("bom-ref") in referenced else "direct-image-package",
                "required_by": sorted({str(parent.get("name")) for parent in parents}),
                "distribution_scope": "present in the scanned image filesystem",
            }
            image_findings.append(finding)
            if scope.startswith("runtime-image:"):
                runtime_findings.append(finding)
            elif scope == "build-only-base-image":
                build_findings.append(finding)

        image_reports[image_name] = {
            "file": str(path.relative_to(ROOT)),
            "scope": scope,
            "source_image": source_image,
            "image_id": image_id,
            "generated_at": timestamp,
            "target_version": properties.get("marron:target-version"),
            "stale_or_incomplete_metadata": stale,
            "package_components": len(components),
            "findings": len(image_findings),
        }
        if stale:
            missing.append(f"{image_name} (SBOM is stale or missing required metadata)")

    # Every container exception must resolve to a package and one of its exact
    # license entries in the freshly scanned image SBOM set.
    for entry in exceptions:
        if entry["ecosystem"] in {"cargo", "npm"}:
            continue
        package_matches = [record for record in all_scanned_packages
                           if record["ecosystem"] == entry["ecosystem"] and record["name"] == entry["name"]
                           and record["version"] == entry["version"]]
        matches = [license_expression for record in package_matches for license_expression in record["licenses"]]
        if not package_matches:
            image_exception_errors.append(
                f"Exception does not match a scanned image package: {entry['ecosystem']} {entry['name']}@{entry['version']}"
            )
        elif entry["license"] not in matches:
            image_exception_errors.append(
                f"Exception license mismatch for {entry['ecosystem']} {entry['name']}@{entry['version']}"
            )

    return {
        "status": container_audit_status(missing, runtime_findings, build_findings, image_exception_errors),
        "required_images": len(expected),
        "scanned_images": len(image_reports),
        "source_tree_sha256": current_source_fingerprint,
        "missing_or_stale_images": missing,
        "runtime_package_components": runtime_package_count,
        "runtime_findings": runtime_findings,
        "build_only_package_components": build_package_count,
        "build_only_findings": build_findings,
        "images": image_reports,
        "exception_errors": image_exception_errors,
        "note": "Syft license findings are package metadata evidence. Multiple license entries can describe files under one source package and require source-level review before a legal conclusion.",
    }


def render_audit_markdown(report: dict[str, Any]) -> str:
    """Render every finding so the complete human-readable report is retained."""
    summary = report["summary"]
    lines = [
        "# Marron Local License Audit",
        "",
        f"- Generated at: {report['generated_at']}",
        f"- Target version: {report['project']['version']}",
        f"- Overall result: **{summary['status'].upper()}**",
        f"- Container source SHA-256: `{report['container_images']['source_tree_sha256']}`",
        "",
        "## Summary",
        "",
        "| Scope | Packages | Findings |",
        "| --- | ---: | ---: |",
        f"| Cargo | {summary['cargo_packages']} | {summary['cargo_errors']} |",
        f"| Frontend | {summary['frontend_packages']} | {summary['frontend_errors']} |",
        f"| Container runtime images | {summary['container_runtime_packages']} | {summary['container_runtime_findings']} |",
        f"| Container build-only images | {summary['container_build_only_packages']} | {summary['container_build_only_findings']} |",
        f"| Missing or stale image SBOMs | {summary['container_images_missing_or_stale']} | — |",
        f"| Invalid exceptions | {summary['exception_errors']} | — |",
        "",
        "## Cargo findings",
        "",
        "| Package | Version | License | Status | Scope | Dependency type | Dependency path |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]

    def cell(value: Any) -> str:
        return str(value if value not in (None, "") else "UNKNOWN").replace("|", "\\|").replace("\n", " ")

    cargo_findings = report["cargo"]["findings"]
    if cargo_findings:
        for item in cargo_findings:
            lines.append("| " + " | ".join(cell(value) for value in (
                item["name"], item["version"], item.get("license"), item["status"],
                item["dependency_scope"], item["dependency_type"], " → ".join(item.get("dependency_path", [])),
            )) + " |")
    else:
        lines.append("| None | — | — | — | — | — | — |")

    lines.extend([
        "",
        "## Cargo tool diagnostics",
        "",
    ])
    if report["cargo"]["diagnostics"]:
        for item in report["cargo"]["diagnostics"]:
            lines.append(f"- `{cell(item.get('code'))}` {cell(item.get('message'))}. Packages: {cell(', '.join(item.get('packages', [])))}.")
    else:
        lines.append("- None.")

    lines.extend([
        "",
        "## Frontend findings",
        "",
        "| Package | Version | License | Status | Scope | Dependency type | Dependency path |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ])
    frontend_findings = report["frontend"]["findings"]
    if frontend_findings:
        for item in frontend_findings:
            lines.append("| " + " | ".join(cell(value) for value in (
                item["name"], item["version"], item.get("license"), item["status"],
                item["dependency_scope"], item["dependency_type"], " → ".join(item.get("dependency_path", [])),
            )) + " |")
    else:
        lines.append("| None | — | — | — | — | — | — |")

    for title, finding_key in (
        ("Container runtime image findings", "runtime_findings"),
        ("Container build-only image findings", "build_only_findings"),
    ):
        lines.extend([
            "",
            f"## {title}",
            "",
            "| Image | Package | Version | License evidence | Status | Direct/transitive | Required by | Distribution scope |",
            "| --- | --- | --- | --- | --- | --- | --- | --- |",
        ])
        findings = report["container_images"][finding_key]
        if findings:
            for item in findings:
                evidence = ", ".join(
                    f"{entry.get('license') or 'UNKNOWN'} ({entry['status']})"
                    for entry in item.get("license_evidence", [])
                )
                lines.append("| " + " | ".join(cell(value) for value in (
                    item["image"], item["name"], item.get("version"), evidence, item["status"],
                    item["dependency_type"], ", ".join(item.get("required_by", [])),
                    item.get("distribution_scope"),
                )) + " |")
        else:
            lines.append("| None | — | — | — | — | — | — | — |")

    lines.extend(["", "## Image SBOM status", ""])
    for image_name, item in sorted(report["container_images"]["images"].items()):
        lines.append(
            f"- `{image_name}` — {item['package_components']} components, "
            f"{item['findings']} finding(s), image `{item.get('source_image')}`, "
            f"ID `{item.get('image_id')}`, scanned `{item.get('generated_at')}`, "
            f"scope `{item.get('scope')}`, stale `{item['stale_or_incomplete_metadata']}`."
        )
    if report["container_images"]["missing_or_stale_images"]:
        lines.extend(["", "Missing or stale image SBOMs"])
        lines.extend(f"- {item}" for item in report["container_images"]["missing_or_stale_images"])

    lines.extend(["", "## Exception validation", ""])
    if report["exception_errors"]:
        lines.extend(f"- {item}" for item in report["exception_errors"])
    else:
        lines.append("- No exception validation errors.")
    lines.extend(["", "See the JSON report for full metadata and machine-readable evidence.", ""])
    return "\n".join(lines)


def audit(args: argparse.Namespace) -> int:
    missing = check_commands(["cargo", "pnpm", "python3", "node"])
    if yaml is None:
        missing.append("python3-yaml (PyYAML)")
    if not shutil.which("cargo-deny"):
        try:
            command_output(["cargo", "deny", "--version"])
        except ComplianceError:
            missing.append("cargo-deny")
    if missing:
        print_tool_help(missing)
        return 2

    package_manager = str(load_json(FRONTEND / "package.json").get("packageManager", ""))
    expected_pnpm = package_manager.removeprefix("pnpm@").split("+", 1)[0]
    actual_pnpm = command_output(["pnpm", "--version"]).strip()
    if not expected_pnpm or actual_pnpm != expected_pnpm:
        raise ComplianceError(
            f"Frontend lockfile expects pnpm {expected_pnpm or '(no packageManager pin)'}, "
            f"but pnpm {actual_pnpm} is active. Activate the pinned version with Corepack."
        )
    deny_version = command_output(["cargo", "deny", "--version"])
    version_match = re.search(r"(\d+)\.(\d+)\.(\d+)", deny_version)
    if not version_match or tuple(map(int, version_match.groups())) < (0, 22, 3):
        raise ComplianceError(f"cargo-deny 0.22.3 or newer is required. Detected {deny_version.strip()!r}.")

    policy = load_json(POLICY_FILE)
    exception_entries = validate_exceptions(load_json(EXCEPTIONS_FILE))
    exception_errors: list[str] = []
    lock = parse_pnpm_lock(FRONTEND / "pnpm-lock.yaml")
    npm_records = pnpm_package_records(lock)
    if not npm_records:
        raise ComplianceError("No packages were found in frontend/pnpm-lock.yaml")
    runtime_npm, dev_npm = pnpm_runtime_and_dev(lock)
    npm_records = enrich_npm_records(npm_records, allow_network=not args.no_network)
    exception_errors.extend(validate_npm_exceptions(exception_entries, npm_records))
    optional_npm_count = len({(record["name"], record["version"]) for record in npm_records} - runtime_npm - dev_npm)

    metadata = cargo_metadata()
    cargo_packages, _ = cargo_graph(metadata)
    cargo_config, cargo_exception_errors = build_cargo_deny_config(exception_entries, cargo_packages)
    exception_errors.extend(cargo_exception_errors)
    if exception_errors:
        for error in exception_errors:
            print(f"EXCEPTION ERROR: {error}", file=sys.stderr)

    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="marron-deny-") as temporary:
        config_path = Path(temporary) / "deny.toml"
        config_path.write_text(cargo_config, encoding="utf-8")
        command = [
            "cargo", "deny", "--manifest-path", str(ROOT / "Cargo.toml"),
            "--config", str(config_path), "--all-features", "--locked", "--offline",
            "--format", "json", "check", "licenses",
        ]
        try:
            completed = subprocess.run(
                command, cwd=ROOT, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=False,
                env=os.environ | {"CARGO_TARGET_DIR": str(OUTPUT_ROOT / "cargo-target")},
            )
        except FileNotFoundError as exc:
            raise ComplianceError("cargo-deny is required. Install it with cargo install cargo-deny --locked.") from exc

    cargo_diagnostics: list[dict[str, Any]] = []
    diagnostic_output = completed.stdout + "\n" + completed.stderr
    for line in diagnostic_output.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("type") == "diagnostic" and item.get("fields", {}).get("severity") == "error":
            fields = item["fields"]
            affected = []
            for graph in fields.get("graphs", []):
                krate = graph.get("Krate", {})
                if krate.get("name"):
                    affected.append(f"{krate['name']}@{krate.get('version', '?')}")
            cargo_diagnostics.append({
                "code": fields.get("code"),
                "message": fields.get("message"),
                "license": next((label.get("span") for label in fields.get("labels", []) if label.get("span")), None),
                "packages": sorted(set(affected)),
            })

    # A missing expression is an explicit unresolved finding even if a future
    # cargo-deny version changes its diagnostic format.
    for package in cargo_packages.values():
        if package.get("source") and not normalize_license(package.get("license")):
            finding = {"code": "unknown-license", "message": "No license expression in Cargo metadata",
                       "license": None, "packages": [f"{package['name']}@{package['version']}"]}
            if finding not in cargo_diagnostics:
                cargo_diagnostics.append(finding)

    cargo_runtime = cargo_runtime_ids(metadata)
    cargo_findings = evaluate_cargo_packages(metadata, policy, exception_entries, cargo_runtime)
    for diagnostic in cargo_diagnostics:
        details = []
        for package_ref in diagnostic.get("packages", []):
            try:
                name, version = package_ref.rsplit("@", 1)
            except ValueError:
                continue
            matches = [(package_id, package) for package_id, package in cargo_packages.items()
                       if package.get("name") == name and package.get("version") == version]
            for package_id, package in matches:
                path = cargo_shortest_path(metadata, package_id)
                details.append({
                    "package": package_ref,
                    "dependency_type": "direct" if len(path) == 2 else "transitive" if path else "unresolved",
                    "runtime_graph": package_id in cargo_runtime,
                    "dependency_path": path,
                })
        diagnostic["dependency_details"] = details

    frontend_findings: list[dict[str, Any]] = []
    for record in npm_records:
        expression = record.get("license")
        status, detail = evaluate_spdx(expression, policy)
        exception = find_exception(
            exception_entries, "npm", record["name"], record["version"], expression or ""
        )
        if exception:
            status = "allowed"
            detail = f"explicit exception: {exception['reason']}"
        if status != "allowed":
            path = pnpm_shortest_path(lock, (record["name"], record["version"]))
            scope = (
                "runtime" if (record["name"], record["version"]) in runtime_npm else
                "development" if (record["name"], record["version"]) in dev_npm else "optional/platform"
            )
            frontend_findings.append({
                "name": record["name"], "version": record["version"],
                "license": expression, "status": status, "detail": detail,
                "dependency_scope": scope,
                "dependency_type": "direct" if len(path) == 1 else "transitive" if path else "locked-optional-or-unresolved",
                "dependency_path": path,
                "metadata_error": record.get("metadata_error"),
            })

    root_package = cargo_packages[metadata["resolve"]["root"]]
    container_report = load_container_audit(policy, exception_entries, root_package["version"])
    exception_errors.extend(container_report["exception_errors"])
    cargo_tool_messages = [
        line for line in completed.stderr.splitlines()
        if not line.lstrip().startswith("{")
    ]
    report = {
        "schema_version": 1,
        "generated_at": utc_text(),
        "project": {
            "name": root_package.get("name", "Marron"),
            "version": root_package.get("version", "unknown"),
        },
        "scope": {
            "rust": "Cargo.lock, all features, all resolved target-specific dependencies, runtime and development graph",
            "frontend": "frontend/pnpm-lock.yaml, all locked package variants including optional platform packages",
        },
        "summary": {
            "cargo_packages": len(cargo_packages) - 1,
            "cargo_errors": max(len(cargo_findings), len(cargo_diagnostics)),
            "frontend_packages": len(npm_records),
            "frontend_optional_packages": optional_npm_count,
            "frontend_errors": len(frontend_findings),
            "container_runtime_packages": container_report["runtime_package_components"],
            "container_runtime_findings": len(container_report["runtime_findings"]),
            "container_build_only_packages": container_report["build_only_package_components"],
            "container_build_only_findings": len(container_report["build_only_findings"]),
            "container_images_missing_or_stale": len(container_report["missing_or_stale_images"]),
            "exception_errors": len(exception_errors),
            "status": "pass" if not (
                cargo_findings or cargo_diagnostics or frontend_findings or container_report["status"] != "pass"
                or exception_errors
            ) and completed.returncode == 0 else "fail",
        },
        "cargo": {
            "tool_exit_code": completed.returncode,
            "findings": cargo_findings,
            "diagnostics": cargo_diagnostics,
            "tool_messages": cargo_tool_messages or None,
        },
        "frontend": {
            "runtime_packages": len(runtime_npm),
            "development_packages": len(dev_npm),
            "optional_or_platform_packages": optional_npm_count,
            "findings": frontend_findings,
            "metadata_fetch": "npm registry metadata is cached under XDG_CACHE_HOME or ~/.cache",
        },
        "container_images": container_report,
        "exception_errors": exception_errors,
    }
    output = Path(args.output) if args.output else OUTPUT_ROOT / "audit.json"
    if not output.is_absolute():
        output = ROOT / output
    save_json(output, report)
    markdown_output = output.with_suffix(".md")
    markdown_output.parent.mkdir(parents=True, exist_ok=True)
    markdown_output.write_text(render_audit_markdown(report), encoding="utf-8")

    print("Marron local license audit")
    print(f"  Generated     {report['generated_at']}")
    print(f"  Cargo         {report['summary']['cargo_packages']} packages, {report['summary']['cargo_errors']} finding(s)")
    print(f"  Frontend      {len(npm_records)} packages ({len(runtime_npm)} runtime, {len(dev_npm)} development, {optional_npm_count} optional/platform), {len(frontend_findings)} finding(s)")
    print(f"  Containers    {container_report['runtime_package_components']} runtime package components, {len(container_report['runtime_findings'])} finding(s) across {container_report['scanned_images']} image SBOMs")
    print(f"  Build images  {container_report['build_only_package_components']} package components, {len(container_report['build_only_findings'])} finding(s), reported separately")
    if container_report["missing_or_stale_images"]:
        print("  Container image SBOMs missing or stale")
        for image in container_report["missing_or_stale_images"]:
            print(f"    {image}")
    print(f"  Exceptions    {len(exception_entries)} recorded, {len(exception_errors)} invalid")
    print(f"  Report        {output}")
    print(f"  Human report  {markdown_output}")
    for finding in cargo_findings:
        print(f"  CARGO {finding['status'].upper()} {finding['name']}@{finding['version']} "
              f"{finding.get('license') or 'UNKNOWN'} [{finding['dependency_scope']}/{finding['dependency_type']}] - {finding['detail']}")
        if finding.get("dependency_path"):
            print(f"    {' -> '.join(finding['dependency_path'])}")
    for diagnostic in cargo_diagnostics:
        if not diagnostic.get("packages"):
            print(f"  CARGO TOOL {diagnostic.get('code')}: {diagnostic.get('message')}")
    for finding in frontend_findings:
        print(f"  FRONTEND {finding['status'].upper()} {finding['name']}@{finding['version']} "
              f"{finding.get('license') or 'UNKNOWN'} [{finding['dependency_scope']}/{finding['dependency_type']}] - {finding['detail']}")
    for finding in container_report["runtime_findings"][:12]:
        evidence = ", ".join(item["license"] or "UNKNOWN" for item in finding["license_evidence"])
        print(f"  IMAGE {finding['status'].upper()} {finding['image']} {finding['name']}@{finding['version'] or '?'} {evidence}")
    if len(container_report["runtime_findings"]) > 12:
        print(f"  IMAGE ... {len(container_report['runtime_findings']) - 12} more findings are in the JSON report")
    for finding in container_report["build_only_findings"][:5]:
        evidence = ", ".join(item["license"] or "UNKNOWN" for item in finding["license_evidence"])
        print(f"  BUILD IMAGE {finding['status'].upper()} {finding['image']} {finding['name']}@{finding['version'] or '?'} {evidence}")
    if exception_errors:
        for error in exception_errors:
            print(f"  EXCEPTION ERROR {error}")
    if report["summary"]["status"] != "pass":
        print("RESULT: FAIL - prohibited, review-required, or unknown license metadata needs attention.")
        return 1
    print("RESULT: PASS - all resolved Cargo and pnpm licenses satisfy the configured policy.")
    return 0


def load_local_package_json() -> dict[str, Any]:
    return load_json(FRONTEND / "package.json")


def add_properties(component: dict[str, Any], values: dict[str, str]) -> None:
    properties = component.setdefault("properties", [])
    if not isinstance(properties, list):
        properties = []
        component["properties"] = properties
    for name, value in values.items():
        properties[:] = [item for item in properties if item.get("name") != name]
        properties.append({"name": name, "value": value})


def component_npm_identity(component: dict[str, Any]) -> tuple[str, str] | None:
    purl = component.get("purl", "")
    if purl.startswith("pkg:npm/"):
        identity = purl[len("pkg:npm/"):].split("?", 1)[0].split("#", 1)[0]
        if "@" in identity:
            name, version = identity.rsplit("@", 1)
            return urllib.parse.unquote(name), urllib.parse.unquote(version)
    name = component.get("name")
    version = component.get("version")
    if name and version:
        return str(name), str(version)
    return None


def enrich_frontend_bom(
    bom: dict[str, Any], records: list[dict[str, Any]], runtime: set[tuple[str, str]],
    development: set[tuple[str, str]], *, scope_name: str, version: str,
) -> None:
    record_map = {(item["name"], item["version"]): item for item in records}
    for component in bom.get("components", []):
        identity = component_npm_identity(component)
        if not identity:
            continue
        record = record_map.get(identity)
        if not record:
            continue
        expression = record.get("license")
        component["licenses"] = ([{"expression": expression}] if expression else [])
        component["scope"] = "required" if identity in runtime else "optional"
        dependency_type = "runtime" if identity in runtime else "development" if identity in development else "optional-or-transitive"
        add_properties(component, {
            "marron:dependency-scope": dependency_type,
            "marron:declared-license": expression or "UNKNOWN",
        })
    stamp_bom(bom, version=version, scope=scope_name)


def stamp_bom(bom: dict[str, Any], *, version: str, scope: str) -> None:
    now = utc_text()
    metadata = bom.setdefault("metadata", {})
    metadata["timestamp"] = now
    component = metadata.setdefault("component", {})
    component.setdefault("name", "Marron")
    component["version"] = version
    add_properties(component, {
        "marron:generated-at": now,
        "marron:target-version": version,
        "marron:dependency-scope": scope,
    })


def load_bom(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ComplianceError(f"SBOM generator did not create valid JSON at {path}: {exc}") from exc


def save_bom(path: Path, bom: dict[str, Any]) -> None:
    save_json(path, bom)


def sbom(args: argparse.Namespace) -> int:
    missing = check_commands(["cargo", "pnpm", "python3", "node", "cdxgen"])
    if yaml is None:
        missing.append("python3-yaml (PyYAML)")
    try:
        command_output(["cargo", "cyclonedx", "--version"])
    except ComplianceError:
        missing.append("cargo-cyclonedx (cargo install cargo-cyclonedx --version 0.5.10 --locked)")
    if missing:
        print_tool_help(missing)
        print("SBOM requirements: npm install --global @cyclonedx/cdxgen@12.9.3 and cargo install cargo-cyclonedx --version 0.5.10 --locked", file=sys.stderr)
        return 2

    policy = load_json(POLICY_FILE)
    exceptions = validate_exceptions(load_json(EXCEPTIONS_FILE))
    lock = parse_pnpm_lock(FRONTEND / "pnpm-lock.yaml")
    records = enrich_npm_records(pnpm_package_records(lock), allow_network=not args.no_network)
    runtime_npm, development_npm = pnpm_runtime_and_dev(lock)
    unknown = [item for item in records if not item.get("license")]
    if unknown:
        print(f"WARNING: {len(unknown)} npm packages have no license metadata. SBOM components will preserve this as unknown.")

    metadata = cargo_metadata()
    cargo_packages, _ = cargo_graph(metadata)
    rust_runtime_ids = cargo_runtime_ids(metadata)
    root_package = cargo_packages[metadata["resolve"]["root"]]
    project_version = root_package["version"]
    output_dir = Path(args.output_dir) if args.output_dir else OUTPUT_ROOT / "sbom"
    if not output_dir.is_absolute():
        output_dir = ROOT / output_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="marron-sbom-") as temporary:
        temporary_root = Path(temporary)
        cargo_root = temporary_root / "cargo"
        cargo_root.mkdir()
        shutil.copy2(ROOT / "Cargo.toml", cargo_root / "Cargo.toml")
        shutil.copy2(ROOT / "Cargo.lock", cargo_root / "Cargo.lock")
        for folder in ("src", "migrations"):
            source = ROOT / folder
            if source.exists():
                (cargo_root / folder).symlink_to(source, target_is_directory=True)
        command_output([
            "cargo", "cyclonedx", "--manifest-path", str(cargo_root / "Cargo.toml"),
            "--format", "json", "--all-features", "--target", "all", "--spec-version", "1.7",
        ], env=os.environ | {"CARGO_TARGET_DIR": str(OUTPUT_ROOT / "cargo-target")})
        rust_bom = load_bom(cargo_root / f"{root_package['name']}.cdx.json")

        frontend_full_path = temporary_root / "frontend-full.cdx.json"
        common = [
            "cdxgen", "--type", "js", "--no-install-deps", "--no-babel", "--fail-on-error",
            "--spec-version", "1.7", "--project-name", "Marron-Frontend",
            "--project-version", project_version,
        ]
        command_output(common + ["--format", "cyclonedx", "--json-pretty", "--output", str(frontend_full_path), str(FRONTEND)])
        frontend_full_bom = load_bom(frontend_full_path)
        frontend_runtime_bom = json.loads(json.dumps(frontend_full_bom))

    rust_runtime_refs: set[str] = set()
    for package_id in rust_runtime_ids:
        package = cargo_packages[package_id]
        rust_runtime_refs.add(f"pkg:cargo/{package['name']}@{package['version']}")
    rust_runtime_bom = json.loads(json.dumps(rust_bom))
    cargo_by_identity = {
        (package["name"], package["version"]): package
        for package in cargo_packages.values()
    }
    for bom, bom_scope in (
        (rust_bom, "all Cargo.lock dependencies, all features and all targets"),
        (rust_runtime_bom, "normal runtime dependency graph across all targets"),
    ):
        stamp_bom(bom, version=project_version, scope=bom_scope)
        for component in bom.get("components", []):
            purl = component.get("purl", "")
            identity = None
            if purl.startswith("pkg:cargo/") and "@" in purl:
                package_name, package_version = purl[len("pkg:cargo/"):].rsplit("@", 1)
                identity = (urllib.parse.unquote(package_name), urllib.parse.unquote(package_version))
            package = cargo_by_identity.get(identity) if identity else None
            expression = normalize_license(package.get("license")) if package else None
            if expression:
                expression = normalize_legacy_spdx_expression(expression)
                component["licenses"] = [{"expression": expression}]
            component["scope"] = "required" if component.get("purl") in rust_runtime_refs else "optional"
            add_properties(component, {
                "marron:dependency-scope": "runtime" if component.get("purl") in rust_runtime_refs else "development-or-build",
                "marron:declared-license": expression or "UNKNOWN",
            })
    allowed_refs = set(rust_runtime_refs)
    rust_runtime_bom["components"] = [component for component in rust_runtime_bom.get("components", [])
                                        if component.get("purl") in allowed_refs]
    root_ref = rust_runtime_bom.get("metadata", {}).get("component", {}).get("bom-ref")
    rust_runtime_bom["dependencies"] = [
        dependency for dependency in rust_runtime_bom.get("dependencies", [])
        if dependency.get("ref") in allowed_refs or dependency.get("ref") == root_ref
        or not str(dependency.get("ref", "")).startswith("pkg:cargo/")
    ]
    for dependency in rust_runtime_bom.get("dependencies", []):
        dependency["dependsOn"] = [ref for ref in dependency.get("dependsOn", []) if ref in allowed_refs]

    frontend_runtime_refs = {
        component.get("purl") for component in frontend_runtime_bom.get("components", [])
        if component_npm_identity(component) in runtime_npm
    }
    frontend_root_ref = frontend_runtime_bom.get("metadata", {}).get("component", {}).get("bom-ref")
    frontend_runtime_bom["components"] = [
        component for component in frontend_runtime_bom.get("components", [])
        if component.get("purl") in frontend_runtime_refs
    ]
    frontend_runtime_bom["dependencies"] = [
        dependency for dependency in frontend_runtime_bom.get("dependencies", [])
        if dependency.get("ref") in frontend_runtime_refs or dependency.get("ref") == frontend_root_ref
    ]
    for dependency in frontend_runtime_bom.get("dependencies", []):
        dependency["dependsOn"] = [ref for ref in dependency.get("dependsOn", []) if ref in frontend_runtime_refs]

    for bom, scope in ((frontend_full_bom, "all pnpm lockfile packages including dev and optional"),
                       (frontend_runtime_bom, "Frontend production dependency graph")):
        enrich_frontend_bom(bom, records, runtime_npm, development_npm,
                            scope_name=scope, version=project_version)

    save_bom(output_dir / "rust-all-features-all-targets.cdx.json", rust_bom)
    save_bom(output_dir / "rust-runtime.cdx.json", rust_runtime_bom)
    save_bom(output_dir / "frontend-full-lockfile.cdx.json", frontend_full_bom)
    save_bom(output_dir / "frontend-runtime.cdx.json", frontend_runtime_bom)

    print("CycloneDX SBOM generation complete")
    print(f"  Target version  {project_version}")
    print(f"  Cargo full      {len(rust_bom.get('components', []))} components")
    print(f"  Cargo runtime   {len(rust_runtime_bom.get('components', []))} components")
    print(f"  Frontend full   {len(frontend_full_bom.get('components', []))} components")
    print(f"  Frontend runtime {len(frontend_runtime_bom.get('components', []))} components")
    print(f"  Output          {output_dir}")
    if unknown:
        print("WARNING: Unknown npm licenses remain in the full SBOM. Resolve them before release.")
    return 0


def candidate_license_files(package_root: Path) -> list[Path]:
    if not package_root.is_dir():
        return []
    found: list[Path] = []
    try:
        for path in package_root.iterdir():
            if path.is_file() and path.name.lower() in LICENSE_TEXT_NAMES:
                found.append(path)
    except OSError:
        return []
    return sorted(found, key=lambda path: path.name.lower())


def cargo_license_files(package: dict[str, Any]) -> list[Path]:
    manifest = Path(package.get("manifest_path", ""))
    root = manifest.parent if manifest.name else Path()
    declared_file = package.get("license_file")
    if declared_file:
        file_path = root / declared_file
        if file_path.is_file():
            return [file_path]
    return candidate_license_files(root)


def npm_installed_packages() -> dict[tuple[str, str], Path]:
    store = FRONTEND / "node_modules" / ".pnpm"
    found: dict[tuple[str, str], Path] = {}
    if not store.is_dir():
        return found
    for package_json in store.glob("*/node_modules/**/package.json"):
        try:
            data = json.loads(package_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if data.get("name") and data.get("version"):
            found[(str(data["name"]), str(data["version"]))] = package_json.parent
    return found


def third_party_notices(args: argparse.Namespace) -> int:
    policy = load_json(POLICY_FILE)
    exceptions = validate_exceptions(load_json(EXCEPTIONS_FILE))
    metadata = cargo_metadata()
    cargo_packages, _ = cargo_graph(metadata)
    runtime_cargo = cargo_runtime_ids(metadata)
    cargo_records = []
    for package_id, package in cargo_packages.items():
        if package.get("source"):
            cargo_records.append({"id": package_id, "name": package["name"], "version": package["version"],
                                  "license": normalize_license(package.get("license")),
                                  "scope": "runtime" if package_id in runtime_cargo else "development/build",
                                  "files": cargo_license_files(package), "source": package.get("source")})

    lock = parse_pnpm_lock(FRONTEND / "pnpm-lock.yaml")
    npm_records = enrich_npm_records(pnpm_package_records(lock), allow_network=not args.no_network)
    runtime_npm, development_npm = pnpm_runtime_and_dev(lock)
    installed = npm_installed_packages()
    for record in npm_records:
        record["scope"] = "runtime" if (record["name"], record["version"]) in runtime_npm else (
            "development" if (record["name"], record["version"]) in development_npm else "optional/platform")
        package_root = installed.get((record["name"], record["version"]))
        record["files"] = candidate_license_files(package_root) if package_root else []

    output = Path(args.output) if args.output else OUTPUT_ROOT / "THIRD-PARTY-NOTICES.txt"
    if not output.is_absolute():
        output = ROOT / output
    output.parent.mkdir(parents=True, exist_ok=True)
    package_version = cargo_packages[metadata["resolve"]["root"]]["version"]
    lines = [
        "Marron - Third-party software notices",
        f"Generated at: {utc_text()}",
        f"Marron version: {package_version}",
        "Scope: Cargo.lock all-features/all-targets and frontend/pnpm-lock.yaml all package variants",
        "",
        "This report records declared license expressions and includes local license texts where available.",
        "A missing local text is called out explicitly and must be resolved for release distribution.",
        "",
        "PACKAGE INVENTORY",
        "=================",
        "",
    ]
    texts: dict[str, dict[str, Any]] = {}
    missing_text: list[str] = []
    for ecosystem, records in (("Cargo", cargo_records), ("npm", npm_records)):
        for record in sorted(records, key=lambda item: (item["name"], item["version"])):
            name, version = record["name"], record["version"]
            expression = record.get("license") or "UNKNOWN"
            status, detail = evaluate_spdx(expression if expression != "UNKNOWN" else None, policy)
            exception = find_exception(exceptions, ecosystem.lower(), name, version, expression)
            if exception:
                status = "allowed"
            lines.append(f"- {ecosystem}: {name}@{version} | {expression} | {record['scope']} | {status.upper()}")
            files: list[Path] = record.get("files", [])
            collected = False
            for file_path in files:
                try:
                    content = file_path.read_text(encoding="utf-8", errors="replace")
                except OSError:
                    continue
                digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
                item = texts.setdefault(digest, {"content": content, "packages": [], "filename": file_path.name})
                item["packages"].append(f"{ecosystem} {name}@{version} ({file_path.name})")
                collected = True
            if not collected:
                missing_text.append(f"{ecosystem} {name}@{version} ({expression})")

    lines.extend(["", "LICENSE TEXTS", "=============", ""])
    for index, (digest, item) in enumerate(sorted(texts.items()), start=1):
        lines.append(f"[{index}] {item['filename']} - SHA256 {digest}")
        for package in sorted(set(item["packages"])):
            lines.append(f"Applies to: {package}")
        lines.extend(["", item["content"].rstrip(), "", "-" * 78, ""])
    lines.extend(["", "LICENSE TEXTS NOT FOUND IN LOCAL SOURCE CACHE", "=============================================", ""])
    lines.extend(f"- {entry}" for entry in missing_text)
    if not missing_text:
        lines.append("- None.")
    lines.extend(["", "CONTAINER RUNTIME IMAGE INVENTORY", "=================================", ""])
    container_package_count = 0
    container_unknown_count = 0
    image_dir = OUTPUT_ROOT / "images"
    for image_name in ("core", "web", "db"):
        bom_path = image_dir / f"{image_name}.cdx.json"
        if not bom_path.is_file():
            lines.append(f"- {image_name}: SBOM not available. Run scripts/scan-container-images.sh.")
            continue
        bom = load_bom(bom_path)
        metadata_component = (bom.get("metadata") or {}).get("component") or {}
        properties = {item.get("name"): item.get("value") for item in metadata_component.get("properties", [])}
        image_reference = properties.get("marron:source-image", "unknown image reference")
        lines.append(f"Image {image_name}: {image_reference}")
        lines.append(f"Image ID: {properties.get('marron:image-id', 'unknown')}")
        lines.append(f"Scanned at: {(bom.get('metadata') or {}).get('timestamp', 'unknown')}")
        components = [component for component in bom.get("components", []) if component.get("purl")]
        container_package_count += len(components)
        for component in sorted(components, key=lambda item: (item.get("name", ""), item.get("version", ""))):
            name = str(component.get("name") or "unknown")
            version = str(component.get("version") or "?")
            expressions = syft_license_expressions(component)
            if not expressions:
                container_unknown_count += 1
            expression = "; ".join(expressions) if expressions else "UNKNOWN"
            ecosystem = purl_ecosystem(str(component.get("purl") or ""))
            expression_statuses = []
            for value in expressions:
                status, _detail = evaluate_spdx(value, policy)
                if find_exception(exceptions, ecosystem, name, version, value):
                    status = "allowed"
                expression_statuses.append(status)
            status = max(expression_statuses, key=lambda value: STATUS_ORDER[value], default="unknown")
            lines.append(f"- {name}@{version} | {expression} | {status.upper()} | {component['purl']}")
        lines.append("")
    lines.extend([
        f"Container runtime package components: {container_package_count}",
        f"Components with no detected license metadata: {container_unknown_count}",
        "Syft records license identifiers found in image package metadata and copyright files.",
        "Multiple identifiers for one package can describe separately licensed files. Review the exact files and terms before making a legal determination.",
        "This section records license identifiers and package references. Full container-package license texts are not copied into this generated notice file.",
        "Run scripts/scan-container-images.sh to refresh these inventories. Builder base images are kept separate from runtime image inventories.",
        "",
    ])
    output.write_text("\n".join(lines), encoding="utf-8")
    print(f"Generated {output}")
    print(f"  Cargo packages   {len(cargo_records)}")
    print(f"  Frontend packages {len(npm_records)}")
    print(f"  Unique license texts {len(texts)}")
    print(f"  Missing local texts  {len(missing_text)}")
    print(f"  Container packages   {container_package_count} (unknown licenses: {container_unknown_count})")
    if missing_text:
        print("NOTICE: Missing local texts are listed in the output and must be checked before release.")
    return 0


def manage_hooks(install: bool) -> int:
    current = subprocess.run(
        ["git", "config", "--local", "--get", "core.hooksPath"],
        cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=False,
    )
    value = current.stdout.strip() if current.returncode == 0 else ""
    if install:
        if value == ".githooks":
            print("Local license hooks are already enabled.")
            return 0
        if value and value != ".githooks":
            print(f"Refusing to replace existing core.hooksPath={value!r}.", file=sys.stderr)
            return 1
        all_paths = subprocess.run(
            ["git", "config", "--get-all", "core.hooksPath"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=False,
        )
        inherited_paths = [line.strip() for line in all_paths.stdout.splitlines() if line.strip()]
        if inherited_paths:
            print(
                "Refusing to override an inherited core.hooksPath setting "
                f"({', '.join(inherited_paths)}).",
                file=sys.stderr,
            )
            return 1
        hooks_directory = Path(command_output(["git", "rev-parse", "--git-path", "hooks"]).strip())
        if not hooks_directory.is_absolute():
            hooks_directory = ROOT / hooks_directory
        active_hooks = sorted(
            path.name for path in hooks_directory.iterdir()
            if path.is_file() and not path.name.endswith(".sample") and os.access(path, os.X_OK)
        ) if hooks_directory.is_dir() else []
        if active_hooks:
            print(
                "Refusing to replace the default Git hooks directory because active hooks exist "
                f"({', '.join(active_hooks)}). Integrate the license check manually to preserve them.",
                file=sys.stderr,
            )
            return 1
        command_output(["git", "config", "--local", "core.hooksPath", ".githooks"])
        print("Local license hooks enabled (.githooks/pre-commit and pre-push).")
        print("Disable them with scripts/remove-license-hooks.sh.")
        return 0
    if value == ".githooks":
        command_output(["git", "config", "--local", "--unset", "core.hooksPath"])
        print("Local license hooks disabled. The .githooks files remain in the repository.")
    else:
        print("License hooks are not enabled by this repository's local core.hooksPath setting.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Marron local license compliance tools")
    subparsers = parser.add_subparsers(dest="command", required=True)
    audit_parser = subparsers.add_parser("audit", help="audit Cargo and Frontend lockfiles")
    audit_parser.add_argument("--no-network", action="store_true", help="use cached or locally installed npm metadata only")
    audit_parser.add_argument("--output", help="JSON report path (default target/license-compliance/audit.json)")
    audit_parser.set_defaults(handler=audit)
    sbom_parser = subparsers.add_parser("sbom", help="generate CycloneDX SBOM files")
    sbom_parser.add_argument("--no-network", action="store_true", help="use cached or locally installed npm metadata only")
    sbom_parser.add_argument("--output-dir", help="SBOM output directory")
    sbom_parser.set_defaults(handler=sbom)
    notices_parser = subparsers.add_parser("notices", help="generate the third-party notices inventory")
    notices_parser.add_argument("--no-network", action="store_true", help="use cached or locally installed npm metadata only")
    notices_parser.add_argument("--output", help="notices output path")
    notices_parser.set_defaults(handler=third_party_notices)
    install_parser = subparsers.add_parser("hooks-install", help="enable opt-in local Git hooks")
    install_parser.set_defaults(handler=lambda _args: manage_hooks(True))
    remove_parser = subparsers.add_parser("hooks-remove", help="disable local Git hooks")
    remove_parser.set_defaults(handler=lambda _args: manage_hooks(False))
    args = parser.parse_args()
    try:
        return int(args.handler(args))
    except ComplianceError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
