#!/usr/bin/env python3
"""Lossless monthly JSONL archive for tokenized-asset evidence.

Every archived artifact keeps its exact bytes (UTF-8 text, or base64 when the
bytes are not valid UTF-8), its SHA-256, and its provenance. Records are
appended to ``data/monthly/<dataset>/YYYY-MM.jsonl``; a month is rolled into
``YYYY-MM.part-NN.jsonl`` once a file would exceed ``MAX_PART_BYTES`` (GitHub
rejects blobs over 100 MB). The record layout follows investor2's
``scripts/snapshot_archive.py`` convention (``artifact_path``, SHA-256,
``record_count``, exact content) with the provenance fields added here.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
DEFAULT_DATA_ROOT = ROOT / "data" / "tokenized-assets"
DEFAULT_ARCHIVE_ROOT = ROOT / "data" / "monthly"
SCHEMA_VERSION = 1
MAX_PART_BYTES = 40 * 1024 * 1024
DATASET_OBJECTS = "raw-objects"
DATASET_MANIFESTS = "raw-manifests"
DATASETS = (DATASET_OBJECTS, DATASET_MANIFESTS)
MIGRATION_MANIFEST = "migrations/tokenized-assets-raw-daily-files.json"
NORMALIZED_NAMES = ("issuer", "chain_weekly", "deployments", "mint_burn")
MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
PART_RE = re.compile(r"^(?P<month>\d{4}-\d{2})(?:\.part-(?P<part>\d{2}))?\.jsonl$")
ARCHIVE_FILE_RE = re.compile(
    r"^(?:raw-objects|raw-manifests)/\d{4}-\d{2}(?:\.part-\d{2})?\.jsonl$"
    r"|^migrations/[a-z0-9-]+\.json$"
)


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def record_count(raw: bytes) -> int:
    """Count records the same way investor2's snapshot archive does."""
    try:
        value = json.loads(raw)
    except ValueError:
        return 1
    if isinstance(value, list):
        return len(value)
    if isinstance(value, dict) and isinstance(value.get("records"), list):
        return len(value["records"])
    return 1


def encode_content(raw: bytes) -> dict[str, str]:
    try:
        return {"content_encoding": "utf-8", "content": raw.decode("utf-8")}
    except UnicodeDecodeError:
        return {"content_encoding": "base64", "content": base64.b64encode(raw).decode("ascii")}


def decode_content(record: dict[str, Any]) -> bytes:
    encoding = record["content_encoding"]
    if encoding == "utf-8":
        return str(record["content"]).encode("utf-8")
    if encoding == "base64":
        return base64.b64decode(str(record["content"]), validate=True)
    raise ValueError(f"unknown content_encoding: {encoding}")


def month_of(retrieved_at: str) -> str:
    month = retrieved_at[:7]
    if not MONTH_RE.match(month):
        raise ValueError(f"retrieved_at must start with YYYY-MM: {retrieved_at}")
    return month


def _json_line(record: dict[str, Any]) -> str:
    return json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"


def _part_name(month: str, part: int) -> str:
    return f"{month}.jsonl" if part == 1 else f"{month}.part-{part:02d}.jsonl"


def _dataset_parts(archive_root: Path, dataset: str) -> list[tuple[str, int, Path]]:
    directory = archive_root / dataset
    found: list[tuple[str, int, Path]] = []
    if directory.is_dir():
        for path in directory.glob("*.jsonl"):
            match = PART_RE.match(path.name)
            if match:
                found.append((match.group("month"), int(match.group("part") or 1), path))
    return sorted(found, key=lambda item: (item[0], item[1]))


def iter_dataset_records(archive_root: Path, dataset: str) -> Iterator[tuple[Path, dict[str, Any]]]:
    for _, _, path in _dataset_parts(archive_root, dataset):
        with path.open(encoding="utf-8", newline="\n") as handle:
            for line in handle:
                if line.strip():
                    yield path, json.loads(line)


class MonthlyArchive:
    """Append-only monthly JSONL archive for one dataset, keyed by artifact_path."""

    def __init__(self, archive_root: Path, dataset: str):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset: {dataset}")
        self.archive_root = archive_root
        self.dataset = dataset
        self.directory = archive_root / dataset
        # artifact_path -> metadata without content (content is not kept in memory)
        self.index: dict[str, dict[str, Any]] = {}
        for path, record in iter_dataset_records(archive_root, dataset):
            self._register(record, path)

    def _register(self, record: dict[str, Any], path: Path) -> None:
        artifact_path = str(record["artifact_path"])
        if artifact_path in self.index:
            raise ValueError(f"duplicate archived artifact: {artifact_path}")
        meta = {key: value for key, value in record.items() if key != "content"}
        meta["archive_file"] = path.relative_to(self.archive_root).as_posix()
        self.index[artifact_path] = meta

    def _writable_path(self, month: str, incoming_bytes: int) -> Path:
        same_month = [item for item in _dataset_parts(self.archive_root, self.dataset) if item[0] == month]
        if not same_month:
            return self.directory / _part_name(month, 1)
        _, number, path = same_month[-1]
        size = path.stat().st_size
        if size > 0 and size + incoming_bytes > MAX_PART_BYTES:
            return self.directory / _part_name(month, number + 1)
        return path

    def add(
        self,
        artifact_path: str,
        raw: bytes,
        *,
        retrieved_at: str,
        source: str,
        scope: str,
        query: Any = None,
        content_type: str | None = None,
        primary_url: str | None = None,
    ) -> bool:
        """Append one artifact. Returns False when the identical artifact is already archived."""
        digest = sha256_bytes(raw)
        existing = self.index.get(artifact_path)
        if existing is not None:
            if existing["sha256"] != digest:
                raise ValueError(f"archived bytes differ for {artifact_path}")
            return False
        record: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "dataset": self.dataset,
            "artifact_path": artifact_path,
            "sha256": digest,
            "size_bytes": len(raw),
            "record_count": record_count(raw),
            "content_type": content_type,
            "source": source,
            "primary_url": primary_url or source,
            "retrieved_at": retrieved_at,
            "scope": scope,
            "query": query,
            **encode_content(raw),
        }
        line = _json_line(record)
        target = self._writable_path(month_of(retrieved_at), len(line.encode("utf-8")))
        self.directory.mkdir(parents=True, exist_ok=True)
        with target.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(line)
        self._register(record, target)
        return True

    def read_contents(self, wanted: set[str]) -> dict[str, bytes]:
        found: dict[str, bytes] = {}
        for _, record in iter_dataset_records(self.archive_root, self.dataset):
            if record["artifact_path"] in wanted:
                found[record["artifact_path"]] = decode_content(record)
        return found


def verify_archive(archive_root: Path) -> dict[str, dict[str, int]]:
    """Check every archived record: exact bytes, SHA-256, size, record_count and uniqueness."""
    totals: dict[str, dict[str, int]] = {}
    for dataset in DATASETS:
        seen: set[str] = set()
        artifacts = records = 0
        for _, record in iter_dataset_records(archive_root, dataset):
            artifact_path = record["artifact_path"]
            if artifact_path in seen:
                raise ValueError(f"duplicate archived artifact: {dataset} {artifact_path}")
            seen.add(artifact_path)
            if record["schema_version"] != SCHEMA_VERSION or record["dataset"] != dataset:
                raise ValueError(f"unexpected schema or dataset: {dataset} {artifact_path}")
            raw = decode_content(record)
            if sha256_bytes(raw) != record["sha256"]:
                raise ValueError(f"sha256 mismatch: {dataset} {artifact_path}")
            if len(raw) != record["size_bytes"]:
                raise ValueError(f"size mismatch: {dataset} {artifact_path}")
            if record_count(raw) != record["record_count"]:
                raise ValueError(f"record_count mismatch: {dataset} {artifact_path}")
            artifacts += 1
            records += int(record["record_count"])
        totals[dataset] = {"artifacts": artifacts, "records": records}
    return totals


def compact_legacy(data_root: Path, archive_root: Path) -> dict[str, Any]:
    """Pack the daily raw/objects and raw/manifests files into monthly archives.

    Nothing is deleted here. The caller removes the originals only after this
    returns, so the migration manifest and the archive are both on disk first.
    """
    objects_dir = data_root / "raw" / "objects"
    manifests_dir = data_root / "raw" / "manifests"
    manifests: list[tuple[str, Path, dict[str, Any]]] = []
    for path in sorted(manifests_dir.glob("*.json")) if manifests_dir.is_dir() else []:
        manifests.append((path.relative_to(data_root).as_posix(), path, json.loads(path.read_bytes())))
    manifests.sort(key=lambda item: (item[2]["retrieved_at"], item[0]))

    first_seen: dict[str, dict[str, Any]] = {}
    for _, _, body in manifests:
        for key in sorted(body["evidence"]):
            entry = body["evidence"][key]
            first_seen.setdefault(
                str(entry["path"]),
                {
                    "retrieved_at": body["retrieved_at"],
                    "source": entry["source_url"],
                    "scope": key,
                    "query": entry.get("request"),
                    "content_type": entry.get("content_type"),
                },
            )

    # (dataset, artifact path relative to data root, file on disk, provenance)
    items: list[tuple[str, str, Path, dict[str, Any]]] = []
    for path in sorted(objects_dir.glob("*")) if objects_dir.is_dir() else []:
        rel = path.relative_to(data_root).as_posix()
        if rel not in first_seen:
            raise ValueError(f"legacy object is not referenced by any manifest: {rel}")
        items.append((DATASET_OBJECTS, rel, path, first_seen[rel]))
    for rel, path, body in manifests:
        items.append(
            (
                DATASET_MANIFESTS,
                rel,
                path,
                {
                    "retrieved_at": body["retrieved_at"],
                    "source": body["rpc_transport"],
                    "scope": "evidence-manifest",
                    "query": None,
                    "content_type": "application/json",
                },
            )
        )
    items.sort(key=lambda item: (item[0], item[3]["retrieved_at"], item[1]))

    # Pass 1: totals and per-file fingerprints (bytes are read one file at a time, never all at once).
    expected: dict[str, tuple[str, str, int, int]] = {}
    before: dict[str, dict[str, int]] = {ds: {"files": 0, "records": 0, "bytes": 0} for ds in DATASETS}
    for dataset, rel, path, _ in items:
        raw = path.read_bytes()
        count = record_count(raw)
        before[dataset]["files"] += 1
        before[dataset]["records"] += count
        before[dataset]["bytes"] += len(raw)
        expected[rel] = (dataset, sha256_bytes(raw), count, len(raw))

    # Pass 2: append to the monthly archives.
    archives = {ds: MonthlyArchive(archive_root, ds) for ds in DATASETS}
    for dataset, rel, path, meta in items:
        archives[dataset].add(
            rel,
            path.read_bytes(),
            retrieved_at=meta["retrieved_at"],
            source=meta["source"],
            scope=meta["scope"],
            query=meta["query"],
            content_type=meta["content_type"],
            primary_url=meta["source"],
        )

    reloaded = {ds: MonthlyArchive(archive_root, ds) for ds in DATASETS}
    after: dict[str, dict[str, int]] = {ds: {"files": 0, "records": 0, "bytes": 0} for ds in DATASETS}
    files: list[dict[str, Any]] = []
    for rel, (dataset, digest, count, size) in sorted(expected.items()):
        meta = reloaded[dataset].index.get(rel)
        if meta is None or meta["sha256"] != digest or meta["record_count"] != count or meta["size_bytes"] != size:
            raise ValueError(f"archive does not match legacy file: {rel}")
        after[dataset]["files"] += 1
        after[dataset]["records"] += int(meta["record_count"])
        after[dataset]["bytes"] += int(meta["size_bytes"])
        files.append(
            {
                "original_path": rel,
                "dataset": dataset,
                "sha256": digest,
                "record_count": count,
                "size_bytes": size,
                "archive_file": meta["archive_file"],
            }
        )
    for dataset in DATASETS:
        if before[dataset] != after[dataset]:
            raise ValueError(f"migration totals differ for {dataset}: before={before[dataset]} after={after[dataset]}")

    # Byte-level read-back: every legacy artifact decodes to the sha256 recorded before packing.
    expected_by_dataset: dict[str, set[str]] = {ds: set() for ds in DATASETS}
    for rel, (dataset, _, _, _) in expected.items():
        expected_by_dataset[dataset].add(rel)
    for dataset in DATASETS:
        for _, record in iter_dataset_records(archive_root, dataset):
            rel = record["artifact_path"]
            if rel in expected_by_dataset[dataset]:
                if sha256_bytes(decode_content(record)) != expected[rel][1]:
                    raise ValueError(f"read-back sha256 mismatch: {rel}")

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "source_root": "data/tokenized-assets",
        "dataset_totals": {ds: {"before": before[ds], "after": after[ds]} for ds in DATASETS},
        "files": files,
    }
    out = archive_root / MIGRATION_MANIFEST
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    return manifest


def find_daily_artifacts(repo_root: Path) -> list[str]:
    """Return paths that break the monthly-only collection contract."""
    offenders: list[str] = []
    data_root = repo_root / "data" / "tokenized-assets"
    for legacy in ("raw/objects", "raw/manifests"):
        if (data_root / legacy).exists():
            offenders.append(f"data/tokenized-assets/{legacy}: daily per-artifact directory is not allowed")
    allowed = {"raw/latest-manifest.json"} | {f"normalized/{name}.json" for name in NORMALIZED_NAMES}
    if data_root.is_dir():
        for path in sorted(data_root.rglob("*")):
            if path.is_file():
                rel = path.relative_to(data_root).as_posix()
                if rel not in allowed:
                    offenders.append(f"data/tokenized-assets/{rel}: not in the monthly collection allowlist")
    archive_root = repo_root / "data" / "monthly"
    if archive_root.is_dir():
        for path in sorted(archive_root.rglob("*")):
            if path.is_file():
                rel = path.relative_to(archive_root).as_posix()
                if not ARCHIVE_FILE_RE.match(rel):
                    offenders.append(f"data/monthly/{rel}: not a monthly archive file")
    return offenders


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    verify = sub.add_parser("verify", help="check every archived record against its SHA-256")
    verify.add_argument("--archive-root", type=Path, default=DEFAULT_ARCHIVE_ROOT)
    compact = sub.add_parser("compact-legacy", help="pack daily raw files into monthly archives")
    compact.add_argument("--data-root", type=Path, default=DEFAULT_DATA_ROOT)
    compact.add_argument("--archive-root", type=Path, default=DEFAULT_ARCHIVE_ROOT)
    guard = sub.add_parser("check-no-daily-files", help="fail when daily per-artifact files exist")
    guard.add_argument("--repo-root", type=Path, default=ROOT)
    args = parser.parse_args()

    if args.command == "verify":
        print(json.dumps(verify_archive(args.archive_root), sort_keys=True))
    elif args.command == "compact-legacy":
        manifest = compact_legacy(args.data_root, args.archive_root)
        print(json.dumps(manifest["dataset_totals"], sort_keys=True))
    else:
        offenders = find_daily_artifacts(args.repo_root)
        if offenders:
            raise SystemExit("\n".join(offenders))
        print("no daily per-artifact files")


if __name__ == "__main__":
    main()
