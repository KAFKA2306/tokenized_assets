import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import tokenized_assets_monthly as monthly
from tokenized_assets import EvidenceStore, verify_raw_manifest
from tokenized_assets_monthly import (
    DATASET_MANIFESTS,
    DATASET_OBJECTS,
    MonthlyArchive,
    compact_legacy,
    find_daily_artifacts,
    sha256_bytes,
    verify_archive,
)


def make_repo(root: Path) -> tuple[Path, Path]:
    data_root = root / "data" / "tokenized-assets"
    archive_root = root / "data" / "monthly"
    data_root.mkdir(parents=True)
    return data_root, archive_root


class MonthlyArchiveRoundTripTests(unittest.TestCase):
    def test_bytes_round_trip_exactly_for_text_list_and_binary_payloads(self):
        payloads = {
            "raw/objects/a.json": b'{"jsonrpc":"2.0","result":"0x1"}',
            "raw/objects/b.json": b'[{"id":1},{"id":2},{"id":3}]',
            "raw/objects/c.bin": b"%PDF-1.7\x00\xff\xfe binary \x80",
        }
        with tempfile.TemporaryDirectory() as tmp:
            archive_root = Path(tmp) / "monthly"
            archive = MonthlyArchive(archive_root, DATASET_OBJECTS)
            for path, raw in payloads.items():
                self.assertTrue(archive.add(path, raw, retrieved_at="2026-12-03T10:00:00+00:00", source="https://rpc.example", scope="k"))
            restored = MonthlyArchive(archive_root, DATASET_OBJECTS).read_contents(set(payloads))
            self.assertEqual(restored, payloads)
            self.assertEqual(archive.index["raw/objects/b.json"]["record_count"], 3)
            self.assertEqual(archive.index["raw/objects/c.bin"]["record_count"], 1)
            self.assertEqual(archive.index["raw/objects/c.bin"]["content_encoding"], "base64")
            totals = verify_archive(archive_root)
            self.assertEqual(totals[DATASET_OBJECTS], {"artifacts": 3, "records": 5})

    def test_same_artifact_is_appended_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = MonthlyArchive(Path(tmp) / "monthly", DATASET_OBJECTS)
            raw = b'{"x":1}'
            self.assertTrue(archive.add("raw/objects/x.json", raw, retrieved_at="2026-12-01T00:00:00+00:00", source="s", scope="k"))
            self.assertFalse(archive.add("raw/objects/x.json", raw, retrieved_at="2026-12-02T00:00:00+00:00", source="s", scope="k"))
            lines = (Path(tmp) / "monthly" / DATASET_OBJECTS / "2026-12.jsonl").read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 1)

    def test_conflicting_bytes_for_same_path_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = MonthlyArchive(Path(tmp) / "monthly", DATASET_OBJECTS)
            archive.add("raw/objects/x.json", b"{}", retrieved_at="2026-12-01T00:00:00+00:00", source="s", scope="k")
            with self.assertRaises(ValueError):
                archive.add("raw/objects/x.json", b"[]", retrieved_at="2026-12-01T00:00:00+00:00", source="s", scope="k")

    def test_month_rolls_into_numbered_parts_under_the_size_limit(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(monthly, "MAX_PART_BYTES", 600):
            archive_root = Path(tmp) / "monthly"
            archive = MonthlyArchive(archive_root, DATASET_OBJECTS)
            for index in range(6):
                archive.add(f"raw/objects/{index}.json", b'{"n":' + str(index).encode() + b"," + b'"p":"' + b"x" * 200 + b'"}', retrieved_at="2026-12-01T00:00:00+00:00", source="s", scope="k")
            parts = sorted(p.name for p in (archive_root / DATASET_OBJECTS).glob("*.jsonl"))
            self.assertGreater(len(parts), 1)
            self.assertEqual(parts[0], "2026-12.jsonl")
            self.assertTrue(all((archive_root / DATASET_OBJECTS / p).stat().st_size <= 600 for p in parts))
            self.assertEqual(verify_archive(archive_root)[DATASET_OBJECTS]["artifacts"], 6)


class CollectionContractTests(unittest.TestCase):
    def test_daily_collection_appends_monthly_and_creates_no_daily_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root, archive_root = make_repo(Path(tmp))
            shared = b'{"result":"0x12"}'
            day_one = EvidenceStore(data_root, archive_root=archive_root, retrieved_at="2026-12-01T20:40:00+00:00")
            day_one.save("ethereum:chain-id", b'{"result":"0x1"}', "https://rpc.example", "application/json", {"method": "eth_chainId"})
            day_one.save("shared", shared, "https://rpc.example", "application/json", {"method": "eth_call"})
            day_one.write_manifest("2026-12-01T20:40:00+00:00", "https://rpc.example")

            day_two = EvidenceStore(data_root, archive_root=archive_root, retrieved_at="2026-12-02T20:40:00+00:00")
            day_two.save("shared", shared, "https://rpc.example", "application/json", {"method": "eth_call"})
            day_two.save("new", b'{"result":"0x2"}', "https://rpc.example", "application/json", {"method": "eth_blockNumber"})
            day_two.write_manifest("2026-12-02T20:40:00+00:00", "https://rpc.example")

            files = sorted(p.relative_to(data_root).as_posix() for p in data_root.rglob("*") if p.is_file())
            self.assertEqual(files, ["raw/latest-manifest.json"])
            self.assertEqual(find_daily_artifacts(data_root.parent.parent), [])
            objects = MonthlyArchive(archive_root, DATASET_OBJECTS)
            manifests = MonthlyArchive(archive_root, DATASET_MANIFESTS)
            self.assertEqual(len(objects.index), 3)
            self.assertEqual(len(manifests.index), 2)
            manifest = verify_raw_manifest(data_root, archive_root)
            self.assertEqual(manifest["retrieved_at"], "2026-12-02T20:40:00+00:00")

    def test_guard_rejects_daily_per_artifact_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            data_root, archive_root = make_repo(repo)
            (data_root / "normalized").mkdir()
            (data_root / "normalized" / "issuer.json").write_text("{}", encoding="utf-8")
            self.assertEqual(find_daily_artifacts(repo), [])

            (data_root / "raw" / "objects").mkdir(parents=True)
            (data_root / "raw" / "objects" / ("0" * 64 + ".json")).write_text("{}", encoding="utf-8")
            (data_root / "raw" / "manifests").mkdir(parents=True)
            (data_root / "raw" / "manifests" / "2026-12-26.json").write_text("{}", encoding="utf-8")
            (archive_root / "raw-objects").mkdir(parents=True)
            (archive_root / "raw-objects" / "2026-12-26.jsonl").write_text("", encoding="utf-8")
            offenders = find_daily_artifacts(repo)
            self.assertTrue(any("raw/objects" in item for item in offenders))
            self.assertTrue(any("raw/manifests" in item for item in offenders))
            self.assertTrue(any("2026-12-26.jsonl" in item for item in offenders))


class LegacyCompactionTests(unittest.TestCase):
    def build_legacy(self, data_root: Path) -> dict[str, bytes]:
        objects = {
            "raw/objects/" + sha256_bytes(b'[{"id":1},{"id":2}]') + ".json": b'[{"id":1},{"id":2}]',
            "raw/objects/" + sha256_bytes(b"\x80\x81binary") + ".bin": b"\x80\x81binary",
        }
        for rel, raw in objects.items():
            (data_root / rel).parent.mkdir(parents=True, exist_ok=True)
            (data_root / rel).write_bytes(raw)
        body = {
            "schema_version": 1,
            "retrieved_at": "2026-11-30T20:40:00+00:00",
            "rpc_transport": "https://rpc.example",
            "evidence": {
                f"evidence:{rel}": {"path": rel, "sha256": sha256_bytes(raw), "source_url": "https://rpc.example", "content_type": "application/json", "size_bytes": len(raw)}
                for rel, raw in objects.items()
            },
        }
        manifest_raw = (json.dumps(body, indent=2, sort_keys=True) + "\n").encode()
        manifest_rel = "raw/manifests/" + sha256_bytes(manifest_raw) + ".json"
        (data_root / manifest_rel).parent.mkdir(parents=True, exist_ok=True)
        (data_root / manifest_rel).write_bytes(manifest_raw)
        objects[manifest_rel] = manifest_raw
        return objects

    def test_compaction_preserves_bytes_and_record_totals(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root, archive_root = make_repo(Path(tmp))
            originals = self.build_legacy(data_root)
            manifest = compact_legacy(data_root, archive_root)
            totals = manifest["dataset_totals"]
            self.assertEqual(totals[DATASET_OBJECTS]["before"], totals[DATASET_OBJECTS]["after"])
            self.assertEqual(totals[DATASET_OBJECTS]["before"]["records"], 3)
            self.assertEqual(totals[DATASET_MANIFESTS]["before"], totals[DATASET_MANIFESTS]["after"])
            self.assertEqual(len(manifest["files"]), 3)
            restored = MonthlyArchive(archive_root, DATASET_OBJECTS).read_contents({p for p in originals if p.startswith("raw/objects")})
            self.assertEqual(restored, {p: raw for p, raw in originals.items() if p.startswith("raw/objects")})
            verify_archive(archive_root)
            self.assertTrue((data_root / "raw" / "objects").exists())

    def test_unreferenced_legacy_object_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root, archive_root = make_repo(Path(tmp))
            self.build_legacy(data_root)
            (data_root / "raw" / "objects" / ("f" * 64 + ".json")).write_text("{}", encoding="utf-8")
            with self.assertRaises(ValueError):
                compact_legacy(data_root, archive_root)

    def test_tampered_archive_is_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root, archive_root = make_repo(Path(tmp))
            self.build_legacy(data_root)
            compact_legacy(data_root, archive_root)
            target = next((archive_root / DATASET_OBJECTS).glob("*.jsonl"))
            target.write_text(target.read_text(encoding="utf-8").replace('\\"id\\":1', '\\"id\\":9'), encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_archive(archive_root)


if __name__ == "__main__":
    unittest.main()
