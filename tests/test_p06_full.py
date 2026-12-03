from datetime import datetime, timezone
from io import BytesIO
import json
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.inputs import ATTEMPT_INDEX_SCHEMA
from ghawtrace.p06.fingerprint import FEATURE_GROUPS
from ghawtrace.p06.full_pipeline import OUTPUTS, prepare
from ghawtrace.p07.model import attach_fingerprints
from ghawtrace.p07.pipeline import fingerprint_input
from ghawtrace.pipeline import p01_batch_id, sha256_file, write_json
from test_p06 import make_zip


UTC = timezone.utc


class FullFingerprintTests(unittest.TestCase):
    def test_course_batch_reconciles_and_joins_to_p07(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            inputs, batch, output = (root / name for name in ("raw", "p01", "p06"))
            (inputs / "logs").mkdir(parents=True)
            batch.mkdir()
            tar = inputs / "logs/7.tar"
            rows = []
            markers = [
                (11, 1, b"2026-11-01T00:01:00Z [info] Retry attempt 1/3\n"),
                (11, 2, b"2026-11-01T00:01:02.1000000Z ordinary\nordinary\nordinary\n"),
                (11, 3, b"bad encoding \xff\n"),
                (12, 1, None),
                (13, 1, b"\n"),
            ]
            with tarfile.open(tar, "w") as archive:
                for rid, attempt, marker in markers:
                    payload = make_zip({"2_agent.txt": marker} if marker is not None else {"agent/system.txt": "meta"})
                    member = tarfile.TarInfo(f"{rid}-{attempt}.zip")
                    member.size = len(payload)
                    archive.addfile(member, BytesIO(payload))
                    rows.append(dict(run_id=rid, attempt=attempt, repo_id=7, tar_path="logs/7.tar",
                                     tar_member=member.name, archive_bytes=member.size))
            pq.write_table(pa.Table.from_pylist(rows, schema=ATTEMPT_INDEX_SCHEMA),
                           batch / "attempt_index.parquet")
            runs = [{"run_id": rid, "repo_id": 7, "created_at": "2026-11-01T00:00:00Z",
                     "updated_at": "2026-11-01T00:01:02Z"} for rid in (11, 12, 13, 14)]
            pq.write_table(pa.Table.from_pylist(runs), batch / "runs_input.parquet")
            outputs = {}
            for path in batch.iterdir():
                outputs[path.name] = {"bytes": path.stat().st_size,
                                      "rows": pq.ParquetFile(path).metadata.num_rows}
            hashes = {name: sha256_file(batch / name) for name in outputs}
            coverage, baseline = root / "coverage.json", root / "baseline.json"
            totals = dict(total_runs=4, archived_run_ids=3, covered_repos=1, tar_files=1, zip_members=5)
            params = {"interface_version": 1, "mode": "full"}
            inventory = [{"path": "logs/7.tar", "bytes": tar.stat().st_size, "sha256": sha256_file(tar)}]
            batch_id = p01_batch_id(inventory, params)
            p01_manifest = {"status": "success", "batch_id": batch_id, "parameters": params,
                            "outputs": outputs, "inputs": inventory}
            write_json(batch / "manifest.json", p01_manifest)
            write_json(coverage, {"status": "success", "mode": "full", "p01_batch": batch_id,
                       "input_sha256": hashes, "totals": totals, "issues": {},
                       "tar_inventory": [{"tar": "7.tar", "repo_id": 7, "zip_members": 5, "distinct_run_ids": 3}]})
            provenance = {"p01_batch": batch_id, "p01_inputs": hashes,
                          "coverage_totals": totals, "p02_batch": "p02-fixture"}
            write_json(baseline, {"status": "success", "inputs": provenance})
            target, reused = prepare(batch, inputs, output, coverage, baseline, 1)
            self.assertFalse(reused)
            self.assertEqual(prepare(batch, inputs, output, coverage, baseline, 1), (target, True))
            fingerprints = pq.read_table(target / "run_fingerprint.parquet").to_pylist()
            evidence = pq.read_table(target / "log_evidence.parquet").to_pylist()
            self.assertEqual([(row["run_id"], row["attempt"]) for row in evidence], [(11, 1)])
            self.assertEqual(fingerprint_input(target, provenance)["feature_groups"], FEATURE_GROUPS)
            a, b, c = fingerprints
            self.assertEqual((a["archive_count"], a["parsed_attempts"], a["eligible_lines"]), (3, 2, 4))
            self.assertEqual((a["fp_internal_retry_count"], a["fp_internal_retry_per_100_lines"]), (1, 25.0))
            self.assertEqual(a["available_at_utc"], datetime(2026, 11, 1, 0, 1, 2, 100000, tzinfo=UTC))
            self.assertEqual((b["parsed_attempts"], c["parsed_attempts"]), (0, 1))
            self.assertTrue(all(row["fp_internal_retry_count"] is None for row in (b, c)))
            scoring = [{"run_id": rid, "created_at_utc": datetime(2026, 11, 1, tzinfo=UTC),
                        "score_at_utc": datetime(2026, 11, 1, 0, 1, 2, tzinfo=UTC)} for rid in (11, 12, 13)]
            attach_fingerprints(scoring, fingerprints, FEATURE_GROUPS, {11: (7, 3), 12: (7, 1), 13: (7, 1)})
            self.assertEqual([row["p06_exclusion"] for row in scoring],
                             ["p06_not_yet_visible", "p06_unparsed", "p06_no_eligible_lines"])
            for name in OUTPUTS:
                original = (target / name).read_bytes()
                altered = bytearray(original)
                altered[len(altered) // 2] ^= 1
                (target / name).write_bytes(altered)
                with self.assertRaisesRegex(ValueError, f"P06 reuse verification failed for {name}"):
                    prepare(batch, inputs, output, coverage, baseline, 1)
                (target / name).write_bytes(original)
            result_manifest = target / "manifest.json"
            original = result_manifest.read_bytes()
            wrong_rows = json.loads(original)
            wrong_rows["outputs"]["run_fingerprint.parquet"]["rows"] += 1
            write_json(result_manifest, wrong_rows)
            with self.assertRaisesRegex(ValueError, "row count mismatch"):
                prepare(batch, inputs, output, coverage, baseline, 1)
            result_manifest.write_bytes(original)

            p01_file = batch / "manifest.json"
            altered_input = [{**inventory[0], "bytes": inventory[0]["bytes"] + 1}]
            write_json(p01_file, {**p01_manifest, "inputs": altered_input})
            with self.assertRaisesRegex(ValueError, "P01 batch identity"):
                prepare(batch, inputs, output, coverage, baseline, 1)
            write_json(p01_file, {**p01_manifest, "inputs": inventory * 2})
            with self.assertRaisesRegex(ValueError, "Duplicate input paths"):
                prepare(batch, inputs, output, coverage, baseline, 1)
            write_json(p01_file, p01_manifest)
            with tar.open("ab") as stream:
                stream.write(b"changed after P01")
            with self.assertRaisesRegex(ValueError, "Raw TAR disagrees"):
                prepare(batch, inputs, root / "different-output", coverage, baseline, 1)


if __name__ == "__main__":
    unittest.main()
