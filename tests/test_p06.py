from io import BytesIO
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import unittest
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.inputs import ATTEMPT_INDEX_SCHEMA
from ghawtrace.p06.fingerprint import FEATURE_GROUPS, collect_fingerprint, export_sample
from ghawtrace.p06.parse_logs import LogLine, iter_agent_lines, parse_index, select_members


def make_zip(contents):
    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, content in contents.items():
            archive.writestr(name, content)
    return buffer.getvalue()


class ParseLogsTests(unittest.TestCase):
    def test_job_deduplicates_step_copy_and_retains_original_locations(self):
        content = b"\xef\xbb\xbfstart\r\n\r\nrepeat\r\nrepeat\r\n"
        with zipfile.ZipFile(BytesIO(make_zip({
            "3_agent.txt": content,
            "agent/2_Run.txt": content,
            "agent/system.txt": "system metadata\n",
            "4_activation.txt": "activation\n",
        }))) as archive:
            source, members = select_members(archive)
            lines = list(iter_agent_lines(archive, members))
        self.assertEqual(source, "job")
        self.assertEqual([(line.member, line.line_no, line.text) for line in lines], [
            ("3_agent.txt", 1, "start"), ("3_agent.txt", 3, "repeat"), ("3_agent.txt", 4, "repeat"),
        ])

    def test_falls_back_to_step_logs_and_excludes_system_metadata(self):
        with zipfile.ZipFile(BytesIO(make_zip({
            "agent/2_Run.txt": "\n output\n",
            "agent/3_Post.txt": "done\n",
            "agent/system.txt": "metadata\n",
            "activation/1_Run.txt": "other\n",
        }))) as archive:
            source, members = select_members(archive)
            lines = list(iter_agent_lines(archive, members))
        self.assertEqual(source, "step")
        self.assertEqual([(line.member, line.line_no) for line in lines], [
            ("agent/2_Run.txt", 2), ("agent/3_Post.txt", 1),
        ])

    def test_parses_index_and_keeps_an_outcome_for_each_failure(self):
        archives = [
            make_zip({"2_agent.txt": "valid\n"}),
            make_zip({"agent/system.txt": "metadata only\n"}),
            make_zip({"agent/2_Run.txt": b"valid first line\n\xff\n"}),
            b"not a ZIP",
            make_zip({"agent/2_Run.txt": " \n"}),
            make_zip({"2_agent.txt": "bad indexed size\n"}),
        ]
        with TemporaryDirectory() as folder:
            root = Path(folder)
            rows = []
            with tarfile.open(root / "repo.tar", "w") as tar:
                for i, payload in enumerate(archives, 1):
                    name = f"{i}.zip"
                    entry = tarfile.TarInfo(name)
                    entry.size = len(payload)
                    tar.addfile(entry, BytesIO(payload))
                    rows.append(dict(
                        run_id=i, attempt=1, repo_id=1, tar_path="repo.tar", tar_member=name,
                        archive_bytes=len(payload),
                    ))
            rows[-1]["archive_bytes"] += 1
            rows.append({**rows[0], "run_id": 7, "tar_member": "missing.zip"})
            rows.append({**rows[0], "run_id": 8, "tar_path": "../repo.tar"})
            rows.append({**rows[0], "run_id": 9, "tar_path": "missing.tar"})
            results = list(parse_index(rows, root))
        self.assertEqual([row["run_id"] for row in results], list(range(1, 10)))
        self.assertEqual([
            (row["parse_status"], row["eligible_lines"], row["error_code"]) for row in results
        ], [
            ("parsed", 1, None), ("no_target_member", None, None),
            ("failed", None, "invalid_utf8"), ("failed", None, "invalid_zip"),
            ("parsed", 0, None), ("failed", None, "archive_size_mismatch"),
            ("failed", None, "missing_tar_member"), ("failed", None, "invalid_tar_path"),
            ("failed", None, "missing_tar"),
        ])



class FingerprintTests(unittest.TestCase):
    def test_counts_typed_events_and_preserves_only_safe_evidence(self):
        records = [
            "[info] Retry attempt 2/3 for gateway https://private.invalid/token",
            "[claude-runner] 2026-12-02T10:15:30.123 retry 2/3: wait before new attempt",
            "[claude-runner] 2026-12-02T10:15:30.123 retry 2/3: reached max retries",
            '[litellm-gh-aw-proxy] HTTP Request: POST http://secret.invalid/v1 "HTTP/1.1 429 Too Many Requests"',
            '{"type":"error","error":{"type":"overloaded_error","message":"secret payload"}}',
            "└ Command blocked: echo PRIVATE ARGUMENT",
            '{"type":"tool.execution_complete","data":{"success":false,"error":{"code":"policy_denied"}}}',
            "[copilot-runner] attempt 1: no output produced",
            "[copilot-runner] attempt 2: final report not generated",
        ]
        lines = [
            LogLine("3_agent.txt", number, f"2026-12-02T10:15:30.123Z {record}")
            for number, record in enumerate(records, 1)
        ]
        count, result = collect_fingerprint(lines)
        self.assertEqual(count, 9)
        for group in FEATURE_GROUPS:
            self.assertEqual(result[f"fp_{group}_count"], 2)
            self.assertAlmostEqual(result[f"fp_{group}_per_100_lines"], 200 / 9)
        evidence = result["_evidence"]
        self.assertEqual([row["line_no"] for row in evidence], [1, 2, 4, 5, 6, 7, 8, 9])
        self.assertIn("HTTP 429", evidence[2]["redacted_excerpt"])
        for value in ("private.invalid", "secret.invalid", "secret payload", "PRIVATE ARGUMENT"):
            self.assertNotIn(value, repr(evidence))

    def test_quoted_report_configuration_and_normal_activity_are_ignored(self):
        records = [
            'echo "[info] Retry attempt 1/3"',
            "> [info] Retry attempt 1/3",
            "\x60\x60\x60text",
            "└ Command blocked: quoted failure",
            "\x60\x60\x60",
            '{"type":"assistant","message":"permission denied, no report"}',
            '{"type":"error","role":"assistant","error":{"type":"rate_limit_error"}}',
            '{"type":"tool.execution_complete","data":{"success":true,"message":"tool denied"}}',
            "retries: 3",
            "[info] Retrying gateway (announcement)",
            "[info] gateway recovered after retry attempt 2",
            '[litellm-gh-aw-proxy] HTTP Request: POST https://example.invalid "HTTP/1.1 200 OK"',
            "[copilot-runner] report produced and workflow completed",
        ]
        count, result = collect_fingerprint(LogLine("3_agent.txt", i, text)
                                            for i, text in enumerate(records, 1))
        self.assertEqual(count, len(records))
        self.assertEqual(result["_evidence"], [])
        for group in FEATURE_GROUPS:
            self.assertEqual(result[f"fp_{group}_count"], 0)
            self.assertEqual(result[f"fp_{group}_per_100_lines"], 0.0)
        _, empty = collect_fingerprint([])
        self.assertIsNone(empty["fp_internal_retry_per_100_lines"])

    def test_failed_attempt_drops_partial_fingerprint_and_evidence(self):
        payloads = [
            make_zip({"3_agent.txt": b"[info] Retry attempt 1/3\n\xff\n"}),
            make_zip({"3_agent.txt": "[info] Retry attempt 1/3\n"}),
            make_zip({"agent/system.txt": "environment metadata\n"}),
        ]
        with TemporaryDirectory() as folder:
            root = Path(folder)
            inputs = root / "inputs"
            inputs.mkdir()
            rows = []
            with tarfile.open(inputs / "repo.tar", "w") as tar:
                for i, payload in enumerate(payloads, 1):
                    member = tarfile.TarInfo(f"{i}.zip")
                    member.size = len(payload)
                    tar.addfile(member, BytesIO(payload))
                    rows.append(dict(
                        run_id=i, attempt=1, repo_id=1, tar_path="repo.tar",
                        tar_member=member.name, archive_bytes=len(payload),
                    ))
            batch = root / "p01"
            batch.mkdir()
            index = batch / "attempt_index.parquet"
            pq.write_table(pa.Table.from_pylist(rows, schema=ATTEMPT_INDEX_SCHEMA), index)
            output = root / "p06"
            manifest = export_sample(index, inputs, output)
            fingerprints = pq.read_table(output / "attempt_fingerprint.parquet").to_pylist()
            evidence = pq.read_table(output / "log_evidence.parquet").to_pylist()
            self.assertEqual(manifest, export_sample(index, inputs, root / "repeat"))
            self.assertEqual(manifest["parse_status_counts"], {
                "failed": 1, "parsed": 1, "no_target_member": 1,
            })
            with self.assertRaises(FileExistsError):
                export_sample(index, inputs, output)
        self.assertEqual([row["fp_internal_retry_count"] for row in fingerprints], [None, 1, None])
        self.assertEqual([(row["run_id"], row["line_no"]) for row in evidence], [(2, 1)])


if __name__ == "__main__":
    unittest.main()
