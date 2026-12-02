from io import BytesIO
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import unittest
import zipfile

from ghawtrace.p06.parse_logs import iter_agent_lines, parse_index, select_members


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


if __name__ == "__main__":
    unittest.main()
