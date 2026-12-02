"""Read Agent job logs and produce one parsing status per P01 attempt."""

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
from pathlib import Path
import re
import shutil
import tarfile
import tempfile
import zipfile
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

from ..inputs import ATTEMPT_INDEX_SCHEMA
from ..pipeline import sha256_file

PARSER_VERSION = "1"
JOB_LOG = re.compile(r"(?:[0-9]+_)?agent\.txt")
PARSE_SCHEMA = pa.schema([
    *ATTEMPT_INDEX_SCHEMA,
    pa.field("parse_status", pa.string(), nullable=False),
    pa.field("source_kind", pa.string()),
    pa.field("members", pa.list_(pa.string()), nullable=False),
    pa.field("eligible_lines", pa.int64()),
    pa.field("error_code", pa.string()),
])


@dataclass(frozen=True)
class LogLine:
    member: str
    line_no: int
    text: str


def select_members(archive):
    """A whole-job log supersedes step logs of the same Agent job."""
    jobs, steps = [], []
    for member in archive.infolist():
        if member.is_dir():
            continue
        name = member.filename
        parent, separator, basename = name.partition("/")
        if not separator and JOB_LOG.fullmatch(name):
            jobs.append(member)
        elif parent == "agent" and basename.endswith(".txt") and "/" not in basename:
            if basename != "system.txt":
                steps.append(member)
    if jobs:
        return "job", jobs
    if steps:
        return "step", steps
    return None, []


def iter_agent_lines(archive, members):
    """Yield nonblank lines with original ZIP member names and 1-based positions."""
    for member in members:
        with archive.open(member) as stream:
            for line_no, raw in enumerate(stream, 1):
                encoding = "utf-8-sig" if line_no == 1 else "utf-8"
                text = raw.decode(encoding).rstrip("\r\n")
                if text.strip():
                    yield LogLine(member.filename, line_no, text)


def attempt_result(row, status, source=None, members=(), eligible_lines=None, error=None):
    return {
        **row, "parse_status": status, "source_kind": source,
        "members": [member.filename for member in members],
        "eligible_lines": eligible_lines, "error_code": error,
    }


def parse_attempt(tar, tar_member, row, collect):
    if tar_member is None:
        return attempt_result(row, "failed", error="missing_tar_member")
    if not tar_member.isfile():
        return attempt_result(row, "failed", error="non_file_tar_member")
    if tar_member.size != row["archive_bytes"]:
        return attempt_result(row, "failed", error="archive_size_mismatch")

    source, members, extra = None, [], {}
    try:
        with tar.extractfile(tar_member) as zipped, tempfile.SpooledTemporaryFile(
            max_size=8 * 1024 * 1024
        ) as seekable:
            shutil.copyfileobj(zipped, seekable)
            seekable.seek(0)
            with zipfile.ZipFile(seekable) as archive:
                source, members = select_members(archive)
                if not members:
                    return attempt_result(row, "no_target_member")
                if len({member.filename for member in members}) != len(members):
                    return attempt_result(row, "failed", source, members, error="duplicate_zip_name")
                lines = iter_agent_lines(archive, members)
                if collect is None:
                    line_count = sum(1 for _ in lines)
                else:
                    line_count, extra = collect(lines)
    except UnicodeDecodeError:
        return attempt_result(row, "failed", source, members, error="invalid_utf8")
    except (zipfile.BadZipFile, zipfile.LargeZipFile, RuntimeError, EOFError, zlib.error):
        return attempt_result(row, "failed", source, members, error="invalid_zip")
    except (OSError, tarfile.TarError):
        return attempt_result(row, "failed", source, members, error="archive_io_error")
    return {**attempt_result(row, "parsed", source, members, line_count), **extra}


def parse_index(rows, input_root, collect=None):
    """Scan one TAR at a time, keeping one nested ZIP and one log line open."""
    groups = defaultdict(list)
    keys = set()
    for row in rows:
        key = row["run_id"], row["attempt"]
        if key in keys:
            raise ValueError(f"Duplicate attempt index key: {key}")
        keys.add(key)
        groups[row["tar_path"]].append(row)

    for relative_path, attempts in groups.items():
        path = (input_root / relative_path).resolve()
        if Path(relative_path).is_absolute() or not path.is_relative_to(input_root):
            for row in attempts:
                yield attempt_result(row, "failed", error="invalid_tar_path")
            continue
        try:
            with tarfile.open(path, "r:") as tar:
                by_name = {}
                duplicates = set()
                for member in tar:
                    if member.name in by_name:
                        duplicates.add(member.name)
                    by_name[member.name] = member
                for row in attempts:
                    name = row["tar_member"]
                    if name in duplicates:
                        yield attempt_result(row, "failed", error="duplicate_tar_name")
                    else:
                        yield parse_attempt(tar, by_name.get(name), row, collect)
        except FileNotFoundError:
            for row in attempts:
                yield attempt_result(row, "failed", error="missing_tar")
        except (OSError, tarfile.TarError):
            for row in attempts:
                yield attempt_result(row, "failed", error="invalid_tar")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--attempt-index", type=Path, required=True)
    parser.add_argument("--input-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    index, root, output = (p.resolve() for p in (args.attempt_index, args.input_root, args.output))
    if not root.is_dir():
        parser.error("--input-root must be an existing P01 input directory")
    if output.is_relative_to(root) or output.is_relative_to(index.parent):
        parser.error("--output must be outside the P01 input and batch directories")
    index_digest = sha256_file(index)
    rows = pq.read_table(index, schema=ATTEMPT_INDEX_SCHEMA).to_pylist()
    results = list(parse_index(rows, root))
    results.sort(key=lambda row: (row["run_id"], row["attempt"]))

    metadata = {"p06_t01_parser_version": PARSER_VERSION, "attempt_index_sha256": index_digest}
    schema = PARSE_SCHEMA.with_metadata(metadata)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".p06-t01-", dir=output.parent) as staging:
        staged = Path(staging) / output.name
        pq.write_table(pa.Table.from_pylist(results, schema=schema), staged)
        staged.replace(output)
    print(json.dumps({
        "status": "success", "output": str(output), "rows": len(results),
        "input_rows": len(rows), "attempt_index": str(index), **metadata,
        "parse_status_counts": dict(Counter(row["parse_status"] for row in results)),
        "error_counts": dict(Counter(row["error_code"] for row in results if row["error_code"])),
        "eligible_lines": sum(row["eligible_lines"] or 0 for row in results),
    }, sort_keys=True))


if __name__ == "__main__":
    main()
