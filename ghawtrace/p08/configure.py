"""Prepare a portable project-relative path map for the P08 explorer."""
import argparse
import json
import os
from pathlib import Path

from ghawtrace.feature_pipeline import write_json
from ghawtrace.p08.query import BATCH_NAMES, COURSE_COVERAGE


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--mode", choices=("full", "sample"), required=True)
    cli.add_argument("--output", type=Path, required=True)
    for name in BATCH_NAMES:
        cli.add_argument("--" + name, required=True, type=Path)
    cli.add_argument("--p03-report", type=Path, default=Path("reports/p03/p03_t02_acceptance.json"))
    cli.add_argument("--coverage-report", type=Path, help="P02 coverage report for the selected P01 export")
    cli.add_argument("--spark-prototypes", type=Path, default=Path("reports/p04/p04_prototypes.json"))
    args = cli.parse_args()
    config = {"mode": args.mode}
    paths = list(BATCH_NAMES)
    if args.mode == "full":
        paths.append("p03_report")
        if args.coverage_report is None:
            args.coverage_report = COURSE_COVERAGE
    if args.coverage_report is not None:
        paths.append("coverage_report")
    if not (args.p04 / "workflow_clusters.parquet").is_file():
        paths.append("spark_prototypes")
    for name in paths:
        path = getattr(args, name).resolve(strict=True)
        config[name] = os.path.relpath(path, args.output.resolve().parent)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    write_json(args.output, config)
    print(json.dumps({"config": str(args.output), "mode": args.mode}))


if __name__ == "__main__":
    main()
