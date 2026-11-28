"""Cross-engine verification, exact Silhouette/ARI scoring, and prototype reporting for P04."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from sklearn.metrics import adjusted_rand_score, silhouette_samples

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p04.cluster_pipeline import (
    build_prototype_report,
    evaluate_k_grid,
    preprocess_profile,
    resolve_profile_path,
)
from ghawtrace.p04.spec import (
    CLUSTERED_STATUS,
    FEATURE_NAMES,
    SINGLE_RUN_CLUSTER_ID,
    SINGLE_RUN_STATUS,
    VERSION,
)


def _read_parquet_rows(path):
    dataset = ds.dataset(path, format="parquet")
    return dataset.to_table()


def verify_worker_breakdown(clusters_table, manifest, mode):
    """Reconcile persisted (worker, cluster_status, cluster_id) counts with manifest."""
    if not manifest.get("worker_breakdown"):
        raise ValueError("Missing worker_breakdown in cluster manifest")
    stored = Counter()
    for row in clusters_table.select(["worker", "cluster_status", "cluster_id"]).to_pylist():
        stored[(row["worker"], row["cluster_status"], int(row["cluster_id"]))] += 1

    reported = Counter()
    for item in manifest["worker_breakdown"]:
        reported[(item["worker"], item["cluster_status"], int(item["cluster_id"]))] += int(item["count"])

    if dict(stored) != dict(reported):
        raise ValueError(f"Worker/status/cluster breakdown differs from manifest for {mode}")

    workers = Counter()
    for (worker, _, _), count in stored.items():
        if not worker:
            raise ValueError("Empty worker name in persisted cluster rows")
        workers[worker] += count

    if sum(workers.values()) != manifest["rows"] or (mode != "sample" and len(workers) < 2):
        raise ValueError(f"Incomplete multi-worker evidence for {mode}: {dict(workers)}")
    return dict(workers)


def _load_spark_batch(batch_dir, profile_sha256, p03_batch_id):
    batch_dir = Path(batch_dir)
    manifest = json.loads((batch_dir / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("status") != "success" or manifest.get("version") != VERSION:
        raise ValueError(f"Invalid P04 manifest in {batch_dir}")
    if p03_batch_id and manifest.get("p03_batch_id") != p03_batch_id:
        raise ValueError(f"P03 batch ID mismatch: {manifest.get('p03_batch_id')} vs {p03_batch_id}")
    if manifest.get("p03_profile_sha256") != profile_sha256:
        raise ValueError(
            f"P03 profile SHA-256 mismatch: {manifest.get('p03_profile_sha256')} vs {profile_sha256}"
        )
    if manifest.get("mode") != "sample" and not str(manifest.get("master", "")).startswith("spark://"):
        raise ValueError(f"Expected Spark Standalone master for full run, got {manifest.get('master')}")

    clusters_table = _read_parquet_rows(batch_dir / "workflow_clusters")
    grid_table = _read_parquet_rows(batch_dir / "grid_assignments")
    std_table = _read_parquet_rows(batch_dir / "standardized_features")
    return manifest, clusters_table, grid_table, std_table


def verify_p04(
    profile_input,
    spark_batch,
    repeat_batch=None,
    local_batch=None,
    z_tol=1e-9,
):
    """Verify Spark 2 P04 clustering batch against P03 profile and optional repeat/sklearn batches."""
    profile_path, p03_manifest_path = resolve_profile_path(profile_input)
    p03_manifest = json.loads(p03_manifest_path.read_text(encoding="utf-8")) if p03_manifest_path else None
    p03_batch_id = p03_manifest["batch_id"] if p03_manifest else None
    profile_sha256 = sha256_file(profile_path)

    prep = preprocess_profile(profile_path)
    multi_index = {key: idx for idx, key in enumerate(prep.multi_keys)}
    single_key_set = {(r["repo_id"], r["workflow_path"]) for r in prep.single_rows}
    all_key_set = set(multi_index) | single_key_set

    manifest, clusters_tbl, grid_tbl, std_tbl = _load_spark_batch(
        spark_batch, profile_sha256, p03_batch_id
    )
    mode = manifest.get("mode", "full")
    worker_rows = verify_worker_breakdown(clusters_tbl, manifest, mode)

    # 1. Verify row/key conservation and single-run isolation.
    cluster_rows = clusters_tbl.to_pylist()
    if len(cluster_rows) != prep.total_rows:
        raise ValueError(f"Row count mismatch: {len(cluster_rows)} vs {prep.total_rows}")
    seen_cluster_keys = {}
    spark_single_keys = set()
    for row in cluster_rows:
        key = (row["repo_id"], row["workflow_path"])
        if key in seen_cluster_keys:
            raise ValueError(f"Duplicate cluster key: {key}")
        seen_cluster_keys[key] = row
        if row["cluster_status"] == SINGLE_RUN_STATUS:
            if int(row["cluster_id"]) != SINGLE_RUN_CLUSTER_ID:
                raise ValueError(f"Single-run workflow must have cluster_id=-1: {key}")
            spark_single_keys.add(key)
        elif row["cluster_status"] == CLUSTERED_STATUS:
            if int(row["cluster_id"]) < 0 or row["distance_to_center"] is None:
                raise ValueError(f"Clustered workflow missing assignment/distance: {key}")
        else:
            raise ValueError(f"Unknown cluster_status: {row['cluster_status']}")

    if set(seen_cluster_keys) != all_key_set:
        raise ValueError("Cluster output workflow key set differs from P03 workflow_profile")
    if spark_single_keys != single_key_set:
        raise ValueError("Single-run isolated workflow set differs from run_count == 1 rows")

    # 2. Element-wise check of Spark standardized features against Python 3 reference.
    std_rows = std_tbl.to_pylist()
    if len(std_rows) != len(prep.multi_rows):
        raise ValueError(f"Standardized feature row mismatch: {len(std_rows)} vs {len(prep.multi_rows)}")
    max_z_diff = 0.0
    max_center_diff = 0.0
    z_cols = ["z_" + name for name in FEATURE_NAMES]
    seen_std = set()
    for row in std_rows:
        key = (row["repo_id"], row["workflow_path"])
        if key not in multi_index or key in seen_std:
            raise ValueError(f"Unexpected or duplicate standardized feature key: {key}")
        seen_std.add(key)
        idx = multi_index[key]
        for j, col in enumerate(z_cols):
            diff = abs(float(row[col]) - float(prep.standardized_matrix[idx, j]))
            if diff > max_z_diff:
                max_z_diff = diff
    if max_z_diff > z_tol:
        raise ValueError(f"Standardized feature drift {max_z_diff:.3e} exceeds {z_tol:.1e}")

    # 3. Exact Silhouette and cross-seed ARI over Spark 2 K x seed grid.
    grid_rows = grid_tbl.to_pylist()
    if len(grid_rows) != len(prep.multi_rows):
        raise ValueError("Grid assignment row count mismatch")
    grid_by_key = {}
    for row in grid_rows:
        key = (row["repo_id"], row["workflow_path"])
        if key not in multi_index or key in grid_by_key:
            raise ValueError(f"Unexpected or duplicate grid key: {key}")
        grid_by_key[key] = row

    labels_by_k_seed = {}
    wsse_by_k_seed = {
        (int(item["k"]), int(item["seed"])): float(item["wsse"])
        for item in manifest["k_grid_summary"]
    }
    for k in manifest["k_values"]:
        for seed in manifest["seeds"]:
            col = f"k{k}_s{seed}"
            arr = np.asarray([int(grid_by_key[key][col]) for key in prep.multi_keys], dtype=np.int32)
            labels_by_k_seed[(int(k), int(seed))] = arr

    k_selection = evaluate_k_grid(prep.standardized_matrix, labels_by_k_seed, inertias=wsse_by_k_seed)
    k_selection.update({
        "engine": manifest["engine"],
        "spark_version": manifest["spark_version"],
        "application_id": manifest["application_id"],
        "p03_batch_id": manifest.get("p03_batch_id"),
        "selected_k": int(manifest["selected_k"]),
        "primary_seed": int(manifest["primary_seed"]),
        "multi_run_workflows": len(prep.multi_rows),
        "single_run_workflows": len(prep.single_rows),
    })

    # Verify canonical distance assignments match raw primary model predictions (ARI == 1.0).
    sel_k = int(manifest["selected_k"])
    pri_seed = int(manifest["primary_seed"])
    canon_labels = np.asarray(
        [int(seen_cluster_keys[k]["cluster_id"]) for k in prep.multi_keys], dtype=np.int32
    )
    raw_primary_labels = labels_by_k_seed[(sel_k, pri_seed)]
    canon_vs_raw_ari = float(adjusted_rand_score(canon_labels, raw_primary_labels))
    if canon_vs_raw_ari < 1.0 - 1e-12:
        raise ValueError(f"Canonical cluster IDs diverge from primary model predictions: ARI={canon_vs_raw_ari}")

    # Build full prototype report from Spark 2 final assignments.
    distances = np.asarray([float(seen_cluster_keys[k]["distance_to_center"]) for k in prep.multi_keys])
    sec_clusters = np.asarray([int(seen_cluster_keys[k]["second_nearest_cluster"]) for k in prep.multi_keys])
    sec_distances = np.asarray([float(seen_cluster_keys[k]["second_nearest_distance"]) for k in prep.multi_keys])
    margins = np.asarray([float(seen_cluster_keys[k]["boundary_margin"]) for k in prep.multi_keys])
    ratios = np.asarray([float(seen_cluster_keys[k]["distance_ratio"]) for k in prep.multi_keys])
    sil_samples = (
        silhouette_samples(prep.standardized_matrix, canon_labels)
        if 2 <= len(set(canon_labels.tolist())) < len(canon_labels)
        else None
    )
    canonical_centers_scaled = {
        int(cid): vec for cid, vec in manifest["canonical_centers_scaled"].items()
    }
    prototypes = build_prototype_report(
        prep,
        canon_labels,
        distances,
        sec_clusters,
        sec_distances,
        margins,
        ratios,
        sil_samples,
        canonical_centers_scaled,
    )
    prototypes["source_application_id"] = manifest["application_id"]
    prototypes["selected_k"] = sel_k
    prototypes["primary_seed"] = pri_seed

    # 4. Optional repeat batch comparison (e.g. 24 vs 17 partitions).
    repeat_report = None
    if repeat_batch is not None:
        rep_manifest, rep_clusters_tbl, _, _ = _load_spark_batch(
            repeat_batch, profile_sha256, p03_batch_id
        )
        rep_workers = verify_worker_breakdown(rep_clusters_tbl, rep_manifest, rep_manifest.get("mode", "full"))
        rep_map = {
            (r["repo_id"], r["workflow_path"]): int(r["cluster_id"])
            for r in rep_clusters_tbl.select(["repo_id", "workflow_path", "cluster_id"]).to_pylist()
        }
        if set(rep_map) != all_key_set:
            raise ValueError("Repeat batch key set differs from P03 workflow_profile")
        rep_multi = np.asarray([rep_map[k] for k in prep.multi_keys], dtype=np.int32)
        repeat_ari = float(adjusted_rand_score(canon_labels, rep_multi))
        exact_matches = int(np.sum(canon_labels == rep_multi))
        repeat_report = {
            "application_id": rep_manifest["application_id"],
            "output_uri": rep_manifest.get("output_uri"),
            "partitions": rep_manifest.get("partitions"),
            "worker_rows": rep_workers,
            "ari_vs_primary": repeat_ari,
            "exact_canonical_matches": exact_matches,
            "exact_match_rate": exact_matches / len(prep.multi_keys),
        }

    # 5. Optional local scikit-learn batch cross-engine comparison.
    cross_engine_report = None
    if local_batch is not None:
        local_batch = Path(local_batch)
        loc_manifest = json.loads((local_batch / "manifest.json").read_text(encoding="utf-8"))
        if loc_manifest.get("p03_profile_sha256") != profile_sha256:
            raise ValueError("Local sklearn batch P03 profile SHA-256 differs")
        loc_tbl = pq.read_table(local_batch / "workflow_clusters.parquet")
        loc_map = {
            (r["repo_id"], r["workflow_path"]): int(r["cluster_id"])
            for r in loc_tbl.select(["repo_id", "workflow_path", "cluster_id"]).to_pylist()
        }
        if set(loc_map) != all_key_set:
            raise ValueError("Local sklearn batch key set differs")
        loc_multi = np.asarray([loc_map[k] for k in prep.multi_keys], dtype=np.int32)
        cross_ari = float(adjusted_rand_score(canon_labels, loc_multi))
        loc_k_sel = json.loads((local_batch / "k_selection.json").read_text(encoding="utf-8"))
        loc_sel_row = next(
            (r for r in loc_k_sel["summary_by_k"] if int(r["k"]) == sel_k), None
        )
        cross_engine_report = {
            "local_batch_id": loc_manifest["batch_id"],
            "selected_k": sel_k,
            "spark2_vs_sklearn_ari": cross_ari,
            "sklearn_silhouette_mean": loc_sel_row["silhouette_mean"] if loc_sel_row else None,
            "sklearn_cross_seed_ari_mean": loc_sel_row["cross_seed_ari_mean"] if loc_sel_row else None,
        }

    sel_row = next(r for r in k_selection["summary_by_k"] if int(r["k"]) == sel_k)
    acceptance = {
        "status": "success",
        "p03_batch_id": p03_batch_id,
        "p03_profile_sha256": profile_sha256,
        "spark_application_id": manifest["application_id"],
        "spark_version": manifest["spark_version"],
        "spark_master": manifest["master"],
        "output_uri": manifest.get("output_uri"),
        "partitions": manifest.get("partitions"),
        "rows": prep.total_rows,
        "unique_workflows": prep.total_rows,
        "multi_run_workflows": len(prep.multi_rows),
        "single_run_workflows": len(prep.single_rows),
        "key_differences": 0,
        "single_run_set_exact_match": True,
        "max_standardized_feature_diff": float(max_z_diff),
        "canonical_vs_raw_primary_ari": canon_vs_raw_ari,
        "selected_k": sel_k,
        "primary_seed": pri_seed,
        "selected_k_silhouette_mean": sel_row["silhouette_mean"],
        "selected_k_cross_seed_ari_mean": sel_row["cross_seed_ari_mean"],
        "selected_k_cross_seed_ari_min": sel_row["cross_seed_ari_min"],
        "canonical_cluster_sizes": manifest["canonical_cluster_sizes"],
        "worker_rows": worker_rows,
        "repeat_run": repeat_report,
        "cross_engine": cross_engine_report,
    }
    return {
        "acceptance": acceptance,
        "k_selection": k_selection,
        "prototypes": prototypes,
    }


def _write_atomic(path, payload):
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as tmp:
        tmp_file = Path(tmp) / path.name
        write_json(tmp_file, payload)
        tmp_file.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile-input", type=Path, required=True)
    parser.add_argument("--spark-batch", type=Path, required=True)
    parser.add_argument("--repeat-batch", type=Path)
    parser.add_argument("--local-batch", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()

    result = verify_p04(
        args.profile_input,
        args.spark_batch,
        repeat_batch=args.repeat_batch,
        local_batch=args.local_batch,
    )
    _write_atomic(args.report_dir / "p04_cluster_acceptance.json", result["acceptance"])
    _write_atomic(args.report_dir / "p04_k_selection.json", result["k_selection"])
    _write_atomic(args.report_dir / "p04_prototypes.json", result["prototypes"])
    print(json.dumps({
        "status": result["acceptance"]["status"],
        "rows": result["acceptance"]["rows"],
        "selected_k": result["acceptance"]["selected_k"],
        "max_standardized_feature_diff": result["acceptance"]["max_standardized_feature_diff"],
        "worker_rows": result["acceptance"]["worker_rows"],
    }))


if __name__ == "__main__":
    main()
