# -*- coding: utf-8 -*-
"""Shared P04 feature contract, transforms, distance metrics, and prototype labels.

Compatible with both Python 2.7.5 (classroom Spark 2 workers) and Python 3.12.
"""
from __future__ import division, print_function

import math

VERSION = 1

# 10 core non-redundant behavioral features covering all 5 P03 dimensions:
# activity volume/cadence, duration, outcome/skip, UTC timing, trigger mix.
FEATURE_SPEC = (
    ("run_count", "log1p"),
    ("active_day_rate", "identity"),
    ("interval_median_seconds", "log1p"),
    ("elapsed_median_seconds", "log1p"),
    ("failure_rate", "identity"),
    ("skipped_rate", "identity"),
    ("hour_entropy_bits", "identity"),
    ("night_share_utc", "identity"),
    ("schedule_share", "identity"),
    ("webhook_share", "identity"),
)

FEATURE_NAMES = tuple(name for name, _ in FEATURE_SPEC)

# Additional unmodeled raw-unit columns summarized for prototype interpretation.
INTERPRETATION_EXTRA_COLS = (
    "observation_span_days",
    "mean_runs_per_active_day",
    "elapsed_p90_seconds",
    "retry_rate",
    "dispatch_share",
    "event_entropy_bits",
)

INTERPRETATION_COLUMNS = FEATURE_NAMES + INTERPRETATION_EXTRA_COLS

DEFAULT_K_VALUES = (4, 5, 6, 7, 8)
DEFAULT_SEEDS = (42, 102, 202)
DEFAULT_SELECTED_K = 6
DEFAULT_PRIMARY_SEED = 42
DEFAULT_MAX_ITER = 100
DEFAULT_TOL = 1e-4
DEFAULT_INIT_STEPS = 5
DEFAULT_N_INIT = 5

SINGLE_RUN_CLUSTER_ID = -1
CLUSTERED_STATUS = "clustered"
SINGLE_RUN_STATUS = "isolated_single_run"
SINGLE_RUN_REASON = "run_count_eq_1_no_interval_or_rhythm"
OBSERVATION_WINDOW_UTC = "2025-08-14 to 2026-09-21 UTC"


def exact_median(values):
    """Return exact median of finite numeric values; None if empty."""
    cleaned = []
    for v in values:
        if v is None:
            continue
        f = float(v)
        if not (math.isnan(f) or math.isinf(f)):
            cleaned.append(f)
    if not cleaned:
        return None
    cleaned.sort()
    n = len(cleaned)
    mid = n // 2
    if n % 2 == 1:
        return float(cleaned[mid])
    return 0.5 * (cleaned[mid - 1] + cleaned[mid])


def transform_value(value, transform):
    """Apply P04 feature transform to a single value (None stays None)."""
    if value is None:
        return None
    val = float(value)
    if math.isnan(val) or math.isinf(val):
        return None
    if transform == "log1p":
        if val < 0.0:
            val = 0.0
        return math.log1p(val)
    if transform == "identity":
        return val
    raise ValueError("Unsupported transform: " + str(transform))


def inverse_transform_value(value, transform):
    """Map transformed coordinate back to original physical units."""
    if value is None:
        return None
    val = float(value)
    if transform == "log1p":
        return max(0.0, math.expm1(val))
    if transform == "identity":
        return val
    raise ValueError("Unsupported transform: " + str(transform))


def unscale_center(scaled_center, means, stds, feature_spec=FEATURE_SPEC):
    """Convert standardized cluster center back to original physical units."""
    result = {}
    for idx, (name, tfm) in enumerate(feature_spec):
        std = float(stds[idx])
        mean = float(means[idx])
        transformed = float(scaled_center[idx]) * std + mean if std > 0.0 else mean
        result[name] = inverse_transform_value(transformed, tfm)
    return result


def canonical_cluster_permutation(raw_counts, raw_centers):
    """Map arbitrary cluster ids to deterministic ids sorted by (-count, center)."""
    items = []
    for raw_id, center in enumerate(raw_centers):
        count = int(raw_counts.get(raw_id, 0))
        items.append((-count, tuple(round(float(x), 9) for x in center), raw_id))
    items.sort()
    mapping = {}
    for new_id, item in enumerate(items):
        mapping[item[2]] = new_id
    return mapping


def nearest_and_second_distances(point, centers):
    """Return (nearest_id, nearest_dist, second_id, second_dist, margin, ratio)."""
    if not centers:
        raise ValueError("Cluster centers must not be empty")
    dists = []
    for cid, center in enumerate(centers):
        sq = 0.0
        for a, b in zip(point, center):
            diff = float(a) - float(b)
            sq += diff * diff
        dists.append((math.sqrt(sq), cid))
    dists.sort()
    d1, c1 = dists[0]
    if len(dists) > 1:
        d2, c2 = dists[1]
        margin = d2 - d1
        ratio = (d1 / d2) if d2 > 0.0 else 0.0
    else:
        c2 = c1
        d2 = d1
        margin = 0.0
        ratio = 0.0
    return int(c1), float(d1), int(c2), float(d2), float(margin), float(ratio)


def infer_prototype_label(raw_medians, cluster_id):
    """Assign evidence-backed prototype slug, Chinese name, and rationale."""
    if int(cluster_id) == SINGLE_RUN_CLUSTER_ID:
        return (
            "single_run_observed_once",
            "单次运行（观测期仅见1次）",
            "在 " + OBSERVATION_WINDOW_UTC + " 观测窗口内仅记录到 1 次运行，无运行间隔与节律统计量，单独隔离追踪。",
        )
    sched = float(raw_medians.get("schedule_share", 0.0) or 0.0)
    web = float(raw_medians.get("webhook_share", 0.0) or 0.0)
    skip = float(raw_medians.get("skipped_rate", 0.0) or 0.0)
    fail = float(raw_medians.get("failure_rate", 0.0) or 0.0)
    night = float(raw_medians.get("night_share_utc", 0.0) or 0.0)
    adr = float(raw_medians.get("active_day_rate", 0.0) or 0.0)
    runs = float(raw_medians.get("run_count", 0.0) or 0.0)
    elapsed = float(raw_medians.get("elapsed_median_seconds", 0.0) or 0.0)

    if skip >= 0.50:
        return (
            "webhook_high_skip_fast",
            "Webhook高频触发且高跳过短任务",
            "由 Webhook 事件主导（schedule_share 中位接近 0），高频运行但 skipped_rate 极高、中位耗时极短。",
        )
    if sched >= 0.70 and night >= 0.70:
        return (
            "scheduled_utc_night_failing",
            "UTC深夜定时高失败任务",
            "定时触发为主，运行高度集中在 UTC 00:00-05:59（night_share_utc 中位高、小时熵低），且 failure_rate 高。",
        )
    if sched >= 0.70 and adr < 0.35:
        return (
            "scheduled_sparse_periodic_failing",
            "低频周期性定时高失败任务",
            "定时触发为主，活跃天比例低（周级或更长周期运行间隔），单次历史中失败占主导。",
        )
    if sched >= 0.70 and fail < 0.70 and runs >= 60.0:
        return (
            "scheduled_daily_mixed_long",
            "高频日常定时较长耗时混合结果任务",
            "日级定时为主、活跃度高、中位运行次数多、观测耗时较长，结果呈成功与失败混合分布。",
        )
    if sched >= 0.70:
        return (
            "scheduled_daily_high_failure",
            "日常定时高失败短任务",
            "日级定时触发为主，活跃天比例高，耗时较短且 failure_rate 高（主要运行集中在 UTC 白天时段）。",
        )
    if web >= 0.50:
        return (
            "webhook_event_driven_moderate",
            "Webhook事件驱动常规耗时低失败任务",
            "由代码推送/PR 等 Webhook 事件驱动，无高跳过特征，中位耗时较长且失败率偏低。",
        )
    return (
        "mixed_behavior_cluster_" + str(cluster_id),
        "混合行为原型_" + str(cluster_id),
        "多维指标呈混合分布（run_count 中位 %.1f，耗时中位 %.1fs）。" % (runs, elapsed),
    )
