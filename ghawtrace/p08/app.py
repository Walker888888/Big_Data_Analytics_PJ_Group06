"""Launch with streamlit run ghawtrace/p08/app.py -- --config PATH."""
import argparse
from collections import Counter
import datetime as dt
from pathlib import Path

import duckdb
import plotly.graph_objects as go
import streamlit as st

from ghawtrace.p08.query import Explorer


ALARM_NAMES = {"dormancy": "沉寂", "burst": "突发", "recovery": "恢复"}
STATE_NAMES = {"complete": "完整周", "partial": "不完整周",
               "unknown": "覆盖未知", "before_first_observation": "首次观测前"}
MODE_NAMES = {"sample": "样本", "full": "全量"}
SCORE_REASONS = {
    "longer_elapsed": "耗时高于历史中位数", "shorter_elapsed": "耗时低于历史中位数",
    "unusual_retries": "重试分项最高", "elapsed_and_retries": "耗时与重试分项并列最高",
    "within_baseline": "可用分项均为零", "insufficient_history": "历史可比记录不足",
    "missing_metrics": "缺少耗时和尝试次数", "not_completed": "运行尚未完成", "skipped": "运行已跳过",
    "invalid_update_time": "更新时间无效", "missing_conclusion": "运行结论缺失",
}


def format_value(value):
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.4f}"
    return str(value)


def valid_id(text):
    return text.isascii() and text.isdecimal() and len(text) <= 19 and 0 < int(text) <= 2**63 - 1


def utc_rows(rows):
    return [{k: v.isoformat(sep=" ") if isinstance(v, dt.datetime) else v for k, v in row.items()}
            for row in rows]


def weekly_chart(weeks, alarms):
    fig = go.Figure()
    for state, color in (("complete", "#26746a"), ("partial", "#91bfb3")):
        rows = [w for w in weeks if w["observation_state"] == state]
        if rows:
            fig.add_bar(name=STATE_NAMES[state], x=[w["week_start_utc"] for w in rows],
                        y=[w["run_count"] for w in rows], marker_color=color,
                        hovertemplate="%{x|%Y-%m-%d} · %{y} 次<extra>%{fullData.name}</extra>")
    for state, symbol in (("unknown", "x"), ("before_first_observation", "line-ns")):
        dates = [w["week_start_utc"] for w in weeks if w["observation_state"] == state]
        if dates:
            fig.add_scatter(name=STATE_NAMES[state], mode="markers", x=dates, y=[0] * len(dates),
                            marker={"symbol": symbol, "color": "#68737a", "size": 8},
                            hovertemplate="%{x|%Y-%m-%d} · 无观测值<extra>%{fullData.name}</extra>")
    counts = {w["week_start_utc"]: w["run_count"] for w in weeks}
    for kind, color in (("burst", "#ce7429"), ("dormancy", "#9e4857"), ("recovery", "#365ea5")):
        dates = [r["alarm_week_utc"] for r in alarms if r["interval_type"] == kind]
        if dates:
            fig.add_scatter(name=ALARM_NAMES[kind], mode="markers", x=dates, y=[counts.get(day) for day in dates],
                            marker={"symbol": "diamond", "color": color, "size": 10},
                            hovertemplate="%{x|%Y-%m-%d}<extra>%{fullData.name}报警</extra>")
    fig.update_layout(height=320, margin=dict(l=12, r=10, t=12, b=5), barmode="overlay",
                      legend=dict(orientation="h"), xaxis_title="UTC 周一", yaxis_title="运行次数")
    return fig


def show_workflow(explorer, repo, path):
    details = explorer.workflow(repo, path)
    profile, proto = details["profile"], details["prototype"]
    st.header("工作流画像")
    st.text(f"{repo}  /  {path}")
    a, b, c = st.columns(3)
    a.metric("运行次数", f"{profile['run_count']:,}")
    b.metric("活跃天数", profile["active_day_count"])
    c.metric("失败率", "—" if profile["failure_rate"] is None else f"{profile['failure_rate']:.1%}")
    st.caption("失败率分母为 success 与 failure 的运行数。")
    st.subheader(f"原型 {proto['id']} · {proto['name']}")
    st.text(proto["rationale"])
    with st.expander("原型分布与画像字段"):
        st.dataframe([{"原型": g["prototype_name_zh"], "工作流数": g["count"]}
                      for g in sorted(explorer.prototypes.values(), key=lambda g: g["cluster_id"])],
                     hide_index=True, width="stretch")
        st.json(profile, expanded=False)
    st.subheader("每周运行与生命周期报警")
    st.plotly_chart(weekly_chart(details["weeks"], details["alarms"]), width="stretch")
    if details["alarms"]:
        st.dataframe([{"类型": ALARM_NAMES[a["interval_type"]], "开始周": a["start_week_utc"],
                       "结束周": a["end_week_utc"], "报警周": a["alarm_week_utc"],
                       "延迟（周）": a["detection_delay_weeks"], "边界": a["boundary"]}
                      for a in details["alarms"]], hide_index=True, width="stretch")
    else:
        freq = Counter(w["observation_state"] for w in details["weeks"])
        statuses = details["interval_statuses"]
        names = {"low_support": "基线支持不足", "below_threshold": "沉寂时长未达阈值", "spike": "短时活动尖峰"}
        explanation = "、".join(f"{names.get(code, code)} {count} 段" for code, count in statuses.items())
        st.info(f"本批次没有达到检测阈值的区间。完整观测 {freq['complete']} 周，覆盖未知 {freq['unknown']} 周。"
                + (explanation + "。" if explanation else "检测器未记录候选区间。"))
    return profile["run_count"]


def show_run(detail):
    r = detail["run"]
    st.header(f"运行 {r['run_id']}")
    st.text(f"{r['event']}  ·  {r['status']}  ·  {r['conclusion'] or '结论缺失'}")
    a, b, c = st.columns(3)
    a.metric("运行分数", format_value(r["score"]))
    b.metric("耗时分项", format_value(r["elapsed_score"]))
    c.metric("重试分项", format_value(r["retry_score"]))
    reason = r["reason"]
    st.text(f"评分状态 {r['score_status']}  ·  {SCORE_REASONS.get(reason, '评分原因')}（{reason}）  ·  历史运行 {r['n_history']}")
    st.caption("运行分数取可用分项的最大值；仅一项可用记 partial，两项均无法估计记 unscored。")
    with st.expander("评分时点、参照窗口与原始观测"):
        cols = ("created_at_utc", "score_at_utc", "history_start_utc", "history_end_utc", "n_elapsed",
                "median_seconds", "mad_seconds", "elapsed_seconds", "n_attempts", "tail_count", "run_attempts")
        st.dataframe(utc_rows([{k: r[k] for k in cols}]), hide_index=True, width="stretch")
    st.subheader("归档 attempt 与证据")
    if detail["attempts"]:
        st.dataframe([{"attempt": a["attempt"], "仓库 TAR": a["tar_path"], "ZIP 成员": a["tar_member"],
                       "ZIP 字节数": a["archive_bytes"]} for a in detail["attempts"]],
                     hide_index=True, width="stretch")
        st.info("P01 已定位归档。P06 脱敏证据行尚待交付，当前无法判断指纹是否命中。")
    else:
        st.info("此 run 在本批 P01 索引中没有非空日志归档，可查看结构化评分；日志指纹缺失。")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()
    st.set_page_config(page_title="工作流行为查询 · 第 6 组", layout="wide")
    st.title("工作流行为查询")
    config = args.config.resolve()
    try:
        signature = (str(config), config.read_bytes())
        if st.session_state.get("input_signature") != signature:
            with st.spinner("正在核对批次来源、唯一键与行数…"):
                explorer = Explorer(config)
            old = st.session_state.get("explorer")
            if old is not None:
                old.close()
            st.session_state.explorer = explorer
            st.session_state.input_signature = signature
        explorer = st.session_state.explorer
    except (OSError, ValueError, KeyError, duckdb.Error) as exc:
        st.error(f"无法打开输入批次：{exc}")
        return
    totals = explorer.sources["rows"]
    st.caption(f"{MODE_NAMES[explorer.mode]} · {totals['profiles']:,} 个工作流 · {totals['runs']:,} 次运行 · "
               f"{explorer.sources['cluster_engine']} 聚类 · UTC")
    with st.sidebar:
        st.header("查询")
        linked_run = st.query_params.get("run", "")
        mode = st.radio("入口", ["按工作流", "按 run ID"], index=1 if linked_run else 0)
        if mode == "按 run ID":
            rid = st.text_input("run ID", value=linked_run, placeholder="如 29189310525").strip()
        else:
            needle = st.text_input("工作流路径", placeholder=".github/workflows/").strip()
            repo_filter = st.text_input("仓库 ID（可选）").strip()
            if repo_filter and not valid_id(repo_filter):
                st.warning("请输入有效的十进制仓库 ID。")
                return
            candidates = explorer.find_workflows(needle, repo_id=int(repo_filter) if repo_filter else None)
            choice = st.selectbox("工作流（最多 50 项，优先精确路径）", candidates,
                                  format_func=lambda x: f"{x['repo_id']} · {x['workflow_path']}")
        with st.expander("批次与来源"):
            st.json(explorer.sources)
    if mode == "按 run ID":
        if not rid:
            st.info("输入 run ID 可查看其工作流、评分与归档。")
            return
        if not valid_id(rid):
            st.warning("请输入有效的十进制 run ID。")
            return
        detail = explorer.run(int(rid))
        if detail is None:
            st.info("本批次未收录此 run。")
            return
        show_workflow(explorer, detail["run"]["repo_id"], detail["run"]["workflow_path"])
        show_run(detail)
    elif choice:
        repo, path = choice["repo_id"], choice["workflow_path"]
        count = show_workflow(explorer, repo, path)
        st.subheader("运行记录")
        page = st.number_input("页码（每页 50 条）", min_value=1, max_value=(count+49)//50, step=1,
                               key=f"page:{repo}:{path}")
        runs = explorer.runs(repo, path, offset=(page-1)*50)
        st.dataframe(utc_rows(runs), hide_index=True, width="stretch")
        pick = st.selectbox("查看本页 run", [r["run_id"] for r in runs], key=f"run:{repo}:{path}:{page}")
        if pick is not None:
            show_run(explorer.run(pick))
    else:
        st.info("没有匹配的工作流，请调整搜索条件。")


if __name__ == "__main__":
    main()
