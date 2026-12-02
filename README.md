# Agent 运行行为画像与异常发现

大数据分析技术期末项目 · 第 6 组 · 选题 5

在课程集群分析 GitHub Agent 工作流画像、运行异常和节律，用日志追查遗漏案例，演示从工作流回溯到 run 和日志行。

## 当前可用内容

P00–P05 已验收。P01 提供共用样本；P02 完成五节点盘点、清洗、分区实验与日志覆盖审计。P03 三台 Worker 双跑 11,396 × 106 画像并独立对账，59 个 UTC 周的四表已发布 HDFS。P04 三台 Worker 将同批工作流分为 6+1 类。P05 运行评分经集群双跑与本机 Spark 4 逐键对账，生命周期检测与回测在开发机全量复现。[P04 聚类与取表](#p04-clustering) · [T01 评分](#p05-run-scores) · [T02/T03 回测](#p05-replay)

本分支 `codex/p08` 已两次从教师原件复跑基础链路。可按工作流查到 run 和归档 attempt，也可加载同批 P07 结构化排名。按 attempt 查脱敏行、比较结构化与联合排名已用模拟指纹跑通，正式课程指纹和联合结果待交付。[基础查询](#p08-replay) · [日志与排名查询](#p08-advanced)

代码、文档入 Git；课程群或组内共享的原件与批次另存。

| 材料 | 内容 |
|---|---|
| `大数据分析技术项目-2026版.pptx` | 第 4 页选题，第 5–6 页集群、汇报与提交要求 |
| `GHAWTrace_ref/runs.rar` | 165 片 Parquet 2.6（19 列，ZSTD），4,112,526 个唯一 run，2,969 个仓库、11,396 个有记录的工作流 |
| `GHAWTrace_ref/logs.rar` | 92 个仓库 TAR、30,427 个非空 attempt ZIP，对应 30,393 个 run、475 个工作流，均能关联运行表 |
| `GHAWTrace_ref/2611.06866v1.pdf` | 采集、日志留存与案例；核验的 25,014 个工作流中 13,618 个未观测到运行 |
| `GHAWTrace_ref/read_runs.py` | 教师整表、逐片、DuckDB SQL 示例，默认 Windows 路径 |

## 开发者第一次运行

可直接取共享批次。自行生成用 Python 3.12（实测 3.12.14）和 `unar`。已解包时将 `P01_INPUT` 指向 `runs/*.parquet`、`logs/*.tar` 的共同父目录，跳过解包。

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt

P01_INPUT="$PWD/.local/ghawtrace"
mkdir -p "$P01_INPUT"
unar -q -D -o "$P01_INPUT" GHAWTrace_ref/runs.rar
unar -q -D -o "$P01_INPUT" GHAWTrace_ref/logs.rar

mkdir -p .local
python -m ghawtrace.pipeline --input-root "$P01_INPUT" --output-root .local/p01 --mode sample > .local/p01-result.json
BATCH=$(python -c 'import json; print(json.load(open(".local/p01-result.json"))["batch_dir"])')
python -m unittest discover -s tests -v
```

- `sample/full` 均扫描原片和 TAR，返回 `batch_dir/reused`。可复用批次含 `manifest.json`、运行投影 `runs_input.parquet`、按 `tar_path/tar_member` 定位 ZIP 的 `attempt_index.parquet`。
- 样本 747 个 run、294 条 attempt 索引。`sample_manifest.json` 列 run ID、六类锚点与 12 个完整工作流（cohort）。按周或工作流统计取完整 cohort，合成边界例见测试。[批次约定](technology_stack.md#表的粒度与分析口径)
- 缺 PySpark 跳过 4 项，缺 P08 查询依赖时跳过相应测试。完整回归需 JDK 21、`python -m pip install -r requirements-p08.txt pyspark==4.0.1` 和以下配置。

```sh
TZ=UTC SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH="$PWD/ghawtrace/p02:$PWD" PYSPARK_PYTHON="$(command -v python)" \
  PYSPARK_SUBMIT_ARGS='--py-files ghawtrace/p02/clean_runs.py --conf spark.ui.enabled=false --conf spark.sql.ansi.enabled=false --conf spark.sql.shuffle.partitions=4 --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC pyspark-shell' \
  python -m unittest discover -s tests -v
```

### 登录课程集群

课程网内 `ssh root@10.176.62.226`，输入课程群口令，`hostname` 应为 `node1`。IP 见腾讯文档第 6 组行；失败向教师报节点、错误。[节点分工](technology_stack.md#环境定版与复现)

### P02 集群清洗与分区实验

HDFS 已有全量输入。自行转码用 `python ghawtrace/p02/convert_for_spark2.py "$P01_INPUT/runs" .local/runs_snappy`（Python 3，13 列，Parquet 1.0/Snappy）。输入输出目录互不包含，附正整数取前几片，`--clean-output` 清空旧输出。

node1 仓库根目录用 Bash 新建输出，36 个 Shuffle 分区清洗，同批对照 24/200 分区。

```bash
NN=hdfs://10.176.62.230:9000
DATA="$NN/data/ghawtrace"
WORK=$(mktemp -d)
OUT="$DATA/p02_$(basename "$WORK")"
P02=ghawtrace/p02
submit() {
  /opt/spark/bin/spark-submit --master spark://10.176.62.226:7077 --deploy-mode client \
    --executor-cores 2 --executor-memory 1536m --conf "spark.hadoop.fs.defaultFS=$NN" \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC "$@"
}
submit --conf spark.sql.shuffle.partitions=36 "$P02/clean_runs.py" \
  "$DATA/runs_snappy" "$OUT/clean" "$WORK/clean.json"
TOKEN=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["batch_token"])' "$WORK/clean.json")
for n in 24 200; do
  submit --conf "spark.sql.shuffle.partitions=$n" "$P02/partition_bench.py" \
    "partition-p$n" "$OUT/clean/batches/$TOKEN/runs_clean" "$OUT/p$n" "$WORK/p$n.json"
done
```

冒烟作业按组计数求和，输入无表头 TSV（组键、整数）。三个合成边界脚本应均输出 `ALL PASS`。

```bash
printf 'alpha\t1\nalpha\t2\nbeta\t3\nbeta\t5\ngamma\t4\n' | hdfs dfs -put - "$OUT/sample.tsv"
submit "$P02/p02_t02_smoke.py" "$OUT/sample.tsv" "$OUT/smoke"
for test in verify_nullable_fields inject_failure verify_time_precision; do
  /opt/spark/bin/spark-submit --master 'local[1]' --py-files "$P02/clean_runs.py" \
    --conf spark.pyspark.python=python --conf spark.pyspark.driver.python=python \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC "$P02/$test.py"
done
```

[边界案例与批次差异](history.md#p02-revisions) · [集群启停](technology_stack.md#环境定版与复现)

### P02 日志覆盖审计

开发机 Python 3 沿用 P01 的 `BATCH`、`P01_INPUT`，样本/全量通用。

```sh
python -m ghawtrace.p02.coverage --batch "$BATCH" --tar-dir "$P01_INPUT/logs" --output .local/coverage.json
```

核各 TAR 的 ZIP、唯一 run、工作流数；按 UTC 创建月 × 原始 event 报覆盖分子、分母。多 attempt 按唯一 run 计，供 P06 对账。[全量报告](reports/p02/p02_t04_coverage.json)

### P03 工作流画像与周特征

输入支持 P01 批次（优先读 `runs_input.parquet`）、P02 `runs_clean`、单个 Parquet 或 Hive 嵌套分区。[必需列](technology_stack.md#表的粒度与分析口径)

```sh
python -m ghawtrace.feature_pipeline --runs-input "$BATCH" --output-root .local/p03
```

画像、事件、周面板、截点四表与 manifest 同批，记录输入摘要及 11 项对账。同输入可复用；样本约 1–3 秒，全量约 1–2 分钟。自动发现样本清单或用 `--sample-manifest` 指定。完整 cohort 可判零运行周，其余未观测周记 `unknown`。`--cutoffs` 指定截点表；`--cutoff-grid none` 关闭默认网格，保留空表结构。[字段](technology_stack.md#表的粒度与分析口径) · [手算例](tests/test_p03.py)

### 组员取用已验收的全量表

P04 用 `workflow_profile`，P05 用周表与截点表，P07 用截点特征，事件明细见 `workflow_event_mix`。四表共用成功 manifest；共享根目录提供 P06 用的 P02-T04 覆盖报告。node1 用 Spark 2 核行数与 UTC 范围。

```sh
HDFS=hdfs://10.176.62.230:9000/data/ghawtrace
SHARED="$HDFS/group06_accept_xrxGyscu"
FEATURES="$SHARED/p03-76f186f28bf8fb2208a4b1af2faab4df8011073df778eab7bd3f995dee9063b2"
/opt/spark/bin/spark-submit --master 'local[1]' --py-files ghawtrace/p02/clean_runs.py \
  --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
  --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC \
  ghawtrace/p03/read_features.py "$FEATURES"
```

下游沿用 UTC 配置及 `--py-files ghawtrace/p03/read_features.py,ghawtrace/p02/clean_runs.py`，通过 `from read_features import read_features`、`df = read_features(spark, batch_uri, "workflow_profile")` 读取。Python 3 / PyArrow 可直接读下载的 Parquet。

### 复跑 P03-T02 集群验收

node1 沿用 P02 的 `submit`、`DATA`。Worker 按工作流聚合，gzip JSON 行含分区、节点及应用 ID。

```sh
CLEAN_BATCH="$DATA/p02_t03_run1/batches/app-20261125190005-0027_8644c332"
WORK=$(mktemp -d)
SPARK_OUT="$DATA/p03_$(basename "$WORK")"
submit --conf spark.cores.max=12 --conf spark.sql.shuffle.partitions=24 \
  ghawtrace/p03/spark_profile.py "$CLEAN_BATCH" "$SPARK_OUT"
CLEAN="$WORK/${CLEAN_BATCH##*/}"
hdfs dfs -get "$CLEAN_BATCH" "$CLEAN"
hdfs dfs -get "$SPARK_OUT" "$WORK/spark-out"
(cd "$CLEAN/runs_clean" && sha256sum *.parquet) > "$WORK/clean.sha256"
echo "$WORK"
```

复制整个 `WORK` 到 Python 3 开发机并重设路径。仓库根目录重建四表，核输入摘要、多机证据、画像键值及空值，预期 `mismatches: 0`。

```sh
CLEAN="$WORK/app-20261125190005-0027_8644c332"
python -m ghawtrace.feature_pipeline --runs-input "$CLEAN/runs_clean" --output-root "$WORK/reference"
python -m ghawtrace.p03.verify_cluster --reference "$WORK"/reference/p03-* \
  --spark-output "$WORK/spark-out" --p02-marker "$CLEAN/_SUCCESS" \
  --clean-sha256 "$WORK/clean.sha256" --report "$WORK/acceptance.json"
```

<a name="p04-clustering"></a>

### P04 无监督聚类与行为原型

在 Python 3 开发机仓库根目录安装 `requirements.txt`（含 `scikit-learn==1.6.1`）。正式输入为已验收的 P03 画像（11,396 × 106），`P03_LOCAL` 可指定本地批次目录或其中的 `workflow_profile.parquet`。先运行全量，保留返回的批次路径供跨引擎复核。

```bash
P03_ID=$(python -c 'import json; print(json.load(open("reports/p03/p03_t02_acceptance.json"))["p03_batch"])')
P03_LOCAL=${P03_LOCAL:-.local/p03/$P03_ID}
P04_OUT=${P04_OUT:-.local/p04}
SKLEARN_LOCAL=$(python -m ghawtrace.p04.cluster_pipeline --profile-input "$P03_LOCAL" --output-root "$P04_OUT" --mode full |
  python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])')
```

样本冒烟时，用 P01 样本 `BATCH` 生成 P03 画像，再用同一聚类入口。此样本结果不参与下方全量对照。

```bash
P03_SAMPLE=$(python -m ghawtrace.feature_pipeline --runs-input "$BATCH" --output-root .local/p03-sample |
  python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])')
P04_SAMPLE=$(python -m ghawtrace.p04.cluster_pipeline --profile-input "$P03_SAMPLE" --output-root "$P04_OUT" --mode sample |
  python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])')
```

输出不可变批次含 `workflow_clusters.parquet`、`k_selection.json`、`prototypes.json` 和 `manifest.json`。1,186 个单次运行工作流（`run_count == 1`）单独归入 `cluster_id=-1`（`isolated_single_run`），10,210 个多运行工作流以 10 维特征聚类。[口径与特征](technology_stack.md#p04-clustering)

**组内取表。** 在 node1 用 PySpark 2 读取已发布的正式 HDFS 聚类结果。

```python
batch = "hdfs://10.176.62.230:9000/data/ghawtrace/group06-p04-20261128/full/p04-app-20261128094503-0046-04d83a2a84d4"
clusters = spark.read.parquet(batch + "/workflow_clusters")
print(clusters.count(), clusters.select("repo_id", "workflow_path").distinct().count())  # 均为 11396
```

**课程集群复跑。** 在 node1 的仓库根目录打包 Python 源文件供执行器导入，两轮均读 HDFS 上同一 P03 批次。`spark.locality.wait=0s` 关闭数据本地性等待，实际参与的 Worker 及行数由验收程序核对。

```bash
NN=hdfs://10.176.62.230:9000
FEATURES="$NN/data/ghawtrace/group06_accept_xrxGyscu/p03-76f186f28bf8fb2208a4b1af2faab4df8011073df778eab7bd3f995dee9063b2"
WORK=$(mktemp -d)
BUNDLE="$WORK/p04_bundle.zip"
OUT="$NN/data/ghawtrace/p04_$(basename "$WORK")"
python -c "import os,sys,zipfile; z=zipfile.ZipFile(sys.argv[1],'w'); [z.write(os.path.join(r,f)) for r,_,fs in os.walk('ghawtrace') for f in fs if f.endswith('.py')]; z.close()" "$BUNDLE"
submit_p04() {
  /opt/spark/bin/spark-submit --master spark://10.176.62.226:7077 --deploy-mode client \
    --executor-cores 2 --executor-memory 1536m --conf spark.cores.max=12 \
    --conf spark.locality.wait=0s --conf "spark.hadoop.fs.defaultFS=$NN" \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC \
    --py-files "$BUNDLE,ghawtrace/p03/read_features.py,ghawtrace/p02/clean_runs.py" "$@"
}
submit_p04 --conf spark.sql.shuffle.partitions=24 ghawtrace/p04/spark_cluster.py \
  "$FEATURES" "$OUT/full" --k-values 4,5,6,7,8 --seeds 42,102,202 --selected-k 6 --primary-seed 42 --n-init 5 --partitions 24
submit_p04 --conf spark.sql.shuffle.partitions=17 ghawtrace/p04/spark_cluster.py \
  "$FEATURES" "$OUT/repeat" --k-values 6 --seeds 42 --selected-k 6 --primary-seed 42 --n-init 5 --partitions 17
```

**开发机验收。** 对刚复跑的批次，在 node1 用 `hdfs dfs -get` 导出两次作业各自打印的 `P04_SUCCESS` 地址，复制到开发机，并把 `FULL_LOCAL`、`REPEAT_LOCAL` 设为各自含 `manifest.json` 的目录。也可直接从课程网下载已验收的两批；以下命令在开发机运行，地址来自入库回执。

```bash
NODE=root@10.176.62.226
P04_RECEIPT=reports/p04/p04_cluster_acceptance.json
FULL_URI=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["output_uri"])' "$P04_RECEIPT")
REPEAT_URI=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["repeat_run"]["output_uri"])' "$P04_RECEIPT")
REMOTE_DIR=$(ssh "$NODE" mktemp -d)
P04_INPUTS=$(mktemp -d "$P04_OUT/inputs.XXXXXXXX")
ssh "$NODE" hdfs dfs -get "$FULL_URI" "$REPEAT_URI" "$REMOTE_DIR" &&
  scp -r "$NODE:$REMOTE_DIR/${FULL_URI##*/}" "$NODE:$REMOTE_DIR/${REPEAT_URI##*/}" "$P04_INPUTS/"
FULL_LOCAL="$P04_INPUTS/${FULL_URI##*/}"
REPEAT_LOCAL="$P04_INPUTS/${REPEAT_URI##*/}"
```

用全量画像、两次 Spark 批次和本机全量聚类核键集、标准化精度、网格、Worker 行数及跨引擎结果，报告写入本地输出目录。[集群验收](reports/p04/p04_cluster_acceptance.json) · [K 选型](reports/p04/p04_k_selection.json) · [原型与边界](reports/p04/p04_prototypes.json) · [HDFS 读回](reports/p04/p04_hdfs_readback.json)

```bash
python -m ghawtrace.p04.verify_clusters --profile-input "$P03_LOCAL" \
  --spark-batch "$FULL_LOCAL" --repeat-batch "$REPEAT_LOCAL" \
  --local-batch "$SKLEARN_LOCAL" --report-dir "$P04_OUT/verification"
```

<a name="p05-run-scores"></a>

### P05-T01 单次运行评分

T01 核 P02 不可变批次的 JSON `_SUCCESS` 及 `runs_clean/` 逐片 SHA-256。样本筛目标，同工作流历史仍用全量。开发机 Bash 沿用完整回归环境、P03 的 `WORK` 和 P01 样本 `BATCH`；也可另取 `CLEAN_BATCH`，指定 `CLEAN`、`SAMPLE`。

```bash
CLEAN="$WORK/app-20261125190005-0027_8644c332"
SAMPLE="$BATCH/sample_manifest.json"

OUT=$(mktemp -d "$PWD/.local/p05-rerun.XXXXXXXX")
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$(command -v python)"
score_runs() {
  spark-submit --master 'local[4]' --driver-memory 3g \
    --conf spark.sql.shuffle.partitions=24 \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC \
    ghawtrace/p05/score_runs.py "$CLEAN" "$@"
}
score_runs "$OUT/sample" --sample-manifest "$SAMPLE"
score_runs "$OUT/full"
score_runs "$OUT/repeat" --partitions 17
python -m ghawtrace.p05.verify_scores --clean-batch "$CLEAN" --sample-manifest "$SAMPLE" \
  --sample-batch "$OUT"/sample/p05-* --full-batch "$OUT"/full/p05-* \
  --repeat-batch "$OUT"/repeat/p05-* > "$OUT/acceptance.json"
```

作业返回批次路径。P07/P08 核清单 `status=success` 后按 `run_id` 连接。全量 4,112,526 个唯一 run、样本 747 个，逐键对账业务列，从清洗记录独立复算样本与具名案例。[评分口径](technology_stack.md#p05-scoring) · [本机报告](reports/p05/p05_t01_acceptance.json)

**组内取表。** node1 用 PySpark 读正式全量。

```python
batch = "hdfs://10.176.62.230:9000/data/ghawtrace/group06-p05-FIx6sUOQ/full/p05-app-20261127011053-0038-9a9bf37e4593"
scores = spark.read.parquet(batch + "/run_scores")
print(scores.count(), scores.select("run_id").distinct().count())  # 均为 4112526
```

**集群复跑。** node1 沿用 `submit`、`DATA`、`CLEAN_BATCH`，`SAMPLE` 指向本节点 P01 样本清单。三次各返回 HDFS 批次地址。

```bash
WORK=$(mktemp -d)
OUT="$DATA/p05_$(basename "$WORK")"
score() {
  submit --conf spark.cores.max=12 --conf spark.sql.shuffle.partitions=24 \
    ghawtrace/p05/score_runs.py "$CLEAN_BATCH" "$@"
}
score "$OUT/sample" --sample-manifest "$SAMPLE"
score "$OUT/full"
score "$OUT/repeat" --partitions 17
```

开发机用 `verify_scores` 读 `hdfs dfs -get` 导出的三批，加 `--compare-local-full 本机全量批次目录`，逐键比跨版本业务字段，按 Worker、状态、原因核落盘行数。[集群验收](reports/p05/p05_t01_cluster_acceptance.json) · [HDFS 读回](reports/p05/p05_t01_hdfs_readback.json)

<a name="p05-replay"></a>

### P05-T02/T03 生命周期区间与回放

在开发机仓库根目录用 Bash、Python 3 运行。T02 读 `workflow_week` 检测沉寂、恢复、突发。连续完整周可判沉寂或突发，正计数的 `partial` 提供活动证据；`unknown`、`before_first_observation` 中断连续性。T03 再读同批 `workflow_asof` 和同源 T01 评分。

```bash
P05_OUT=${P05_OUT:-.local/p05-replay}
mkdir -p "$P05_OUT"
batch_dir() { python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])'; }
```

**样本。** 沿用 P01 样本 `BATCH`。P03 清单仅记行数、字节数，取周表独跑 T02 得 22 段（`verified=false`）。评估窗含 59 个 `unknown` 工作流周，T03 预期报 `The evaluation period is not fully observed through its last complete week` 后退出。

```bash
P03_SAMPLE=$(python -m ghawtrace.feature_pipeline --runs-input "$BATCH" --output-root .local/p03-sample | batch_dir)
WEEK_ONLY=$(mktemp -d "$P05_OUT/sample-week.XXXXXXXX")
cp "$P03_SAMPLE/workflow_week.parquet" "$WEEK_ONLY/"
T02_SAMPLE=$(python -m ghawtrace.p05.lifecycle_pipeline --p03-batch "$WEEK_ONLY" --output-root "$P05_OUT/lifecycle" | batch_dir)
python -m ghawtrace.p05.backtest --p03-batch "$P03_SAMPLE" --lifecycle-batch "$T02_SAMPLE" --output-root "$P05_OUT/backtest"
```

**正式输入。** 本机使用默认路径；其他副本设 `P03`、`P05_SCORES`。T01 取集群原批次（Spark 4 复算值相同，分片摘要不同）。

```bash
P03_REF=reports/p03/p03_t02_acceptance.json
P03_ID=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["p03_batch"])' "$P03_REF")
P03=${P03:-.local/p03/$P03_ID}
P05_SCORES=${P05_SCORES:-.local/group06-p05-FIx6sUOQ/full}
```

缺批次时，在课程网从 node1 取回。

```bash
NODE=root@10.176.62.226
SHARED=hdfs://10.176.62.230:9000/data/ghawtrace/group06_accept_xrxGyscu
T01_URI=$(python -c 'import json; print(json.load(open("reports/p05/p05_t01_hdfs_readback.json"))["hdfs_batch"])')
REMOTE_DIR=$(ssh "$NODE" mktemp -d)
INPUTS=$(mktemp -d "$P05_OUT/inputs.XXXXXXXX")
ssh "$NODE" hdfs dfs -get "$SHARED/$P03_ID" "$T01_URI" "$REMOTE_DIR" &&
  scp -r "$NODE:$REMOTE_DIR/$P03_ID" "$NODE:$REMOTE_DIR/${T01_URI##*/}" "$INPUTS/"
P03="$INPUTS/$P03_ID"
P05_SCORES="$INPUTS/${T01_URI##*/}"
```

**全量复跑。** P03 回执核周表、截点表，T01 清单核 P02 来源与评分器 SHA-256。 `lifecycle_intervals.parquet` 每区间一行，批次 `43009afc…` 共 11,044 段。先生成 `review_intervals.csv`、`review_runs.csv`，再用入库裁决复现报告。`sample_key` 对齐裁决并隐藏组别，`pair_id` 只存独立键表。

```bash
T02=$(python -m ghawtrace.p05.lifecycle_pipeline --p03-batch "$P03" --output-root "$P05_OUT/lifecycle" \
  --expect-p03 "$P03_REF" --report "$P05_OUT/p05_t02_acceptance.json" | batch_dir)
replay() {
  python -m ghawtrace.p05.backtest --p03-batch "$P03" --lifecycle-batch "$T02" --run-scores "$P05_SCORES" \
    --expect-p03 "$P03_REF" --expect-p02-batch app-20261125190005-0027_8644c332 --output-root "$P05_OUT/backtest" "$@"
}
R=reports/p05
replay --report "$P05_OUT/bootstrap.json"
replay --previous-interval-review "$R/p05_t03_interval_verdicts_v1.csv" --previous-interval-key "$R/p05_t03_interval_review_key.json" \
  --interval-verdicts "$R/p05_t03_interval_verdicts.csv" --run-verdicts "$R/p05_t03_run_verdicts.csv" --report "$P05_OUT/p05_t03_acceptance.json"
python -m ghawtrace.p05.parameter_evidence --p03-batch "$P03" --output "$P05_OUT/p05_t03_parameter_evidence.json"
```

T03 批次 `d6fe459c…`，12 周内报警 1,095 沉寂、339 突发、127 恢复。区间标记/对照人工阳性 35/40 对 5/31，run 高分 50/50 对随机 11/50。初始 `awaiting_review`、部分判读 `partial`，两类齐全为 `success`。逐周回放、低支持及截尾见 T03 回执，阈值敏感性见参数报告。[T02](reports/p05/p05_t02_acceptance.json) · [T03](reports/p05/p05_t03_acceptance.json) · [参数实验](reports/p05/p05_t03_parameter_evidence.json)

<a name="p08-replay"></a>

### P08 从教师原件复跑并打开查询

在能 SSH 到 node1 的开发机，从仓库根目录运行 Bash。先以 Python 3.12 激活前述环境并安装 `python -m pip install -r requirements-p08.txt`。全量复跑读取解包目录下的 `runs/*.parquet`、`logs/*.tar`，在 node1 提交 Spark 2 作业，在 node5 HDFS 分配本轮目录，将产物取回本机。已有导出批次可从配置步骤开始。本开发机已生成 `.local/p08/sample.json` 和本轮集群全量 `.local/p08/basic/query.json`，其路径可直接传给下方查询和页面命令。

```bash
P08_SOURCE=${P01_INPUT:-"$PWD/.local/ghawtrace"}
mkdir -p .local
P08_RUN=$(mktemp -d "$PWD/.local/p08-run.XXXXXXXX")
NODE=root@10.176.62.226
python -m ghawtrace.p08.replay --source "$P08_SOURCE" --output "$P08_RUN" --node "$NODE"
python -m ghawtrace.p08.verify_replay "$P08_RUN" --raw-runs "$P08_SOURCE/runs" \
  --supplement "$P08_RUN/supplement" --output "$P08_RUN/checked.json"
```

每次复跑使用空输出目录。组内密码登录可复用 SSH 连接，在调用前执行 `P08_CTL=$(mktemp -d)/node1`、`ssh -MNf -S "$P08_CTL" -o ControlPersist=30m "$NODE"`，再给 `replay` 加 `--control "$P08_CTL"`。查看 `replay.json` 的阶段、版本、代码摘要和耗时，失败时读同名阶段日志。集群另做同一清洗批次 24/200 分区实验并以 Spark 2 读回 P05 的四个 UTC 时间字段。复跑脚本最后生成独立核验报告 `checked.json`。P05-T03 在新批次上重算回放与抽样，按键复用原判读者提交的裁决，人工结果仍为单人判读。

同一组原件完成两次复跑后，将 `P08_RUN` 和 `P08_REPEAT` 分别指向两次输出目录，运行下列命令。它会检查两批分别使用的 Spark 应用，逐键比较画像、评分和区间，并报告两次聚类的精确一致率与调整兰德指数（ARI）。[首轮全量回执](reports/p08/p08_t01_base_acceptance.json) · [双批次比较](reports/p08/p08_t01_replay_comparison.json)

```bash
python -m ghawtrace.p08.compare_runs "$P08_RUN" "$P08_REPEAT" --raw-runs "$P08_SOURCE/runs" \
  --output .local/p08-replay-comparison.json
```

**全量查询。** 将 `P08_RUN` 指向上一步的成功输出。以下配置从本轮 P01、P03、P04 Spark 主跑、P05-T01/T02 及对应回执取表，保存在本机。打开终端显示的本机地址，选择工作流或输入 run ID。

```bash
python -m ghawtrace.p08.configure --mode full --p01 "$P08_RUN"/p01/full-* --coverage-report "$P08_RUN/coverage.json" --p03 "$P08_RUN"/p03/p03-* \
  --p03-report "$P08_RUN/p03-report.json" --p04 "$P08_RUN/clusters-full" --spark-prototypes "$P08_RUN/p04-reports/p04_prototypes.json" \
  --scores "$P08_RUN/scores" --lifecycle "$P08_RUN"/lifecycle/p05-lifecycle-* --output "$P08_RUN/query.json"
python -m ghawtrace.p08.query --config "$P08_RUN/query.json" --run-id 29189310525 --run-id 16963156550
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config "$P08_RUN/query.json"
```

**样本查询。** 复用上文的 P01 样本 `BATCH`、P03/P04 的 `P03_SAMPLE`、`P04_SAMPLE` 和 P05 的 `T02_SAMPLE`。将 `SCORES_SAMPLE` 指向 T01 样本作业返回的批次（含 `manifest.json` 和 `run_scores/`）。若自行下载，node1 上 `hdfs dfs -get` 的地址见 P05 集群回执的 `cluster_handoff.batches.sample.hdfs_batch`，再用 `scp -r` 取回。以下默认值为本开发机已导出的样本。[T01 集群回执](reports/p05/p05_t01_cluster_acceptance.json)

```bash
SCORES_SAMPLE=${SCORES_SAMPLE:-.local/group06-p05-FIx6sUOQ/sample}
python -m ghawtrace.p08.configure --mode sample --p01 "$BATCH" --p03 "$P03_SAMPLE" --p04 "$P04_SAMPLE" \
  --scores "$SCORES_SAMPLE" --lifecycle "$T02_SAMPLE" --output .local/p08/sample.json
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config .local/p08/sample.json
```

**现场示例。** 在全量批次查询 `29189310525` 可见耗时分项主导的 0.99808 分及 4 个归档 attempt。`16963156550` 已跳过、无分数、无归档，其工作流仍有 1 个区间告警。`17621116514` 的工作流仅运行 1 次，区间历史支持不足。两个首例在 747-run 样本均无候选区间。归档路径定位到 TAR 中的 ZIP。P06 脱敏日志行与指纹尚待交付。全量查询记录读取本轮课程 Spark 2 的主跑聚类，样本使用对应的本机 scikit-learn 聚类。[样本查询记录](reports/p08/p08_t02_sample.json) · [全量查询记录](reports/p08/p08_t02_full.json)

P08 定向回归运行 `python -m unittest discover -s tests -p 'test_p08*.py' -v`，包括跨仓库同名路径、重复键、错误原型批次和界面导航。

<a id="p08-advanced"></a>
### P08 日志证据和模型排名

`configure --from-config` 复用已有查询配置。单独加 `--p07` 可查结构化排名，单独加 `--p06` 可查日志，两者也可一起用。配置保存前会校验来源与产物。课程 P07 的全量模型和取模样本模型都读取固定的全量 P01/P03/P05 输入。本机匹配的基础配置是 `.local/p08/full.json`；两轮新集群复跑产生了不同的 P02 批次。

```bash
BASE=.local/p08/full.json
P07_TREE="$PWD/.local/worktrees/p07"
STRUCTURED="$P07_TREE/.local/p07/batches/p07-1c10316016c73b9e50eb11162eae172b5dc469dc9ff9e0c0bbd052a321d2245f"
python -m ghawtrace.p08.configure --from-config "$BASE" --p07 "$STRUCTURED" --output .local/p08/structured-query.json
python -m ghawtrace.p08.query --config .local/p08/structured-query.json --run-id 34007523552
```

在其他开发机，将 `BASE` 和 `STRUCTURED` 换成同批的基础配置与模型目录。上例在真实评估段 10,624 条运行中排名 948，联合排名为空。收到真实 P06/P07 成果时，把下例的 `P06`、`PAIRED` 指向已发布且同源的两个目录。可用 run ID 进入页面，选「证据 attempt」查看成员文件、原始行号、标签和脱敏摘录。命令行可用 `--attempt` 选一次归档，`--evidence-offset` 从 0 起分页。

```bash
python -m ghawtrace.p08.configure --from-config "$BASE" --p06 "$P06" --p07 "$PAIRED" --output .local/p08/paired-query.json
python -m ghawtrace.p08.query --config .local/p08/paired-query.json --run-id 34007523552 --attempt 3 --evidence-limit 25
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config .local/p08/paired-query.json
```

**复现模拟联调。** 本机已生成 `.local/p08/advanced-checks/verified/{paired,structured}.json`。要从头生成，先按上文设置 `BASE`、`P07_TREE`、`STRUCTURED`，激活 P08 环境，在 P08 工作树执行下列 Bash 命令。测试只使用归档索引及模拟文本，页面标记「模拟指纹联调」。示例 run 的模拟评估段只有 13 条运行，双模型的排名分别为 1 和 2。[七种日志状态与排名回执](reports/p08/p08_t02_advanced_checks.json)

```bash
OUT=$(mktemp -d "$PWD/.local/p08-demo.XXXXXXXX")
PY=$(python -c 'import sys; print(sys.executable)')
base_path() { "$PY" -c 'import json,sys; from pathlib import Path; f=Path(sys.argv[1]); print((f.parent/json.loads(f.read_text())[sys.argv[2]]).resolve())' "$BASE" "$1"; }
P01=$(base_path p01)
P03=$(base_path p03)
SCORES=$(base_path scores)
"$PY" -m ghawtrace.p08.fixture_demo --config "$BASE" --baseline "$STRUCTURED" --output "$OUT/fixture"
(cd "$P07_TREE" && "$PY" -m ghawtrace.p07.pipeline --mode full --p01 "$P01" --p03 "$P03" --p05 "$SCORES" \
  --fingerprints "$OUT/fixture" --output-root "$OUT/models") > "$OUT/model.json"
PAIRED=$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["batch_dir"])' "$OUT/model.json")
"$PY" -m ghawtrace.p08.configure --from-config "$BASE" --p06 "$OUT/fixture" --p07 "$PAIRED" --output "$OUT/paired.json"
"$PY" -m ghawtrace.p08.configure --from-config "$BASE" --p07 "$STRUCTURED" --output "$OUT/structured.json"
"$PY" -m tests.test_p08_advanced_demo --paired "$OUT/paired.json" --structured "$OUT/structured.json" \
  --other .local/p08/basic/query.json --output "$OUT/checked.json"
```

**P08-T03 交叉复核。** 黄志成在自己的环境运行以下命令，配置指向同一轮基础复跑的全量输出，逐例核[三例复核单](history.md#p08-personal)。记录输入批次、日期、预期及实测差异，另从 T01 独立复算中交一例，写明 SQL 或命令、统计分母、结果和局限。刘陈昱收到后按原命令复现并分别记名。

```bash
python -m ghawtrace.p08.query --config "$P08_RUN/query.json" \
  --run-id 29189310525 --run-id 16963156550 --run-id 17621116514
```

### 教师脚本双分片抽查（可选）

macOS/Linux 需 `pyarrow`、`pandas`、`unar`、教师脚本与 `runs.rar`。

```sh
export PJ_SAMPLE_DIR="$(mktemp -d)"
unar -q -D -o "$PJ_SAMPLE_DIR" GHAWTrace_ref/runs.rar \
  runs/part-00000.parquet runs/part-00001.parquet
python3 - <<'PY'
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path("GHAWTrace_ref").resolve()))
import read_runs

read_runs.RUNS_DIR = str(Path(os.environ["PJ_SAMPLE_DIR"]) / "runs")
columns = ["run_id", "event", "conclusion", "created_at", "run_attempts"]
shard_sizes = [len(frame) for frame in read_runs.iter_shards(columns)]
assert shard_sizes == [25_000, 25_000], shard_sizes
print(f"{len(shard_sizes)} 个分片，共 {sum(shard_sizes):,} 行")
PY
```

预期 `2 个分片，共 50,000 行`。全量抽查将 `RUNS_DIR` 指向 165 片目录，安装 `duckdb`，`read_runs.query("SELECT count(*) AS n FROM runs")` 应得 4,112,526。

## 系统设计与开发顺序

万明浩负责 P02 集群清洗与分区实验，黄志成负责 P03 画像，季雨昊负责 P04 聚类原型，龙启波负责 P05 生命周期与回测，张锦稷负责 P06 日志指纹与脱敏行定位。刘陈昱负责日志覆盖、运行评分及 P07 结构化与联合评分对照，协作画像集群复算。UTC 创建期为 2025-08-14 至 2026-09-21，评分更新最晚至 2026-10-17。[课程索引](technology_stack.md#课程资料与查阅路径)

P08 由刘陈昱集成上述产物、维护查询并演示，黄志成独立复核集群与页面结果。黄志成复跑已交付的三个查询案例，刘陈昱复现黄志成的一项独立复算。[阶段分工](plan.md#p08-team) · [三例复核单](history.md#p08-personal) · [Git 规则](AGENTS.md)

## 课程交付

总评平时 20%、PJ 80%（`week1.1.大数据分析技术.pptx` 第 36 页）。每组至多六人，集群搭建环境，报告与系统演示共 20–30 分钟。PPT 列成果、过程、数据集、经验、分工，每人展示实现与证据。提交**源代码及使用说明、PPT、项目文档**，期限与入口依教师通知。
