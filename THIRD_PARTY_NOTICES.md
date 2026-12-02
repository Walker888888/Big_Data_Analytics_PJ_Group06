# 第三方软件与材料声明

Python 3 管线锁定 PyArrow、NumPy 和 scikit-learn。完整许可随发行版。P08 查询环境单列于独立分支，可用 `git show 3d67c7a:requirements-p08.txt` 查锁定值、`git show 3d67c7a:THIRD_PARTY_NOTICES.md` 查传递依赖与许可。[本分支依赖](requirements.txt)

## 数据集、论文与课程材料

GH-AWTrace 作者依次为 Jasem Khelifi、Hao Li、Ali Ouni、Mohammed Sayagh、Mohamed Aymen Saied。教师分发 `runs.rar`、`logs.rar` 供画像和日志分析，日志为子集，上游修订待核。各源仓库条款独立，数据集卡未统一授权第三方工作流和日志。[数据集与引用](https://huggingface.co/datasets/jaykay9999/GHAWTrace)

文档、报告、PPT 依上述顺序引用五位作者、*GH-AWTrace: A Large-Scale Dataset of GitHub Agentic Workflow Execution Logs*、2026、arXiv:2611.06866v1，说明采集方法及限制。复用图表或长段材料另核来源。[论文 v1](https://arxiv.org/abs/2611.06866v1)

教师的 `GHAWTrace_ref/read_runs.py` 用于抽样和字段示例，独立版本、作者及许可未标注。提交或公开衍生代码须注明来源、遵循课堂使用范围。`大数据分析技术项目-2026版.pptx` 用于核对选题与考核，未见单独许可证。周课件 PPT/PPTX 均由课程渠道分发，教学方法引用原文件名与页码。[课程索引](technology_stack.md#课程资料与查阅路径)

## 分析、实验与演示

| 软件 | 用途与实测版本 | 许可 |
|---|---|---|
| Spark / PySpark（SQL、MLlib） | 集群 2.0.0 清洗、画像、评分、P04 JVM 聚类。本机 4.0.1 逐键复核 P05-T01，Py4J 0.10.9.9 为 BSD-3-Clause。[Py4J](https://www.py4j.org/faq.html#what-is-the-license-of-py4j) | Apache-2.0 及发行组件。[LICENSE](https://github.com/apache/spark/blob/master/LICENSE) · [NOTICE](https://github.com/apache/spark/blob/master/NOTICE) |
| Apache Arrow / pyarrow | 教师示例、P01–P04 Parquet、P05 复算和回放、P07 分批读写与核证。锁 25.0.1，P03/P04 另验 16.1.0/22.0.0 | [Apache-2.0 及组件](https://github.com/apache/arrow/blob/main/LICENSE.txt) |
| NumPy | P03 分组、分位数、周面板，P04 本机标准化，P05 合成基准与参数实验、P07 训练矩阵与缺失值处理。1.26.3 与 Arrow 25.0.1 联测，P04 另验 2.2.6。集群画像和聚类无需 NumPy | [BSD-3-Clause](https://github.com/numpy/numpy/blob/main/LICENSE.txt) |
| SQLite / sqlite3 | P02-T04 磁盘对账 run/attempt，实测 3.53.1 | [核心公有领域](https://sqlite.org/copyright.html) |
| pandas | 教师示例 2.2.3。P08 分支的 Streamlit 环境实装 3.0.6，为传递依赖 | [BSD-3-Clause](https://github.com/pandas-dev/pandas/blob/main/LICENSE) |
| DuckDB | 教师 SQL 接口。P08 分支锁定 Python 包 2.0.1，用于独立复算与查询 Parquet | [MIT](https://github.com/duckdb/duckdb/blob/main/LICENSE) |
| scikit-learn | P04 对照聚类、轮廓系数及跨种子/跨引擎 ARI 锁 1.6.1，复核环境传递依赖 SciPy 1.15.1、joblib 1.6.0、threadpoolctl 3.8.0 均为 BSD-3-Clause。P07 同版 Isolation Forest 已用于课程结构化基线及模拟指纹联合实验 | [BSD-3-Clause](https://github.com/scikit-learn/scikit-learn/blob/main/COPYING) |
| Streamlit / Plotly.py | P08 分支锁定 Streamlit 1.68.0、Plotly.py 7.2.0，展示原型、运行、区间时间线与归档索引 | [Streamlit Apache-2.0](https://github.com/streamlit/streamlit/blob/develop/LICENSE) · [Plotly.py MIT](https://github.com/plotly/plotly.py/blob/main/LICENSE.txt) |

## 运行与开发环境

| 软件 | 用途与实测版本 | 许可 |
|---|---|---|
| CPython、标准库 | 本机 3.12.14，P03 3.12.7，P04 3.12.4，P05-T02/T03 3.12.10，集群 2.7.5。使用 tarfile、zipfile、io、re | [PSF 及历史/组件许可](https://docs.python.org/3/license.html) |
| tzdata | Windows 隔离测试环境用 2026.6 补充时区数据 | [Python 包 Apache-2.0](https://github.com/python/tzdata/blob/master/LICENSE) |
| The Unarchiver CLI | 本地自备 unar、lsar 解包或检查 RAR | 本机包附 LGPL v2.1，Homebrew 标 LGPL-2.1-or-later。[上游](https://theunarchiver.com/command-line) · [配方](https://formulae.brew.sh/formula/unar) |
| JVM / JDK | 集群 Spark 用 Oracle JDK 1.8.0_471，本机 P05-T01 用 OpenJDK 21 | 各发行版 LICENSE 及第三方声明 |
| Apache Hadoop | `hadoop version` 核验 2.7.7，HDFS 跨节点存储 | [Apache-2.0 及组件](https://github.com/apache/hadoop/blob/trunk/LICENSE.txt) |
| Git | 版本管理，2.56.1 | [GPL v2](https://github.com/git/git/blob/master/COPYING) |

Parquet 按 Spark、PyArrow、DuckDB 实现列示。团队特征、模型及文档授权另定。

## 锁定、更新与提交

依用途登记包名、版本、来源、实测环境及直接/传递依赖，增删即更新。复用代码、示例、资产记录作者、地址、修订、改动及许可。P09 核提交包和环境，保留版权、LICENSE、NOTICE、外部工具来源，在[历史](history.md)登记日期与版本。分类和版本依据参考刘陈昱另一项目的[第三方声明](https://github.com/lcy0121/dsh-plugin-compat-check/blob/main/THIRD_PARTY_NOTICES.md)。
