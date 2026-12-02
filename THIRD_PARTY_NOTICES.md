# 第三方软件与材料声明

Python 3 基础管线锁定 PyArrow、NumPy 和 scikit-learn。P08 复用上述版本，另锁定 DuckDB、Streamlit 和 Plotly.py。完整许可随各发行版。[基础依赖](requirements.txt) · [P08 依赖](requirements-p08.txt)

## 数据集、论文与课程材料

GH-AWTrace 作者依次为 Jasem Khelifi、Hao Li、Ali Ouni、Mohammed Sayagh、Mohamed Aymen Saied。教师分发 `runs.rar`、`logs.rar` 供画像和日志分析，日志为子集，上游修订待核。各源仓库条款独立，数据集卡未统一授权第三方工作流和日志。[数据集与引用](https://huggingface.co/datasets/jaykay9999/GHAWTrace)

文档、报告、PPT 依上述顺序引用五位作者、*GH-AWTrace: A Large-Scale Dataset of GitHub Agentic Workflow Execution Logs*、2026、arXiv:2611.06866v1，说明采集方法及限制。复用图表或长段材料另核来源。[论文 v1](https://arxiv.org/abs/2611.06866v1)

教师的 `GHAWTrace_ref/read_runs.py` 用于抽样和字段示例，独立版本、作者及许可未标注。提交或公开衍生代码须注明来源、遵循课堂使用范围。`大数据分析技术项目-2026版.pptx` 用于核对选题与考核，未见单独许可证。周课件 PPT/PPTX 均由课程渠道分发，教学方法引用原文件名与页码。[课程索引](technology_stack.md#课程资料与查阅路径)

## 分析、实验与演示

| 软件 | 用途与实测版本 | 许可 |
|---|---|---|
| Spark / PySpark（SQL、MLlib） | 集群 2.0.0 清洗、画像、评分、P04 JVM 聚类。本机 4.0.1 逐键复核 P05-T01，Py4J 0.10.9.9 为 BSD-3-Clause。[Py4J](https://www.py4j.org/faq.html#what-is-the-license-of-py4j) | Apache-2.0 及发行组件。[LICENSE](https://github.com/apache/spark/blob/master/LICENSE) · [NOTICE](https://github.com/apache/spark/blob/master/NOTICE) |
| Apache Arrow / pyarrow | 教师示例、P01–P04 Parquet、P05 复算和回放。锁 25.0.1，P03/P04 另验 16.1.0/22.0.0 | [Apache-2.0 及组件](https://github.com/apache/arrow/blob/main/LICENSE.txt) |
| NumPy | P03 分组、分位数、周面板，P04 本机标准化，P05 合成基准与参数实验。1.26.3 与 Arrow 25.0.1 联测，P04 另验 2.2.6。集群画像和聚类无需 NumPy | [BSD-3-Clause](https://github.com/numpy/numpy/blob/main/LICENSE.txt) |
| SQLite / sqlite3 | P02-T04 磁盘对账 run/attempt，实测 3.53.1 | [核心公有领域](https://sqlite.org/copyright.html) |
| pandas | 教师示例 2.2.3。P08 本机由 Streamlit 引入 3.0.6，提供表格支持 | [BSD-3-Clause](https://github.com/pandas-dev/pandas/blob/main/LICENSE) |
| DuckDB Python | 教师 SQL 接口。P08 直接锁 2.0.1，用于独立复算与查询本地 Parquet | [MIT](https://github.com/duckdb/duckdb-python/blob/main/LICENSE) |
| scikit-learn | P04 对照聚类、轮廓系数及跨种子/跨引擎 ARI 锁 1.6.1，复核环境传递依赖 SciPy 1.15.1、joblib 1.6.0、threadpoolctl 3.8.0 均为 BSD-3-Clause。P07 分支以同版 Isolation Forest 完成课程数据的结构化评分及模拟指纹的联合实验 | [BSD-3-Clause](https://github.com/scikit-learn/scikit-learn/blob/main/COPYING) |
| Streamlit / Plotly.py | P08 直接锁 Streamlit 1.68.0 和 Plotly.py 7.2.0，展示工作流原型、运行、区间时间线和归档索引 | [Streamlit Apache-2.0](https://github.com/streamlit/streamlit/blob/develop/LICENSE) · [Plotly.py MIT](https://github.com/plotly/plotly.py/blob/main/LICENSE.txt) |

**P08 本机传递依赖。** 以下是 macOS arm64 / CPython 3.12.14 实际安装的运行依赖。包版本、要求与源码地址可由 `python -m pip show <包名>` 和发行版的 `METADATA`、`Project-URL`、许可文件回查。Plotly.py 引入 narwhals、packaging，Streamlit 引入表格、图表和 HTTP 服务依赖。scikit-learn 在此环境解析到 SciPy 1.16.3，joblib 引入 cloudpickle。

| 发行包许可 | P08 环境中的传递依赖（上表另列 pandas） |
|---|---|
| BSD-3-Clause | Altair 6.3.0、Click 8.5.1、cloudpickle 3.1.3、idna 3.20、itsdangerous 2.2.0、Jinja2 3.1.6、joblib 1.6.0、MarkupSafe 3.0.4、protobuf 7.36.2、python-dateutil 4.0.0、SciPy 1.16.3、Starlette 1.10.0、threadpoolctl 3.8.0、uvicorn 0.55.0、websockets 17.4 |
| MIT | AnyIO 4.16.0、attrs 26.1.0、charset-normalizer 3.5.3、h11 0.16.0、jsonschema 4.26.0、jsonschema-specifications 2025.9.1、narwhals 2.30.0、referencing 0.37.0、rpds-py 2026.9.1、urllib3 2.8.0 |
| Apache-2.0 | pydeck 0.9.3、python-multipart 0.0.34、Requests 2.34.2、tzdata 2026.6 |
| 其他 | packaging 26.4 为 Apache-2.0 OR BSD-2-Clause，certifi 2026.11.20 为 MPL-2.0，Pillow 13.0.0 为 MIT-CMU，typing_extensions 4.16.0 为 PSF-2.0 |

表中为 Python 包主许可。随 wheel 分发的本地库、浏览器组件和数据遵循包内单独的版权与许可声明。[Streamlit 发行包](https://pypi.org/project/streamlit/) · [Plotly.py 发行包](https://pypi.org/project/plotly/) · [scikit-learn 发行包](https://pypi.org/project/scikit-learn/)

## 运行与开发环境

| 软件 | 用途与实测版本 | 许可 |
|---|---|---|
| CPython、标准库 | 本机 3.12.14，P03 3.12.7，P04 3.12.4，P05-T02/T03 3.12.10，集群 2.7.5。使用 tarfile、zipfile、io、re | [PSF 及历史/组件许可](https://docs.python.org/3/license.html) |
| tzdata | Windows 隔离测试环境用 2026.6 补充时区数据 | [Python 包 Apache-2.0](https://github.com/python/tzdata/blob/master/LICENSE) |
| The Unarchiver CLI | 本地自备 unar、lsar 解包或检查 RAR | 本机包附 LGPL v2.1，Homebrew 标 LGPL-2.1-or-later。[上游](https://theunarchiver.com/command-line) · [配方](https://formulae.brew.sh/formula/unar) |
| JVM / JDK | 集群 Spark 用 Oracle JDK 1.8.0_471，本机 P05-T01 用 OpenJDK 21 | 各发行版 LICENSE 及第三方声明 |
| Apache Hadoop | `hadoop version` 核验 2.7.7，HDFS 跨节点存储 | [Apache-2.0 及组件](https://github.com/apache/hadoop/blob/trunk/LICENSE.txt) |
| OpenSSH / Bash | P08 使用系统已有的 ssh、scp 和集群 Bash。本机 OpenSSH 10.3p1、Bash 3.2.57 | [OpenSSH 分组件许可](https://github.com/openssh/openssh-portable/blob/master/LICENCE) · [macOS Bash 3.2 的 GPLv2 或更新版](https://github.com/apple-oss-distributions/bash/blob/main/bash-3.2/shell.c) |
| Git | 版本管理，2.56.1 | [GPL v2](https://github.com/git/git/blob/master/COPYING) |

Parquet 按 Spark、PyArrow、DuckDB 实现列示。团队特征、模型及文档授权另定。

## 锁定、更新与提交

依用途登记包名、版本、来源、实测环境及直接/传递依赖，增删即更新。复用代码、示例、资产记录作者、地址、修订、改动及许可。P09 核提交包和环境，保留版权、LICENSE、NOTICE、外部工具来源，在[历史](history.md)登记日期与版本。分类和版本依据参考刘陈昱另一项目的[第三方声明](https://github.com/lcy0121/dsh-plugin-compat-check/blob/main/THIRD_PARTY_NOTICES.md)。
