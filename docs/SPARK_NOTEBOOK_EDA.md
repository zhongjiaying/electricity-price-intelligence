# 在 Spark notebook 里做核心 EDA

入口：[`notebooks/01_core_eda.ipynb`](../notebooks/01_core_eda.ipynb)。
Notebook 默认读取已验证的 `runs/history-2025-01`，不重跑采集或修改源数据。
Spark 负责质量检查、过滤和聚合；Matplotlib 负责画图。只有小结果表进入 Pandas。

## 八张图与讲解顺序

| 顺序 | 图 | 数据处理 | 要回答的问题 |
|---|---|---|---|
| 0 | 地点 × 月份覆盖率 | Spark 分组计数，按 Pacific 月界计算理论区间数 | 全年比较是否可信？ |
| 1 | 月度负价率 / 高价率热力图 | Spark 聚合 72 行，频率使用真实区间数作为分母 | 哪个月、哪个地点风险高？ |
| 2 | 负价时段热力图，六个地点分别展示 | Spark 按地点、月份、当地小时聚合，最多 1,728 行 | 负价是否集中于特定用电时段？ |
| 3 | NP15–SP15 日均价差及每日最大绝对价差 | 读取全年 Gold 日汇总，365 行 | 典型差异与极端差异有多大？ |
| 4 | 4 月 25 日事件：六地价格与价差分量 | Spark 先过滤单日，再收集约 1,728 行 | 极端价差怎样发生、由哪些价格分量构成？ |
| 5 | 高价事件月度次数与“持续时间—峰值”散点图 | 使用 Gold 中 117 个地点级连续事件 | 高价更常是短时尖峰还是长时事件？ |

| 6 | 全量价格直方图 | Spark 对所有价格按 $10/MWh 分箱，每地点计数核对 | 分布形态、负价和长尾如何？ |
| 7 | 全量精确分位数及极值范围 | Spark exact percentile，覆盖全部 630,720 条记录 | 典型价格范围与极端尾部差多少？ |

在 10 分钟展示中，优先讲图 1、2、4，再用图 3 说明 4 月事件的全年位置。
图 0 用于证明数据质量；图 5 用于补充持续时间风险。最终结论应以实际绘图结果为准。

## GCP 中怎么打开

云端执行证据和本次临时集群状态见 `../validation/evidence.json`, receipt `notebook_eda_cloud_20261208`。
可使用包含 Jupyter 的 Dataproc 集群，通过 **Web Interfaces → JupyterLab** 打开。
GCP 要求 Jupyter 组件配合 Component Gateway；组件支持直接读取 GCS。
参见 [GCP 官方 Jupyter 文档](https://docs.cloud.google.com/managed-spark/docs/concepts/components/jupyter)。

1. 在 Cloud Shell 中解压或进入代码仓库。
2. 执行下面的预览命令，确认项目、集群名和现有 bucket。脚本只打印创建命令：

   ```bash
   bash scripts/prepare_notebook_cluster.sh \
     project-863ccb0d-0f9d-4556-819 us-central1 epi-eda-20261208 \
     project-863ccb0d-0f9d-4556-819-adsp32030
   ```

3. 在需要开始分析时执行打印出的 `gcloud` 命令。配置为 1 master + 2 workers，
   内部 IP、Jupyter、Component Gateway、90 分钟最长运行时间，使用原有权限和存储。
4. 集群就绪后进入 JupyterLab，上传 `01_core_eda.ipynb`，选择 **Python 3 kernel**。
   这是 driver 内的 Python + PySpark；不要选要求 `%%local` 绘图的远程 Livy kernel。
5. 确认第一个代码单元的 `RUN_ROOT`、`YEAR=2025`、`EVENT_DATE='2025-04-25'`，
   保持 `STRICT_COVERAGE=True`。然后依次运行或 Run All。
6. 完整输入应通过质量门槛：630,720 行、零重复主键、零无效行、72 个完整地点月份。
   若失败，先排查输入和日期范围，不要为了出图关闭质量门槛。

依赖是 PySpark、Pandas、NumPy、Matplotlib。先使用集群环境中已有版本；缺少绘图包时，
在 notebook 对应 kernel 安装 Pandas/NumPy/Matplotlib，再重启 kernel。
不要用本地 `requirements.txt` 覆盖 Dataproc 自带的 Spark。

## 避免图表误导

- 不对全年明细直接 `toPandas()`。官方指出它会把结果全部载入 driver 内存，
  应仅用于小结果：[Spark 文档](https://spark.apache.org/docs/3.5.9/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.toPandas.html)。
- 缺失数据在风险图中显示灰色或断线；不能默认为“没有风险”。
- 夏令时按真实 UTC 区间计算：2025 年 3 月每地点 8,916 个区间，11 月 8,652 个区间。
- 图 2 直接用五分钟观测计算比例，不把各星期比例再次等权平均。
- 图 3 的日均价差有正负方向，日内最大绝对价差没有方向，分别展示。
- 图 4 不截去极端价格；显示加州当地时间，并保留价差符号。
- 图 5 是地点级事件。同一个系统冲击可涉及多个地点，不代表 117 次独立系统事故。
- 仅为描述性分析；没有全年 EIA 因果模型，也没有收益回测。

## 保存与复现

Notebook 自动创建独立的 `eda_exports/<运行时间>-<随机后缀>/`：
八张 PNG、八张 PDF、绘图聚合 CSV、质量报告和运行清单，并打包为 ZIP。
这些导出文件在 **driver 本地**；即使 notebook 本身保存在 GCS，图像也不会自动上传。
在关闭临时集群前，通过 Jupyter 文件浏览器下载 ZIP，或从 driver 终端上传到自己的
`gs://.../electricity-price/eda/` 新目录。不要覆盖输入表。

通过 `jobs/run_eda_notebook.py` 可在 Dataproc driver 中启动真实 Jupyter kernel，
执行整个 notebook，并自动上传带输出的 `.ipynb`、自包含 HTML、PNG/PDF、CSV 和报告。
上传后重新读取 ZIP 并核对 SHA-256，最后才写入 `RUN_SUCCESS.json`。

```bash
gcloud dataproc jobs submit pyspark jobs/run_eda_notebook.py \
  --files=notebooks/01_core_eda.ipynb \
  --id=YOUR_UNIQUE_JOB --cluster=YOUR_CLUSTER \
  --region=us-central1 --project=YOUR_PROJECT \
  --properties=spark.dynamicAllocation.enabled=false,spark.executor.instances=2,spark.executor.cores=2,spark.executor.memory=3g,spark.driver.memory=4g \
  -- --notebook 01_core_eda.ipynb \
  --work-dir /tmp/notebook-exports-UNIQUE_ID \
  --cloud-output-root gs://YOUR_BUCKET/electricity-price/eda/UNIQUE_ID
```

`--work-dir` 必须不存在，且不要使用 `/tmp/<job-id>`：Dataproc 会预先占用该目录。
使用带 Jupyter 的镜像，依赖包括 nbclient、nbformat、nbconvert、ipykernel 和 google-cloud-storage。
全量直方图没有随机采样；精确分位数也没有近似抽样。小结果是所有记录计算后的统计表达，
不意味着只分析了少量输入。六个地点的代表性边界仍然存在，不能称为全市场节点分析。
