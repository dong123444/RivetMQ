# 观测部署示例

本目录为 RivetMQ 的 Prometheus、Grafana、Loki、Tempo 与 OpenTelemetry Collector 提供固定版本示例。指标每 5 秒抓取，六个 Dashboard 每 5 秒刷新。所有宿主机映射仅绑定 `127.0.0.1`。

先准备项目目录之外的两个本机目录。凭据目录包含 `ca.pem`（Broker 公共 HTTPS 证书的信任 CA）和 `metrics-api-key`（只有 API Key 原文的一行文件）。该 Key 需要 `cluster.inspect` 权限。日志目录放入 Recorder 输出的 JSON 行文件，文件扩展名为 `.json`；不要把 Raft 的普通文本日志混入这些文件。示例不会生成、写入或分发凭据。

Broker 的 HTTP listener 示例端口为 `8082`。编辑本目录新增的 `prometheus/prometheus.yml`，使 `targets` 指向实际端口，并把 `tls_config.server_name` 改为该 Broker 证书真实覆盖的 DNS SAN；示例值是 `node-a.rivetmq.internal`。CA 和主机名验证始终启用。更多节点可增加 targets，证书 SAN 不同的节点应使用独立 scrape 配置。

在已安装 Docker Compose 的环境中，从本目录执行：

```powershell
$env:RIVETMQ_OBSERVABILITY_SECRETS = 'D:/rmq-observe/secrets'
$env:RIVETMQ_OBSERVABILITY_LOGS = 'D:/rmq-observe/logs'
docker compose config --quiet
docker compose up -d
```

Collector 在宿主机的 OTLP HTTP 接收地址为 `http://127.0.0.1:4318/v1/traces`。将此地址传给 Broker/SDK 的 Recorder；Collector 把链路发往 Tempo，把 JSON 日志发往 Loki。Prometheus 直接通过 HTTPS 抓取 Broker。Grafana 位于 `http://127.0.0.1:3000`，Prometheus 位于 `http://127.0.0.1:9090`；Grafana 的三个 datasource UID 固定为 `prometheus`、`loki`、`tempo`。

权威任务、审计与动作结果应通过 Admin 查询读取；Dashboard 中的本机资源与采集值属于 EVENTUAL 观测，缺失序列表示尚无可用观测，不能当作零。停止示例可运行 `docker compose down`。

Storage and Snapshot 展示实际分区的 WAL、active_state、live_body、snapshot 文件长度估算；snapshot 包含仓库受认可的暂存及保留文件，不是 GC 或恢复许可。磁盘可用量来自节点 DataDir 所在卷，不对分区求和。每类物理值和六态任务计数的样本有效期从采样起点算 15 秒，失败或到期会省略序列。引用正文、可回收正文及最老任务年龄当前没有可靠采集来源，保持 unknown，相关预留面板可能为空。

分区 scope 与事件共用固定 series 上限，进程内不释放登记；超出预算的新分区没有指标。后台每轮最多分别读取四个已登记分区的计数和物理用量，大拓扑存在未登记、未采到或过期的值。

Raft 自投票计数表示本进程实际持久化新任期自投票的次数，重启归零，恢复旧 HardState 不增加计数。quorum 面板只展示最近真实 ReadIndex 的历史确认，原请求起点后最长 5 秒有效；未知或过期不导出，不能据此承诺实时可用或把缺失解释成确定失去 quorum。Delivery and Retry 展示真实 Claim 的 deliveryCount 分布、已应用 Expire、可证明的晚 ACK 裁决，以及固定准入拒绝、独立存储阶段和故障类别。

当前示例已完成配置静态检查与 OTLP HTTP 替身协议验证，完整镜像组合仍需在实际部署环境验证。Prometheus 的 HTTPS/文件凭据配置依据 [2.55 版官方配置文档](https://prometheus.io/docs/prometheus/2.55/configuration/configuration/)，Collector 到 Loki 使用 Loki 3 的原生 OTLP 接口。
