# RivetMQ 2.3

**官网** [https://mingxiangji.cn/](https://mingxiangji.cn/)

面向 Go 后端的分布式任务队列。以订单 Webhook 为例，业务服务把通知入队，Worker 向客户接口发送请求。接口暂时返回 503 时，任务可以按策略重试。保留期内可以按分区和业务消息 ID 查找条目，再用 EntryID 核对任务状态。接收方是否已记账，还要核对业务回执。

[订单 Webhook 教程](https://mingxiangji.cn/tutorials/#order-webhook) · [Go SDK 文档](https://mingxiangji.cn/docs/sdk/) · [部署指南](#自己部署)

RivetMQ 由个人开发维护。项目服务器资源有限，请在自己的电脑或服务器上部署试用和压测。源码采用 [Apache License 2.0](LICENSE)。

## 在本机跑通一条任务

[下载 2.3 源码 ZIP](https://github.com/dong123444/RivetMQ/archive/refs/tags/V2.3.zip) 并解压，或运行 `git clone -b V2.3 --depth 1 https://github.com/dong123444/RivetMQ.git`。使用 Go 1.26.12，在源码根目录运行下面的集成测试。测试在本机启动节点、初始化凭据并创建测试队列，通过 TLS 和 Go SDK 验证两笔订单的 Webhook 投递。Windows 的 `TEMP` 和 `TMP` 应指向可写的短路径 NTFS 目录，例如 `C:\Temp`。Linux 的临时目录应位于本地 ext4 上。若 WSL2 的 `/tmp` 为 tmpfs，先按[环境准备](https://mingxiangji.cn/quickstart/#prerequisites)设置 `TMPDIR`。

```sh
go test -mod=readonly -count=1 -v -run '^TestOrderWebhook$' ./internal/node
```

在 Raft 日志中找到以下结果和 `PASS`。第一次返回 503 的订单 1042 已被接收端记账，重试时通过幂等键避免重复记账。订单 1043 两次均返回 503，进入死信符合预期。

```text
order-1042-webhook LookupMessageIDs=1 GetTask=COMPLETED deliveries=2
order-1043-webhook LookupMessageIDs=1 GetTask=DLQ deliveries=2
```

测试结束后临时节点会关闭。需要持续运行时，使用下文的集群部署步骤。[快速开始与常见问题](https://mingxiangji.cn/quickstart/)

## 接入已有集群

向集群管理员获取集群 ID、可达的 Client 和 Admin TLS 地址、CA 证书、测试队列的 UID 及 API Key。下面的示例需要 `cluster.inspect`、目标队列的 `queue.inspect`、`queue.publish` 和 `queue.consume` 权限。

在应用的 Go 模块中安装与 RivetMQ 2.3 对应的 SDK。

```sh
go get github.com/dong123444/RivetMQ/client@V2.3
```

用 `client.New` 配置 TLS、API Key、连接地址和请求期限。导入 `context`、`fmt` 和 SDK 包，将下面的代码放在返回 `error` 的函数中，使用已初始化的 `sdk` 和应用的 `ctx`。 [完整连接配置](docs/public-api.md)

```go
queue := client.QueueRef{UID: "your-test-queue-uid"}
const messageID = "rivetmq-hello-1"
result, err := sdk.Producer().Publish(ctx, queue, client.Message{
    ID:   messageID,
    Body: []byte("hello RivetMQ"),
})
if result.Outcome == client.OutcomeUnknown {
    // 保存分区与消息 ID 用于查询，不自动重投。
    return fmt.Errorf("发布待核查，分区 %s，消息 %s", result.Target.PartitionUID, messageID)
}
if err != nil {
    return err
}
if result.Outcome != client.OutcomeKnownApplied {
    return fmt.Errorf("发布未确认，消息 ID 为 %s", messageID)
}

return sdk.Consumer().Run(ctx, queue, func(_ context.Context, delivery *client.Delivery) error {
    msg := delivery.Message()
    fmt.Println("收到", msg.ID, string(msg.Body))
    return nil
})
```

消费端会输出 `收到 rivetmq-hello-1 hello RivetMQ`。处理函数返回 `nil` 后，SDK 发送 ACK。消费循环持续运行，直到应用取消 `ctx`。

至少一次投递意味着同一任务可能被重复处理，消费逻辑应保持幂等。发布返回 `OutcomeUnknown` 时，保留原 `Result.Target` 与消息 ID，按游标查全匹配项并核对业务记录。一次未命中仍不足以排除已提交。[Go 查询示例](https://mingxiangji.cn/docs/sdk/#admin-and-unknown) · [投递语义与结果处理](docs/public-api.md)

## 自己部署

### 构建与启动

在源码根目录构建。每个节点使用独立的 `bootstrap.json` 和数据目录。启动配置包含集群与节点身份、Meta 成员、节点间地址、证书指纹，以及 CA、节点证书和节点私钥的文件路径。启用 `public` 后，Client 和 Admin 广告地址须对应用可达，其主机名或 IP 须匹配节点证书的 SAN。 [启动配置结构](internal/node/options.go) · [公共服务配置](docs/public-api.md)

**Linux / amd64** 使用本地 ext4。在 WSL2 下，将数据目录放在发行版自己的 Linux 文件系统中。

```bash
mkdir -p .temp/bin
GOTOOLCHAIN=local CGO_ENABLED=0 go build -mod=readonly -o .temp/bin/rivetmq-node ./cmd/rivetmq-node
./.temp/bin/rivetmq-node -bootstrap ./bootstrap.json
```

**Windows / amd64** 使用本地 NTFS。

```powershell
$env:GOTOOLCHAIN = 'local'
New-Item -ItemType Directory -Force -Path '.temp/bin' | Out-Null
go build -mod=readonly -p 1 -o .temp/bin/rivetmq-node.exe ./cmd/rivetmq-node
& ./.temp/bin/rivetmq-node.exe -bootstrap ./bootstrap.json
```

看到 `node started` 日志后，节点进程已启动。

### 初始化集群

1. 首次启动时可执行 `rivetmq-node -bootstrap ./bootstrap.json -bootstrap-security ./bootstrap-security.json`。安全初始化文件保存首个管理员的凭据摘要和角色，Linux 上只允许文件所有者读取。节点在 Meta Leader 就绪后提交初始化。 [命令实现](cmd/rivetmq-node/main.go) · [初始化文件格式](cmd/rivetmq-node/bootstrap_security.go)
2. 使用管理员 API Key 调用 `Admin.CreateQueue`。通过 `Admin.DescribeQueue` 确认目标分区的 `Ready` 为 `true`。 [管理接口](docs/public-api.md)
3. 为应用创建限权角色和 API Key，按「接入已有集群」的示例发布并消费第一条任务。 [角色与凭据](docs/public-api.md)

### 升级与容错

2.3 修正了 Meta 恢复校验持续推进时的误超时。启用自动维护后，持续写入的分区也能尝试构建快照。重启时可续办中断的快照退役。节点校验恢复锚点后，每次最多清理 4 个已解锁的旧分区 WAL 段，保留锚点起始段及其前一段。

每个分区的租约和重试各有 4096 个计时槽。超出重试窗口的任务可能延后。**与 2.2 混跑期间或降级让旧版接任 Leader 前，每个分区的在租和等待重试任务合计须不超过 4096**。详见[升级与回退](https://mingxiangji.cn/docs/maintenance/#upgrade-and-rollback)。

同一台主机上的三个副本会随主机一起失效。部署前分别检查 Meta 和每个 Data 分区的多数派，保留可恢复的异机备份。已有 RF3 分区支持逐个替换 Data 副本，Meta 初始成员固定。[检查单机风险](https://mingxiangji.cn/docs/maintenance/#host-risk) · [分机迁移](https://mingxiangji.cn/docs/clustering/#move-hosts)

## 核心能力

- **持久化与复制**。任务按分区保存，通过 Raft 复制，结合 WAL、状态库和快照恢复节点状态。
- **任务消费**。支持竞争消费、批量发布与领取、租约续期、ACK / NACK、重试和死信管理。
- **访问控制**。节点间使用 mTLS。公共 Client 和 Admin 接口使用 TLS、API Key 和按操作授权。
- **集群管理**。支持纯 DATA 节点在线登记和三副本队列的单副本替换，可通过 `GetOperation` 查询操作进度。
- **可观测性**。提供 Prometheus 指标、JSON 日志、OTLP 链路及 Grafana Dashboard 示例。

## 文档

- 了解连接配置、消费语义和管理操作。 [公共 API 与 Go SDK](docs/public-api.md)
- 查看节点就绪、授权安装和会话接管。 [服务会话和双用途授权](docs/public-api.md#服务会话和双用途授权)
- 查看平台要求、测试命令和协议生成流程。 [开发指南](docs/development.md)
- 查看 Prometheus、Grafana、Loki、Tempo 和 Collector 的配置示例。 [观测部署示例](deploy/observability/README.md)

## 试用与反馈

可以写信到 [dnid81689@gmail.com](mailto:dnid81689@gmail.com) 或 [2185754629@qq.com](mailto:2185754629@qq.com)。反馈运行问题时，请附上操作系统、RivetMQ 版本、复现步骤，以及第一条相关的脱敏错误日志。

## 许可证

RivetMQ 采用 [Apache License 2.0](LICENSE)。
