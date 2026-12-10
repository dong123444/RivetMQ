# 公共 API 与 Go SDK

公共服务使用三个独立的 TLS listener：Client、Admin 和 HTTP。RaftPlane 继续使用原有的节点间 mTLS 地址。公共 API 使用 `Authorization: Bearer <API Key>`，SDK 自动添加该请求头。首次安全初始化通过受信任的本机 Runtime 接口完成，之后可以使用 Admin 创建和撤销凭据。

在既有 bootstrap 描述中增加可选 `public` 字段即可启用；下面展示新增部分，合并时需要保留原有节点身份、peers、数据目录和 PEM 文件路径：

```json
{
  "public": {
    "client": {
      "listen_address": "127.0.0.1:8080",
      "advertise_endpoint": "https://node-a.example.internal:8080"
    },
    "admin": {
      "listen_address": "127.0.0.1:8081",
      "advertise_endpoint": "https://node-a.example.internal:8081"
    },
    "http": {
      "listen_address": "127.0.0.1:8082",
      "advertise_endpoint": "https://node-a.example.internal:8082"
    },
    "observability": {
      "environment": "development",
      "queue_capacity": 256,
      "series_limit": 4096,
      "sample_ratio": 1,
      "otlp_http_endpoint": "http://127.0.0.1:4318"
    }
  }
}
```

广告主机必须能被客户端访问，并在节点证书的 SAN 中。三个 bind 地址及广告地址分别互异；绑定全部成功后才通过 Meta 声明 Client/Admin 端点。各 listener 可以在 `limits` 对象中使用精确 snake_case 字段降低并发、消息和在途字节预算。省略 `public` 时保留原有节点启动方式；省略 `observability` 时不启动采集和导出 worker。示例只展示格式，不包含可用凭据或证书。

HTTP 提供 `/healthz`、`/readyz` 和 `/metrics`。`/readyz` 当前检查节点管理启动的登记、安装事实和 Meta 就绪，不能替代每个分区的 DATA 可服务条件；`/metrics` 使用 MANAGEMENT 证明，需要有效 API Key 及当前 `cluster.inspect` 权限。观测后端的 Compose、六类 Dashboard 和挂载说明见 [观测部署说明](../deploy/observability/README.md)。

服务端在认证前按固定 FullMethod 选择用途，客户端 Header 或 metadata 不能覆盖；未知方法拒绝。

| 用途 | 方法 |
| --- | --- |
| DATA | Client 的 Publish、PublishBatch、Claim、ACK、NACK、Renew、AckBatch、NackBatch、RenewBatch、GetDeliveryStatus；Admin 的 Redrive、ForceRedrive、Discard、GetTask、LookupMessageIDs、ListTerminal、ListAudit、GetAdminAction |
| MANAGEMENT | DescribeCluster、DescribeQueue、EnrollDataNode、BeginReplicaReplacement、CreateQueue、UpdateQueuePolicy、UpsertRole、CreateCredential、RevokeCredential、ReplaceCredentialRoles、GetMetaAction、GetMetaAudit、GetOperation、GetEnforcementStatus、GetPolicyRolloutStatus、GetMetaFormatSupport、GetPartitionStatus、GetQueueStatus、GetNodeStatus |

两个用途各自检查当前证明、原始 TTL 和安装确认；一个用途失效不直接撤销另一个用途。Session 只记录同一服务 claim 的凭据认证事实，后续操作仍通过对应门禁重新检查权限和真实执行条件。GetPartitionStatus/GetQueueStatus 只释放计数和运维摘要，管理证明不能读取任务内容、消息正文或 delivery token。DescribeQueue 可以返回管理拓扑，但实际可服务地址还要求当前完整 DATA 目标、有效证明及本机分区条件。

认证明确失败返回 Unauthenticated，明确 RBAC 拒绝返回 PermissionDenied，缺失/过期证明或服务未就绪返回 Unavailable，容量不足返回 ResourceExhausted。已经接纳的写请求丢失响应仍是 UNKNOWN；以上区分不构成写入重试许可。MANAGEMENT 证明的并发刷新在既有有界请求预算内等待，从读取到原安装确认使用同一槽；等待不延长请求期限或证明 TTL。

Go SDK 包路径为 `github.com/dong123444/RivetMQ/client`。`client.New` 只做本地校验，配置中的并发和期限必须显式填写。连接配置例如：

```go
sdk, err := client.New(client.Config{
    ClusterUID: "cluster-production",
    Seeds: []client.Endpoint{{
        Admin:  "https://node-a.example.internal:8081",
        Client: "https://node-a.example.internal:8080",
    }},
    APIKey: apiKey,
    TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
    MaxInflight: 32,
    ClaimSlots: 4,
    ExecutionSlots: 16,
    RPCTimeout: 15 * time.Second,
    DiscoveryTimeout: 5 * time.Second,
    ResolveTimeout: 30 * time.Second,
})
if err != nil {
    return err
}
```

`roots` 是包含节点 CA 的 `*x509.CertPool`；`apiKey` 从应用的秘密配置读取。每个请求使用一条 TLS 1.3 连接和一次 HTTP/2 unary 调用。`MaxInflight` 最多 64、Claim 槽最多 64、实际 handler 槽最多 256，单次 RPC 最长两分钟。SDK 缓存永久 QueueUID、definition revision 和每分区 Leader term；同名队列重建后，需要应用明确选择新 UID。

`sdk.Producer().Publish` 发布单条，`PublishBatch` 接受最多 1024 条并返回与输入序位对应的结果。SDK 先按分区分桶，再按条数和字节拆分 RPC；每个 wire 批次最多 32 条。跨分区发布的各项结果需要分别处理。`Message.ID` 是业务查询身份，同一个 MessageID 可以对应多条已发布消息。

结果中的 `Outcome` 说明客户端持有什么证据：

| Outcome | 含义与处理 |
| --- | --- |
| `OutcomeNotSent` | 本地校验或接纳前失败，没有开始本次 wire 调用。 |
| `OutcomeKnownApplied` | 收到并验证了确定应用或历史应用的业务结果。 |
| `OutcomeKnownRejected` | 收到并验证了明确的业务拒绝。 |
| `OutcomeUnknown` | 请求可能已经被接纳或提交，需要应用按业务规则核实。 |

管理写入的错误可附带失败阶段和标准 RPC 状态码。此信息用于定位故障，操作结果仍按 `OutcomeUnknown` 处理，调用方使用原 ActionID 核实。

Publish 返回 Unknown 时 SDK 不自动重投。应用可通过 `Admin.LookupMessageIDs` 查询关联的 EntryID，再结合业务去重策略作决定；查询暂未找到不能证明原请求不会稍后提交。结算结果的 EntryID 表示原消息身份，AppliedPosition 表示该次操作的位置，两者可以不同。

`sdk.Consumer().Run(ctx, queue, handler)` 管理领取、自动续租和 handler 槽。handler 返回 nil 时 SDK 进行 ACK，返回错误时默认进行可重试 NACK；handler 也可以通过 `Delivery.Ack` 或 `Delivery.Nack` 明确结算。`Delivery.Message()` 返回数据副本，租约 token 由 Delivery 私有持有。格式化或 JSON 输出会隐藏 token 和消息正文，但应用主动读取正文后仍应自行控制日志内容。

每个空闲处理槽最多有一个在途 Claim，每次 Claim 只发送一次。响应未知的那次领取可能已消耗一个租约；SDK 不重发或恢复该次领取，也不会把未确认的 Delivery 交给 handler，丢失的租约按 Broker 的到期规则处理。持续运行的 Consumer 可以在后续轮询中发起新的独立 Claim；只读路由刷新不代表上一次领取未提交。缓存中没有 Ready 分区或领取遇到失效端点时，需要重新发现可用路由。

自动续租通常安排在租期约三分之一处并加入有限抖动。Renew 结果未知时冻结原 fence，NACK 等待该次 Renew 的真实调用结束并消解，再使用已确认的 revision。ACK 可与 Renew 并发。取消 handler 或 Close 超时会保留实际执行槽，直到 handler 真正返回。应用应让 handler 响应 context，并为关闭提供独立、有限的 context。

管理接口覆盖发现、Queue 创建和策略更新、任务与审计查询、DLQ 管理、角色与凭据管理，以及 enforcement/policy rollout 状态。管理写使用稳定的 actionID、原因和期望 revision/fence；审计主体来自认证 session。Queue 创建 APPLIED 只说明创建计划已提交，仍需等待 ACTIVE 和真实 Data owner 就绪。

`Admin.GetOperation(ctx, operationID)` 在线性一致的 Meta 操作命名空间中查询原 actionID。它返回该操作的首次回执和当前可提供的执行视图；首次结果（例如 APPLIED）只说明原请求的回执，不代表后续工作流已完成。首次回执取持久化的原始值，与 `GetMetaAction` 一致；部分 mutation 即时响应可能附带 revision 等补充字段，但不会改写历史首次回执。现有历史操作若没有执行记录，会以 `Execution == nil` 表示 `NOT_PROVIDED`；已接纳的副本替换从 revision 1 的 `PLANNED` 开始，随后返回持久化的单调阶段。该 API 不查询 Data 分区的 AdminAction，也没有 eventual 读取选项。

`Admin.BeginReplicaReplacement(ctx, client.ReplicaReplacementInput{...})` 用于替换已有 RF3 分区的一名副本，需要本集群 `cluster.membership` 权限。填写队列和分区、当前 OwnerGroupUID 与放置代次、队列 revision 与 lifecycle、要移除的 NodeUID/ReplicaID、目标 ACTIVE DATA 节点及目录 revision。目标 ReplicaID 必须是集群未使用的正整数。保留本次请求的 ActionID 和非零 16 字节 AttemptID。

`GetOperation(ActionID)` 可以在选主或重启后继续查询。执行阶段依次为 `PLANNED`、`LEARNER_CAUGHT_UP`、`JOINT_COMMITTED`、`CLEANUP_PENDING`、`COMPLETED`。`CLEANUP_PENDING` 表示新集合已正式切换，旧节点仍需要提交本机封口。新集合完成独立 DATA 授权后可处理消息，旧节点离线会延迟收敛。准备或切换间隙可返回未就绪。管理请求返回 `OutcomeUnknown` 时用原 ActionID 查询。每个分区同时只处理一项替换。

`DescribeQueue` 分别报告 Meta 的正式放置，以及 Data 当前观测到的 voter、outgoing voter 和 learner。SDK 只在正式放置与实际配置均支持同一副本，且其 DATA 授权和端点可用时，才把该副本作为业务路由。切换中的目标节点和无当前 Data 观测的分区可出现在拓扑里。

`Admin.EnrollDataNode(ctx, client.EnrollDataNodeInput{...})` 通过固定的 typed gRPC 方法登记纯 DATA 节点，需要当前 MANAGEMENT 证明和本集群 `cluster.membership` 权限。输入包括稳定 ActionID、原因、NodeUID、Client/Admin/Raft 的 `host:port` 地址、证书 SAN、32 字节 SHA-256 指纹及可选故障域。Client/Admin 可留空以运行内部数据节点，Raft 必填。角色固定 DATA；该入口不修改 Meta voter。管理员应从目标证书取得准确指纹；目录字段本身不能证明目标已经上线。

登记 APPLIED 后，固定 Meta leader 的独立后台任务按有界游标协调 JOINING 节点。目标离线、证书不符或端点不符时保持待加入，失败节点不会独占后续节点的尝试机会。目标上线后，协调器先发现实际 Boot，再反向挑战同一确切 Boot，并按原节点 revision 激活。原登记操作可通过 `GetOperation(ActionID)` 查询：

| 执行 revision | Phase | Completed | 持久事实 |
| --- | --- | --- | --- |
| 1 | ENROLLED | false | 原登记意图已提交，尚未激活 |
| 2 | ACTIVATED | false | 反向挑战后，节点激活与进度已在同一 Meta 事务提交 |
| 3 | MANAGEMENT_ACTIVE | true | 首次真实签名管理安装与完成进度已在同一事务提交 |

source 始终是 `CONTROL_OPERATION`，FirstResult 始终是原登记首次回执。Completed 表示此次加入的历史完成，不能替代当前健康、当前 Boot 或具体分区的 DATA 服务资格。激活后若在首次管理安装前重启，受持久接管链验证的后继 Claim 可完成同一登记；后续重启、续期和停止不改写完成来源。队列仍需实际分区、DATA 授权、策略安装和 quorum 观察才会公布可服务地址。

角色以 `DescribeCluster` 的权威目录为准。只担任 Controller 的节点可以管理集群，`GetNodeStatus` 的 DATA 安装和就绪字段保持为 `false`。该节点的发布请求返回 `Unavailable`。

公开登记写入返回 `OutcomeUnknown` 时，SDK 不自动重发；调用方保留原 ActionID，通过只读 `GetOperation` 确认。查不到记录也不证明原写入未提交。业务拒绝保留原拒绝回执，不带 execution。HTTP listener 继续提供既有健康及观测接口，登记通过 Admin gRPC/SDK 调用。

```go
result, err := admin.GetOperation(ctx, originalActionID)
if err != nil {
    return err
}
if result.Operation != nil && result.Operation.Execution != nil {
    fmt.Println(result.Operation.Execution.Phase)
}
```

`NOT_FOUND` 表示这一次线性读取时未在该 Meta 命名空间找到原 ID；它不会授权自动生成新 ID 或重提返回 `OutcomeUnknown` 的 mutation。应用应保留原 actionID，并按自身业务流程决定后续核实方式，不把一次未找到解释为原请求确定未提交。

角色和凭据变更提交后，可以按原 ActionID 查询 `GetEnforcementStatus`，确认目标覆盖和缺失数量。全部固定目标的所需用途安装完成，或具有经验证的停服或围栏凭据时，状态进入 `ENFORCED`。`retirements` 给出服务代次及 `PENDING`、`FENCED` 或 `STOPPED`。`PENDING` 附具体缺失数量和可见范围。`FENCED` 带 Meta 完成位置，由各原授权目标在更高代围栏持久化后重新执行 quorum 读取证明。`STOPPED` 来自该实例签名的真实停服。详情最多 32 个实例、合计 128 个缺失范围，`truncated` 表示详情已截断。

管理状态查询受有限并发预算限制，可能返回 `ResourceExhausted`。等待工作流完成时，应用可在原有的有限期限内发起新的只读查询；这个响应不证明相关管理写尚未提交，不应触发写入重放。其他错误需要按各自的状态码处理。

发现请求可以从已配置的 Meta follower 发起，返回的线性读取 observation 标明实际 Meta leader 的来源。分区路由分别保存 Client 与 Admin 地址，SDK 按实际 Data leader 的 Admin 地址执行任务查询、审计和 DLQ 管理；两类端口须由发现结果取得。`QueueDescription.LifecycleEpoch` 用于管理操作的生命周期 fence，初始任务 generation 为 0，Redrive 成功后可推进到新 generation。

直接调用公共 RPC 时，Publish、Consume、Discard 及审计查询分别检查对应操作权限。SDK 自动发现拓扑另需相应的 inspect 权限。一次确定提交的 Admin 响应通过 cluster、owner、action、审计序号和提交位置验证；其确定性不依赖响应时节点是否仍为 Leader。写操作发生传输错误后保持 Unknown；SDK 只对明确未接纳的 NOT_LEADER 结果进行有限路由刷新。

创建凭据需要预先生成一个新的 32 位小写十六进制 KeyID。只有首次确定 APPLIED 的响应返回原始 API Key；同 action 重放只返回历史结果。结果未知时保留原 KeyID 作核实和撤销，后续创建使用新的 KeyID/actionID。不要把原始 key 或完整响应写入日志。

分区状态的六类任务计数来自同一个 Data 读取事务。线性一致查询同时返回 ReadIndex/applied 观测。扫描超出有限预算时计数保持未知。QueueStatus 按分区报告 partial/missing 和各自的 observation。`GetNodeStatus` 返回响应节点的一次 EVENTUAL 观察，其中 `service_epoch` 为本机已知的代次，`runtime_phase` 为启动、声明、登记、封口或停止中。各用途的 `installed` 记录本机安装事实，`ready` 还要求当前证明有效、对应授权门禁就绪。DATA 就绪同时要求至少一个本机当前授权目标有实际 Ready 的分区和有效策略。heap 和 goroutine 通过 NodeStatus 返回。

后台任务计数和物理用量分别在每轮最多采集四个已登记分区，使用有界查询与存储预算。样本有效期从读取或扫描开始算 15 秒，到期即撤去已知标记。scope 登记与事件共用固定 series 预算，进程内不释放；超出预算的分区不再注册，已登记分区之间轮转。大拓扑可能有未登记、尚未采到或过期的分区；缺失的指标不能按零解释。scrape 只导出已发布快照，不执行文件系统或全任务扫描。

物理采样按分区分别估算 WAL 文件、当前实际 state 数据库、活动正文 segment 和 snapshot 仓库的文件长度。snapshot 类包含仓库中的受认可暂存和保留文件，不代表可恢复代数、引用集合或回收许可。单次扫描最多 65536 个条目、深度 3、路径 4096 字节及 250 毫秒合作式时间预算；未知文件、读取失败、越限或采样期间切换活动 store 时，对应类别保持 unknown。同步系统调用不能被 context 强制打断，后台 worker 和目录租约会保留到真实返回。引用正文、可回收正文和最老任务年龄目前缺乏可靠来源，持续 unknown。

磁盘可用字节独立采自节点 DataDir 所在卷，使用调用者可用空间，不按分区累加。即使节点没有 Data 分区也可采集。GetNodeStatus 只读取同目录来源且未过期的缓存；其 observed_at 表示本次本机状态观察，磁盘值可能来自此前最多 15 秒内的样本。节点存储总量仍保持 unknown，分区物理值通过 `rivetmq_partition_storage_bytes` 导出。

`rivetmq_raft_local_elections_total` 和 `rivetmq_partition_raft_local_elections_total` 统计本进程成功持久化的新任期自投票次数，恢复旧 HardState 不计数，也不表示赢得选举。quorum 指标只对最近真实 ReadIndex、应用与授权复检都通过的观测导出值 1，有效期从原请求开始算最多 5 秒；过期、换任期或失去当前门禁后不再发布已知点。该值属于历史确认，不能用作实时可用保证，缺失也不等于确定失去 quorum。

观测部署配置作为示例提供；完整镜像组合以及实际环境的证书、挂载和网络仍需在部署环境验证。项目当前的平台与运行维护限制见 [README](../README.md#当前状态与限制)。

`Admin.GetMetaFormatSupport(ctx)` 需要 API Key 具备 `cluster.inspect` 权限。它返回发起响应的 Meta 节点对当前 1 或 3 个固定 voter 的一次 EVENTUAL 观察；`Observation.SourceNodeUID` 标明观察来源，voter 按 ReplicaID 排序。REPORTED 项携带该节点程序可解码的 Meta 帧版本，UNKNOWN 项携带固定原因：`TIMEOUT`、`UNREACHABLE`、`ENDPOINT_UNAVAILABLE` 或 `INVALID_RESPONSE`。只要存在 UNKNOWN，`Partial` 就为 true。

```go
support, err := admin.GetMetaFormatSupport(ctx)
if err != nil {
	return err // 包括所有 seed 都失败时的 OutcomeUnknown
}
fmt.Printf("观察来源 %s，Meta group %s，partial=%t\n", support.Observation.SourceNodeUID, support.MetaGroupUID, support.Partial)
for _, voter := range support.Voters {
	if voter.State == client.MetaFormatProbeStateUnknown {
		fmt.Printf("voter %s 未知：%v\n", voter.NodeUID, voter.Reason)
		continue
	}
	fmt.Printf("voter %s 可解码版本：%v\n", voter.NodeUID, voter.DecodableMetaFrameVersions)
}
```

UNKNOWN 表示本次观察未能确认该 voter 的能力，不等同于不支持某个版本；例如已认证节点的能力观察端点不可用时会报告 `ENDPOINT_UNAVAILABLE`。SDK 对该只读 RPC 可沿 seed 重试；若所有 seed 均失败，调用方仍会收到 `OutcomeUnknown`。响应是一台机器的一次瞬时本地观察，不是权威成员清单或跨节点一致快照。

## 当前节点目录

新建集群在 Genesis 中自动建立完整当前节点目录，不需要人工启用目录。缺席的初始节点保持 JOINING；其余节点可以按实际探测结果分别激活。

`Admin.DescribeCluster(ctx)` 返回完整当前节点列表和同一次 Meta 线性读取的 `Observation`。每项的 `DeclaredState`、端点和 `Revision` 来自当前持久节点记录；可选的 `Attributes` 提供 `Controller`、`Data`、`FaultDomain` 和 `Source`。这不是逐节点实时探活结果。

- `Source == INITIAL_CATALOG`：角色和故障域来自 Genesis 固化的初始清单，与本次读取的当前节点记录关联。节点从 JOINING 激活或更新端点后，当前状态与 revision 随记录变化，初始清单保持不变。
- `Source == CONTROL_CATALOG`：属性来自已提交并校验的当前目录。新集群正常使用这一来源；节点激活或更新端点时，节点记录、属性版本和目录摘要在同一事务中更新。控制目录明确记录的空故障域表示故障域未声明。
- `Attributes == nil`：没有可证明的属性来源。节点仍保留在完整列表中；调用方应显示“属性未知”，不能推断其为数据节点或用机器地址猜测故障域。

初始缺席节点可以保持 JOINING，并保留其已登记角色和故障域。目录损坏、缺少必需属性或摘要不一致会拒绝查询，不会伪装成“属性未知”。持久状态 ACTIVE 及声明的 Data 角色均不证明节点当前在线、持有有效授权或已具备分区承载资格。目录查询不开放新的节点信任，也不执行在线加入或副本替换。SDK 对非法属性来源、空角色集合及无效故障域拒绝响应；队列发现返回的端点列表目前不填充这些可选属性。

登记操作会内部保留不可变的原始请求，用于校验指纹和首次回执；节点后续激活或更新端点不改写原登记请求。按原 ActionID 重放同一请求仍返回首次结果，使用相同 NodeUID 发起新登记会冲突。ENROLLED 执行视图仍只表示登记事实，不能据此推断在线加入、授权安装或副本就绪已经完成。公开操作查询不会返回内部保存的原始证书绑定材料。

## 已登记数据节点的受限引导读取

内部 RaftPlane 监听器提供 `/node/bootstrap/v1`，供已登记的 data-only 节点使用自身 mTLS 证书读取自己的当前节点记录、目录属性与原登记操作摘要。请求包含调用者 BootID、一次性 nonce、集群引导摘要和目标 controller 身份，不要求数据节点拥有 Meta ReplicaID 或 RunID。控制节点无需因该数据节点登记而重启。

握手中的本地目录查询只确认候选证书身份。端点随后由当前 Meta leader 重新执行线性读取，并核对实际 TLS 证书与最新登记绑定；未登记、证书不符、follower 或无法完成 quorum 读取时拒绝返回证明。响应不包含完整节点目录、认证快照、凭据或内部保存的原始登记请求。

该通道使用原有连接、并发、超时和关闭预算，请求与响应分别限制为 4 KiB 和 64 KiB；单目标客户端只发起一次读取，不自动重试。它不会授予普通 Raft、控制或能力查询权限，也不会激活节点、注册服务或安装授权。在线登记、激活和副本替换使用各自的管理入口。

纯数据节点现在可以启动独立 Runtime。现有 `meta_peers` 保留固定 1 或 3 个 controller，`peers` 必须精确包含这些 controller 和本机身份；controller 的 `peers` 仍精确匹配 `meta_peers`。本机不在 `meta_peers` 时不会创建 Meta 目录、投票或发布 Meta route。开发 RF1 标志描述 controller quorum，不代表整个部署只能有一个进程；共享 bootstrap digest 也只计算初始 controller 清单。节点自身信息不改变这份摘要。

`Runtime.ReadNodeBootstrap(ctx)` 是内部引导入口，只读取本机登记事实；它在总请求期限内依次尝试固定 controller，每个目标最多一次，分别分配时间预算和新 nonce。首个 controller 离线或 TLS 不响应时，其余目标仍有独立预算。成功结果不缓存为 authority，也不改变节点状态；controller 本机不能使用这个 data-only 入口。

纯 DATA 节点可以配置公开 TLS 服务。先通过 `Admin.EnrollDataNode` 登记其实际公布的端点和证书绑定。Meta leader 后台核对目标进程的真实 Boot 和反向挑战结果，再按当前目录 revision 激活。Raft 公布地址可以经过代理，登记与实际证书和公布地址仍须一致。Client 或 Admin 地址留空表示没有相应公共入口。

节点在网络启动前校验并独占数据根的 `node-state.db`。该库持久绑定 ClusterUID、MetaGroupUID、NodeUID、角色和初始 controller 目录摘要。身份或库存不符则拒绝启动并保留原目录。纯 DATA 节点还会拒绝存在本地 Meta 库或归属不符的分区库存。锁随实际退出释放，仅保护本机同一数据根。

## 服务会话和双用途授权

所有角色通过 `BEGIN_SERVICE_TAKEOVER` 建立当前服务会话。首次接管取得代次 1，后续接管必须匹配预期前代和 Boot。签名绑定域、原管理动作、前代、新 Boot、公钥、nonce 和初始化回执。每次进程启动使用新 Boot 和会话私钥，启动意图及权威接管结果持久化。存活进程只可按同一个 ActionID、签名输入及预期前代确认或有限重试自己的原启动请求。后继可查询旧动作的首次结果，再按权威当前会话申请新代。业务写入的未知结果仍按原操作身份查证。

集群安全状态初始化后，节点依角色和当前会话取得 MANAGEMENT 或 DATA 授权。公开请求根据方法选择用途。授权附有从请求开始计算的有效期，已确认的同版本授权可通过线性读取刷新。无法取得 quorum 时，旧证明按原期限过期。纯 Controller 可以使用管理接口，消息请求返回 `Unavailable`。

纯 DATA 节点通过受限、自身作用域的内部引导和 Session 接口完成服务登记、管理用途安装、分区分配和策略读取。数据分区打开后，依据当前拓扑校验副本，完成 DATA 授权、持久围栏安装、策略安装和新鲜 quorum 观察，再公布可用消息路由。动态通信逐分区校验证书、作用域、placement 和真实副本编号。内部目标控制可到达无 Meta 副本的 D，始终使用独立的 DATA 副本身份。纯 DATA 节点不获得通用 Meta 查询或提议权限。

分区将当前授权与服务围栏持久化到 WAL、状态库和快照。发布、领取、确认和敏感读取按各自的执行及结果释放规则校验当前资格。旧代的每个授权目标必须提交更高围栏，并取得新的 quorum 证明，Meta 才能记录 `FENCED`。目标无 quorum 时保持 `PENDING`。已有 `STOPPED` 事实来自原实例永久关闭外部服务接纳、等待已接纳操作排空后的签名。进程重开后不恢复旧 Gate 或私钥。

内部服务写入在发送前持久化原 ActionID、签名输入和摘要。本机操作日志对已明确结果提供有界保留，未知结果继续占用槽位。`DataServiceOperations` 和 `ResolveDataServiceOperation` 用于查证本机原操作。一次线性查询未命中仍保留原记录。`Close` 负责本机封口及退出；Meta 不可用时，真实停服回执可能尚未提交。
