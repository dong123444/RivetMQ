# 开发指南

本文说明 Windows / amd64 和 Linux / amd64 的开发、构建和测试方法，以及固定版本的协议生成流程。

## Windows 环境准备

```powershell
git clone https://github.com/dong123444/RivetMQ.git
cd RivetMQ
```

使用 PowerShell 7，并准备以下工具：

| 工具 | 版本或要求 | 用途 |
| --- | --- | --- |
| Git | 可用的 Git for Windows | 获取代码、提交与推送 |
| Go | 1.26.12，windows/amd64 | 与协议生成脚本要求一致 |
| protoc | 29.3 | 重新生成 Protobuf / gRPC 文件 |
| gcc | 支持 cgo 的 Windows gcc，例如 WinLibs POSIX UCRT | 执行 `go test -race` |
| protoc-gen-go | protobuf v1.36.11 | 由项目生成脚本使用锁定模块临时构建 |
| protoc-gen-go-grpc | v1.6.2，使用 protobuf v1.36.11 | 按下节构建至项目临时目录 |

Go 可从 [官方发行归档](https://go.dev/dl/) 获取；protoc 使用 [官方 v29.3 发布页](https://github.com/protocolbuffers/protobuf/releases/tag/v29.3) 的 Windows 包，并将其可执行目录加入当前终端的 PATH。gcc 可以使用已有 WinLibs 环境；如尚未安装，可由使用者选择安装 `BrechtSanders.WinLibs.POSIX.UCRT`。这些是环境准备说明，不会由项目脚本自动修改系统配置。

先检查环境：

```powershell
go version
protoc --version
gcc --version
$env:GOTOOLCHAIN = 'local'
go mod download
```

仓库已提交 `.proto`、`.pb.go` 和 gRPC stub。普通开发直接使用现有生成结果；只有重新生成或检查生成一致性时才需要 protoc 及下述插件。

## Linux 构建、启动和测试

使用 Go 1.26.12 和本地 ext4。普通构建可关闭 cgo，运行 race 测试需要 gcc 和 C 运行库头文件。节点使用仓库已提交的协议生成结果。

```bash
go version
mkdir -p .temp/bin "$HOME/rivetmq-data"
findmnt -n -o FSTYPE -T "$HOME/rivetmq-data"
GOTOOLCHAIN=local CGO_ENABLED=0 go build -mod=readonly -o .temp/bin/rivetmq-node ./cmd/rivetmq-node
```

`findmnt` 应输出 `ext4`。将 `bootstrap.json` 的 `data_dir` 填为当前用户可写的绝对路径，每个节点使用独立目录。配置中的证书、私钥和固定成员身份按实际集群填写。用 `.temp/bin/rivetmq-node -bootstrap /绝对路径/bootstrap.json` 前台启动，使用 Ctrl+C 或 SIGTERM 请求正常关停。

在 WSL2 中可从 Windows 挂载盘读取源码，但节点数据和测试临时目录应位于 Linux 文件系统。跨平台部署使用新节点目录。已有 Windows 节点数据的迁移需先在备份副本上单独验证。

```bash
export TMPDIR="$(mktemp -d /tmp/rivetmq-test.XXXXXX)"
test "$(findmnt -n -o FSTYPE -T "$TMPDIR")" = ext4
export GOTOOLCHAIN=local CGO_ENABLED=1
go vet -mod=readonly ./...
go test -mod=readonly -p 1 -count=1 -timeout 65m ./...
go test -mod=readonly -race -p 1 -count=1 -timeout 65m ./...
```

日常改动可先运行这些多进程入口。

```bash
go test -mod=readonly -count=1 -timeout 20m ./internal/node \
  -run 'TestDataPublicSDK|TestPublicDataRF3Fault|TestAutoReplaceRF3|TestOfflineOldRF3|TestSnapshotReceiverProcessKillWindows|TestRuntimeServiceRetirementRF3PendingUntilDataQuorumReturns'
```

## 准备固定版本 gRPC 生成插件

在仓库根目录执行下面的命令。工具使用 `.temp/` 下的独立 Go 模块，固定 grpc 插件和 protobuf 两个版本；项目根目录的 `go.mod`、`go.sum` 不参与工具模块的修改。首次准备需要下载依赖。

```powershell
$ErrorActionPreference = 'Stop'
$env:GOTOOLCHAIN = 'local'
$projectRoot = (Get-Location).Path
$toolOutput = Join-Path $projectRoot '.temp/proto-tools'
$toolModule = Join-Path $projectRoot ('.temp/grpc-plugin-build-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path $toolOutput, $toolModule | Out-Null

Push-Location $toolModule
try {
    go mod init rivetmq.local/grpc-plugin-tools
    if ($LASTEXITCODE -ne 0) { throw '工具模块初始化失败' }
    go mod edit '-go=1.26.12'
    if ($LASTEXITCODE -ne 0) { throw '工具模块 Go 版本设置失败' }
    go mod edit '-require=google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2'
    if ($LASTEXITCODE -ne 0) { throw 'grpc 插件版本设置失败' }
    go mod edit '-require=google.golang.org/protobuf@v1.36.11'
    if ($LASTEXITCODE -ne 0) { throw 'protobuf 版本设置失败' }
    go mod download
    if ($LASTEXITCODE -ne 0) { throw '工具依赖下载失败' }
    go build -mod=mod -o (Join-Path $toolOutput 'protoc-gen-go-grpc.exe') google.golang.org/grpc/cmd/protoc-gen-go-grpc
    if ($LASTEXITCODE -ne 0) { throw 'grpc 插件构建失败' }
} finally {
    Pop-Location
}

& (Join-Path $toolOutput 'protoc-gen-go-grpc.exe') --version
go version -m (Join-Path $toolOutput 'protoc-gen-go-grpc.exe')
```

版本输出应包含 `protoc-gen-go-grpc 1.6.2`；构建信息中的 protobuf 依赖应为 `v1.36.11`。之后可以检查全部生成文件：

```powershell
pwsh -NoProfile -File scripts/generate-api.ps1 -Check
```

`-Check` 在 `.temp/` 生成结果并与仓库文件比较，不回写正式生成文件。确认协议修改并需要更新生成结果时，使用同一脚本但不加 `-Check`，随后审查并提交 `.proto` 与生成文件的差异。

生成检查按字节比较。Windows 工作树若把生成文件转为 CRLF，可在保留 Git LF 字节的临时源码快照上运行检查。使用 `git -c core.autocrlf=false archive` 创建该快照。

## 本地验证

根据改动影响范围选择验证。源码变更先验证相关包；共享核心链路、依赖变更和发布前再运行完整普通与 race 测试：

```powershell
$env:GOTOOLCHAIN = 'local'
go vet -mod=readonly -p 1 ./...
go test -mod=readonly -p 1 ./... -count=1 -timeout 65m
$env:CGO_ENABLED = '1'
go test -mod=readonly -race -p 1 ./... -count=1 -timeout 65m
```

Windows 原生 I/O 与多进程测试需要合适的临时目录、端口和 cgo 环境；跨卷探针还需要相应卷存在。部分受限环境可能无法创建符号链接。失败、跳过和诊断应分别记录；测试输出不足以证明硬件断电或跨物理故障域安全。数据目录的平台要求见 [README 的构建与启动说明](../README.md#构建与启动)。

## 构建产物与运行配置

提交源码、测试、Proto 与生成结果、`go.mod` / `go.sum`、构建生成脚本、通用部署示例和项目文档。`.gitignore` 排除本机缓存、测试数据和临时输出；实际节点数据目录应放在仓库之外。

真实凭据、私钥、带密码配置和运行数据库不入库。部署配置只保存通用示例或占位符；临时工具和模块缓存可以重新构建。文档应面向实际读者解释接口、构建或维护方式，提交前审查示例中的路径、身份信息和配置值。
