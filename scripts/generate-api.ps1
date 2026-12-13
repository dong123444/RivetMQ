[CmdletBinding()]
param([switch]$Check)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$expectedGo = 'go1.26.12'
$expectedProtoc = 'libprotoc 29.3'
$expectedProtoModule = 'v1.36.11'
$expectedGrpcPlugin = '1.6.2'

$protocVersion = (& protoc --version).Trim()
if ($LASTEXITCODE -ne 0 -or $protocVersion -ne $expectedProtoc) { throw "protoc 版本不匹配：期望 $expectedProtoc，实际 $protocVersion" }

$previousGoProxy = $env:GOPROXY
$previousToolchain = $env:GOTOOLCHAIN
$previousGoCache = $env:GOCACHE
try {
    $env:GOPROXY = 'off'
    $env:GOTOOLCHAIN = 'local'
    if ([string]::IsNullOrWhiteSpace($env:GOCACHE)) {
        $env:GOCACHE = Join-Path $root '.temp/api-gen-gocache'
        New-Item -ItemType Directory -Force -Path $env:GOCACHE | Out-Null
    }

    $goVersion = (& go env GOVERSION).Trim()
    if ($LASTEXITCODE -ne 0 -or $goVersion -ne $expectedGo) { throw "Go 版本不匹配：期望 $expectedGo，实际 $goVersion" }
    $moduleVersion = (& go -C $root list -mod=readonly -m -f '{{.Version}}' google.golang.org/protobuf).Trim()
    if ($LASTEXITCODE -ne 0 -or $moduleVersion -ne $expectedProtoModule) { throw "protobuf 模块版本不匹配：期望 $expectedProtoModule，实际 $moduleVersion" }

    $tempRelative = '.temp/api-gen-' + [guid]::NewGuid().ToString('N')
    $tempRoot = Join-Path $root $tempRelative
    $pluginPath = Join-Path $tempRoot 'protoc-gen-go.exe'
    $generatedRelative = if ($Check) { $tempRelative + '/generated' } else { '.' }
    $generatedRoot = Join-Path $root $generatedRelative
    New-Item -ItemType Directory -Force -Path $tempRoot, $generatedRoot | Out-Null
    & go -C $root build -mod=readonly -o $pluginPath google.golang.org/protobuf/cmd/protoc-gen-go
    if ($LASTEXITCODE -ne 0) { throw '无法使用锁定模块构建 protoc-gen-go' }
    $pluginVersion = (& $pluginPath --version).Trim()
    if ($LASTEXITCODE -ne 0 -or $pluginVersion -notmatch ('^protoc-gen-go(?:\.exe)? ' + [regex]::Escape($expectedProtoModule) + '$')) { throw "插件版本不匹配：期望 protoc-gen-go $expectedProtoModule，实际 $pluginVersion" }

    $grpcPluginPath = Join-Path $root '.temp/proto-tools/protoc-gen-go-grpc.exe'
    if (!(Test-Path -LiteralPath $grpcPluginPath)) { throw "缺少项目临时 grpc 插件 $grpcPluginPath；请先用锁定的 protoc-gen-go-grpc $expectedGrpcPlugin 构建至该路径" }
    $grpcPluginVersion = (& $grpcPluginPath --version).Trim()
    if ($LASTEXITCODE -ne 0 -or $grpcPluginVersion -notmatch ('^protoc-gen-go-grpc(?:\.exe)? ' + [regex]::Escape($expectedGrpcPlugin) + '$')) { throw "插件版本不匹配：期望 protoc-gen-go-grpc $expectedGrpcPlugin，实际 $grpcPluginVersion" }
} finally {
    if ($null -eq $previousGoProxy) { Remove-Item Env:GOPROXY -ErrorAction SilentlyContinue } else { $env:GOPROXY = $previousGoProxy }
    if ($null -eq $previousToolchain) { Remove-Item Env:GOTOOLCHAIN -ErrorAction SilentlyContinue } else { $env:GOTOOLCHAIN = $previousToolchain }
    if ($null -eq $previousGoCache) { Remove-Item Env:GOCACHE -ErrorAction SilentlyContinue } else { $env:GOCACHE = $previousGoCache }
}

$protos = @(
    'api/rivetmq/api/v1/common.proto',
    'api/rivetmq/api/v1/client.proto',
    'api/rivetmq/api/v1/admin.proto',
    'api/rivetmq/raftcmd/v1/envelope.proto'
)
$arguments = @('--proto_path=.', ('--plugin=protoc-gen-go=' + $pluginPath), ('--go_out=' + $generatedRelative), '--go_opt=paths=source_relative') + $protos
$grpcProtos = @('api/rivetmq/api/v1/client.proto', 'api/rivetmq/api/v1/admin.proto')
$grpcArguments = @('--proto_path=.', ('--plugin=protoc-gen-go-grpc=' + $grpcPluginPath), ('--go-grpc_out=' + $generatedRelative), '--go-grpc_opt=paths=source_relative') + $grpcProtos
Push-Location $root
try {
    & protoc @arguments
    if ($LASTEXITCODE -ne 0) { throw 'protobuf 消息生成失败' }
    & protoc @grpcArguments
} finally { Pop-Location }
if ($LASTEXITCODE -ne 0) { throw 'protoc 生成失败' }

if ($Check) {
    foreach ($proto in $protos) {
        $relative = [System.IO.Path]::ChangeExtension($proto, '.pb.go').Replace('/', [System.IO.Path]::DirectorySeparatorChar)
        $expected = Join-Path $root $relative
        $actual = Join-Path $generatedRoot $relative
        if (!(Test-Path -LiteralPath $expected) -or !(Test-Path -LiteralPath $actual)) { throw "生成文件缺失：$relative" }
        $expectedHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $expected).Hash
        $actualHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $actual).Hash
        if ($expectedHash -ne $actualHash) { throw "生成结果不一致：$relative" }
    }
    foreach ($proto in $grpcProtos) {
        $relative = $proto.Replace('.proto', '_grpc.pb.go').Replace('/', [System.IO.Path]::DirectorySeparatorChar)
        $expected = Join-Path $root $relative
        $actual = Join-Path $generatedRoot $relative
        if (!(Test-Path -LiteralPath $expected) -or !(Test-Path -LiteralPath $actual)) { throw "生成文件缺失：$relative" }
        $expectedHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $expected).Hash
        $actualHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $actual).Hash
        if ($expectedHash -ne $actualHash) { throw "生成结果不一致：$relative" }
    }
    Write-Output 'API 生成文件与当前工具链输出一致。'
}
