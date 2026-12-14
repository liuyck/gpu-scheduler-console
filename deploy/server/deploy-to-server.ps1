# 把控制台部署到一台已有 k8s 集群的 Linux 服务器（二进制 + systemd，不需要 docker/kind）。
#
# 用法（在 Windows PowerShell 中，于项目根目录执行）：
#   pwsh -File deploy/server/deploy-to-server.ps1 -Server 180.184.175.138 -Key C:\path\gpu.pem
#
# 幂等：重复执行 = 覆盖二进制 + 重启服务，不会动集群侧任何资源。

param(
  [Parameter(Mandatory = $true)][string]$Server,
  [Parameter(Mandatory = $true)][string]$Key,
  [string]$User = "root",
  [int]$Port = 8080,
  [string]$SshPort = "22"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$target = "$User@$Server"

# 1) 私钥权限：Windows OpenSSH 要求私钥只对当前用户可读，否则直接拒绝使用
$keyCopy = Join-Path $env:TEMP "gpu-deploy-key.pem"
Copy-Item -LiteralPath $Key -Destination $keyCopy -Force
icacls $keyCopy /inheritance:r /grant:r "$($env:USERNAME):(F)" | Out-Null

function Invoke-Ssh([string]$Cmd) {
  ssh -i $keyCopy -o StrictHostKeyChecking=no -p $SshPort $target $Cmd
  if ($LASTEXITCODE -ne 0) { throw "ssh 失败（退出码 $LASTEXITCODE）：$Cmd" }
}

# 2) 交叉编译 Linux 版后端（前端 index.html 已 embed 进二进制）
Write-Host "==> 交叉编译 linux/amd64" -ForegroundColor Cyan
$out = Join-Path $root "_build\console-linux"
$env:CGO_ENABLED = "0"; $env:GOOS = "linux"; $env:GOARCH = "amd64"
Push-Location (Join-Path $root "backend")
try { go build -trimpath -o $out . } finally { Pop-Location }
if (-not (Test-Path $out)) { throw "编译产物不存在：$out" }

# 3) 远端目录与二进制
Write-Host "==> 上传二进制到 /opt/gpu-console/bin/console" -ForegroundColor Cyan
Invoke-Ssh "mkdir -p /opt/gpu-console/bin /etc/gpu-console"
scp -i $keyCopy -o StrictHostKeyChecking=no -P $SshPort $out "${target}:/opt/gpu-console/bin/console"
if ($LASTEXITCODE -ne 0) { throw "scp 二进制失败" }
Invoke-Ssh "chmod +x /opt/gpu-console/bin/console"

# 4) kubeconfig：先备份再覆盖；k3s 的 admin kubeconfig 指向 127.0.0.1:6443，只有本机能用
Write-Host "==> 同步 kubeconfig" -ForegroundColor Cyan
Invoke-Ssh "cp -n /etc/gpu-console/kubeconfig /etc/gpu-console/kubeconfig.bak 2>/dev/null; cp /etc/rancher/k3s/k3s.yaml /etc/gpu-console/kubeconfig && chmod 600 /etc/gpu-console/kubeconfig"

# 5) systemd unit
Write-Host "==> 安装 systemd unit" -ForegroundColor Cyan
scp -i $keyCopy -o StrictHostKeyChecking=no -P $SshPort (Join-Path $PSScriptRoot "gpu-console.service") `
  "${target}:/etc/systemd/system/gpu-console.service"
if ($LASTEXITCODE -ne 0) { throw "scp unit 失败" }
Invoke-Ssh "systemctl daemon-reload && systemctl enable gpu-console && systemctl restart gpu-console"

# 6) 健康检查
Write-Host "==> 健康检查" -ForegroundColor Cyan
Start-Sleep -Seconds 4
Invoke-Ssh "systemctl is-active gpu-console; curl -s -o /dev/null -w 'local api=%{http_code}\n' http://127.0.0.1:$Port/api/overview"
$ext = (Invoke-WebRequest -Uri "http://$Server`:$Port/api/overview" -TimeoutSec 15).StatusCode
Write-Host "外部访问 http://$Server`:$Port/api/overview -> $ext" -ForegroundColor Green
Write-Host "控制台入口 http://$Server`:$Port/" -ForegroundColor Green