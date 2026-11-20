#requires -Version 5.1
<#
.SYNOPSIS
    wcdk-mqtt 基线 / 修复验收脚本。

.DESCRIPTION
    默认按 docker-compose 的 cluster profile（node-1/2/3）检查：
      B1 三节点 /api/cluster 连接数、节点 ID、多数派
      B2 未认证访问 /api/cluster 返回 401
      B3 跨节点普通发布（需要 mosquitto_pub / mosquitto_sub，缺失则跳过）
      R1 保留消息复制到无订阅者节点（N1，修复前预期失败）
      O1 离线会话跨节点迁移冒烟（需要 mosquitto 客户端，缺失则跳过）
    -Baseline 模式只要求 B1/B2 通过，R1/O1 记为 PENDING 且不计入退出码。

.EXAMPLE
    pwsh ./scripts/verify-baseline.ps1 -Baseline

.EXAMPLE
    pwsh ./scripts/verify-baseline.ps1
#>
[CmdletBinding()]
param(
    # 宿主机地址
    [string]$HostName = "127.0.0.1",
    # 三个节点的 HTTP 端口，顺序对应 NodeIds
    [int[]]$HttpPorts = @(38082, 38083, 38084),
    # 三个节点的 MQTT 端口，顺序对应 NodeIds
    [int[]]$MqttPorts = @(1883, 1884, 1885),
    # 期望的节点 ID
    [string[]]$NodeIds = @("node-1", "node-2", "node-3"),
    [string]$User = "admin",
    [string]$Password = "admin",
    # 仅验证修复前应通过的基线项
    [switch]$Baseline,
    # 执行前先跑一次 mvn test
    [switch]$RunTests
)

$ErrorActionPreference = "Stop"
# 统一控制台输出为 UTF-8，避免 Windows PowerShell 5.1 在中文环境下乱码
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch { }
$script:Failed = 0
$script:Pending = 0
$script:Auth = "Basic " + [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes("$User`:$Password"))

function Write-Result {
    param(
        [string]$Id,
        [string]$Description,
        [bool]$Passed,
        [string]$Detail = "",
        [bool]$IsPending = $false,
        [bool]$Skipped = $false
    )
    if ($Skipped) {
        Write-Host ("[SKIP]    {0} {1}{2}" -f $Id, $Description, $(if ($Detail) { " -> $Detail" } else { "" })) -ForegroundColor DarkGray
        return
    }
    if ($IsPending) {
        $script:Pending++
        Write-Host ("[PENDING] {0} {1}{2}" -f $Id, $Description, $(if ($Detail) { " -> $Detail" } else { "" })) -ForegroundColor Yellow
        return
    }
    if ($Passed) {
        Write-Host ("[PASS]    {0} {1}" -f $Id, $Description) -ForegroundColor Green
    } else {
        $script:Failed++
        Write-Host ("[FAIL]    {0} {1}{2}" -f $Id, $Description, $(if ($Detail) { " -> $Detail" } else { "" })) -ForegroundColor Red
    }
}

function Invoke-Api {
    param(
        [int]$Port,
        [string]$Path,
        [string]$Method = "GET",
        $Body = $null
    )
    $params = @{
        Uri         = "http://${HostName}:$Port$Path"
        Method      = $Method
        Headers     = @{ Authorization = $script:Auth }
        TimeoutSec  = 10
        UseBasicParsing = $true
    }
    if ($null -ne $Body) {
        $params.ContentType = "application/json; charset=utf-8"
        $params.Body = ($Body | ConvertTo-Json -Depth 8 -Compress)
    }
    return Invoke-RestMethod @params
}

function Get-AnonymousStatusCode {
    param([int]$Port, [string]$Path)
    try {
        $response = Invoke-WebRequest -Uri "http://${HostName}:$Port$Path" -Method Get `
            -TimeoutSec 10 -UseBasicParsing
        return [int]$response.StatusCode
    } catch {
        if ($null -ne $_.Exception.Response) {
            return [int]$_.Exception.Response.StatusCode
        }
        throw
    }
}

function Test-Endpoint {
    param([int]$Port, [string]$Path = "/api/cluster")
    try {
        Invoke-Api -Port $Port -Path $Path | Out-Null
        return $true
    } catch {
        return $false
    }
}

function Get-RetainedTopics {
    param([int]$Port)
    $response = Invoke-Api -Port $Port -Path "/api/retained"
    if ($null -eq $response.data) { return @() }
    return @($response.data | ForEach-Object { $_.topic })
}

function Wait-Retained {
    param([int]$Port, [string]$Topic, [int]$TimeoutSeconds = 5)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if ((Get-RetainedTopics -Port $Port) -contains $Topic) { return $true }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

function Invoke-MosquittoSubscribe {
    param(
        [int]$Port,
        [string]$Topic,
        [string]$ClientId = "",
        [int]$Count = 1,
        [int]$TimeoutSeconds = 5,
        [switch]$Persistent
    )
    $arguments = @("-h", $HostName, "-p", "$Port", "-t", $Topic, "-q", "1",
        "-C", "$Count", "-W", "$TimeoutSeconds")
    if ($Persistent -and $ClientId) { $arguments += @("-c", "-i", $ClientId) }
    $temp = [System.IO.Path]::GetTempFileName()
    try {
        $process = Start-Process -FilePath "mosquitto_sub" -ArgumentList $arguments `
            -RedirectStandardOutput $temp -RedirectStandardError "$temp.err" -PassThru -WindowStyle Hidden
        return @{ Process = $process; OutputFile = $temp }
    } catch {
        Remove-Item $temp -ErrorAction SilentlyContinue
        throw
    }
}

# ---------------------------------------------------------------------------
# 0. 可选：先跑单元/集成测试
# ---------------------------------------------------------------------------
if ($RunTests) {
    Write-Host "==> mvn clean test" -ForegroundColor Cyan
    & mvn -q clean test
    $testExit = $LASTEXITCODE
    $reports = Get-ChildItem target/surefire-reports -Filter "TEST-*.xml" -ErrorAction SilentlyContinue
    $total = 0
    $failures = 0
    foreach ($report in $reports) {
        [xml]$xml = Get-Content $report.FullName
        $total += [int]$xml.testsuite.tests
        $failures += ([int]$xml.testsuite.failures + [int]$xml.testsuite.errors)
    }
    Write-Result -Id "T1" -Description "mvn clean test（基线 66 用例）" `
        -Passed ($testExit -eq 0 -and $failures -eq 0) `
        -Detail "共 $total 个用例，失败/错误 $failures"
}

# ---------------------------------------------------------------------------
# 1. 服务可达性
# ---------------------------------------------------------------------------
Write-Host "`n==> 集群节点可达性" -ForegroundColor Cyan
$reachable = @()
for ($i = 0; $i -lt $HttpPorts.Count; $i++) {
    $ok = Test-Endpoint -Port $HttpPorts[$i]
    $reachable += $ok
    Write-Result -Id ("S{0}" -f ($i + 1)) -Description ("节点 {0} HTTP {1} 可达" -f $NodeIds[$i], $HttpPorts[$i]) -Passed $ok
}
if ($reachable -contains $false) {
    Write-Host "节点不可达，终止集群检查。请先执行：docker compose --profile cluster up -d" -ForegroundColor Red
    Write-Host ("结果：失败 {0}，待完成 {1}" -f $script:Failed, $script:Pending)
    exit 1
}

# ---------------------------------------------------------------------------
# 2. B1 集群状态基线
# ---------------------------------------------------------------------------
Write-Host "`n==> B1 集群状态基线" -ForegroundColor Cyan
for ($i = 0; $i -lt $HttpPorts.Count; $i++) {
    try {
        $cluster = (Invoke-Api -Port $HttpPorts[$i] -Path "/api/cluster").data
        $problems = @()
        if (-not $cluster.enabled) { $problems += "enabled=false" }
        if ($cluster.nodeId -ne $NodeIds[$i]) { $problems += "nodeId=$($cluster.nodeId)" }
        if ($cluster.expectedNodes -ne 3) { $problems += "expectedNodes=$($cluster.expectedNodes)" }
        if ($cluster.quorumSize -ne 2) { $problems += "quorumSize=$($cluster.quorumSize)" }
        if ($cluster.connectedPeers -ne 2) { $problems += "connectedPeers=$($cluster.connectedPeers)" }
        if (-not $cluster.hasQuorum) { $problems += "hasQuorum=false" }
        if ($cluster.readOnly) { $problems += "readOnly=true" }
        Write-Result -Id ("B1-{0}" -f ($i + 1)) -Description ("{0} 集群视图" -f $NodeIds[$i]) `
            -Passed ($problems.Count -eq 0) -Detail ($problems -join ", ")
    } catch {
        Write-Result -Id ("B1-{0}" -f ($i + 1)) -Description ("{0} 集群视图" -f $NodeIds[$i]) -Passed $false -Detail $_.Exception.Message
    }
}

# ---------------------------------------------------------------------------
# 3. B2 未认证访问
# ---------------------------------------------------------------------------
Write-Host "`n==> B2 未认证访问" -ForegroundColor Cyan
try {
    $status = Get-AnonymousStatusCode -Port $HttpPorts[0] -Path "/api/cluster"
    Write-Result -Id "B2" -Description "未认证访问 /api/cluster 返回 401" -Passed ($status -eq 401) -Detail "status=$status"
} catch {
    Write-Result -Id "B2" -Description "未认证访问 /api/cluster 返回 401" -Passed $false -Detail $_.Exception.Message
}

# ---------------------------------------------------------------------------
# 4. B3 跨节点普通发布（mosquitto 可选）
# ---------------------------------------------------------------------------
Write-Host "`n==> B3 跨节点普通发布" -ForegroundColor Cyan
$mosquittoSub = Get-Command mosquitto_sub -ErrorAction SilentlyContinue
$mosquittoPub = Get-Command mosquitto_pub -ErrorAction SilentlyContinue
if ($null -eq $mosquittoSub -or $null -eq $mosquittoPub) {
    Write-Result -Id "B3" -Description "跨节点发布（订阅 node-1、发布 node-2）" -Skipped $true -Detail "未安装 mosquitto_sub/mosquitto_pub"
} else {
    $topic = "baseline/pub/" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    $sub = Invoke-MosquittoSubscribe -Port $MqttPorts[0] -Topic $topic -TimeoutSeconds 6
    Start-Sleep -Milliseconds 800
    & mosquitto_pub -h $HostName -p $MqttPorts[1] -t $topic -m "baseline" -q 1
    $sub.Process | Wait-Process -Timeout 8 -ErrorAction SilentlyContinue
    $output = if (Test-Path $sub.OutputFile) { Get-Content $sub.OutputFile -Raw } else { "" }
    Write-Result -Id "B3" -Description "跨节点发布（订阅 node-1、发布 node-2）" -Passed ($output -match "baseline") `
        -Detail "订阅端未收到消息"
    Remove-Item $sub.OutputFile, "$($sub.OutputFile).err" -ErrorAction SilentlyContinue
}

# ---------------------------------------------------------------------------
# 5. R1 保留消息复制到无订阅者节点（N1）
# ---------------------------------------------------------------------------
Write-Host "`n==> R1 保留消息复制（N1）" -ForegroundColor Cyan
$retainedTopic = "baseline/retained/" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
try {
    Invoke-Api -Port $HttpPorts[0] -Path "/api/publish" -Method "POST" -Body @{
        topic    = $retainedTopic
        payload  = "retained-baseline"
        qos      = 1
        retained = $true
    } | Out-Null

    $node2 = Wait-Retained -Port $HttpPorts[1] -Topic $retainedTopic
    $node3 = Wait-Retained -Port $HttpPorts[2] -Topic $retainedTopic
    $passed = $node2 -and $node3
    $detail = "node-2=$node2, node-3=$node3"
    if ($Baseline) {
        Write-Result -Id "R1" -Description "保留消息复制到无订阅者节点" -IsPending $true -Detail $detail
    } else {
        Write-Result -Id "R1" -Description "保留消息复制到无订阅者节点" -Passed $passed -Detail $detail
    }
} catch {
    Write-Result -Id "R1" -Description "保留消息复制到无订阅者节点" -Passed $false -Detail $_.Exception.Message
} finally {
    # 清理：三个节点分别发布空负载 retained，避免残留基线数据
    foreach ($port in $HttpPorts) {
        try {
            Invoke-Api -Port $port -Path "/api/publish" -Method "POST" -Body @{
                topic = $retainedTopic; payload = ""; qos = 1; retained = $true
            } | Out-Null
        } catch { }
    }
}

# ---------------------------------------------------------------------------
# 6. O1 离线会话跨节点迁移冒烟（mosquitto 可选，信息性）
# ---------------------------------------------------------------------------
Write-Host "`n==> O1 离线会话迁移冒烟（N3）" -ForegroundColor Cyan
if ($null -eq $mosquittoSub -or $null -eq $mosquittoPub) {
    Write-Result -Id "O1" -Description "离线会话跨节点迁移" -Skipped $true -Detail "未安装 mosquitto_sub/mosquitto_pub"
} else {
    $clientId = "baseline-offline-" + [Guid]::NewGuid().ToString("N").Substring(0, 8)
    $topic = "baseline/offline/" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    try {
        # 在 node-1 建立持久订阅（clean session = false）
        $first = Invoke-MosquittoSubscribe -Port $MqttPorts[0] -Topic $topic -ClientId $clientId -TimeoutSeconds 1 -Persistent
        $first.Process | Wait-Process -Timeout 5 -ErrorAction SilentlyContinue
        Remove-Item $first.OutputFile, "$($first.OutputFile).err" -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 800

        # 客户端离线期间，从 node-2 发布一条 QoS1 消息
        & mosquitto_pub -h $HostName -p $MqttPorts[1] -t $topic -m "offline-migrate" -q 1
        Start-Sleep -Milliseconds 800

        # 客户端改连 node-3 重新订阅同一 clientId，应收到离线消息
        $second = Invoke-MosquittoSubscribe -Port $MqttPorts[2] -Topic $topic -ClientId $clientId -TimeoutSeconds 6 -Persistent
        $second.Process | Wait-Process -Timeout 9 -ErrorAction SilentlyContinue
        $output = if (Test-Path $second.OutputFile) { Get-Content $second.OutputFile -Raw } else { "" }
        Remove-Item $second.OutputFile, "$($second.OutputFile).err" -ErrorAction SilentlyContinue

        $passed = $output -match "offline-migrate"
        if ($Baseline) {
            Write-Result -Id "O1" -Description "离线会话跨节点迁移冒烟" -IsPending $true -Detail "收到=$passed（信息性，不计入基线）"
        } else {
            Write-Result -Id "O1" -Description "离线会话跨节点迁移冒烟" -Passed $passed -Detail "未收到离线消息"
        }
    } catch {
        Write-Result -Id "O1" -Description "离线会话跨节点迁移冒烟" -Passed $false -Detail $_.Exception.Message
    }
}

# ---------------------------------------------------------------------------
# 汇总
# ---------------------------------------------------------------------------
Write-Host "`n========================================" -ForegroundColor Cyan
Write-Host ("结果：失败 {0}，待完成 {1}" -f $script:Failed, $script:Pending)
if ($script:Failed -gt 0) { exit 1 }
exit 0
