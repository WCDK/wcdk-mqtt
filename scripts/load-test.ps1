param(
    [string]$Host = "127.0.0.1",
    [int]$Port = 1883,
    [int]$Clients = 100,
    [int]$Count = 10,
    [int]$Interval = 1000,
    [ValidateSet(0, 1, 2)]
    [int]$Qos = 1,
    [int]$Size = 256,
    [string]$Topic = "bench/wcdk/%i",
    [string]$Username = "",
    [string]$Password = "",
    [string]$Image = "emqtt/emqtt-bench:latest"
)

# wcdk-mqtt 压测脚本：基于 emqtt-bench 容器，避免本机安装 Erlang。
# 作者：wcdk

$benchArgs = @(
    "pub",
    "-h", $Host,
    "-p", "$Port",
    "-c", "$Clients",
    "-C", "$Count",
    "-i", "$Interval",
    "-t", $Topic,
    "-s", "$Size",
    "-q", "$Qos"
)
if ($Username -ne "") {
    $benchArgs += @("-u", $Username)
}
if ($Password -ne "") {
    $benchArgs += @("-P", $Password)
}

Write-Host "开始压测：目标 $Host`:$Port，连接数 $Clients，每客户端 $Count 条，间隔 ${Interval}ms，QoS $Qos，负载 ${Size}B"
docker run --rm --network host $Image @benchArgs
if ($LASTEXITCODE -ne 0) {
    throw "压测容器执行失败，退出码：$LASTEXITCODE"
}
