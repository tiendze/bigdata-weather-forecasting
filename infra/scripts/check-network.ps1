# Code nhóm viết (không thuộc thuml).
# check-network.ps1: từ node này đo ping và kiểm tra cổng của các node khác qua Tailscale (FR-INF-1, NFR-3).
# Với mỗi peer: ping_ms (trung bình $PingCount lần ICMP, null nếu không thông), ports_open (TCP connect tới từng
# cổng chuẩn), iperf_mbps (chỉ khi có -Iperf và iperf3 trên PATH, peer đang chạy `iperf3 -s`; không thì null).
# Chỉ đọc/đo, không sửa gì trên máy.
#
# Kết quả JSON: { "<peer>": { "ping_ms": 38.2, "ports_open": { "8020": true, ... }, "iperf_mbps": null } }
# Metadata (thời điểm, node chạy, commit) ghi riêng ở <Out>.meta.json (đổi đuôi .json thành .meta.json).
#
# Chạy từ gốc repo (PowerShell 5.1 hoặc 7):
#   powershell -File infra/scripts/check-network.ps1 -Peers node2-host,node3-host
#   powershell -File infra/scripts/check-network.ps1 -Peers node1-host -Out results/cluster/env/network_20261110.json -Iperf
# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
param(
    [Parameter(Mandatory = $true)]
    [string[]]$Peers,       # hostname MagicDNS hoặc IP Tailscale; cho phép "a,b" trong một chuỗi
    [string]$Out = "",      # mặc định results/cluster/env/network_<yyyyMMdd>.json ở gốc repo
    [int]$PingCount = 5,
    [int]$TimeoutMs = 1500,
    [switch]$Iperf
)

# Cùng danh sách với open-firewall.ps1 (tests/infra/test_ports.py kiểm hai khối bằng nhau).
$Ports = @(
    7077,    # Spark Master (node-1)
    7078,    # Spark driver, spark.driver.port (SPARK_DRIVER_PORT)
    7079,    # Spark block manager, spark.blockManager.port (SPARK_BLOCKMANAGER_PORT)
    8020,    # NameNode RPC, fs.defaultFS (NAMENODE_PORT)
    9864,    # DataNode HTTP (mặc định Hadoop 3)
    9866,    # DataNode truyền dữ liệu block (mặc định Hadoop 3)
    9867,    # DataNode IPC (mặc định Hadoop 3)
    9870,    # NameNode Web UI (mặc định Hadoop 3)
    8080,    # Spark Master UI
    8081,    # Spark Worker UI
    18080    # Spark History Server
)

[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)

$repo = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
if (-not $Out) { $Out = Join-Path $repo ("results/cluster/env/network_{0}.json" -f (Get-Date -Format 'yyyyMMdd')) }
$peerList = @($Peers | ForEach-Object { $_ -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })

function Get-PingMs([string]$target) {
    $ping = New-Object System.Net.NetworkInformation.Ping
    $times = @()
    for ($i = 0; $i -lt $PingCount; $i++) {
        try {
            $r = $ping.Send($target, $TimeoutMs)
            if ($r.Status -eq 'Success') { $times += $r.RoundtripTime }
        } catch { }
    }
    if ($times.Count -eq 0) { return $null }
    return [math]::Round(($times | Measure-Object -Average).Average, 2)
}

function Test-Port([string]$target, [int]$port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect($target, $port, $null, $null)
        if (-not $iar.AsyncWaitHandle.WaitOne($TimeoutMs, $false)) { return $false }
        $client.EndConnect($iar)
        return $client.Connected
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Get-IperfMbps([string]$target) {
    if (-not $Iperf) { return $null }
    if (-not (Get-Command iperf3 -ErrorAction SilentlyContinue)) {
        Write-Warning "Không thấy iperf3 trên PATH: iperf_mbps = null."
        return $null
    }
    try {
        $j = (& iperf3 -c $target -t 5 -J 2>$null) -join "`n" | ConvertFrom-Json
        if ($j.end.sum_received.bits_per_second) { return [math]::Round($j.end.sum_received.bits_per_second / 1e6, 1) }
    } catch { }
    Write-Warning "iperf3 tới $target thất bại (peer đã chạy 'iperf3 -s' chưa?): iperf_mbps = null."
    return $null
}

$result = [ordered]@{}
foreach ($peer in $peerList) {
    Write-Host "== $peer =="
    $pingMs = Get-PingMs $peer
    $open = [ordered]@{}
    foreach ($p in $Ports) { $open["$p"] = [bool](Test-Port $peer $p) }
    $mbps = Get-IperfMbps $peer
    $result[$peer] = [ordered]@{ ping_ms = $pingMs; ports_open = $open; iperf_mbps = $mbps }

    $pingTxt = if ($null -eq $pingMs) { "không thông (ICMP bị chặn hoặc node tắt)" } else { "$pingMs ms" }
    Write-Host "  ping: $pingTxt"
    $openList = @($Ports | Where-Object { $open["$_"] }) -join ' '
    $closedList = @($Ports | Where-Object { -not $open["$_"] }) -join ' '
    Write-Host "  cổng mở:  $openList"
    Write-Host "  cổng đóng: $closedList  (đóng là bình thường nếu dịch vụ đó không chạy ở node này)"
}

$outDir = Split-Path -Parent $Out
if ($outDir -and -not (Test-Path $outDir)) { New-Item -ItemType Directory -Force -Path $outDir | Out-Null }
$utf8 = New-Object System.Text.UTF8Encoding($false)
[System.IO.File]::WriteAllText($Out, (($result | ConvertTo-Json -Depth 5) + "`n"), $utf8)

# Metadata riêng để JSON chính đúng dạng {peer: {...}}.
$commit = (& git -C $repo rev-parse --short HEAD 2>$null)
$tsIp = $null
if (Get-Command tailscale -ErrorAction SilentlyContinue) { $tsIp = (& tailscale ip -4 2>$null | Select-Object -First 1) }
$meta = [ordered]@{
    timestamp_utc = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    local_computer = $env:COMPUTERNAME
    local_tailscale_ip = $tsIp
    git_commit = $commit
    peers = $peerList
    ping_count = $PingCount
    timeout_ms = $TimeoutMs
    iperf = [bool]$Iperf
}
$metaPath = [System.IO.Path]::ChangeExtension($Out, ".meta.json")
[System.IO.File]::WriteAllText($metaPath, (($meta | ConvertTo-Json -Depth 3) + "`n"), $utf8)
Write-Host "Đã ghi $Out và $metaPath"
