# Code nhóm viết (không thuộc thuml).
# open-firewall.ps1: mở các cổng của cụm (docs/architecture.md §2.2) cho kết nối vào, CHỈ từ dải Tailscale
# 100.64.0.0/10 (FR-INF-1, FR-INF-5, NFR-3). Không mở cho wifi/LAN/Internet.
#   1. Windows Defender Firewall: 1 rule TCP (danh sách $Ports) + 1 rule TCP (dải $PortRanges) + 1 rule ICMPv4 echo
#      (để check-network.ps1 ping được).
#   2. Firewall của Hyper-V (WSL2 mirrored mode): lưu lượng vào WSL còn bị lọc thêm ở đây nên tạo rule tương đương
#      (New-NetFirewallHyperVRule). Máy không có cmdlet này (Windows cũ) thì chỉ cảnh báo, không lỗi.
# Chạy lại được nhiều lần: xóa mọi rule có tên bắt đầu bằng "bdwf-" rồi tạo lại.
#
# Chạy bằng PowerShell quyền Administrator (PowerShell 5.1 hoặc 7), từ gốc repo:
#   powershell -File infra/scripts/open-firewall.ps1            # tạo/thay rule
#   powershell -File infra/scripts/open-firewall.ps1 -Yarn      # thêm cổng YARN cho Phase 8
#   powershell -File infra/scripts/open-firewall.ps1 -WhatIf    # chỉ in việc sẽ làm
#   powershell -File infra/scripts/open-firewall.ps1 -Remove    # gỡ mọi rule bdwf-
# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [switch]$Yarn,      # thêm cổng quản lý YARN và shuffle MapReduce (X2, E8)
    [switch]$Remove     # chỉ gỡ rule bdwf-, không tạo lại
)

# Cổng chuẩn, một cổng một dòng + chú thích. tests/infra/test_ports.py đọc khối này; khớp bảng ở architecture §2.2.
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

# Dải phụ. Khi driver và nhiều executor dùng chung một máy, cổng cố định 7078/7079 bị chiếm nên Spark thử
# port+1, port+2... (spark.port.maxRetries mặc định 16), tức tới 7079+15 = 7094. Không có dải này thì
# cổng nhảy bị firewall chặn. Tách khỏi $Ports để danh sách cổng chuẩn vẫn đúng bằng bảng kiến trúc.
$PortRanges = @(
    '7079-7094'
)

$YarnPorts = @(
    8030,    # ResourceManager Scheduler
    8031,    # ResourceManager ResourceTracker
    8032,    # ResourceManager Client
    8033,    # ResourceManager Admin
    8040,    # NodeManager Localizer
    8041,    # NodeManager RPC
    8042,    # NodeManager Web UI
    8088,    # ResourceManager Web UI
    13562    # MapReduce shuffle
)
$YarnPortRanges = @(
    '10040-10055' # MapReduce ApplicationMaster RPC
)
if ($Yarn) {
    $Ports += $YarnPorts
    $PortRanges += $YarnPortRanges
}

$TailscaleRange = '100.64.0.0/10'                       # dải CGNAT mà Tailscale cấp (100.x.y.z)
$Prefix = 'bdwf-'
$HyperVCreatorId = '{40E0AC32-46A5-438A-A0B2-2B479E8F2E90}'   # VMCreatorId của WSL

# Rule Hyper-V: Name (khóa) khác DisplayName.
$HyperVRuleNames = @('bdwf-hv-tcp-ports', 'bdwf-hv-tcp-retry')

function Fail([string]$msg) {
    [Console]::Error.WriteLine("open-firewall.ps1: LỖI: $msg")
    exit 1
}

# Cần quyền Administrator để sửa firewall. -WhatIf chỉ in nên không bắt buộc.
$principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
$isAdmin = $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin -and -not $WhatIfPreference) {
    Fail "cần chạy PowerShell với quyền Administrator (chuột phải > Run as administrator). Muốn chỉ xem việc sẽ làm thì thêm -WhatIf."
}

$hasHyperV = [bool](Get-Command New-NetFirewallHyperVRule -ErrorAction SilentlyContinue)

# --- 1. Gỡ rule cũ (idempotent) ---
if ($PSCmdlet.ShouldProcess("Windows Firewall", "gỡ rule '$Prefix*'")) {
    Get-NetFirewallRule -DisplayName "$Prefix*" -ErrorAction SilentlyContinue |
        Remove-NetFirewallRule -ErrorAction SilentlyContinue
}
if ($hasHyperV) {
    foreach ($n in $HyperVRuleNames) {
        if ($PSCmdlet.ShouldProcess("Hyper-V Firewall", "gỡ rule '$n'")) {
            Get-NetFirewallHyperVRule -Name $n -ErrorAction SilentlyContinue |
                Remove-NetFirewallHyperVRule -ErrorAction SilentlyContinue
        }
    }
}

if ($Remove) {
    Write-Host "Đã gỡ các rule '$Prefix*'."
    exit 0
}

# --- 2. Windows Defender Firewall ---
$tcpPorts = @($Ports | ForEach-Object { "$_" })
if ($PSCmdlet.ShouldProcess("Windows Firewall", "mở TCP $($tcpPorts -join ',') từ $TailscaleRange")) {
    New-NetFirewallRule -DisplayName "${Prefix}tailscale-tcp-ports" -Group 'bdwf' -Direction Inbound `
        -Action Allow -Protocol TCP -LocalPort $tcpPorts -RemoteAddress $TailscaleRange -Profile Any | Out-Null
}
if ($PSCmdlet.ShouldProcess("Windows Firewall", "mở TCP $($PortRanges -join ',') từ $TailscaleRange")) {
    New-NetFirewallRule -DisplayName "${Prefix}tailscale-tcp-retry" -Group 'bdwf' -Direction Inbound `
        -Action Allow -Protocol TCP -LocalPort $PortRanges -RemoteAddress $TailscaleRange -Profile Any | Out-Null
}
if ($PSCmdlet.ShouldProcess("Windows Firewall", "mở ICMPv4 echo từ $TailscaleRange")) {
    New-NetFirewallRule -DisplayName "${Prefix}tailscale-icmp" -Group 'bdwf' -Direction Inbound `
        -Action Allow -Protocol ICMPv4 -IcmpType 8 -RemoteAddress $TailscaleRange -Profile Any | Out-Null
}

# --- 3. Hyper-V Firewall (WSL mirrored) ---
if ($hasHyperV) {
    if ($PSCmdlet.ShouldProcess("Hyper-V Firewall", "mở TCP vào WSL từ $TailscaleRange")) {
        try {
            New-NetFirewallHyperVRule -Name $HyperVRuleNames[0] -DisplayName "${Prefix}hyperv-tcp-ports" `
                -Direction Inbound -VMCreatorId $HyperVCreatorId -Protocol TCP -LocalPorts $tcpPorts `
                -RemoteAddresses $TailscaleRange -Action Allow -ErrorAction Stop | Out-Null
            New-NetFirewallHyperVRule -Name $HyperVRuleNames[1] -DisplayName "${Prefix}hyperv-tcp-retry" `
                -Direction Inbound -VMCreatorId $HyperVCreatorId -Protocol TCP -LocalPorts $PortRanges `
                -RemoteAddresses $TailscaleRange -Action Allow -ErrorAction Stop | Out-Null
        } catch {
            Write-Warning "Không tạo được rule Hyper-V Firewall: $($_.Exception.Message). Nếu node khác vẫn không nối được cổng của container, chạy thêm: Set-NetFirewallHyperVVMSetting -Name '$HyperVCreatorId' -DefaultInboundAction Allow"
        }
    }
} else {
    Write-Warning "Máy không có New-NetFirewallHyperVRule (Windows cũ hơn Win11 22H2): bỏ qua rule Hyper-V Firewall."
}

Write-Host "Xong. Kiểm tra: Get-NetFirewallRule -DisplayName '$Prefix*' | Format-Table DisplayName, Enabled, Action"
