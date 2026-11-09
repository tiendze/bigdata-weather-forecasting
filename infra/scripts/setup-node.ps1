# Code nhóm viết (không thuộc thuml).
# setup-node.ps1: KIỂM TRA (không sửa gì) máy đã sẵn sàng làm node của cụm chưa (FR-INF-1, FR-INF-5).
# In PASS / FAIL / WARN từng mục kèm hướng dẫn sửa; thoát mã 1 nếu có FAIL. WARN = không tự xác minh được, cần tự xem.
#   1. %UserProfile%\.wslconfig có networkingMode=mirrored và dòng memory= (mẫu: infra/wslconfig.example)
#   2. Tailscale: tailscale.exe chạy được, in hostname MagicDNS và IP 100.x
#   3. Docker chạy được và bật host networking (network_mode: host trên Docker Desktop)
#   4. Ổ đĩa của repo còn đủ chỗ trống (-MinFreeGB)
#
# Chạy từ gốc repo (PowerShell 5.1 hoặc 7):
#   powershell -File infra/scripts/setup-node.ps1
# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
param(
    [int]$MinFreeGB = 50
)

[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)

$script:fails = 0
function Report([string]$status, [string]$name, [string]$detail) {
    if ($status -eq 'FAIL') { $script:fails++ }
    $color = @{ PASS = 'Green'; FAIL = 'Red'; WARN = 'Yellow' }[$status]
    Write-Host ("[{0}] {1}" -f $status, $name) -ForegroundColor $color
    if ($detail) { $detail -split "`n" | ForEach-Object { Write-Host "       $_" } }
}

$repo = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path

# --- 1. .wslconfig ---
$wslcfg = Join-Path $env:USERPROFILE ".wslconfig"
if (-not (Test-Path $wslcfg)) {
    Report 'FAIL' '.wslconfig' "Không thấy $wslcfg.`nSao chép infra\wslconfig.example thành file đó, chỉnh memory theo RAM máy, rồi chạy 'wsl --shutdown'."
} else {
    $lines = Get-Content $wslcfg
    $mirrored = @($lines | Where-Object { $_ -match '^\s*networkingMode\s*=\s*mirrored\s*(#.*)?$' }).Count -gt 0
    $mem = @($lines | Where-Object { $_ -match '^\s*memory\s*=\s*\S+' }) | Select-Object -First 1
    if ($mirrored -and $mem) {
        Report 'PASS' '.wslconfig' ("networkingMode=mirrored; " + $mem.Trim())
    } else {
        $missing = @()
        if (-not $mirrored) { $missing += "thiếu 'networkingMode=mirrored' (dưới [wsl2])" }
        if (-not $mem) { $missing += "thiếu dòng 'memory=' (dưới [wsl2])" }
        Report 'FAIL' '.wslconfig' (($missing -join "`n") + "`nXem infra\wslconfig.example; sau khi sửa chạy 'wsl --shutdown'.")
    }
}

# --- 2. Tailscale ---
$ts = Get-Command tailscale -ErrorAction SilentlyContinue
if (-not $ts) {
    Report 'FAIL' 'Tailscale' "Không thấy lệnh 'tailscale'. Cài Tailscale cho Windows và đăng nhập cùng tailnet với 2 node còn lại."
} else {
    $ip = (& tailscale ip -4 2>$null | Select-Object -First 1)
    $dns = $null
    try {
        $st = (& tailscale status --json 2>$null) -join "`n" | ConvertFrom-Json
        $dns = ([string]$st.Self.DNSName).TrimEnd('.')
    } catch { }
    if ($ip -and $ip -match '^100\.') {
        Report 'PASS' 'Tailscale' ("hostname (MagicDNS): {0}`nIP: {1}" -f $(if ($dns) { $dns } else { '(không đọc được)' }), $ip)
    } else {
        Report 'FAIL' 'Tailscale' "Không lấy được IP 100.x từ 'tailscale ip -4' (chưa đăng nhập hoặc tắt?). Chạy 'tailscale up' (bạn tự chạy)."
    }
}

# --- 3. Docker + host networking ---
$docker = Get-Command docker -ErrorAction SilentlyContinue
if (-not $docker) {
    Report 'FAIL' 'Docker' "Không thấy lệnh 'docker'. Cài Docker Desktop (backend WSL2)."
} else {
    $ver = (& docker info --format '{{.ServerVersion}}' 2>$null)
    if ($LASTEXITCODE -ne 0 -or -not $ver) {
        Report 'FAIL' 'Docker' "'docker info' lỗi: Docker Desktop chưa chạy?"
    } else {
        Report 'PASS' 'Docker' "daemon chạy, server $ver"
        # Docker Desktop lưu cài đặt ở %APPDATA%\Docker; khóa tên khác nhau giữa các bản nên tìm theo mẫu.
        $hostNet = $null
        foreach ($f in @("settings-store.json", "settings.json")) {
            $p = Join-Path $env:APPDATA "Docker\$f"
            if ($hostNet -eq $null -and (Test-Path $p)) {
                try {
                    $obj = Get-Content $p -Raw | ConvertFrom-Json
                    $prop = $obj.PSObject.Properties | Where-Object { $_.Name -match '(?i)host.?networking' } | Select-Object -First 1
                    if ($prop) { $hostNet = [bool]$prop.Value }
                } catch { }
            }
        }
        if ($hostNet -eq $true) {
            Report 'PASS' 'Docker host networking' "đã bật trong cài đặt Docker Desktop"
        } elseif ($hostNet -eq $false) {
            Report 'FAIL' 'Docker host networking' "Docker Desktop > Settings > Resources > Network > bật 'Enable host networking', rồi Apply & restart."
        } else {
            Report 'WARN' 'Docker host networking' "Không đọc được cài đặt. Tự kiểm: Docker Desktop > Settings > Resources > Network > 'Enable host networking' phải bật (compose dùng network_mode: host)."
        }
    }
}

# --- 4. Ổ đĩa ---
try {
    $drive = New-Object System.IO.DriveInfo ($repo.Substring(0, 1))
    $freeGB = [math]::Round($drive.AvailableFreeSpace / 1GB, 1)
    if ($freeGB -ge $MinFreeGB) {
        Report 'PASS' "Ổ đĩa $($drive.Name)" "$freeGB GB trống (cần >= $MinFreeGB GB)"
    } else {
        Report 'FAIL' "Ổ đĩa $($drive.Name)" "chỉ $freeGB GB trống, cần >= $MinFreeGB GB cho HDFS/Docker."
    }
} catch {
    Report 'WARN' 'Ổ đĩa' "Không đọc được dung lượng trống: $($_.Exception.Message)"
}

if ($script:fails -gt 0) {
    Write-Host "`n$($script:fails) mục FAIL." -ForegroundColor Red
    exit 1
}
Write-Host "`nTất cả mục bắt buộc đạt." -ForegroundColor Green
exit 0
