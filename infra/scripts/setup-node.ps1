# Code nhóm viết (không thuộc thuml).
# setup-node.ps1: KIỂM TRA (không sửa gì) máy đã sẵn sàng làm node của cụm chưa (FR-INF-1, FR-INF-5).
# In PASS / FAIL / WARN từng mục kèm hướng dẫn sửa; thoát mã 1 nếu có FAIL. WARN = không tự xác minh được, cần tự xem.
#   1. %UserProfile%\.wslconfig có networkingMode=mirrored và dòng memory= (mẫu: infra/wslconfig.example)
#   2. Tailscale: tailscale.exe chạy được, in hostname MagicDNS và IP 100.x
#   3. Docker Engine chạy NGAY TRONG distro WSL2 (không dùng Docker Desktop: "host" của nó là VM riêng, không thấy IP Tailscale):
#        a. distro (-Distro, mặc định Ubuntu) tồn tại và là WSL phiên bản 2
#        b. `ip -4 addr` trong distro có IP 100.x và bằng `tailscale ip -4` của Windows (mirrored networking hoạt động)
#        c. `docker info` chạy được trong distro
#        d. plugin `docker compose` chạy được trong distro
#        e. systemd là PID 1 trong distro (để dockerd tự chạy; không có thì WARN, xem infra/README.md)
#        f. Docker Desktop KHÔNG chạy (tranh cổng với Docker Engine trong WSL)
#   4. Ổ đĩa của repo còn đủ chỗ trống (-MinFreeGB)
# Lưu ý: các lệnh gọi vào distro (wsl.exe -d <distro> --exec ...) sẽ khởi động distro nếu nó đang dừng; không sửa gì bên trong.
#
# Chạy từ gốc repo (PowerShell 5.1 hoặc 7):
#   powershell -File infra/scripts/setup-node.ps1
#   powershell -File infra/scripts/setup-node.ps1 -Distro Ubuntu-22.04
# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
param(
    [int]$MinFreeGB = 50,
    [string]$Distro = "Ubuntu"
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

# --- 3. Docker Engine trong distro WSL2 (không dùng Docker Desktop) ---
# Chạy lệnh trong distro bằng `wsl.exe -d <distro> --exec` (không qua shell). Trả về các dòng output; mã thoát ở $LASTEXITCODE.
function Invoke-Wsl([string[]]$WslArgs) {
    $out = & wsl.exe -d $Distro --exec @WslArgs 2>&1
    return @($out | ForEach-Object { "$_" })
}

# a. Distro tồn tại và là WSL 2. `wsl.exe -l -v` in UTF-16: bỏ ký tự NUL trước khi đọc.
$distroOk = $false
$wslList = $null
if (Get-Command wsl.exe -ErrorAction SilentlyContinue) {
    $wslList = (& wsl.exe -l -v 2>&1 | Out-String) -replace "`0", ''
}
$row = $null
if ($wslList) {
    foreach ($ln in ($wslList -split "`r?`n")) {
        $t = @(($ln -replace '^\s*\*?\s*', '').Trim() -split '\s+')
        if ($t.Count -ge 3 -and $t[0] -eq $Distro) { $row = $t }
    }
}
if (-not $row) {
    Report 'FAIL' "WSL distro $Distro" "Không thấy distro '$Distro' trong 'wsl -l -v'.`nCài Ubuntu từ Microsoft Store (hoặc 'wsl --install -d Ubuntu'), hoặc truyền -Distro <tên distro>."
} elseif ($row[-1] -ne '2') {
    Report 'FAIL' "WSL distro $Distro" "Distro đang là WSL $($row[-1]), cần WSL 2. Chạy: wsl --set-version $Distro 2"
} else {
    Report 'PASS' "WSL distro $Distro" "WSL 2, trạng thái $($row[1])"
    $distroOk = $true
}

if (-not $distroOk) {
    Report 'FAIL' 'Docker Engine trong WSL' "Bỏ qua các kiểm tra b-e vì chưa có distro WSL 2 '$Distro'."
} else {
    # b. IP 100.x trong distro phải bằng IP Tailscale của Windows (mirrored networking).
    $tsIp = $null
    if ($ts) { $tsIp = (& tailscale ip -4 2>$null | Select-Object -First 1) }
    $addr = Invoke-Wsl @('ip', '-4', '-o', 'addr', 'show')
    if ($LASTEXITCODE -ne 0) {
        Report 'FAIL' "IP Tailscale trong $Distro" ("'ip -4 addr' lỗi trong distro:`n" + ($addr -join "`n"))
    } else {
        $wslTs = @($addr | ForEach-Object { if ($_ -match 'inet\s+(100\.\d+\.\d+\.\d+)/') { $Matches[1] } })
        if ($wslTs.Count -eq 0) {
            Report 'FAIL' "IP Tailscale trong $Distro" "Distro không có địa chỉ 100.x.`nKiểm tra .wslconfig có networkingMode=mirrored, chạy 'wsl --shutdown', mở lại distro, và Tailscale trên Windows đang chạy."
        } elseif ($tsIp -and ($wslTs -contains $tsIp)) {
            Report 'PASS' "IP Tailscale trong $Distro" "$tsIp (khớp 'tailscale ip -4' trên Windows)"
        } elseif ($tsIp) {
            Report 'FAIL' "IP Tailscale trong $Distro" "Distro thấy $($wslTs -join ', ') nhưng Windows là $tsIp. Chạy 'wsl --shutdown' rồi thử lại."
        } else {
            Report 'WARN' "IP Tailscale trong $Distro" "Distro thấy $($wslTs -join ', ') nhưng không đọc được IP Tailscale phía Windows để so sánh."
        }
    }

    # c0. Có lệnh docker trong distro không? (node-3 có cả Ubuntu và Ubuntu-22.04; Docker nằm ở Ubuntu-22.04, chạy nhầm
    # distro chỉ thấy lỗi execvpe(docker) khó hiểu.)
    $null = Invoke-Wsl @('sh', '-c', 'command -v docker')
    $hasDocker = ($LASTEXITCODE -eq 0)
    if (-not $hasDocker) {
        Report 'FAIL' "Docker Engine trong $Distro" "Không thấy lệnh docker trong distro '$Distro'.`nXem các distro bằng 'wsl -l -v', rồi chạy lại với -Distro <tên distro có Docker> (vd. node-3: -Distro Ubuntu-22.04)."
        Report 'FAIL' "docker compose trong $Distro" "Bỏ qua vì không có docker trong distro '$Distro'."
    } else {
        # c. docker daemon.
        $info = Invoke-Wsl @('docker', 'info', '--format', '{{.ServerVersion}}')
        if ($LASTEXITCODE -ne 0) {
            Report 'FAIL' "Docker Engine trong $Distro" ("'docker info' lỗi trong distro (chưa cài Docker Engine, hoặc dockerd chưa chạy, hoặc user chưa trong nhóm docker):`n" + (($info | Select-Object -First 3) -join "`n") + "`nXem infra/README.md, mục cài Docker Engine trong Ubuntu.")
        } else {
            Report 'PASS' "Docker Engine trong $Distro" ("server " + ($info | Select-Object -First 1))
        }

        # d. plugin compose.
        $comp = Invoke-Wsl @('docker', 'compose', 'version', '--short')
        if ($LASTEXITCODE -ne 0) {
            Report 'FAIL' "docker compose trong $Distro" "Plugin compose không chạy. Cài: sudo apt-get install -y docker-compose-v2 (gói của Ubuntu; xem infra/README.md)."
        } else {
            Report 'PASS' "docker compose trong $Distro" ("phiên bản " + ($comp | Select-Object -First 1))
        }
    }

    # e. systemd là PID 1.
    $pid1 = Invoke-Wsl @('ps', '-p', '1', '-o', 'comm=')
    $pid1Name = (($pid1 | Select-Object -First 1) -as [string]).Trim()
    if ($LASTEXITCODE -eq 0 -and $pid1Name -eq 'systemd') {
        Report 'PASS' "systemd trong $Distro" "systemd là PID 1 (dockerd tự chạy khi distro khởi động)"
    } else {
        Report 'WARN' "systemd trong $Distro" "PID 1 là '$pid1Name', không phải systemd.`nThêm vào /etc/wsl.conf trong distro: [boot] và dòng systemd=true, rồi 'wsl --shutdown'.`nPhương án khác: sau mỗi lần mở distro tự chạy 'sudo service docker start' trước khi dùng compose."
    }
}

# f. Docker Desktop không được chạy cùng lúc (tranh cổng; backend riêng không thấy IP Tailscale).
$dd = @(Get-Process -Name 'Docker Desktop', 'com.docker.backend' -ErrorAction SilentlyContinue)
if ($dd.Count -gt 0) {
    Report 'FAIL' 'Docker Desktop' "Docker Desktop đang chạy ($(($dd | ForEach-Object { $_.ProcessName } | Sort-Object -Unique) -join ', ')).`nThoát Docker Desktop (khay hệ thống > Quit Docker Desktop) và tắt 'Start Docker Desktop when you sign in to Windows' trong Settings > General."
} else {
    Report 'PASS' 'Docker Desktop' "không chạy (Docker Engine trong WSL dùng toàn bộ cổng của cụm)"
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
