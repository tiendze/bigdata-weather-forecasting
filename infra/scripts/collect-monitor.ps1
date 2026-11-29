# Code nhóm viết (không thuộc thuml).
# collect-monitor.ps1: gom CSV đo CPU/RAM của 3 node về node-1 qua HDFS (FR-EXP-2).
# Service `monitor` (container bdwf-monitor) ghi /logs/monitor/<node>.csv trên mỗi node.
#   -Mode put : chạy trên TỪNG node, đẩy /logs/monitor/<node>.csv lên HDFS /monitor/<node>.csv.
#   -Mode get : chạy trên node-1 (sau khi cả 3 node đã put), kéo /monitor/*.csv về
#               /logs/monitor/collected/ (thư mục logs/monitor của host được mount vào bdwf-monitor).
#               Không ghi vào /logs/monitor/ để khỏi đè file node-1.csv mà monitor đang ghi.
# Docker Engine chạy trong distro WSL2 (-Distro, mặc định Ubuntu) nên mọi lệnh docker đi qua `wsl.exe -d <distro> --exec`.
# Lệnh sai (docker/hdfs trả mã khác 0) thì script dừng và báo lỗi, không im lặng.
#
# Chạy từ gốc repo (PowerShell 5.1 hoặc 7):
#   powershell -File infra/scripts/collect-monitor.ps1 -Node node-2 -Mode put
#   powershell -File infra/scripts/collect-monitor.ps1 -Node node-1 -Mode get
# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
param(
    [Parameter(Mandatory = $true)]
    [string]$Node,          # node-1 | node-2 | node-3 (tên dùng trong --node của monitor)
    [Parameter(Mandatory = $true)]
    [ValidateSet("put", "get")]
    [string]$Mode,
    [string]$Container = "bdwf-monitor",
    [string]$Distro = "Ubuntu"   # distro WSL2 đang chạy Docker Engine (Windows không có docker CLI khi bỏ Docker Desktop)
)

$ErrorActionPreference = "Stop"

# docker chạy trong distro WSL; --exec = không qua shell của distro nên glob "/monitor/*.csv" giữ nguyên cho hdfs.
function Invoke-Docker {
    param([string[]]$DockerArgs)
    Write-Host ("wsl.exe -d $Distro --exec docker " + ($DockerArgs -join " "))
    & wsl.exe -d $Distro --exec docker @DockerArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Lệnh docker thất bại (mã $LASTEXITCODE): wsl.exe -d $Distro --exec docker $($DockerArgs -join ' ')"
    }
}

# Kiểm docker có trong distro trước khi chạy (node-3 có cả Ubuntu và Ubuntu-22.04; Docker nằm ở Ubuntu-22.04,
# chạy nhầm distro sẽ chỉ thấy lỗi execvpe(docker) khó hiểu).
$ErrorActionPreference = "Continue"   # PowerShell 5.1 coi stderr đã chuyển hướng là lỗi dừng script; ta tự xét mã thoát
$null = & wsl.exe -d $Distro --exec sh -c 'command -v docker' 2>&1
$dockerRc = $LASTEXITCODE
$ErrorActionPreference = "Stop"
if ($dockerRc -ne 0) {
    throw "Không thấy lệnh docker trong distro '$Distro'. Xem danh sách distro bằng 'wsl -l -v' rồi chạy lại với -Distro <tên distro có Docker> (vd. node-3: -Distro Ubuntu-22.04)."
}

if ($Mode -eq "put") {
    Invoke-Docker @("exec", $Container, "hdfs", "dfs", "-mkdir", "-p", "/monitor")
    Invoke-Docker @("exec", $Container, "hdfs", "dfs", "-put", "-f", "/logs/monitor/$Node.csv", "/monitor/$Node.csv")
    Write-Host "Đã đẩy /logs/monitor/$Node.csv lên HDFS /monitor/$Node.csv"
}
else {
    # docker exec không qua shell nên "/monitor/*.csv" được giữ nguyên và hdfs tự mở rộng glob trên HDFS.
    Invoke-Docker @("exec", $Container, "mkdir", "-p", "/logs/monitor/collected")
    Invoke-Docker @("exec", $Container, "hdfs", "dfs", "-get", "-f", "/monitor/*.csv", "/logs/monitor/collected/")
    Write-Host "Đã kéo /monitor/*.csv về logs/monitor/collected/ (host)"
}
