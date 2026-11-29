# Code nhóm viết (không thuộc thuml).
# save-image.ps1: `docker save` image bdwf-node:0.1 ra một file .tar để chuyển cho máy khác (khỏi build lại, ~6.5 GB;
# build lại tốn hàng giờ khi mạng chậm). In sẵn lệnh `docker load` cho máy nhận.
# Docker Engine chạy trong distro WSL2 (-Distro, mặc định Ubuntu), nên docker được gọi qua `wsl.exe -d <distro> --exec`
# và image phải đang có trong Docker Engine của distro đó (không phải của Docker Desktop).
# -Out là đường dẫn WINDOWS (mặc định nằm NGOÀI repo, không commit); script đổi sang đường dẫn /mnt/c/... bằng `wslpath`.
#
# Chạy từ gốc repo (PowerShell 5.1 hoặc 7):
#   powershell -File infra/scripts/save-image.ps1
#   powershell -File infra/scripts/save-image.ps1 -Out C:\bdwf-backup\bdwf-node_0.1.tar
# Máy nhận (trong Ubuntu):  docker load -i /mnt/c/<đường dẫn file .tar>
# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
param(
    [string]$Image = "bdwf-node:0.1",
    [string]$Out = (Join-Path $env:USERPROFILE "bdwf-node_0.1.tar"),
    [string]$Distro = "Ubuntu"
)

$ErrorActionPreference = "Stop"

function Invoke-WslDocker {
    param([string[]]$DockerArgs)
    & wsl.exe -d $Distro --exec docker @DockerArgs
    return $LASTEXITCODE
}

$ErrorActionPreference = "Continue"   # PowerShell 5.1 coi stderr đã chuyển hướng là lỗi dừng script; ta tự xét mã thoát
# Kiểm docker có trong distro trước (node-3 có cả Ubuntu và Ubuntu-22.04; Docker nằm ở Ubuntu-22.04, chạy nhầm distro
# chỉ thấy lỗi execvpe(docker) khó hiểu).
$null = & wsl.exe -d $Distro --exec sh -c 'command -v docker' 2>&1
if ($LASTEXITCODE -ne 0) {
    $ErrorActionPreference = "Stop"
    throw "Không thấy lệnh docker trong distro '$Distro'. Xem danh sách distro bằng 'wsl -l -v' rồi chạy lại với -Distro <tên distro có Docker> (vd. node-3: -Distro Ubuntu-22.04)."
}
& wsl.exe -d $Distro --exec docker image inspect $Image *> $null
$inspectRc = $LASTEXITCODE
$ErrorActionPreference = "Stop"
if ($inspectRc -ne 0) {
    throw "Không thấy image $Image trong Docker Engine của distro $Distro. Nạp hoặc build trước (docker load -i ... / docker build -t $Image -f infra/docker/Dockerfile infra/docker, chạy trong $Distro)."
}

# Đổi đường dẫn Windows của -Out sang đường dẫn Linux trong distro.
$outFull = [System.IO.Path]::GetFullPath($Out)
$linuxOut = (& wsl.exe -d $Distro --exec wslpath -a $outFull | Select-Object -First 1)
if ($LASTEXITCODE -ne 0 -or -not $linuxOut) {
    throw "wslpath không đổi được '$outFull' sang đường dẫn Linux trong distro $Distro"
}
$linuxOut = $linuxOut.Trim()

Write-Host "wsl.exe -d $Distro --exec docker save -o $linuxOut $Image"
$rc = Invoke-WslDocker @("save", "-o", $linuxOut, $Image)
if ($rc -ne 0) {
    throw "docker save thất bại (mã $rc)"
}

$sizeGB = [math]::Round((Get-Item $outFull).Length / 1GB, 2)
Write-Host "Đã ghi $outFull ($sizeGB GB)."
Write-Host "Chép file sang máy nhận (USB, hoặc: tailscale file cp `"$outFull`" <tên-máy>:) rồi chạy TRONG Ubuntu trên máy đó:"
Write-Host "  docker load -i /mnt/c/<đường dẫn file .tar>"
Write-Host "Kiểm tra: docker image ls $Image"
