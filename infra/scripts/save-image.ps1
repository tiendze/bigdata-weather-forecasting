# Code nhóm viết (không thuộc thuml).
# save-image.ps1: `docker save` image bdwf-node:0.1 ra một file .tar để chuyển cho teammate (khỏi build lại, ~6.5 GB;
# build lại tốn hàng giờ khi mạng chậm). Chạy trên node-1, sau khi image đã được build lại với entrypoint mới (role monitor).
# File mặc định nằm NGOÀI repo (không commit file này). In sẵn lệnh `docker load` cho máy nhận.
#
# Chạy từ gốc repo (PowerShell 5.1 hoặc 7):
#   powershell -File infra/scripts/save-image.ps1
#   powershell -File infra/scripts/save-image.ps1 -Out D:\bdwf-node_0.1.tar
# Máy nhận (node-2, node-3):  docker load -i <đường dẫn file .tar>
# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
param(
    [string]$Image = "bdwf-node:0.1",
    [string]$Out = (Join-Path $env:USERPROFILE "bdwf-node_0.1.tar")
)

$ErrorActionPreference = "Stop"

& docker image inspect $Image *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Không thấy image $Image. Build trước: docker build -t $Image -f infra/docker/Dockerfile infra/docker"
}

Write-Host "docker save -o $Out $Image"
& docker save -o $Out $Image
if ($LASTEXITCODE -ne 0) {
    throw "docker save thất bại (mã $LASTEXITCODE)"
}

$sizeGB = [math]::Round((Get-Item $Out).Length / 1GB, 2)
Write-Host "Đã ghi $Out ($sizeGB GB)."
Write-Host "Chép file sang máy nhận (USB, Tailscale file cp: tailscale file cp `"$Out`" <tên-máy>:) rồi chạy trên máy đó:"
Write-Host "  docker load -i `"<đường dẫn file>`""
Write-Host "Kiểm tra: docker image ls $Image"
