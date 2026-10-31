# Code nhóm viết (không thuộc thuml).
# export_vn.ps1: kéo /features/vn_3h từ HDFS về data/vn_3h/ để huấn luyện (FR-PRO-5).
#   1. Dọn data/vn_3h (đúng thư mục này) và thư mục tạm; `hdfs dfs -get` wide_values, wide_mask, 3 file JSON
#      vào thư mục tạm trong data/ (chạy trong container bdwf-tools, cwd /workspace = gốc repo).
#   2. python -m bdwf.spark.export: ghép các part thành wide_values.parquet / wide_mask.parquet, chép JSON,
#      chạy check_export và in kết quả (log có "ok": true); ghi dataset-metadata.json khi có -Slug.
# Không đẩy gì lên Kaggle: lệnh `kaggle datasets create -p data/vn_3h --dir-mode zip` là bước riêng của người dùng.
#
# Chạy từ gốc repo (container bdwf-tools phải đang chạy; PowerShell 5.1 hoặc 7):
#   powershell -File infra/scripts/export_vn.ps1 [-Slug owner/name] 2>&1 | Tee-Object logs/p3_export.log
param(
    [string]$Slug = "",                       # <owner>/<name> của Kaggle Dataset; bỏ trống thì không ghi dataset-metadata.json
    [string]$HdfsPath = "/features/vn_3h",
    [string]$Container = "bdwf-tools"
)

# (File lưu UTF-8 có BOM để PowerShell 5.1 đọc đúng tiếng Việt.)
# Không đặt ErrorActionPreference=Stop: PowerShell 5.1 biến stderr của lệnh native thành lỗi; ta tự kiểm $LASTEXITCODE.
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)   # log tiếng Việt từ Python

function Fail([string]$msg) {
    [Console]::Error.WriteLine("export_vn.ps1: LỖI: $msg")
    exit 1
}

$repo = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
$dataDir = Join-Path $repo "data"
$target = Join-Path $dataDir "vn_3h"                  # đường dẫn trên host
$tmp = Join-Path $dataDir "vn_3h_hdfs_tmp"
$cTarget = "data/vn_3h"                               # cùng thư mục, nhìn từ trong container (cwd /workspace)
$cTmp = "data/vn_3h_hdfs_tmp"

# Chỉ xóa đúng hai thư mục này (nằm ngay dưới <repo>/data), không bao giờ xóa đường dẫn khác.
foreach ($d in @($target, $tmp)) {
    if ((Split-Path $d -Parent) -ne $dataDir) { Fail "từ chối xóa $d (không nằm trực tiếp trong $dataDir)" }
    if (Test-Path $d) { Remove-Item -LiteralPath $d -Recurse -Force }
}
New-Item -ItemType Directory -Path $tmp -Force | Out-Null

try {
    Write-Host "[1/2] hdfs dfs -get $HdfsPath -> $cTmp (trong container $Container)"
    $get = "set -euo pipefail; for p in wide_values wide_mask stats.json meta.json coverage.json; do hdfs dfs -get $HdfsPath/`$p $cTmp/; done"
    docker exec -w /workspace $Container bash -c $get
    if ($LASTEXITCODE -ne 0) { Fail "docker exec/hdfs dfs -get thất bại (mã $LASTEXITCODE); kiểm tra container '$Container' đang chạy và $HdfsPath tồn tại trên HDFS" }

    Write-Host "[2/2] ghép part, kiểm tra toàn vẹn -> $cTarget"
    $py = @("-m", "bdwf.spark.export", "--local-dir", $cTarget, "--merge-from", $cTmp)
    if ($Slug) { $py += @("--slug", $Slug) }
    docker exec -e PYTHONIOENCODING=utf-8 -w /workspace $Container python @py
    if ($LASTEXITCODE -ne 0) { Fail "bdwf.spark.export thất bại (mã $LASTEXITCODE); xem thông báo check_export ở trên" }
}
finally {
    if (Test-Path -LiteralPath $tmp) { Remove-Item -LiteralPath $tmp -Recurse -Force }
}
Write-Host "xong: $target"
