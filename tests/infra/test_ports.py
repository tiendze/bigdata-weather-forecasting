"""Code nhóm viết (không thuộc thuml).

Khóa danh sách cổng mở trên giao diện Tailscale (FR-INF-1, FR-INF-5, NFR-3):
cổng trong `infra/scripts/open-firewall.ps1` phải đúng bảng ở docs/architecture.md §2.2
và khớp với cấu hình thật trong infra/ (entrypoint, .env.example, template Spark/Hadoop).
Ngoài ra kiểm cú pháp 4 script PowerShell bằng Parser của PowerShell (không chạy script).
"""
import os
import re
import shutil
import subprocess
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SCRIPTS = REPO / "infra" / "scripts"
FIREWALL = SCRIPTS / "open-firewall.ps1"
CHECK_NET = SCRIPTS / "check-network.ps1"
SETUP = SCRIPTS / "setup-node.ps1"
COLLECT = SCRIPTS / "collect-monitor.ps1"
SAVE_IMAGE = SCRIPTS / "save-image.ps1"

# Bảng cổng chuẩn: docs/architecture.md §2.2 và infra/README.md mục "Cổng".
CANONICAL = {7077, 7078, 7079, 8020, 9864, 9866, 9867, 9870, 8080, 8081, 18080}


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8-sig")


def _ps_array(text: str, var: str) -> list[str]:
    """Lấy các phần tử của `$var = @( ... )` (khối kết thúc bằng `)` ở đầu dòng), bỏ chú thích."""
    m = re.search(r"\$" + var + r"\s*=\s*@\((.*?)\n\)", text, re.S)
    assert m, f"không thấy khối ${var} = @( ... ) trong script"
    items = []
    for line in m.group(1).splitlines():
        line = line.split("#", 1)[0].strip().rstrip(",").strip().strip("'\"")
        if line:
            items.append(line)
    return items


def _ports(path: Path) -> list[int]:
    return [int(x) for x in _ps_array(_read(path), "Ports")]


def test_firewall_ports_equal_canonical_set():
    ports = _ports(FIREWALL)
    assert len(ports) == len(set(ports)), "cổng bị lặp"
    assert set(ports) == CANONICAL


def test_check_network_ports_equal_firewall_ports():
    assert _ports(CHECK_NET) == _ports(FIREWALL)


def test_yarn_ports_are_opt_in_and_match_hadoop_templates():
    firewall = _read(FIREWALL)
    yarn_ports = set(map(int, _ps_array(firewall, "YarnPorts")))
    assert yarn_ports == {8030, 8031, 8032, 8033, 8040, 8041, 8042, 8088, 13562}
    assert re.search(r"if \(\$Yarn\)\s*\{\s*\$Ports \+= \$YarnPorts\s*\$PortRanges \+= \$YarnPortRanges\s*\}", firewall)
    conf = REPO / "infra" / "conf"
    yarn = {p.findtext("name"): p.findtext("value")
            for p in ET.parse(conf / "yarn-site.xml.tmpl").getroot().iter("property")}
    mapred = {p.findtext("name"): p.findtext("value")
              for p in ET.parse(conf / "mapred-site.xml.tmpl").getroot().iter("property")}
    assert int(yarn["yarn.nodemanager.address"].rsplit(":", 1)[1]) in yarn_ports
    assert int(yarn["mapreduce.shuffle.port"]) in yarn_ports
    assert _ps_array(firewall, "YarnPortRanges") == [mapred["yarn.app.mapreduce.am.job.client.port-range"]]


def test_ports_match_entrypoint_spark_literals():
    # Master 7077, Master UI 8080, Worker UI 8081 viết cứng trong entrypoint.
    ep = _read(REPO / "infra" / "docker" / "entrypoint.sh")
    assert "--port 7077" in ep
    assert "--webui-port 8080" in ep
    assert "--webui-port 8081" in ep


def test_ports_match_env_example_and_spark_template():
    env = {}
    for line in _read(REPO / "infra" / "compose" / ".env.example").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    assert int(env["SPARK_DRIVER_PORT"]) == 7078
    assert int(env["SPARK_BLOCKMANAGER_PORT"]) == 7079
    assert int(env["NAMENODE_PORT"]) == 8020
    tmpl = _read(REPO / "infra" / "conf" / "spark-defaults.conf.tmpl")
    assert "spark://${SPARK_MASTER_HOST}:7077" in tmpl
    assert "spark.driver.port                ${SPARK_DRIVER_PORT}" in tmpl
    assert "spark.blockManager.port          ${SPARK_BLOCKMANAGER_PORT}" in tmpl
    assert "${NAMENODE_PORT}" in tmpl


def test_hadoop_and_history_ports_are_documented_defaults():
    # 9864/9866/9867/9870 là cổng mặc định của Hadoop 3 (DataNode HTTP/data/IPC, NameNode UI) và
    # 18080 là mặc định của Spark History Server. Template không được đổi chúng, nếu đổi thì
    # danh sách firewall phải đổi theo.
    hdfs = _read(REPO / "infra" / "conf" / "hdfs-site.xml.tmpl")
    for key in ("dfs.datanode.address", "dfs.datanode.http.address", "dfs.datanode.ipc.address",
                "dfs.namenode.http-address"):
        assert key not in hdfs, f"{key} bị đổi so với mặc định Hadoop 3, cập nhật danh sách cổng"
    assert "spark.history.ui.port" not in _read(REPO / "infra" / "conf" / "spark-defaults.conf.tmpl")
    readme = _read(REPO / "infra" / "README.md")
    for p in (9864, 9866, 9867, 9870, 18080):
        assert str(p) in readme


def test_firewall_restricts_to_tailscale_range_and_covers_retry_ports():
    text = _read(FIREWALL)
    assert "100.64.0.0/10" in text
    assert "bdwf-" in text
    assert "40E0AC32-46A5-438A-A0B2-2B479E8F2E90" in text  # Hyper-V firewall của WSL
    # Block manager/driver thử lại port+1.. (spark.port.maxRetries=16): dải 7079-7094.
    assert _ps_array(text, "PortRanges") == ["7079-7094"]


def _shells():
    return [s for s in ("pwsh", "powershell") if shutil.which(s)]


@pytest.mark.parametrize("script", [FIREWALL, CHECK_NET, SETUP, COLLECT, SAVE_IMAGE], ids=lambda p: p.name)
def test_powershell_script_parses(script):
    shells = _shells()
    if not shells:
        pytest.skip("không có pwsh/powershell trên PATH")
    cmd = ("$t=$null;$e=$null;"
           "[void][System.Management.Automation.Language.Parser]::ParseFile($env:BDWF_PS1,[ref]$t,[ref]$e);"
           "$e | ForEach-Object { $_.Message + ' @' + $_.Extent.StartLineNumber };"
           "if ($e) { exit 1 } else { exit 0 }")
    for sh in shells:
        r = subprocess.run([sh, "-NoProfile", "-NonInteractive", "-Command", cmd],
                           capture_output=True, text=True, env={**os.environ, "BDWF_PS1": str(script)})
        assert r.returncode == 0, f"{sh} báo lỗi cú pháp {script.name}:\n{r.stdout}{r.stderr}"
