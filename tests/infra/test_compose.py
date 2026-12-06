"""Code nhóm viết (không thuộc thuml).

Kiểm tra compose của cụm 3 máy (FR-INF-2, FR-INF-4, NFR-1, NFR-2, NFR-5): node1.yaml, worker.yaml
và ba file .env.node{1,2,3}.example. Chỉ đọc YAML/văn bản, không chạy docker.
"""
import re
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
COMPOSE = REPO / "infra" / "compose"
CONF = REPO / "infra" / "conf"
NODE1 = COMPOSE / "node1.yaml"
WORKER = COMPOSE / "worker.yaml"
SINGLE = COMPOSE / "single-node.yaml"
ENVS = {n: COMPOSE / f".env.node{n}.example" for n in (1, 2, 3)}

VAR = re.compile(r"\$\{(\w+)(?:[:?-][^}]*)?\}")


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _env(path: Path) -> dict:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.split("#", 1)[0].strip()
    return out


def _code_lines(path: Path) -> list[str]:
    """Các dòng của file, đã bỏ chú thích (phần sau `#`)."""
    return [ln.split("#", 1)[0] for ln in path.read_text(encoding="utf-8").splitlines()]


def _mem_gb(value: str) -> int:
    m = re.fullmatch(r"(\d+)g", value)
    assert m, f"SPARK_WORKER_MEMORY phải dạng '<số>g', gặp {value!r}"
    return int(m.group(1))


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_compose_is_valid_yaml_with_project_bdwf(path):
    doc = _load(path)
    assert doc["name"] == "bdwf"  # cùng project với single-node để dùng lại volume (Ruling 12)
    assert doc["services"]


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_every_service_uses_host_network_and_env_file(path):
    for name, svc in _load(path)["services"].items():
        assert svc["network_mode"] == "host", name
        assert svc["env_file"] == ".env", name
        # kafka (X1, Phase 7) dùng image chính thức của Apache, không phải image bdwf-node
        assert svc["image"] == ("apache/kafka:3.8.1" if name == "kafka" else "bdwf-node:0.1"), name


def test_kafka_is_streaming_profile_localhost_only_and_no_volume():
    svcs = _load(NODE1)["services"]
    kafka = svcs["kafka"]
    assert kafka["profiles"] == ["streaming"]
    assert "volumes" not in kafka
    assert kafka["environment"]["KAFKA_ADVERTISED_LISTENERS"] == "PLAINTEXT://localhost:9092"
    for name, svc in svcs.items():
        if name not in {"kafka", "resourcemanager", "nodemanager"}:
            assert "profiles" not in svc, name


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_datanode_and_worker_restart_unless_stopped(path):
    # Worker bỏ cuộc sau ~16 lần đăng ký master lỗi (Ruling 13): phải tự chạy lại.
    svcs = _load(path)["services"]
    for name in ("datanode", "spark-worker"):
        assert svcs[name]["restart"] == "unless-stopped", name


def test_node1_services():
    svcs = _load(NODE1)["services"]
    assert set(svcs) == {"namenode", "datanode", "spark-master", "spark-worker", "history", "tools", "monitor",
                         "kafka", "resourcemanager", "nodemanager"}
    # container_name và command khớp single-node.yaml để lệnh docker exec/script cũ vẫn chạy
    for name, svc in _load(SINGLE)["services"].items():
        assert svcs[name]["container_name"] == svc["container_name"]
        assert svcs[name]["command"] == svc["command"]
    assert svcs["monitor"]["container_name"] == "bdwf-monitor"


def test_worker_has_datanode_worker_monitor_and_optional_tools_and_yarn():
    svcs = _load(WORKER)["services"]
    assert set(svcs) == {"datanode", "spark-worker", "monitor", "tools", "nodemanager"}
    for banned in ("namenode", "spark-master", "history"):
        assert banned not in svcs
    # tools không lên khi `up -d` thường (Ruling 26): chỉ khi `--profile tools`; cùng cấu hình với tools của node1.yaml
    tools, node1_tools = svcs["tools"], _load(NODE1)["services"]["tools"]
    assert tools["profiles"] == ["tools"]
    for key in ("container_name", "command", "working_dir", "environment", "volumes"):
        assert tools[key] == node1_tools[key], key
    for name in ("datanode", "spark-worker", "monitor"):
        assert "profiles" not in svcs[name], name


def test_yarn_roles_are_opt_in_and_use_existing_image():
    ep = (REPO / "infra" / "docker" / "entrypoint.sh").read_text(encoding="utf-8")
    for path, roles in ((NODE1, {"resourcemanager", "nodemanager"}), (WORKER, {"nodemanager"})):
        svcs = _load(path)["services"]
        assert {name for name, svc in svcs.items() if svc.get("profiles") == ["yarn"]} == roles
        for role in roles:
            assert svcs[role]["container_name"] == f"bdwf-{role}"
            assert svcs[role]["command"] == [role]
            assert f"exec yarn {role}" in ep
    assert {"resourcemanager", "nodemanager"}.isdisjoint(_load(SINGLE)["services"])


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_monitor_restarts_unless_stopped(path):
    assert _load(path)["services"]["monitor"]["restart"] == "unless-stopped"


def test_volumes_match_single_node_so_hdfs_data_is_reused():
    single = _load(SINGLE)
    for path, expected in ((NODE1, {"hdfs-nn", "hdfs-dn"}), (WORKER, {"hdfs-dn"})):
        doc = _load(path)
        assert set(doc["volumes"]) == expected, path.name
        mounted = {v.split(":")[0]: v.split(":")[1]
                   for svc in doc["services"].values() for v in svc.get("volumes", [])
                   if not v.startswith(".")}
        assert mounted.get("hdfs-dn") == "/hdfs/dn"
        if path == NODE1:
            assert mounted.get("hdfs-nn") == "/hdfs/nn"
        assert expected <= set(single["volumes"])  # cùng tên volume với single-node.yaml


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_monitor_mounts_src_and_logs(path):
    mon = _load(path)["services"]["monitor"]
    assert mon["command"] == ["monitor"]
    assert "../../src:/opt/bdwf/src:ro" in mon["volumes"]
    assert "../../logs/monitor:/logs/monitor" in mon["volumes"]
    assert mon["environment"]["PYTHONPATH"] == "/opt/bdwf/src"


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_extra_hosts_for_all_three_nodes_from_variables(path):
    for name, svc in _load(path)["services"].items():
        if name == "kafka":  # chỉ nghe localhost, không cần biết các node khác
            continue
        assert sorted(svc["extra_hosts"]) == sorted(
            f"${{NODE{n}_FQDN}}:${{NODE{n}_IP}}" for n in (1, 2, 3)), name


def _service_block(path: Path, name: str) -> set[int]:
    """Chỉ số các dòng thuộc service `name` (từ dòng `  name:` tới dòng thụt lề <= 2 kế tiếp)."""
    lines = path.read_text(encoding="utf-8").splitlines()
    start = lines.index(f"  {name}:")
    end = next((i for i in range(start + 1, len(lines))
                if lines[i].strip() and not lines[i].lstrip().startswith("#") and len(lines[i]) - len(lines[i].lstrip()) <= 2),
               len(lines))
    return set(range(start, end))


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_no_literal_ip_or_hostname_in_compose(path):
    # Mọi giá trị host phải đến từ ${VAR} (NFR-5): không IP, không tên miền, không localhost.
    # Ngoại lệ duy nhất: service kafka của node1.yaml (X1) cố ý chỉ nghe localhost trên node-1.
    kafka = _service_block(NODE1, "kafka") if path == NODE1 else set()
    for i, line in enumerate(_code_lines(path)):
        assert not re.search(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b", line), line
        assert "ts.net" not in line and ("localhost" not in line or i in kafka), line


def test_localhost_exemption_covers_only_the_kafka_service():
    block = _service_block(NODE1, "kafka")
    lines = NODE1.read_text(encoding="utf-8").splitlines()
    assert any("localhost" in lines[i] for i in block)
    assert all(not lines[i].startswith("volumes:") for i in block)          # khối dừng trước khóa cấp cao kế tiếp


def test_dependencies_stay_inside_the_file():
    # depends_on chỉ trỏ tới service có trong cùng file (worker.yaml không có namenode).
    for path in (NODE1, WORKER):
        svcs = _load(path)["services"]
        for name, svc in svcs.items():
            for dep in svc.get("depends_on", []):
                assert dep in svcs, f"{path.name}: {name} phụ thuộc {dep} không có trong file"


def _used_vars() -> set[str]:
    used = set()
    for p in [NODE1, WORKER, *CONF.glob("*.tmpl")]:
        used |= set(VAR.findall(p.read_text(encoding="utf-8")))
    return used


@pytest.mark.parametrize("n", [1, 2, 3])
def test_env_example_defines_every_variable_used(n):
    env = _env(ENVS[n])
    missing = _used_vars() - set(env)
    assert not missing, f"{ENVS[n].name} thiếu biến: {sorted(missing)}"
    assert env["NODE_NAME"] == f"node-{n}"
    assert env["DFS_REPLICATION"] == "2"
    assert env["SPARK_MASTER_HOST"] == env["NAMENODE_HOST"] == env["NODE1_FQDN"]
    assert env["NODE_HOST"] == env[f"NODE{n}_FQDN"]
    assert env["NAMENODE_PORT"] == "8020"
    assert env["SPARK_DRIVER_PORT"] == "7078" and env["SPARK_BLOCKMANAGER_PORT"] == "7079"
    for k in (1, 2, 3):
        assert env[f"NODE{k}_FQDN"].endswith(".ts.net")
        assert env[f"NODE{k}_IP"].startswith("100.")


def test_three_env_files_agree_on_cluster_map():
    envs = {n: _env(p) for n, p in ENVS.items()}
    for k in (1, 2, 3):
        for key in (f"NODE{k}_FQDN", f"NODE{k}_IP"):
            assert len({e[key] for e in envs.values()}) == 1, key


def test_worker_sizing_node3_largest_and_cores_fit_wslconfig():
    envs = {n: _env(p) for n, p in ENVS.items()}
    mem = {n: _mem_gb(e["SPARK_WORKER_MEMORY"]) for n, e in envs.items()}
    assert mem[3] > mem[1] and mem[3] > mem[2]
    assert sum(int(e["SPARK_WORKER_CORES"]) for e in envs.values()) <= 30  # NFR-2
    for n, p in ENVS.items():
        text = p.read_text(encoding="utf-8")
        m = re.search(r"processors\s*=\s*(\d+)", text)
        assert m, f"{p.name} phải ghi giá trị .wslconfig processors="
        assert int(envs[n]["SPARK_WORKER_CORES"]) <= int(m.group(1))
        assert re.search(r"memory\s*=\s*\d+GB", text), f"{p.name} phải ghi .wslconfig memory="


def test_yarn_examples_set_memory_for_each_node():
    memory = [int(_env(ENVS[n])["YARN_NODEMANAGER_MEMORY_MB"]) for n in (1, 2, 3)]
    assert 2048 <= memory[0] < memory[1] < memory[2]


def test_single_node_env_example_unchanged_semantics():
    env = _env(COMPOSE / ".env.example")
    assert env["NODE_HOST"] == "localhost" and env["DFS_REPLICATION"] == "1"


def test_entrypoint_monitor_role_execs_monitor_module():
    ep = (REPO / "infra" / "docker" / "entrypoint.sh").read_text(encoding="utf-8")
    assert "exec python3 -m bdwf.common.monitor" in ep
    assert '--node "$NODE_NAME"' in ep
    assert "/logs/monitor/${NODE_NAME}.csv" in ep
    assert "mkdir -p /logs/monitor" in ep
    assert "để dành cho Phase 5" not in ep


def test_print_versions_has_network_label_argument():
    sh = (REPO / "infra" / "scripts" / "print_versions.sh").read_text(encoding="utf-8")
    assert 'network="${2:-single-node}"' in sh
    assert '"network": "single-node"' not in sh


def test_teammate_guide_and_save_image_exist():
    guide = (REPO / "infra" / "README-teammate.md").read_text(encoding="utf-8")
    for needle in ("hdfs-dn", "docker load", "worker.yaml", "setup-node.ps1", "open-firewall.ps1",
                   "print_versions.sh", "9870", "8080",
                   "--profile tools up -d tools", "bdwf.ingest.ghcnh_ingest", "--replication 1", "--workers 4",
                   "ladder_<mức>_node-N.csv", "ingested_<mức>_node-N.csv"):
        assert needle in guide, needle
    assert "docker exec -it -w /workspace bdwf-tools python -m bdwf.ingest" in guide  # -it: Ctrl+C tới được Python
    assert len(guide.splitlines()) <= 80  # <= 1 trang
    # GitHub là đường chính; bundle chỉ là dự phòng
    assert "github.com/tiendze/bigdata-weather-forecasting.git" in guide and "git clone -b phase-05-cluster-3-nodes" in guide
    assert "bdwf.bundle" in guide and "Dự phòng" in guide and "repo chưa push" not in guide.lower()
    assert "docker.io" in guide and "docker-compose-v2" in guide and "get.docker.com | sh" not in guide
    assert "-Distro Ubuntu-22.04" in guide
    assert "docker save" in (REPO / "infra" / "scripts" / "save-image.ps1").read_text(encoding="utf-8-sig")


@pytest.mark.parametrize(
    "path",
    [REPO / "infra" / "README.md", REPO / "infra" / "README-teammate.md", NODE1, WORKER, *ENVS.values()],
    ids=lambda p: p.name,
)
def test_no_ascii_control_characters(path):
    # Escape sai trong heredoc từng biến `\b` thành byte 0x08; chỉ cho phép tab, xuống dòng.
    bad = [(i, hex(ord(c))) for i, c in enumerate(path.read_text(encoding="utf-8")) if ord(c) < 32 and c not in "\t\n\r"]
    assert not bad, f"{path.name} có ký tự điều khiển: {bad[:5]}"


def test_readme_bind_check_captures_stderr():
    # Hadoop/Spark ghi log ra stderr: thiếu 2>&1 thì Select-String/grep im lặng cả khi bind lỗi.
    checked = 0
    for line in (REPO / "infra" / "README.md").read_text(encoding="utf-8").splitlines():
        if "docker logs" in line and ("Select-String" in line or "grep" in line):
            assert "2>&1 |" in line, line
            checked += 1
    assert checked >= 2  # namenode và spark-master


SCRIPTS = REPO / "infra" / "scripts"


def _ps(name: str) -> str:
    return (SCRIPTS / name).read_text(encoding="utf-8-sig")


@pytest.mark.parametrize("name", ["collect-monitor.ps1", "save-image.ps1"])
def test_docker_scripts_call_docker_through_wsl(name):
    # Windows không còn docker CLI khi bỏ Docker Desktop: docker phải đi qua `wsl.exe -d $Distro`.
    text = _ps(name)
    code = "\n".join(ln.split("#", 1)[0] for ln in text.splitlines())
    assert re.search(r'\$Distro\s*=\s*"Ubuntu"', text)
    assert re.search(r"wsl\.exe\s+-d\s+\$Distro\s+--exec\s+docker", code)
    assert not re.search(r"&\s+docker\b", code), "gọi docker trực tiếp trên Windows"


@pytest.mark.parametrize("name, first_docker_call", [("collect-monitor.ps1", 'Invoke-Docker @("exec"'),
                                                      ("save-image.ps1", "docker image inspect $Image"),
                                                      ("setup-node.ps1", "Invoke-Wsl @('docker', 'info'")])
def test_scripts_check_docker_in_distro_and_hint_distro_choice(name, first_docker_call):
    # node-3 có cả Ubuntu và Ubuntu-22.04 (Docker ở Ubuntu-22.04): chạy nhầm distro phải báo rõ, không để lỗi execvpe(docker).
    text = _ps(name)
    assert "wsl -l -v" in text and "-Distro Ubuntu-22.04" in text
    assert 0 <= text.index("command -v docker") < text.index(first_docker_call)


def test_setup_node_hints_ubuntu_compose_package_not_docker_ce_plugin():
    text = _ps("setup-node.ps1")
    assert "docker-compose-v2" in text and "docker-compose-plugin" not in text


def test_save_image_converts_windows_path_with_wslpath():
    assert "wslpath" in _ps("save-image.ps1")


def test_setup_node_checks_wsl_docker_engine_not_docker_desktop():
    text = _ps("setup-node.ps1")
    assert re.search(r'\$Distro\s*=\s*"Ubuntu"', text)
    for needle in ("wsl.exe", "ip', '-4'", "tailscale ip -4", "docker info", "compose", "systemd", "com.docker.backend"):
        assert needle in text, needle
    assert "host networking" not in text.replace("Docker Desktop", "")  # không còn kiểm 'Enable host networking'


def test_readme_documents_volume_migration_with_labels_and_version_check():
    readme = (REPO / "infra" / "README.md").read_text(encoding="utf-8")
    for needle in ("com.docker.compose.project=bdwf", "com.docker.compose.volume=hdfs-nn",
                   "com.docker.compose.volume=hdfs-dn", "/v/current/VERSION", "C:\\bdwf-backup", "tar czf", "tar xzf",
                   "processors=8", "wsl --shutdown", "systemd=true", "docker.io", "docker-compose-v2",
                   "MSYS_NO_PATHCONV=1", "OutputEncoding", "-Distro Ubuntu-22.04", "p5_build_patch.log"):
        assert needle in readme, needle
    assert "get.docker.com | sh" not in readme and "repo chưa push" not in readme
    # image phải build lại TRƯỚC khi sao lưu/up, và kiểm VERSION trước `up`
    readme = readme[readme.index("## Cụm 3 máy"):]
    assert readme.index("docker build") < readme.index("tar czf") < readme.index("tar xzf") < readme.index(
        "/v/current/VERSION") < readme.index("docker compose -f infra/compose/node1.yaml up -d")


def test_dockerfile_bakes_kafka_jars_and_requirements_have_kafka_python_streamlit():
    # X1 (Phase 7): spark-sql-kafka đóng sẵn vào image, kiểm SHA-1; kafka-python cho producer, streamlit cho dashboard
    docker = REPO / "infra" / "docker"
    df = (docker / "Dockerfile").read_text(encoding="utf-8")
    for needle in ("spark-sql-kafka-0-10_2.12/${KAFKA_CONNECTOR_VERSION}", "spark-token-provider-kafka-0-10_2.12/",
                   "kafka-clients/${KAFKA_CLIENTS_VERSION}", "commons-pool2/${COMMONS_POOL2_VERSION}",
                   "ARG KAFKA_CONNECTOR_VERSION=3.5.3", "ARG KAFKA_CLIENTS_VERSION=3.4.1",
                   "ARG COMMONS_POOL2_VERSION=2.11.1", "ARG MAVEN_MIRROR=https://repo1.maven.org/maven2", "sha1sum -c"):
        assert needle in df, needle
    assert re.search(r"ARG SPARK_VERSION=3\.5\.3", df)
    req = (docker / "requirements-node.txt").read_text(encoding="utf-8")
    assert "kafka-python==2.0.2" in req and "streamlit==1.39.0" in req


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_tools_mounts_e2_local_dir(path):
    # E2: Pandas đọc bản sao cục bộ ngoài repo (repo nằm trong OneDrive); thư mục host phải ở ext4 của WSL
    tools = _load(path)["services"]["tools"]
    assert "${BDWF_E2_DIR:-/var/tmp/bdwf-e2}:/e2" in tools["volumes"]
    assert tools["environment"]["BDWF_E2_DIR"] == "/e2"


@pytest.mark.parametrize("path", [NODE1, WORKER], ids=lambda p: p.name)
def test_tools_container_gets_node_name_from_env_file(path):
    # ghcnh_ingest so NODE_NAME với --node để không chạy nhầm máy: tools phải nhận .env và không ghi đè NODE_NAME
    tools = _load(path)["services"]["tools"]
    assert tools["env_file"] == ".env"
    assert "NODE_NAME" not in (tools.get("environment") or {})
