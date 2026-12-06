"""Code nhóm viết (không thuộc thuml).

Kiểm tra bộ render cấu hình Hadoop/Spark từ template + biến môi trường
(FR-INF-1, FR-INF-4, NFR-1).
"""
import importlib.util
import re
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
CONF_DIR = REPO / "infra" / "conf"
_SCRIPT = REPO / "infra" / "scripts" / "render_conf.py"

ENV = {
    "NODE_NAME": "node-test",
    "NODE_HOST": "n1.test",
    "NAMENODE_HOST": "nn.test",
    "NAMENODE_PORT": "8020",
    "DFS_REPLICATION": "2",
    "SPARK_MASTER_HOST": "sm.test",
    "SPARK_WORKER_CORES": "2",
    "SPARK_WORKER_MEMORY": "2g",
    "SPARK_DRIVER_PORT": "7078",
    "SPARK_BLOCKMANAGER_PORT": "7079",
}


def _load_render():
    spec = importlib.util.spec_from_file_location("render_conf", _SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.render


def render(*args, **kwargs):
    return _load_render()(*args, **kwargs)


def xml_prop(path, name):
    for prop in ET.parse(path).getroot().iter("property"):
        if prop.findtext("name") == name:
            return prop.findtext("value")
    raise KeyError(name)


def spark_conf(path):
    conf = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            key, _, value = line.partition(" ")
            conf[key] = value.strip()
    return conf


def test_core_site_default_fs(tmp_path):
    render(CONF_DIR, tmp_path, {**ENV, "NAMENODE_HOST": "nn.test"})
    assert xml_prop(tmp_path / "core-site.xml", "fs.defaultFS") == "hdfs://nn.test:8020"


def test_hdfs_site_replication_and_hostname(tmp_path):
    render(CONF_DIR, tmp_path, {**ENV, "DFS_REPLICATION": "1", "NODE_HOST": "n1.test"})
    assert xml_prop(tmp_path / "hdfs-site.xml", "dfs.replication") == "1"
    assert xml_prop(tmp_path / "hdfs-site.xml", "dfs.datanode.hostname") == "n1.test"


def test_hdfs_site_skips_registration_hostname_check(tmp_path):
    render(CONF_DIR, tmp_path, ENV)
    assert xml_prop(tmp_path / "hdfs-site.xml",
                    "dfs.namenode.datanode.registration.ip-hostname-check") == "false"


def test_spark_defaults_fixed_ports_and_driver_host(tmp_path):
    render(CONF_DIR, tmp_path, ENV)
    conf = spark_conf(tmp_path / "spark-defaults.conf")
    assert conf["spark.driver.port"] == "7078" and conf["spark.blockManager.port"] == "7079"
    assert conf["spark.driver.host"] == ENV["NODE_HOST"]
    assert conf["spark.eventLog.enabled"] == "true"


def test_spark_env_uses_master_host_and_worker_resources(tmp_path):
    render(CONF_DIR, tmp_path, ENV)
    text = (tmp_path / "spark-env.sh").read_text(encoding="utf-8")
    assert "SPARK_MASTER_HOST=sm.test" in text
    assert "SPARK_WORKER_CORES=2" in text and "SPARK_WORKER_MEMORY=2g" in text


def test_render_returns_one_path_per_template(tmp_path):
    out = render(CONF_DIR, tmp_path, ENV)
    assert sorted(p.name for p in out) == [
        "core-site.xml", "hdfs-site.xml", "mapred-site.xml",
        "spark-defaults.conf", "spark-env.sh", "yarn-site.xml"]
    assert all(p.exists() for p in out)


@pytest.mark.parametrize(("setting", "memory"), [({}, "2048"), ({"YARN_NODEMANAGER_MEMORY_MB": "3072"}, "3072")])
def test_yarn_site_routable_hosts_and_node_sizing(tmp_path, setting, memory):
    render(CONF_DIR, tmp_path, {**ENV, **setting})
    yarn = tmp_path / "yarn-site.xml"
    assert xml_prop(yarn, "yarn.resourcemanager.hostname") == ENV["NAMENODE_HOST"]
    assert xml_prop(yarn, "yarn.nodemanager.hostname") == ENV["NODE_HOST"]
    assert xml_prop(yarn, "yarn.nodemanager.address") == f'{ENV["NODE_HOST"]}:8041'
    assert xml_prop(yarn, "yarn.nodemanager.resource.memory-mb") == memory
    assert xml_prop(yarn, "yarn.nodemanager.resource.cpu-vcores") == ENV["SPARK_WORKER_CORES"]
    assert xml_prop(yarn, "yarn.nodemanager.vmem-check-enabled") == "false"
    assert xml_prop(yarn, "yarn.nodemanager.aux-services") == "mapreduce_shuffle"


def test_mapreduce_framework_remains_local_without_job_override(tmp_path):
    render(CONF_DIR, tmp_path, ENV)
    mapred = tmp_path / "mapred-site.xml"
    assert xml_prop(mapred, "mapreduce.framework.name") == "local"
    assert "/opt/hadoop/share/hadoop/mapreduce/*" in xml_prop(mapred, "mapreduce.application.classpath")
    assert xml_prop(mapred, "yarn.app.mapreduce.am.resource.mb") == "1024"
    assert xml_prop(mapred, "yarn.app.mapreduce.am.command-opts") == "-Xmx768m"


def test_missing_variable_raises(tmp_path):
    with pytest.raises(KeyError):
        render(CONF_DIR, tmp_path, {k: v for k, v in ENV.items() if k != "NAMENODE_HOST"})


def test_no_hardcoded_ip_in_templates():
    templates = list(CONF_DIR.glob("*.tmpl"))
    assert templates, "chưa có template nào"
    for f in templates:
        assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", f.read_text(encoding="utf-8")), f.name
