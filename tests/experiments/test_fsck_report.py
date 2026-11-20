"""Test parser fsck và script set-replication (Phase 5 Task 3; G2, FR-INF-3, NFR-4).

Fixture `tests/fixtures/hdfs/fsck_vn3h_r1.txt` là output fsck THẬT (replication 1, 1 DataNode).
Trường hợp 2 vị trí mỗi block chỉ có bản dựng tay (nêu rõ bên dưới); fixture thật sau `setrep 2` thêm sau.
"""
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from bdwf.experiments.fsck_report import main, parse_fsck

REPO = Path(__file__).resolve().parents[2]
FIXTURE = REPO / "tests" / "fixtures" / "hdfs" / "fsck_vn3h_r1.txt"
SCRIPT = REPO / "infra" / "scripts" / "set-replication.sh"


def test_parse_fixture_thật_replication_1():
    r = parse_fsck(FIXTURE.read_text(encoding="utf-8"))
    # 13 và 10 là số trong footer của chính fixture: "Total files: 13", "Total blocks (validated): 10".
    assert r["n_files"] == 13
    assert r["n_blocks"] == 10
    assert r["replication_hist"] == {1: 10}
    assert r["blocks_per_datanode"] == {"100.71.179.51": 10}


def test_parse_dựng_tay_hai_vị_trí_mỗi_block():
    # DỰNG TAY (không phải output thật): theo đúng định dạng dòng block thật của r=1, thêm vị trí thứ hai.
    text = (
        "/d <dir>\n"
        "/d/a 10 bytes, replicated: replication=2, 1 block(s):  OK\n"
        "0. BP-1-1.1.1.1-1:blk_1_1 len=10 Live_repl=2  "
        "[DatanodeInfoWithStorage[100.71.179.51:9866,DS-aaa,DISK], "
        "DatanodeInfoWithStorage[100.111.73.121:9866,DS-bbb,DISK]]\n"
        "\n"
        "/d/b 0 bytes, replicated: replication=2, 0 block(s):  OK\n"
        "\n"
        "/d/c 20 bytes, replicated: replication=2, 1 block(s):  OK\n"
        "0. BP-1-1.1.1.1-1:blk_2_2 len=20 Live_repl=2  "
        "[DatanodeInfoWithStorage[100.111.73.121:9866,DS-bbb,DISK], "
        "DatanodeInfoWithStorage[100.85.94.89:9866,DS-ccc,DISK]]\n"
    )
    r = parse_fsck(text)
    assert r["n_files"] == 3
    assert r["n_blocks"] == 2
    assert r["replication_hist"] == {2: 2}
    assert r["blocks_per_datanode"] == {"100.71.179.51": 1, "100.111.73.121": 2, "100.85.94.89": 1}


def test_parse_không_có_block_trả_về_rỗng():
    r = parse_fsck("/d <dir>\n")
    assert r == {"n_files": 0, "n_blocks": 0, "replication_hist": {}, "blocks_per_datanode": {}}


def test_main_ghi_file_kết_quả(tmp_path, capsys):
    out = tmp_path / "results"
    main(["--in", str(FIXTURE), "--path", "/features/vn_3h", "--out-dir", str(out)])
    files = list((out / "fsck").glob("*.json"))
    assert len(files) == 1
    rec = json.loads(files[0].read_text(encoding="utf-8"))
    assert rec["experiment"] == "fsck"
    assert rec["config"]["hdfs_path"] == "/features/vn_3h"
    assert rec["config"]["source_log"] == str(FIXTURE)
    assert rec["metrics"]["n_blocks"] == 10
    assert rec["metrics"]["replication_hist"] == {"1": 10}  # JSON ép khóa int thành chuỗi
    assert files[0].as_posix() in capsys.readouterr().out


@pytest.mark.skipif(shutil.which("bash") is None, reason="không có bash")
def test_set_replication_cú_pháp_bash():
    # Đưa nội dung qua stdin: bash trên Windows có thể là WSL, không thấy đường dẫn Windows.
    subprocess.run(["bash", "-n"], input=SCRIPT.read_bytes(), check=True)


def test_set_replication_nội_dung():
    text = SCRIPT.read_text(encoding="utf-8")
    assert "-setrep -w" in text
    assert "/curated /features /models" in text
    assert "REPLICATION:-2" in text
    for key in ("start_utc=", "end_utc="):
        assert key in text
