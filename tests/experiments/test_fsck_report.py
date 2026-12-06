"""Test parser fsck và script set-replication (Phase 5 Task 3; G2, FR-INF-3, NFR-4).

Fixture `tests/fixtures/hdfs/fsck_vn3h_r1.txt` là output fsck THẬT (replication 1, 1 DataNode).
Fixture `tests/fixtures/hdfs/fsck_vn3h_r2.txt` cũng là output THẬT (sau `set-replication.sh`, replication 2, 3 DataNode,
mỗi block 2 vị trí). Các trường hợp còn lại (vd. `test_parse_dựng_tay_...`, block missing) là văn bản dựng tay, nêu rõ ở test tương ứng.
"""
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from bdwf.experiments.fsck_report import main, parse_fsck

REPO = Path(__file__).resolve().parents[2]
FIXTURE = REPO / "tests" / "fixtures" / "hdfs" / "fsck_vn3h_r1.txt"
FIXTURE_R2 = REPO / "tests" / "fixtures" / "hdfs" / "fsck_vn3h_r2.txt"
SCRIPT = REPO / "infra" / "scripts" / "set-replication.sh"


def test_parse_fixture_thật_replication_1():
    r = parse_fsck(FIXTURE.read_text(encoding="utf-8"))
    # 13 và 10 là số trong footer của chính fixture: "Total files: 13", "Total blocks (validated): 10".
    assert r["n_files"] == 13
    assert r["n_blocks"] == 10
    assert r["replication_hist"] == {1: 10}
    assert r["blocks_per_datanode"] == {"100.71.179.51": 10}


def test_parse_fixture_thật_replication_2():
    # Output THẬT sau set-replication.sh, 3 DataNode; footer: "Total files: 13", "Total blocks (validated): 10".
    text = FIXTURE_R2.read_text(encoding="utf-8")
    r = parse_fsck(text)
    assert r["n_files"] == 13
    assert r["n_blocks"] == 10
    assert r["replication_hist"] == {2: 10}
    assert r["blocks_per_datanode"] == {"100.71.179.51": 10, "100.85.94.89": 5, "100.111.73.121": 5}
    # Mỗi block có 2 bản sao trên 2 DataNode KHÁC NHAU (tiêu chí Task 3), quét thẳng các dòng block.
    block_lines = [ln for ln in text.splitlines() if re.match(r"^\d+\. BP-", ln)]
    assert len(block_lines) == 10
    for ln in block_lines:
        ips = re.findall(r"DatanodeInfoWithStorage\[([^:,\]]+):", ln)
        assert len(ips) == 2 and len(set(ips)) == 2, ln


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


def test_parse_block_missing_tính_là_nhân_bản_0():
    # DỰNG TAY (không phải output thật): block lỗi Hadoop 3 in "MISSING!" thay cho Live_repl và danh sách vị trí.
    text = (
        "/d/a 10 bytes, replicated: replication=2, 1 block(s):  MISSING 1 blocks of total size 10 B\n"
        "0. BP-1-1.1.1.1-1:blk_1_1 len=10 MISSING!\n"
        "\n"
        "/d/b 20 bytes, replicated: replication=2, 1 block(s):  OK\n"
        "0. BP-1-1.1.1.1-1:blk_2_2 len=20 Live_repl=1  [DatanodeInfoWithStorage[100.71.179.51:9866,DS-aaa,DISK]]\n"
    )
    r = parse_fsck(text)
    assert r["n_files"] == 2
    assert r["n_blocks"] == 2
    assert r["replication_hist"] == {0: 1, 1: 1}
    assert r["blocks_per_datanode"] == {"100.71.179.51": 1}


def test_parse_crlf_giống_lf():
    text = FIXTURE.read_text(encoding="utf-8")
    assert parse_fsck(text.replace("\n", "\r\n")) == parse_fsck(text)


def test_parse_đường_dẫn_file_có_dấu_cách():
    # DỰNG TAY: đường dẫn có dấu cách vẫn là một file.
    text = (
        "/d/my file.parquet 10 bytes, replicated: replication=1, 1 block(s):  OK\n"
        "0. BP-1-1.1.1.1-1:blk_1_1 len=10 Live_repl=1  [DatanodeInfoWithStorage[100.71.179.51:9866,DS-aaa,DISK]]\n"
    )
    r = parse_fsck(text)
    assert r["n_files"] == 1
    assert r["n_blocks"] == 1


def test_parse_không_có_block_trả_về_rỗng():
    r = parse_fsck("/d <dir>\n")
    assert r == {"n_files": 0, "n_blocks": 0, "replication_hist": {}, "blocks_per_datanode": {}}


def test_main_ghi_file_kết_quả(tmp_path, capsys):
    out = tmp_path / "results"
    main(["--in", str(FIXTURE), "--path", "/features/vn_3h", "--out-dir", str(out)])
    files = list((out / "cluster" / "fsck").glob("*.json"))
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


def test_set_replication_header_không_có_ví_dụ_nguy_hiểm_cho_raw():
    """/raw là dữ liệu thô nhân bản 1 (~80 GB): header không được gợi ý REPLICATION=3 ... /raw, và phải cảnh báo."""
    header = "\n".join(ln for ln in SCRIPT.read_text(encoding="utf-8").splitlines() if ln.startswith("#"))
    assert "REPLICATION=3" not in header and "set-replication.sh /raw" not in header
    assert "REPLICATION=2" in header and "/raw" in header and "KHÔNG" in header


def test_set_replication_nội_dung():
    text = SCRIPT.read_text(encoding="utf-8")
    assert "-setrep -w" in text
    assert "/curated /features /models" in text
    assert "REPLICATION:-2" in text
    for key in ("start_utc=", "end_utc="):
        assert key in text
    # du chạy trước start_utc để không tính vào thời gian sao chép; start_utc ngay trước setrep.
    code = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#"))
    assert code.index("hdfs dfs -du -s") < code.index("start_utc=") < code.index("-setrep -w") < code.index("end_utc=")
