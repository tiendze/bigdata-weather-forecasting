"""Code nhóm viết (không thuộc thuml).

Test `e5_predict.prepare` (FR-SRV-2, G6, E5) trên tập đặc trưng toàn cầu NHỎ dựng tay (grid/, stats.json,
coverage.json): mức trạm lồng nhau theo xếp hạng độ phủ, số cửa sổ mỗi trạm = last_n (hoặc ít hơn nếu trạm ngắn),
số file Parquet = n_files, stats gửi cho make_windows chỉ gồm trạm của mức, bản ghi kết quả E5_prepare.

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_e5_prepare.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import json
from datetime import datetime, timedelta

import pandas as pd
import pytest

pytest.importorskip("pyspark")

from bdwf.experiments import e5_predict as E  # noqa: E402
from bdwf.spark import windows as W  # noqa: E402
from bdwf.spark.features import CHANNELS  # noqa: E402

L, H, LAST_N, N_FILES = 4, 2, 10, 3
T0 = datetime(2023, 1, 1)
# trạm -> (độ phủ, kept, số mốc). Xếp hạng: B, C (cùng 0.95, tên tăng dần), A, D; E bị loại.
STATIONS = {"A": (0.90, True, 30), "B": (0.95, True, 30), "C": (0.95, True, 30), "D": (0.50, True, 8),
            "E": (0.10, False, 30)}
RANKED = ["B", "C", "A", "D"]


def n_windows(n_steps):
    """Suy luận chỉ cần đủ lookback (target_range=None): n - L + 1 cửa sổ, không cần H mốc tương lai."""
    return max(0, n_steps - L + 1)


@pytest.fixture(scope="module")
def features(spark, tmp_path_factory):
    d = tmp_path_factory.mktemp("global_3h")
    rows = []
    for st, (_, kept, n) in STATIONS.items():
        if not kept:
            continue
        for i in range(n):
            rows.append({"station": st, "country": "VM", "ts": T0 + timedelta(hours=3 * i),
                         **{c: float(i + j) for j, c in enumerate(CHANNELS)}})
    pdf = pd.DataFrame(rows)
    spark.createDataFrame(pdf).write.partitionBy("country").parquet(str(d / "grid"))
    (d / "coverage.json").write_text(json.dumps({s: {"coverage": c, "kept": k} for s, (c, k, _) in STATIONS.items()}),
                                     encoding="utf-8")
    stats = {f"{s}__{c}": {"mean": 1.0, "std": 2.0, "n": 5} for s in STATIONS for c in CHANNELS}
    (d / "stats.json").write_text(json.dumps(stats), encoding="utf-8")
    return d


@pytest.fixture(scope="module")
def models(tmp_path_factory):
    d = tmp_path_factory.mktemp("models")
    out = []
    for name in ("A", "B"):
        (d / name).mkdir()
        (d / name / "config.json").write_text(json.dumps({"model": name, "lookback": L, "horizon": H}), encoding="utf-8")
        out.append(str(d / name))
    return out


@pytest.fixture(scope="module")
def prepared(spark, features, models, tmp_path_factory):
    root = tmp_path_factory.mktemp("e5")
    res_dir = tmp_path_factory.mktemp("results")
    metrics = E.prepare(spark, str(features), models, [1, 2, "all"], LAST_N, str(root / "windows"),
                        n_files=N_FILES, nodes_label="n1", results_dir=str(res_dir))
    return root, res_dir, metrics


def read(dir_):
    return pd.read_parquet(dir_)


def test_nested_station_sets_in_rank_order(prepared):
    root, _, metrics = prepared
    sets = [sorted(read(root / "windows" / "n1" / name)["station"].unique()) for name in
            ("n1_k10", "n2_k10", "nall_k10")]
    assert sets[0] == ["B"] and sets[1] == ["B", "C"] and sets[2] == sorted(RANKED)       # E (không kept) không có mặt
    assert [m["stations"] for m in metrics] == [RANKED[:1], RANKED[:2], RANKED]            # thứ tự xếp hạng, lồng nhau


def test_windows_per_station_is_last_n_or_fewer(prepared):
    root, _, _ = prepared
    counts = read(root / "windows" / "n1" / "nall_k10")["station"].value_counts().to_dict()
    assert counts == {"A": LAST_N, "B": LAST_N, "C": LAST_N, "D": n_windows(8)} and n_windows(8) < LAST_N


def test_number_of_parquet_files_equals_n_files(prepared):
    root, _, metrics = prepared
    for name, m in zip(("n1_k10", "n2_k10", "nall_k10"), metrics):
        files = list((root / "windows" / "n1" / name).glob("part-*.parquet"))
        n_rows = m["n_windows"]
        assert len(files) == min(N_FILES, n_rows), (name, n_rows)
    assert len(list((root / "windows" / "n1" / "nall_k10").glob("part-*.parquet"))) == N_FILES   # đủ dòng: đúng n_files


def test_result_files_written_per_level(prepared):
    _, res_dir, metrics = prepared
    files = sorted((res_dir / "benchmarks/E5/prepare").glob("*.json"))
    assert len(files) == 3
    recs = sorted((json.loads(f.read_text(encoding="utf-8")) for f in files), key=lambda r: r["metrics"]["n_windows"])
    assert all(r["experiment"] == "E5_prepare" for r in recs)
    r = next(r for r in recs if r["config"]["level"] == "all")
    c, m = r["config"], r["metrics"]
    assert c["lookback"] == L and c["horizon"] == H and c["last_n"] == LAST_N and c["n_files"] == N_FILES
    assert c["nodes_label"] == "n1" and c["out"].endswith("/n1/nall_k10") and c["spark_master"].startswith("local")
    assert c["n_stations"] == 4 and c["station_list"] == E.station_record(RANKED)
    assert c["features"] == r["config"]["features"] and c["model_dirs"] and c["nodes_label"] == "n1"
    assert "executor_hosts" in c and "cluster" in c
    assert m["n_windows"] == 3 * LAST_N + n_windows(8) and m["seconds"] > 0
    assert sorted(x["config"]["level"] for x in recs if isinstance(x["config"]["level"], int)) == [1, 2]


def test_make_windows_receives_only_level_stations_stats(spark, features, models, tmp_path, monkeypatch):
    seen = []
    real = W.make_windows

    def spy(df_grid, stats, lookback, horizon, target_range=None, last_n=None):
        seen.append((set(k.split("__")[0] for k in stats), lookback, horizon, target_range, last_n))
        return real(df_grid, stats, lookback, horizon, target_range, last_n)

    monkeypatch.setattr(W, "make_windows", spy)
    E.prepare(spark, str(features), models, [2], LAST_N, str(tmp_path / "w"), n_files=N_FILES, nodes_label="n1",
              results_dir=str(tmp_path / "r"))
    assert seen == [({"B", "C"}, L, H, None, LAST_N)]


def test_level_above_kept_stations_fails_before_writing(spark, features, models, tmp_path):
    with pytest.raises(ValueError, match="mức 5"):
        E.prepare(spark, str(features), models, [1, 5], LAST_N, str(tmp_path / "w"), n_files=N_FILES,
                  nodes_label="n1", results_dir=str(tmp_path / "r"))
    assert not (tmp_path / "w").exists() and not (tmp_path / "r").exists()                # mức 1 cũng chưa được ghi


def test_mismatching_model_configs_fail_before_writing(spark, features, models, tmp_path):
    bad = tmp_path / "bad"
    bad.mkdir()
    (bad / "config.json").write_text(json.dumps({"lookback": L, "horizon": H + 1}), encoding="utf-8")
    with pytest.raises(ValueError, match="horizon"):
        E.prepare(spark, str(features), [models[0], str(bad)], [1], LAST_N, str(tmp_path / "w"), n_files=N_FILES,
                  nodes_label="n1", results_dir=str(tmp_path / "r"))
    assert not (tmp_path / "w").exists()
