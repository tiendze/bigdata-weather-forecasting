"""Code nhóm viết (không thuộc thuml).

Test job E7b với Spark thật (local[2], file:///), mô hình nhỏ 2 trạm x 8 kênh, nguồn file JSON thay cho Kafka: kết quả khớp
batch khi bản tin trùng / sai thứ tự, khôi phục sau sự cố không trùng không thiếu, timeout tự chốt mốc thiếu trạm.

Chạy: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_network_stream_job.py -q
"""
import json
import os
import time

import numpy as np
import pandas as pd
import pytest
import torch

pytest.importorskip("pyspark")

from bdwf.common.channels import CHANNELS  # noqa: E402
from bdwf.experiments.e7b_stream import compare, read_station_files  # noqa: E402
from bdwf.ml.export import export_checkpoint  # noqa: E402
from bdwf.ml.models import build_model, load_config  # noqa: E402
from bdwf.spark.predict import forward_array, load_model  # noqa: E402
from bdwf.streaming import network_stream_job as J  # noqa: E402
from bdwf.streaming.dashboard import PRED_COLUMNS, latest_predictions  # noqa: E402
from bdwf.streaming.faults import apply_scenario  # noqa: E402
from bdwf.streaming.producer import iter_messages, warmup_messages  # noqa: E402

L, H, N, K = 96, 8, 125, len(CHANNELS)
STATIONS = ["VMS2", "VMS1"]
S = len(STATIONS)
STATS = {f"{s}__{c}": {"mean": 10.0 + i, "std": 2.0 + i * 0.1}
         for i, (s, c) in enumerate((s, c) for s in STATIONS for c in CHANNELS)}


@pytest.fixture(scope="module")
def grid():
    rng = np.random.default_rng(2)
    ts = pd.date_range("2024-01-01", periods=N, freq="3h")
    return pd.concat([pd.DataFrame({"station": s, "ts": ts, **{c: rng.normal(size=N) * 3 + 12 for c in CHANNELS},
                                    **{f"mask_{c}": 1 for c in CHANNELS}}) for s in STATIONS], ignore_index=True)


@pytest.fixture(scope="module")
def model_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("models") / "tiny_network"
    torch.manual_seed(0)
    hp = load_config()["dlinear"]["params"]
    columns = list(STATS)
    meta = {"model": "dlinear", "role": "P", "n_channels": S * K, "lookback": L, "horizon": H, "hparams": hp,
            "channels": list(CHANNELS), "stations": STATIONS, "columns": columns, "data_meta_commit": "tiny",
            "mean": [STATS[c]["mean"] for c in columns], "std": [STATS[c]["std"] for c in columns]}
    export_checkpoint(build_model("dlinear", S * K, L, H, hp).eval(), meta, d, torch.randn(2, L, S * K))
    return str(d)


def stream_messages(grid, scenario="clean"):
    start, end = str(grid["ts"].iloc[L]), str(grid["ts"].iloc[N - 1])
    live, _ = apply_scenario(list(iter_messages(grid, start, end)), scenario)
    out = [dict(m) for m in [*warmup_messages(grid, start, L), *live]]
    for m in out:
        m["sent_at"] = time.time()
    return out


def write_batches(src, batches, first=0):
    src.mkdir(exist_ok=True)
    for i, batch in enumerate(batches, start=first):
        tmp = src / f".b{i}"
        tmp.write_text("".join(json.dumps(m) + "\n" for m in batch), encoding="utf-8")
        os.utime(tmp, (time.time() - 1000 + i,) * 2)
        tmp.rename(src / f"b{i:03d}.jsonl")


def start(spark, tmp_path, model_dir, timeout_s=600.0):
    raw = spark.readStream.option("maxFilesPerTrigger", 1).text(str(tmp_path / "src"))
    preds = J.build_network_predictions(J.parse_network_messages(raw), STATIONS, STATS, model_dir, "tiny", lookback=L,
                                        timeout_s=timeout_s)
    return J.start_network_stream(preds, str(tmp_path / "out"), str(tmp_path / "run" / "predictions"),
                                  str(tmp_path / "ckpt"), {"processingTime": "1 second"}, STATIONS)


def drain(query, root, last_ts):
    """Chờ sink có mốc cuối rồi dừng. Không dùng availableNow/processAllAvailable: state có ProcessingTimeTimeout luôn xin
    thêm batch nên hai cách đó không tự kết thúc."""
    folder = root / "run" / "predictions"
    deadline = time.time() + 45
    try:
        while time.time() < deadline:
            if query.awaitTermination(0.3):                                              # query lỗi: ném lỗi ra test
                break
            files = list(folder.glob("part-*.parquet"))
            if files and max(pd.read_parquet(f, columns=["ts_last"])["ts_last"].max() for f in files) >= last_ts:
                return
        raise AssertionError(f"quá hạn: sink chưa có mốc {last_ts}")
    finally:
        query.stop()


def expected_forecasts(grid, model_dir):
    wide = np.concatenate([(grid[grid["station"] == s][CHANNELS].to_numpy()
                            - [STATS[f"{s}__{c}"]["mean"] for c in CHANNELS])
                           / [STATS[f"{s}__{c}"]["std"] for c in CHANNELS] for s in STATIONS], axis=1)
    x = np.stack([wide[i:i + L].reshape(-1) for i in range(N - L + 1)]).astype(np.float32)
    return forward_array(load_model(model_dir)[0], x, L, S * K, 16).reshape(len(x), H, S * K)


def check_sinks(spark, tmp_path, grid, model_dir):
    pred, y = read_station_files(str(tmp_path / "run" / "predictions"), STATIONS)
    assert pred["ts_last"].tolist() == grid["ts"].iloc[L - 1:N].tolist()                 # đủ mốc, không trùng
    parity = compare(y, expected_forecasts(grid, model_dir))
    assert parity["passed"] and parity["max_abs_diff"] < 1e-5 and parity["n_values"] == len(pred) * H * S * K
    main = spark.read.parquet(str(tmp_path / "out")).toPandas().sort_values("ts_last")
    assert main["ts_last"].tolist() == pred["ts_last"].tolist()
    got = np.stack([np.array(v, dtype=np.float32) for v in main["y"]]).reshape(len(main), H, S * K)
    np.testing.assert_allclose(got, expected_forecasts(grid, model_dir), atol=1e-5)
    return pred


def test_duplicates_and_disorder_match_batch(spark, tmp_path, grid, model_dir):
    for scenario in ("duplicate", "out_of_order"):
        root = tmp_path / scenario
        root.mkdir()
        msgs = stream_messages(grid, scenario)
        cut = L * S
        write_batches(root / "src", [msgs[:50], msgs[50:cut], msgs[cut:cut + 15], msgs[cut + 15:]])
        drain(start(spark, root, model_dir), root, grid["ts"].iloc[-1])
        pred = check_sinks(spark, root, grid, model_dir)
        assert pred["n_dup"].iloc[-1] == (6 if scenario == "duplicate" else 0)
        assert pred["n_late"].iloc[-1] == pred["n_incomplete"].iloc[-1] == 0


def test_crash_after_write_then_restart_has_no_duplicate_or_gap(spark, tmp_path, grid, model_dir, monkeypatch):
    """Sự cố xấu nhất: đã ghi xong sink nhưng batch chưa được commit. Chạy lại cùng checkpoint phải ghi đè đúng batch đó."""
    msgs = stream_messages(grid)
    cut = L * S
    write_batches(tmp_path / "src", [msgs[:cut], msgs[cut:cut + 9], msgs[cut + 9:cut + 20], msgs[cut + 20:]])
    write = J.write_station_file

    def crash(rows, folder, batch_id):
        write(rows, folder, batch_id)
        if batch_id == 2:
            raise RuntimeError("sự cố giả")

    monkeypatch.setattr(J, "write_station_file", crash)
    with pytest.raises(Exception, match="sự cố giả"):
        drain(start(spark, tmp_path, model_dir), tmp_path, grid["ts"].iloc[-1])
    monkeypatch.setattr(J, "write_station_file", write)
    before, _ = read_station_files(str(tmp_path / "run" / "predictions"), STATIONS)
    assert before["batch_id"].max() == 2
    drain(start(spark, tmp_path, model_dir), tmp_path, grid["ts"].iloc[-1])
    pred = check_sinks(spark, tmp_path, grid, model_dir)
    assert set(before["ts_last"]) < set(pred["ts_last"]) and pred["batch_id"].max() == 3


def test_timeout_closes_last_step_without_new_data_and_dashboards_read_the_sink(spark, tmp_path, grid, model_dir):
    msgs = stream_messages(grid)
    write_batches(tmp_path / "src", [msgs[:-1]])                                          # mốc cuối thiếu một trạm
    query = start(spark, tmp_path, model_dir, timeout_s=3.0)
    folder = tmp_path / "run" / "predictions"
    drain(query, tmp_path, grid["ts"].iloc[-1])
    pred, _ = read_station_files(str(folder), STATIONS)
    assert pred["ts_last"].tolist() == grid["ts"].iloc[L - 1:N].tolist()
    assert pred["n_missing_stations"].tolist() == [0] * (N - L) + [1] and pred["n_incomplete"].iloc[-1] == 1

    # Streamlit (E7a) và bộ đọc của dashboard React đọc thẳng bản sao cục bộ
    latest = latest_predictions(str(folder), 10)
    assert list(latest.columns) == PRED_COLUMNS and set(latest["station"]) == set(STATIONS)
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "demo"))
    from forecast_data import stream_replay
    grid.to_parquet(tmp_path / "grid.parquet", index=False)
    (tmp_path / "stats.json").write_text(json.dumps(STATS), encoding="utf-8")
    series = stream_replay(tmp_path / "run", tmp_path / "stats.json", tmp_path / "grid.parquet", limit=500)["series"]
    assert {s: len(v) for s, v in series.items()} == dict.fromkeys(STATIONS, N - L)
    row = series["VMS1"][0]
    assert row["values"]["temperature"][0] is not None and row["observation"] == "2024-01-13T00:00:00+00:00"


def test_parse_drops_interpolated_values_and_broken_messages(spark, grid):
    good = stream_messages(grid)[0]
    rows = [json.dumps(dict(good, mask_pressure=0)), "{hỏng", json.dumps({"station": "VMS1"})]
    out = J.parse_network_messages(spark.createDataFrame([(r,) for r in rows], "value string")).collect()
    assert len(out) == 1 and out[0].pressure is None and out[0].temperature == good["temperature"]


def test_parse_args_requires_idle_longer_than_timeout():
    base = ["--out", "hdfs:///predictions/e7b/r1/", "--checkpoint", "file:///e2/e7b/r1/checkpoint"]
    a = J.parse_args(base)
    assert (a.run_name, a.log_dir, a.local_copy) == ("r1", "logs/stream/r1", "logs/stream/r1/predictions")
    with pytest.raises(SystemExit):
        J.parse_args([*base, "--idle-stop", "10"])
