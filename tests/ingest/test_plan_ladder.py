"""Test thang dữ liệu E2/E3 và chia file theo node (FR-ING-2, FR-ING-4, E2, E3). Không dùng mạng."""
import csv
import json
import random

import pytest

from bdwf.ingest import plan_ladder as pl
from bdwf.ingest.manifest import COLUMNS, read_manifest, write_planned_manifest
from bdwf.ingest.noaa import RemoteFile, parse_key

GB = 10**9


def make_files(sizes, year=2023, fmt="psv"):
    return [parse_key(f"hourly/access/by-year/{year}/{fmt}/GHCNh_ST{i:05d}_{year}.{fmt}", s)
            for i, s in enumerate(sizes)]


def random_files(n=300, seed=0):
    rng = random.Random(seed)
    return make_files([rng.randint(1, 54) * 10**6 for _ in range(n)])


def total(files):
    return sum(f.size for f in files)


# ---------- plan_ladder ----------

def test_levels_are_nested_prefixes_and_within_target():
    files = random_files()
    levels = pl.plan_ladder(files, [0.5, 1, 2])
    assert list(levels) == ["0.5", "1", "2"]
    keys = {name: [f.key for f in fs] for name, fs in levels.items()}
    assert keys["0.5"] == keys["1"][: len(keys["0.5"])] and keys["1"] == keys["2"][: len(keys["1"])]
    for name, target in (("0.5", 0.5), ("1", 1), ("2", 2)):
        assert total(levels[name]) <= target * GB
    # tiền tố DÀI NHẤT: thêm file kế tiếp thì vượt target
    ordered = sorted(files, key=lambda f: f.key)
    for name, target in (("0.5", 0.5), ("1", 1), ("2", 2)):
        n = len(levels[name])
        assert n == len(ordered) or total(ordered[: n + 1]) > target * GB


def test_gb_is_decimal_not_binary():
    files = make_files([GB // 2, GB // 2, 1])
    assert len(pl.plan_ladder(files, [1])["1"]) == 2  # 10^9 byte đủ chứa 2 file đầu, file thứ 3 làm vượt


def test_level_is_sorted_by_key_regardless_of_input_order():
    files = random_files(50)
    shuffled = files[:]
    random.Random(1).shuffle(shuffled)
    assert pl.plan_ladder(files, [0.3, 0.6]) == pl.plan_ladder(shuffled, [0.3, 0.6])


def test_level_names_are_compact():
    assert list(pl.plan_ladder(make_files([1]), [1, 5, 20, 80])) == ["1", "5", "20", "80"]
    assert list(pl.plan_ladder(make_files([1]), [1.5, 10.0])) == ["1.5", "10"]


@pytest.mark.parametrize("targets", [[], [0], [-1, 2], [5, 5], [5, 1]])
def test_bad_targets_raise(targets):
    with pytest.raises(ValueError):
        pl.plan_ladder(make_files([1]), targets)


def test_target_larger_than_everything_takes_all():
    files = make_files([10, 20, 30])
    assert pl.plan_ladder(files, [1])["1"] == files


# ---------- assign_nodes ----------

W3 = {"node-1": 1.0, "node-2": 1.0, "node-3": 1.0}


def test_assign_covers_every_file_exactly_once():
    files = random_files()
    out = pl.assign_nodes(files, W3)
    assert set(out) == set(W3)
    got = [f.key for fs in out.values() for f in fs]
    assert sorted(got) == sorted(f.key for f in files) and len(got) == len(set(got))


def test_assign_is_deterministic_for_shuffled_input():
    files = random_files(120)
    shuffled = files[:]
    random.Random(7).shuffle(shuffled)
    w = {"node-1": 2.0, "node-2": 1.0, "node-3": 3.0}
    assert pl.assign_nodes(files, w) == pl.assign_nodes(shuffled, w)


def test_equal_weights_within_one_largest_file_at_every_level():
    files = random_files(400, seed=3)
    levels = pl.plan_ladder(files, [0.4, 1, 2, 4])
    assignment = pl.assign_nodes(levels["4"], W3)
    for name, fs in levels.items():
        per_node = pl.split_level(assignment, fs)
        biggest = max(f.size for f in fs)
        for n, nf in per_node.items():
            assert abs(total(nf) - total(fs) / 3) <= biggest, (name, n)


@pytest.mark.parametrize("weights, files_off", [
    ({"node-1": 500.0, "node-2": 300.0, "node-3": 200.0}, 1),  # trọng số thực tế (ổ trống): trong 1 file lớn nhất
    ({"node-1": 1.0, "node-2": 2.0, "node-3": 4.0}, 2),        # lệch nhiều: chặn lý thuyết (số node - 1) file
])
def test_weighted_share_within_largest_files_at_every_level(weights, files_off):
    files = random_files(500, seed=5)
    levels = pl.plan_ladder(files, [0.5, 1.5, 3, 6])
    assignment = pl.assign_nodes(levels["6"], weights)
    wsum = sum(weights.values())
    for name, fs in levels.items():
        per_node = pl.split_level(assignment, fs)
        biggest = max(f.size for f in fs)
        for n, nf in per_node.items():
            assert abs(total(nf) - weights[n] / wsum * total(fs)) <= files_off * biggest, (name, n)


def test_a_file_stays_on_the_same_node_across_levels():
    files = random_files(300, seed=2)
    levels = pl.plan_ladder(files, [0.5, 1, 3])
    assignment = pl.assign_nodes(levels["3"], W3)
    where = {f.key: n for n, fs in assignment.items() for f in fs}
    for fs in levels.values():
        for n, nf in pl.split_level(assignment, fs).items():
            assert all(where[f.key] == n for f in nf)
        assert sorted(f.key for nf in pl.split_level(assignment, fs).values() for f in nf) \
            == sorted(f.key for f in fs)


def test_pinned_files_go_to_their_node_and_count_toward_its_bytes():
    files = make_files([100] * 9)
    pinned = {files[0].key: "node-3", files[1].key: "node-3", files[2].key: "node-3"}
    out = pl.assign_nodes(files, W3, pinned=pinned)
    assert {f.key for f in out["node-3"]} >= set(pinned)
    # 3 file ghim đã chiếm phần của node-3 nên 6 file còn lại chia 3/3 cho node-1, node-2
    assert [len(out[n]) for n in ("node-1", "node-2", "node-3")] == [3, 3, 3]


def test_pinned_keys_not_in_files_are_ignored():
    files = make_files([100] * 3)
    out = pl.assign_nodes(files, W3, pinned={"hourly/other.psv": "node-1"})
    assert sum(len(fs) for fs in out.values()) == 3


def test_pinned_to_unknown_node_raises():
    files = make_files([1, 2])
    with pytest.raises(ValueError, match="node-9"):
        pl.assign_nodes(files, W3, pinned={files[0].key: "node-9"})


@pytest.mark.parametrize("weights", [{}, {"a": 0.0, "b": 1.0}, {"a": -1.0}])
def test_bad_weights_raise(weights):
    with pytest.raises(ValueError):
        pl.assign_nodes(make_files([1]), weights)


def test_tie_breaks_by_node_name():
    files = make_files([10])
    out = pl.assign_nodes(files, {"node-b": 1.0, "node-a": 1.0})
    assert out["node-a"] == files and out["node-b"] == []


# ---------- manifest kế hoạch ----------

def test_planned_manifest_roundtrip(tmp_path):
    files = make_files([10, 20])
    write_planned_manifest(files, tmp_path / "m.csv", "node-2")
    rows = list(csv.DictReader(open(tmp_path / "m.csv", encoding="utf-8")))
    assert list(rows[0]) == COLUMNS
    assert [r["status"] for r in rows] == ["planned", "planned"]
    assert rows[0]["node"] == "node-2" and rows[0]["fetched_at_utc"] == "" and rows[0]["error"] == ""
    assert rows[0]["hdfs_path"] == "/raw/ghcnh/psv/year=2023/GHCNh_ST00000_2023.psv"
    assert read_manifest(tmp_path / "m.csv") == files


# ---------- CLI ----------

def fake_listing():
    return random_files(120, seed=9)


def run_cli(tmp_path, monkeypatch, extra=(), files=None):
    listing = files if files is not None else fake_listing()
    monkeypatch.setattr(pl, "list_files", lambda year, fmt, country=None: listing)
    out = tmp_path / "manifests"
    rc = pl.main(["--year", "2023", "--format", "psv", "--targets", "0.1,0.3,0.6",
                  "--weights", "node-1=3,node-2=2,node-3=5", "--out-dir", str(out), *extra])
    return rc, out, listing


def test_cli_writes_manifests_and_summary(tmp_path, monkeypatch, capsys):
    rc, out, listing = run_cli(tmp_path, monkeypatch)
    assert rc == 0
    names = sorted(p.name for p in out.glob("ladder_*.csv"))
    assert names == sorted(f"ladder_{lv}_node-{n}.csv" for lv in ("0.1", "0.3", "0.6") for n in (1, 2, 3))
    s = json.loads((out / "ladder_summary.json").read_text(encoding="utf-8"))
    assert s["source"]["year"] == 2023 and s["source"]["fmt"] == "psv"
    assert s["source"]["n_files"] == len(listing) and s["source"]["total_bytes"] == total(listing)
    assert s["source"]["listed_at_utc"]
    assert s["gb_definition"] == "1e9 bytes" and s["targets_gb"] == [0.1, 0.3, 0.6]
    assert s["weights"] == {"node-1": 3.0, "node-2": 2.0, "node-3": 5.0}
    assert s["pinned"] == {"given": 0, "in_ladder": 0}
    for lv, target in (("0.1", 0.1), ("0.3", 0.3), ("0.6", 0.6)):
        info = s["levels"][lv]
        assert info["bytes"] <= target * GB
        assert info["n_files"] == sum(n["n_files"] for n in info["nodes"].values())
        assert info["bytes"] == sum(n["bytes"] for n in info["nodes"].values())
        got = [f for n in (1, 2, 3) for f in read_manifest(out / f"ladder_{lv}_node-{n}.csv")]
        assert len(got) == info["n_files"] and sum(f.size for f in got) == info["bytes"]
    assert "0.6" in capsys.readouterr().out


def test_cli_pin_keeps_existing_files_on_their_node(tmp_path, monkeypatch, capsys):
    listing = fake_listing()
    ordered = sorted(listing, key=lambda f: f.key)
    pin_manifest = tmp_path / "VM_pin.csv"
    # 3 file đầu nằm trong mọi mức; file cuối nằm ngoài mức lớn nhất (vẫn tính vào "given")
    write_planned_manifest([ordered[0], ordered[1], ordered[2], ordered[-1]], pin_manifest, "node-1")
    rc, out, _ = run_cli(tmp_path, monkeypatch, ["--pin", f"node-2={pin_manifest}"], files=listing)
    assert rc == 0
    on_node2 = {f.key for f in read_manifest(out / "ladder_0.6_node-2.csv")}
    assert {ordered[0].key, ordered[1].key, ordered[2].key} <= on_node2
    s = json.loads((out / "ladder_summary.json").read_text(encoding="utf-8"))
    assert s["pinned"] == {"given": 4, "in_ladder": 3}
    assert "3" in capsys.readouterr().out


def test_cli_bad_weights_exit_nonzero(tmp_path, monkeypatch):
    monkeypatch.setattr(pl, "list_files", lambda year, fmt, country=None: fake_listing())
    with pytest.raises(SystemExit):
        pl.main(["--year", "2023", "--format", "psv", "--targets", "1", "--weights", "node-1", "--out-dir", str(tmp_path)])


def test_cli_summary_has_provenance(tmp_path, monkeypatch):
    monkeypatch.setattr(pl, "git_commit", lambda: ("abc123", True))
    _, out, _ = run_cli(tmp_path, monkeypatch)
    s = json.loads((out / "ladder_summary.json").read_text(encoding="utf-8"))
    assert s["git_commit"] == "abc123" and s["git_dirty"] is True
    assert s["created_at_utc"] == s["source"]["listed_at_utc"] and s["created_at_utc"].endswith("+00:00")


def test_cli_decreasing_targets_is_clean_error(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(pl, "list_files", lambda year, fmt, country=None: fake_listing())
    with pytest.raises(SystemExit) as e:
        pl.main(["--year", "2023", "--format", "psv", "--targets", "5,1", "--weights", "node-1=1", "--out-dir", str(tmp_path)])
    assert e.value.code == 2 and "targets_gb" in capsys.readouterr().err


def test_cli_pin_to_unknown_node_is_clean_error(tmp_path, monkeypatch, capsys):
    listing = fake_listing()
    pin = tmp_path / "pin.csv"
    write_planned_manifest(sorted(listing, key=lambda f: f.key)[:2], pin, "node-9")
    monkeypatch.setattr(pl, "list_files", lambda year, fmt, country=None: listing)
    with pytest.raises(SystemExit) as e:
        pl.main(["--year", "2023", "--format", "psv", "--targets", "0.3", "--weights", "node-1=1,node-2=1",
                 "--pin", f"node-9={pin}", "--out-dir", str(tmp_path / "o")])
    assert e.value.code == 2 and "node-9" in capsys.readouterr().err


def _assert_empty_levels(out, n_nodes=3):
    s = json.loads((out / "ladder_summary.json").read_text(encoding="utf-8"))
    for lv, info in s["levels"].items():
        assert info["n_files"] == 0 and info["bytes"] == 0
        assert all(n["n_files"] == 0 and n["bytes"] == 0 for n in info["nodes"].values())
    for p in out.glob("ladder_*.csv"):
        assert p.read_text(encoding="utf-8").splitlines() == [",".join(COLUMNS)], p.name
    assert len(list(out.glob("ladder_*.csv"))) == 3 * n_nodes


def test_cli_empty_listing_gives_header_only_manifests(tmp_path, monkeypatch):
    rc, out, _ = run_cli(tmp_path, monkeypatch, files=[])
    assert rc == 0
    assert json.loads((out / "ladder_summary.json").read_text(encoding="utf-8"))["source"]["n_files"] == 0
    _assert_empty_levels(out)


def test_cli_first_file_larger_than_smallest_target_gives_empty_level(tmp_path, monkeypatch):
    big = make_files([GB], fmt="psv")  # 1 GB > 0.1 GB, 0.3 GB, 0.6 GB
    rc, out, _ = run_cli(tmp_path, monkeypatch, files=big)
    assert rc == 0
    _assert_empty_levels(out)
    assert json.loads((out / "ladder_summary.json").read_text(encoding="utf-8"))["source"]["total_bytes"] == GB
