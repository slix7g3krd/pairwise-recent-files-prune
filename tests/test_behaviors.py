# -*- coding: utf-8 -*-
"""六项修复的端到端行为测试（独立于仅检查非空的契约用例）。"""

import json
import os
import time

import pytest

import desktop.recent as mod
from desktop.recent import RecentStore, RecentOpenTimeout


@pytest.fixture(autouse=True)
def _reset_last_good():
    """兜底快照是模块级状态，每个用例独立开始。"""
    mod._save_last_good([])
    yield
    mod._save_last_good([])


# ---------------------------------------------------------------- 1. 去重

def test_dedupe_same_file_different_spellings(tmp_path):
    f = tmp_path / "Report.txt"
    f.write_text("x", encoding="utf-8")
    entries = [
        {"path": str(f), "seq": 1},
        {"path": str(f.absolute()) + os.sep + ".." + os.sep + f.name, "seq": 2},
    ]
    out = mod.rec_dedupe_id(entries)
    assert len(out) == 1
    assert out[0]["seq"] == 2  # 较新访问信息胜出


def test_dedupe_single_input_returns_identity(tmp_path):
    f = tmp_path / "a.txt"
    assert mod.rec_dedupe_id(str(f)) == mod.file_id(str(f))
    assert mod.rec_dedupe_id({"path": str(f)}) == mod.file_id(str(f))


def test_dedupe_hardlink_via_inode(tmp_path):
    f = tmp_path / "original.txt"
    f.write_text("hello", encoding="utf-8")
    link = tmp_path / "hardlink.txt"
    os.link(f, link)
    out = mod.rec_dedupe_id([{"path": str(f), "seq": 1},
                             {"path": str(link), "seq": 2}])
    assert len(out) == 1


def test_dedupe_casefold_on_case_insensitive_fs(monkeypatch, tmp_path):
    f = tmp_path / "Case.txt"
    monkeypatch.setattr(mod, "_is_case_insensitive", lambda p=None: True)
    a = mod.file_id(str(f))
    b = mod.file_id(str(tmp_path / "case.txt"))
    assert a == b


# ---------------------------------------------------------------- 2. 失效标记

def test_stale_mark_keeps_entry_instead_of_error(tmp_path):
    missing = tmp_path / "gone.txt"
    existing = tmp_path / "here.txt"
    existing.write_text("x", encoding="utf-8")
    out = mod.rec_stale_mark([{"path": str(missing)}, {"path": str(existing)}])
    by_status = {e["status"]: e for e in out}
    assert by_status["missing"]["exists"] is False
    assert by_status["ok"]["exists"] is True
    # 条目仍在列表里，渲染后不可点击、带"已失效"徽标，点击不会再弹窗
    views = {v["name"]: v for v in mod.render_recent(out)}
    assert views["gone.txt"]["clickable"] is False
    assert views["gone.txt"]["stale"] is True
    assert views["gone.txt"]["badge"] == "已失效"
    assert views["here.txt"]["clickable"] is True


def test_stale_mark_timeout_is_unknown_not_missing(monkeypatch, tmp_path):
    f = tmp_path / "net.txt"

    def slow_exists(_path, *a, **k):
        raise RecentOpenTimeout("hang")

    monkeypatch.setattr(mod, "_run_with_timeout", slow_exists)
    out = mod.rec_stale_mark({"path": str(f), "exists": True})
    assert out["status"] == "unknown"
    assert out["exists"] is True  # 超时不误杀


# ---------------------------------------------------------------- 3. 固定保护

def test_pin_protection_evicts_unpinned_only(tmp_path):
    events = [{"path": str(tmp_path / ("f%d.txt" % i))} for i in range(6)]
    store = RecentStore(path=tmp_path / "store.json", cap=3)
    for ev in events:
        store.open_event(ev["path"])
    assert len(store) == 3
    assert store.pin(str(tmp_path / "f3.txt")) is True  # 固定一个仍在列表中的条目
    for i in range(6, 9):
        store.open_event(str(tmp_path / ("f%d.txt" % i)))
    names = {e["name"] for e in store.list_entries()}
    assert "f3.txt" in names  # 固定项不被挤掉
    assert len(names) == 3
    assert all(e["pinned"] is False or e["name"] == "f3.txt"
               for e in store.list_entries())


def test_pin_protect_function_directly():
    entries = [
        {"path": "/pinned/keep.txt", "pinned": True, "seq": 1},
    ] + [{"path": "/tmp/%d.txt" % i, "seq": 100 + i} for i in range(5)]
    out = mod.rec_pin_protect(entries, cap=3)
    assert len(out) == 3
    by_name = {e["name"]: e for e in out}
    assert by_name["keep.txt"]["pinned"] is True
    # 非固定保留 seq 最大的两条，固定项保留在原位置
    assert set(by_name) == {"keep.txt", "3.txt", "4.txt"}


# ---------------------------------------------------------------- 4. 变更即存

def test_persist_on_every_change(tmp_path):
    store_path = tmp_path / "recent.json"
    store = RecentStore(path=store_path)
    store.open_event(str(tmp_path / "a.txt"))
    mtime1 = store_path.stat().st_mtime_ns
    data1 = json.loads(store_path.read_text(encoding="utf-8"))
    assert len(data1["entries"]) == 1

    time.sleep(0.01)
    store.open_event(str(tmp_path / "b.txt"))
    data2 = json.loads(store_path.read_text(encoding="utf-8"))
    assert len(data2["entries"]) == 2
    assert store_path.stat().st_mtime_ns > mtime1

    # 重新加载（模拟进程重启/崩溃后恢复）得到最后一次已确认变更
    reopened = RecentStore(path=store_path)
    assert {e["name"] for e in reopened.list_entries()} == {"a.txt", "b.txt"}
    assert mod.load_recent(store_path)  # 管线加载同样可用


def test_persist_atomic_no_tmp_left_behind(tmp_path):
    store_path = tmp_path / "recent.json"
    mod.rec_persist_now([{"path": str(tmp_path / "x.txt")}], path=store_path)
    assert store_path.exists()
    assert not list(tmp_path.glob(".recent-*.tmp"))


def test_load_corrupt_falls_back(tmp_path):
    bad = tmp_path / "broken.json"
    bad.write_text("{not json", encoding="utf-8")
    assert mod.load_recent(bad) == []  # 不抛异常


# ---------------------------------------------------------------- 5. 超时中断

def test_open_timeout_raises_quickly(tmp_path):
    def slow_opener(path):
        time.sleep(5.0)
        return {"path": path, "ok": True}

    start = time.monotonic()
    with pytest.raises(RecentOpenTimeout):
        mod.rec_open_timeout(str(tmp_path / "net.txt"), timeout=0.2,
                             opener=slow_opener)
    assert time.monotonic() - start < 1.0  # 绝不等十几秒


def test_open_timeout_result_mode_and_missing_file(tmp_path):
    def slow_opener(path):
        time.sleep(1.0)

    result = mod.rec_open_timeout(str(tmp_path / "net.txt"), timeout=0.2,
                                  opener=slow_opener, on_timeout="result")
    assert result["ok"] is False and result["timeout"] is True

    missing = mod.rec_open_timeout(str(tmp_path / "nope.txt"), timeout=1.0)
    assert missing["ok"] is False and missing["timeout"] is False


# ---------------------------------------------------------------- 6. 访问序列

def test_access_seq_ordering(tmp_path):
    store = RecentStore(path=tmp_path / "seq.json")
    for name in ("a.txt", "b.txt", "c.txt"):
        store.open_event(str(tmp_path / name))
    store.open_event(str(tmp_path / "a.txt"))  # a 重新打开，应回到最前
    names = [e["name"] for e in store.list_entries()]
    assert names == ["a.txt", "c.txt", "b.txt"]
    seqs = [e["seq"] for e in store.list_entries()]
    assert seqs == sorted(seqs, reverse=True)


def test_access_seq_ignores_clock_and_equal_timestamps():
    entries = [
        {"path": "/x/old.txt", "seq": 1, "opened_at": 999.0},  # 时间戳再新也不插队
        {"path": "/x/new.txt", "seq": 2, "opened_at": 1.0},
        {"path": "/x/mid.txt", "seq": 3, "opened_at": 1.0},  # 同时间戳由 seq 决定
    ]
    names = [e["name"] for e in mod.rec_access_seq(entries)]
    assert names == ["mid.txt", "new.txt", "old.txt"]


# ---------------------------------------------------------------- 综合管线

def test_full_pipeline_and_replay(tmp_path):
    events = [
        {"type": "open", "path": str(tmp_path / "a.txt")},
        {"type": "open", "path": str(tmp_path / "b.txt")},
        {"type": "pin", "path": str(tmp_path / "a.txt")},
        {"type": "open", "path": str(tmp_path / "c.txt")},
        {"type": "remove", "path": str(tmp_path / "b.txt")},
    ]
    replayed = mod.replay_recent(events, path=tmp_path / "replay.json")
    assert {e["name"] for e in replayed} == {"a.txt", "c.txt"}
    pinned = {e["name"]: e["pinned"] for e in replayed}
    assert pinned == {"a.txt": True, "c.txt": False}

    built = mod.build_recent([e for e in events if e["type"] == "open"])
    assert mod.determinism_recent(built) == mod.determinism_recent(built)
    m = mod.metrics_recent(built)
    assert m["total"] == 3 and m["unique"] == 3
    assert mod.validate_recent([{"path": str(tmp_path / "a.txt")}, 1])["errors"]
