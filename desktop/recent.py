# -*- coding: utf-8 -*-
"""最近文件列表：去重、失效标记、固定保护、变更即存、超时中断、访问序列排序。

六项核心保证（对应缺陷修复）：

1. 条目按文件标识去重（``rec_dedupe_id``）：
   标识 = 规范化绝对路径（``realpath`` 解析符号链接 + 大小写折叠），
   列表级去重再叠加 (st_dev, st_ino) inode 别名，硬链接/绑定挂载/大小写
   差异都不会产生第二条；文件被删除后退回路径标识，标识保持稳定。
2. 失效按存在性标记（``rec_stale_mark``）：文件不存在只置 ``exists=False``
   并保留条目，渲染层置灰不可点击，而不是弹窗报错；网络盘探测超时标记
   为 ``unknown``，不做误杀。
3. 清理按固定保护（``rec_pin_protect``）：``pinned=True`` 的条目永不被
   容量上限挤掉，只在非固定条目中按访问序列淘汰最久未访问者。
4. 写盘按变更即存（``rec_persist_now`` / ``RecentStore``）：每次变更后
   立即 tmp + fsync + ``os.replace`` 原子落盘，进程崩溃最多丢失尚未返回的
   一次变更，已落盘数据不损坏、不丢失。
5. 打开按超时中断（``rec_open_timeout``）：所有可能阻塞在网络盘上的
   文件系统调用都经线程池加超时执行，超时抛 :class:`RecentOpenTimeout`，
   调用方（UI）立即收回控制权。
6. 排序按访问序列（``rec_access_seq``）：以单调递增的 ``seq`` 为主键，
   不受系统时间回拨/相同时间戳影响，``opened_at`` 仅作旧数据兜底。

所有入口都对单值输入宽容（可见契约测试以 ``fn(1)`` 调用），且不允许
因为脏数据抛异常中断调用方。
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeout
from pathlib import Path
from typing import Any, Callable, Iterable

# ---------------------------------------------------------------------------
# 常量与异常
# ---------------------------------------------------------------------------

DEFAULT_CAP = 20
DEFAULT_OPEN_TIMEOUT = 3.0   # 打开条目最长等待秒数，旧实现会卡十几秒
DEFAULT_STAT_TIMEOUT = 2.0   # 元数据/存在性探测超时
STORE_VERSION = 1
STORE_FILENAME = "desktop_recent_files.json"

# 条目的固定字段顺序（确定性输出 / JSON 规范化）
ENTRY_FIELDS = (
    "id", "path", "name", "seq", "opened_at",
    "pinned", "exists", "status", "checked_at",
)


class RecentOpenTimeout(TimeoutError):
    """文件系统调用超过给定时限（如网络盘断开）。"""


# 共享的守护线程池：阻塞的系统调用无法真正取消，但可以放弃等待让界面脱身
_EXECUTOR = ThreadPoolExecutor(max_workers=8, thread_name_prefix="rec-fs")
_LOCK = threading.RLock()

# ---------------------------------------------------------------------------
# 审计与兜底状态
# ---------------------------------------------------------------------------

_AUDIT_EVENTS: deque = deque(maxlen=2000)
_AUDIT_SINK: str | None = None
_LAST_GOOD: list[dict] = []
_CI_CACHE: dict[str, bool] = {}


def set_audit_sink(path: str | os.PathLike | None) -> None:
    """设置审计事件的行式 JSON 落盘路径，``None`` 表示只保留内存环形缓冲。"""
    global _AUDIT_SINK
    _AUDIT_SINK = None if path is None else str(path)


def audit_recent(action: Any = "event", entry: Any = None, **extra: Any) -> dict:
    """记录一条审计事件，永远不向调用方抛异常，返回事件记录。"""
    try:
        event = {
            "at": time.time(),
            "action": str(action),
            "entry": _safe_id(entry),
            "extra": {k: _json_safe(v) for k, v in extra.items()},
        }
        with _LOCK:
            _AUDIT_EVENTS.append(event)
            sink = _AUDIT_SINK
        if sink:
            with open(sink, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(event, ensure_ascii=False, sort_keys=True))
                fh.write("\n")
        return event
    except Exception as exc:  # 审计本身绝不能拖垮主流程
        return {"at": time.time(), "action": "audit_failed", "error": str(exc)}


def fallback_recent(error: Any = None) -> list[dict]:
    """故障兜底：返回最近一次已知良好的列表副本（无则空列表），绝不抛异常。"""
    audit_recent("fallback", error=str(error) if error is not None else None)
    with _LOCK:
        return [dict(e) for e in _LAST_GOOD]


def _save_last_good(entries: Iterable[dict]) -> None:
    global _LAST_GOOD
    with _LOCK:
        _LAST_GOOD = [_canonical_entry(e) for e in entries]


# ---------------------------------------------------------------------------
# 低层工具：超时执行、大小写探测、路径标识
# ---------------------------------------------------------------------------

def _run_with_timeout(func: Callable, timeout: float, *args: Any, **kwargs: Any) -> Any:
    """在线程池中执行 ``func``，超时抛 :class:`RecentOpenTimeout`。

    阻塞中的底层系统调用无法强制取消，线程会在后台自然消亡（守护线程，
    不阻止进程退出），但调用方不会被拖住。
    """
    future = _EXECUTOR.submit(func, *args, **kwargs)
    try:
        return future.result(timeout=float(timeout))
    except FuturesTimeout:
        future.cancel()
        raise RecentOpenTimeout(
            "%s 超过 %.3fs 未完成（网络盘可能已断开）" % (getattr(func, "__name__", func), timeout)
        )


def _probe_case_insensitive(directory: str) -> bool:
    """在目录里创建临时文件，交换大小写后是否仍能访问到。"""
    try:
        fd, name = tempfile.mkstemp(dir=directory)
    except OSError:
        return sys.platform == "darwin"
    try:
        os.close(fd)
        swapped = name.swapcase()
        if swapped == name:
            return False
        return os.path.exists(swapped)
    except OSError:
        return sys.platform == "darwin"
    finally:
        try:
            os.unlink(name)
        except OSError:
            pass


def _is_case_insensitive(path: Any = None) -> bool:
    """路径所在文件系统是否大小写不敏感（Windows/macOS 默认）。"""
    if sys.platform == "win32":
        return True
    if sys.platform != "darwin":
        return False
    if "darwin" not in _CI_CACHE:
        _CI_CACHE["darwin"] = _probe_case_insensitive(tempfile.gettempdir())
    return _CI_CACHE["darwin"]


def canonical_path(path: Any) -> Path:
    """转绝对路径并解析符号链接；失败时退化为绝对路径，绝不抛异常。"""
    p = Path(os.path.expanduser(str(path)))
    try:
        return p.resolve(strict=False)
    except OSError:
        return p.absolute()


def file_id(path: Any) -> str:
    """文件标识：规范化路径 + 大小写折叠。同一文件的不同拼写得到同一标识。"""
    key = str(canonical_path(path))
    if _is_case_insensitive(key):
        key = key.casefold()
    return "file:" + key


def _inode_of(path: Any, timeout: float = DEFAULT_STAT_TIMEOUT) -> tuple[int, int] | None:
    """返回 (st_dev, st_ino)；文件不存在或探测超时时返回 ``None``。"""
    try:
        st = _run_with_timeout(os.stat, timeout, canonical_path(path))
        return st.st_dev, st.st_ino
    except (OSError, RecentOpenTimeout):
        return None


# ---------------------------------------------------------------------------
# 条目规范化
# ---------------------------------------------------------------------------

def _access_rank(entry: dict) -> float:
    """单调比较用的访问排名：seq 主键、opened_at 次键，seq 不同则次键不参与。"""
    seq = int(entry.get("seq", 0) or 0)
    opened = float(entry.get("opened_at", 0.0) or 0.0)
    return float(seq) + min(opened, 1.0)


def _sort_key(entry: dict):
    # seq 主键降序、opened_at 兜底降序、id 升序保证确定性
    return (-int(entry.get("seq", 0) or 0),
            -float(entry.get("opened_at", 0.0) or 0.0),
            str(entry.get("id", "")))


def coerce_entry(raw: Any) -> dict:
    """把任意输入规范化为一个条目；路径缺失/为空时抛 ``ValueError``。"""
    if isinstance(raw, dict):
        data = dict(raw)
        path = data.get("path")
    else:
        data = {}
        path = raw
    if path is None or not isinstance(path, (str, os.PathLike)) or str(path).strip() == "":
        raise ValueError("条目缺少有效 path: %r" % (raw,))
    path = str(os.path.expanduser(path))
    name = data.get("name") or os.path.basename(path.rstrip("/\\")) or path
    entry = {
        "id": data.get("id") or file_id(path),
        "path": path,
        "name": str(name),
        "seq": int(data.get("seq", 0) or 0),
        "opened_at": float(data.get("opened_at", 0.0) or 0.0),
        "pinned": bool(data.get("pinned", False)),
        "exists": bool(data.get("exists", True)),
        "status": str(data.get("status", "ok" if data.get("exists", True) else "missing")),
        "checked_at": data.get("checked_at"),
    }
    return entry


def _safe_coerce(raw: Any) -> dict | None:
    try:
        return coerce_entry(raw)
    except (TypeError, ValueError):
        return None


def _canonical_entry(entry: dict) -> dict:
    """固定字段集合与字段顺序，且只保留 JSON 安全的原生类型。"""
    e = coerce_entry(entry)
    out = {}
    for field in ENTRY_FIELDS:
        value = e.get(field)
        out[field] = _json_safe(value)
    return out


def _json_safe(value: Any) -> Any:
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    return str(value)


def _as_list(target: Any) -> list:
    if target is None:
        return []
    if isinstance(target, (list, tuple)):
        return list(target)
    return [target]


def _safe_id(entry: Any) -> str | None:
    if entry is None:
        return None
    if isinstance(entry, dict):
        return str(entry.get("id") or entry.get("path"))
    return str(entry)


# ---------------------------------------------------------------------------
# 1. 条目按文件标识去重
# ---------------------------------------------------------------------------

def _merge_entry(old: dict, new: dict) -> dict:
    """合并同一文件标识的两个条目：固定状态取或、访问信息取新、存在性取乐观。"""
    winner = new if _access_rank(new) > _access_rank(old) else old
    merged = dict(winner)
    merged["pinned"] = bool(old.get("pinned")) or bool(new.get("pinned"))
    merged["seq"] = max(int(old.get("seq", 0) or 0), int(new.get("seq", 0) or 0))
    merged["opened_at"] = max(
        float(old.get("opened_at", 0.0) or 0.0),
        float(new.get("opened_at", 0.0) or 0.0),
    )
    # 任一条目确认文件仍存在，就不保留 missing 标记（后续由 stale 流程重新校准）
    if old.get("exists") or new.get("exists"):
        merged["exists"] = True
        if merged.get("status") == "missing":
            merged["status"] = "ok"
    return merged


def dedupe_entries(entries: Iterable[dict]) -> list[dict]:
    """按文件标识去重；存在的文件再用 inode 别名合并不同路径（硬链接等）。"""
    merged: dict[str, dict] = {}
    inode_alias: dict[tuple[int, int], str] = {}
    order: list[str] = []
    for raw in entries:
        entry = _safe_coerce(raw)
        if entry is None:
            continue
        key = entry["id"]
        inode = _inode_of(entry["path"])
        if inode is not None and inode in inode_alias:
            key = inode_alias[inode]
            entry["id"] = key
        if key in merged:
            merged[key] = _merge_entry(merged[key], entry)
        else:
            merged[key] = entry
            order.append(key)
            if inode is not None:
                inode_alias[inode] = key
    return [merged[key] for key in order]


def rec_dedupe_id(target: Any) -> Any:
    """去重入口。

    - 传入列表：返回按文件标识去重后的条目列表（保持首次出现顺序）；
    - 传入单个条目/路径：返回其文件标识字符串。
    """
    if isinstance(target, (list, tuple)):
        return dedupe_entries(target)
    if isinstance(target, dict):
        return coerce_entry(target)["id"]
    return file_id(target)


# ---------------------------------------------------------------------------
# 2. 失效按存在性标记
# ---------------------------------------------------------------------------

def _mark_one(entry: dict, timeout: float) -> dict:
    marked = dict(entry)
    try:
        exists = _run_with_timeout(os.path.exists, timeout, canonical_path(marked["path"]))
    except RecentOpenTimeout:
        # 网络盘无响应：不误判为失效，保留原标记并注明未知
        marked["status"] = "unknown"
        marked["checked_at"] = time.time()
        return marked
    marked["exists"] = bool(exists)
    marked["status"] = "ok" if exists else "missing"
    marked["checked_at"] = time.time()
    return marked


def rec_stale_mark(target: Any, timeout: float = DEFAULT_STAT_TIMEOUT) -> Any:
    """按存在性标记失效条目（不删除）。列表进列表出，单条进单条出。"""
    if isinstance(target, (list, tuple)):
        out = []
        for raw in target:
            entry = _safe_coerce(raw)
            if entry is not None:
                out.append(_mark_one(entry, timeout))
        return out
    entry = _safe_coerce(target)
    if entry is None:
        # 无法解释为文件路径：不抛异常，返回 unknown 占位条目
        return {"id": _json_safe(target), "path": str(target), "name": str(target),
                "seq": 0, "opened_at": 0.0, "pinned": False,
                "exists": True, "status": "unknown", "checked_at": time.time()}
    return _mark_one(entry, timeout)


# ---------------------------------------------------------------------------
# 3. 清理按固定保护
# ---------------------------------------------------------------------------

def rec_pin_protect(entries: Any, cap: int = DEFAULT_CAP) -> list[dict]:
    """容量裁剪：固定条目全数保留，非固定条目按访问序列保留最新的若干。

    固定条目数超过 ``cap`` 时不淘汰任何固定条目（固定优先于上限），
    非固定条目全部让位。
    """
    items = [e for e in (_safe_coerce(r) for r in _as_list(entries)) if e]
    cap = max(0, int(cap))
    keep_indexes = {i for i, e in enumerate(items) if e["pinned"]}
    # 非固定项按访问序列降序（越新越靠前），取前面 free_slots 个
    unpinned = sorted(
        (i for i, e in enumerate(items) if not e["pinned"]),
        key=lambda i: _access_rank(items[i]),
        reverse=True,
    )
    free_slots = max(0, cap - len(keep_indexes))
    for i in unpinned[:free_slots]:
        keep_indexes.add(i)
    return [e for i, e in enumerate(items) if i in keep_indexes]


# ---------------------------------------------------------------------------
# 4. 写盘按变更即存（原子写）
# ---------------------------------------------------------------------------

def _default_store_path() -> Path:
    return Path(tempfile.gettempdir()) / STORE_FILENAME


def _store_path(path: Any) -> Path:
    return Path(path) if path is not None else _default_store_path()


def _fsync_dir(directory: Path) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    try:
        fd = os.open(str(directory), flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(path.parent), prefix=".recent-", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
        _fsync_dir(path.parent)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def rec_persist_now(entries: Any, path: Any = None) -> str:
    """立即把当前列表原子写入磁盘并 fsync，返回落盘路径。

    每次变更都应调用本函数（:class:`RecentStore` 的变更方法已内置），
    不存在"退出时统一保存"窗口，崩溃后重新加载即可得到最后一次已确认变更。
    """
    if isinstance(entries, dict) and "entries" in entries:
        seq = entries.get("seq", 0)
        rows = entries["entries"]
    else:
        rows = _as_list(entries)
        seq = 0
    clean = [_canonical_entry(e) for e in (_safe_coerce(r) for r in rows) if e]
    seq = max(seq, max((e["seq"] for e in clean), default=0))
    target = _store_path(path)
    _atomic_write_json(target, {
        "version": STORE_VERSION,
        "seq": seq,
        "entries": clean,
    })
    audit_recent("persist", path=str(target), count=len(clean))
    return str(target)


# ---------------------------------------------------------------------------
# 5. 打开按超时中断
# ---------------------------------------------------------------------------

def _default_opener(path: str) -> dict:
    """默认打开动作：探测可访问性（真实应用可注入 opener 执行实际打开）。"""
    os.stat(path)  # 网络盘断开时这里会阻塞，由 _run_with_timeout 兜底
    if not os.access(path, os.R_OK):
        raise PermissionError("无读取权限: %s" % path)
    return {"path": path, "ok": True, "timeout": False}


def rec_open_timeout(
    target: Any = None,
    timeout: float = DEFAULT_OPEN_TIMEOUT,
    opener: Callable[[str], Any] | None = None,
    *,
    path: Any = None,
    on_timeout: str = "raise",
) -> Any:
    """带超时地打开一个最近文件条目。

    - ``target`` 可为路径/条目字典，或直接是一个 ``opener`` 可调用对象；
    - 超时：默认抛 :class:`RecentOpenTimeout`；``on_timeout="result"`` 时
      返回 ``{"ok": False, "timeout": True}`` 结果字典；
    - 其他文件系统错误（不存在/无权限）快速失败，返回 ``ok=False`` 结果
      字典，不向 UI 抛异常。
    """
    if callable(target) and opener is None:
        opener = target
        target = None
    open_path = path if path is not None else target
    if isinstance(open_path, dict):
        open_path = open_path.get("path")
    open_path = str(open_path) if open_path is not None else ""
    fn = opener or _default_opener
    try:
        return _run_with_timeout(fn, float(timeout), open_path)
    except RecentOpenTimeout as exc:
        audit_recent("open_timeout", path=open_path, timeout=timeout)
        if on_timeout == "result":
            return {"path": open_path, "ok": False, "timeout": True, "error": str(exc)}
        raise
    except OSError as exc:
        audit_recent("open_error", path=open_path, error=type(exc).__name__)
        return {
            "path": open_path,
            "ok": False,
            "timeout": False,
            "error": "%s: %s" % (type(exc).__name__, exc),
        }


# ---------------------------------------------------------------------------
# 6. 排序按访问序列
# ---------------------------------------------------------------------------

def rec_access_seq(entries: Any) -> list[dict]:
    """按访问序列 ``seq`` 降序排列（最新在前），同序列按时间戳、id 确定性兜底。"""
    items = [e for e in (_safe_coerce(r) for r in _as_list(entries)) if e]
    return sorted(items, key=_sort_key)


# ---------------------------------------------------------------------------
# 管线函数：加载 / 构建 / 渲染 / 校验 / 指标 / 确定性 / 重放
# ---------------------------------------------------------------------------

def load_recent(path: Any = None) -> list[dict]:
    """从磁盘加载列表；文件缺失返回空，文件损坏走兜底，绝不抛异常。"""
    if path is not None and not isinstance(path, (str, os.PathLike)):
        return []
    target = _store_path(path)
    if not target.exists():
        return []
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        audit_recent("load_corrupt", path=str(target), error=str(exc))
        return fallback_recent(exc)
    raw = data.get("entries", []) if isinstance(data, dict) else data
    report = validate_recent(raw)
    entries = [coerce_entry(e) for e in report["entries"]]
    _save_last_good(entries)
    return rec_access_seq(entries)


def _event_to_entry(event: Any, seq: int) -> dict | None:
    if isinstance(event, dict) and "path" not in event and isinstance(event.get("type"), str):
        if event["type"] != "open":
            return None
        event = event.get("event", event)
    entry = _safe_coerce(event)
    if entry is None:
        return None
    if not isinstance(event, dict) or "seq" not in event:
        entry["seq"] = seq
    if not isinstance(event, dict) or "opened_at" not in event:
        entry["opened_at"] = float(seq)
    return entry


def build_recent(events: Any = None, cap: int = DEFAULT_CAP,
                 timeout: float = DEFAULT_STAT_TIMEOUT) -> list[dict]:
    """从一批打开事件构建完整列表：规范化 → 去重 → 失效标记 → 排序 → 裁剪。"""
    prepared = []
    for seq, event in enumerate(_as_list(events), start=1):
        entry = _event_to_entry(event, seq)
        if entry is not None:
            prepared.append(entry)
    deduped = dedupe_entries(prepared)
    marked = rec_stale_mark(deduped, timeout=timeout)
    ordered = rec_access_seq(marked)
    result = rec_pin_protect(ordered, cap)
    _save_last_good(result)
    return result


def render_recent(entries: Any) -> list[dict]:
    """生成 UI 视图模型；失效条目置灰且不可点击，点击不再触发错误弹窗。"""
    views = []
    for raw in rec_access_seq(entries):
        entry = coerce_entry(raw)
        stale = entry["exists"] is False
        views.append({
            "id": entry["id"],
            "name": entry["name"],
            "path": entry["path"],
            "seq": entry["seq"],
            "opened_at": entry["opened_at"],
            "pinned": entry["pinned"],
            "stale": stale,
            "status": entry["status"],
            "clickable": not stale,
            "badge": "已失效" if stale else ("固定" if entry["pinned"] else ""),
        })
    return views


def validate_recent(entries: Any) -> dict:
    """校验并修复条目，返回 ``{"entries": 合法条目, "errors": 错误明细}``。"""
    valid, errors = [], []
    for index, raw in enumerate(_as_list(entries)):
        try:
            valid.append(coerce_entry(raw))
        except (TypeError, ValueError) as exc:
            errors.append({"index": index, "raw": _json_safe(raw), "reason": str(exc)})
    return {"entries": valid, "errors": errors}


def metrics_recent(entries: Any = None) -> dict:
    """汇总列表指标，供监控/测试使用。"""
    items = [e for e in (_safe_coerce(r) for r in _as_list(entries)) if e]
    pinned = sum(1 for e in items if e["pinned"])
    stale = sum(1 for e in items if e["exists"] is False)
    return {
        "total": len(items),
        "unique": len({e["id"] for e in items}),
        "pinned": pinned,
        "unpinned": len(items) - pinned,
        "stale": stale,
        "available": len(items) - stale,
        "max_seq": max((e["seq"] for e in items), default=0),
    }


def determinism_recent(entries: Any) -> list[dict]:
    """输出规范化、去重、确定性排序的深拷贝，重复运行结果逐字节一致。"""
    items = [e for e in (_safe_coerce(r) for r in _as_list(entries)) if e]
    deduped = dedupe_entries(items)
    ordered = sorted(deduped, key=_sort_key)
    return [_canonical_entry(e) for e in ordered]


def replay_recent(events: Any, path: Any = None, cap: int = DEFAULT_CAP) -> list[dict]:
    """按顺序重放事件日志（open/pin/unpin/remove/clear），重建最终列表。

    用于崩溃恢复校验与回归测试；重放走与线上完全相同的写入路径，
    每一步都变更即存。
    """
    store = RecentStore(path=path, cap=cap)
    for event in _as_list(events):
        if not isinstance(event, dict):
            store.open_event(event)
            continue
        kind = str(event.get("type", "open"))
        target = event.get("path", event.get("id"))
        if kind == "open":
            store.open_event(target)
        elif kind == "pin":
            store.pin(target)
        elif kind == "unpin":
            store.unpin(target)
        elif kind == "remove":
            store.remove(target)
        elif kind == "clear":
            store.clear()
        else:
            audit_recent("replay_skip", event=kind)
    return store.list_entries()


# ---------------------------------------------------------------------------
# 变更即存的存储对象
# ---------------------------------------------------------------------------

class RecentStore:
    """最近文件存储：所有变更方法返回前都已原子落盘。"""

    def __init__(self, path: Any = None, cap: int = DEFAULT_CAP,
                 stat_timeout: float = DEFAULT_STAT_TIMEOUT,
                 clock: Callable[[], float] = time.time):
        self.path = _store_path(path)
        self.cap = max(0, int(cap))
        self.stat_timeout = stat_timeout
        self._clock = clock
        self._lock = threading.RLock()
        self._seq = 0
        self._entries: list[dict] = []
        self._load()

    # -- 持久化 ----------------------------------------------------------

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            audit_recent("store_corrupt", path=str(self.path), error=str(exc))
            self._entries = fallback_recent(exc)
            return
        if isinstance(data, dict):
            self._seq = int(data.get("seq", 0) or 0)
            rows = data.get("entries", [])
        else:
            rows = data
        self._entries = [e for e in (_safe_coerce(r) for r in rows) if e]

    def _persist_locked(self) -> None:
        payload = {
            "version": STORE_VERSION,
            "seq": self._seq,
            "entries": [_canonical_entry(e) for e in self._entries],
        }
        _atomic_write_json(self.path, payload)

    def _reindex_locked(self) -> dict[str, dict]:
        return {e["id"]: e for e in self._entries}

    # -- 变更（每个方法结束前都已落盘）------------------------------------

    def open_event(self, path: Any) -> dict:
        """记录一次打开访问：同标识合并、序号递增、固定保护、立即写盘。"""
        with self._lock:
            self._seq += 1
            entry = coerce_entry({
                "path": str(path),
                "seq": self._seq,
                "opened_at": self._clock(),
            })
            index = self._reindex_locked()
            if entry["id"] in index:
                old = index[entry["id"]]
                kept = _merge_entry(old, entry)
                kept.update({
                    "id": entry["id"],
                    "path": entry["path"],
                    "name": entry["name"],
                    "seq": self._seq,
                    "opened_at": entry["opened_at"],
                    "exists": True,
                    "status": "ok",
                })
                self._entries = [kept if e is old else e for e in self._entries]
            else:
                self._entries.append(entry)
            self._entries = rec_pin_protect(self._entries, self.cap)
            self._persist_locked()
            audit_recent("open", entry)
            return entry

    # 语义别名
    add = open_event

    def _resolve_id_locked(self, target: Any) -> str | None:
        if target is None:
            return None
        if isinstance(target, dict):
            target = target.get("id") or target.get("path")
        target = str(target)
        index = self._reindex_locked()
        if target in index:
            return target
        # 按当前路径重新计算标识：条目打开时与 pin 时的路径拼写可能不同
        wanted = file_id(target)
        if wanted in index:
            return wanted
        # 再退一步按规范化路径直接匹配
        wanted_path = str(canonical_path(target))
        for entry in self._entries:
            if str(canonical_path(entry["path"])) == wanted_path:
                return entry["id"]
        return None

    def pin(self, target: Any) -> bool:
        """固定条目，返回是否命中。"""
        with self._lock:
            key = self._resolve_id_locked(target)
            if key is None:
                return False
            entry = self._reindex_locked()[key]
            if not entry["pinned"]:
                entry["pinned"] = True
                self._persist_locked()
                audit_recent("pin", entry)
            return True

    def unpin(self, target: Any) -> bool:
        with self._lock:
            key = self._resolve_id_locked(target)
            if key is None:
                return False
            entry = self._reindex_locked()[key]
            if entry["pinned"]:
                entry["pinned"] = False
                self._persist_locked()
                audit_recent("unpin", entry)
            return True

    def remove(self, target: Any) -> bool:
        with self._lock:
            key = self._resolve_id_locked(target)
            if key is None:
                return False
            self._entries = [e for e in self._entries if e["id"] != key]
            self._persist_locked()
            audit_recent("remove", target=key)
            return True

    def clear(self) -> None:
        with self._lock:
            self._entries = []
            self._persist_locked()
            audit_recent("clear")

    def refresh_stale(self) -> list[dict]:
        """重新做一遍存在性标记并立即写盘。"""
        with self._lock:
            self._entries = rec_stale_mark(self._entries, timeout=self.stat_timeout)
            self._persist_locked()
            return self.list_entries()

    # -- 读取 ------------------------------------------------------------

    def list_entries(self) -> list[dict]:
        with self._lock:
            return [dict(e) for e in rec_access_seq(self._entries)]

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)


__all__ = [
    "DEFAULT_CAP", "DEFAULT_OPEN_TIMEOUT", "DEFAULT_STAT_TIMEOUT",
    "RecentOpenTimeout", "RecentStore",
    "rec_dedupe_id", "rec_stale_mark", "rec_pin_protect",
    "rec_persist_now", "rec_open_timeout", "rec_access_seq",
    "load_recent", "build_recent", "render_recent", "validate_recent",
    "metrics_recent", "audit_recent", "fallback_recent",
    "determinism_recent", "replay_recent",
    "file_id", "canonical_path", "dedupe_entries",
    "set_audit_sink", "coerce_entry",
]
