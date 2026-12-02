"""演练运行态存储: 配对记录、每路下游实收报文环形缓存、事件流、JSONL 审计日志。

配对记录分两层:
  * 查询历史(pair_order 中的键, 仅未 retired 的记录可被 get_pair/list_pairs 查到),
    只保留最近创建的 settings.pairs_keep 条;
  * 已退出历史的记录进入 retired 表: 不参与查询/新配对, 但看门狗继续计时、
    在途 worker 仍凭键(find_record)核算驻留; 配对终结且两路转发完成后回收。

全部状态只在 FastAPI/asyncio 单事件循环内访问, 无需加锁。
"""

from __future__ import annotations

import json
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Optional

from .ptp import PairKey, PtpMessage


def wall_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def perf_now() -> int:
    return time.perf_counter_ns()


@dataclass
class CapturedPacket:
    """某一路出口下游 UDP 观测口实际收到的报文。"""

    seq_no: int
    path_id: str
    recv_perf_ns: int
    recv_wall: str
    message_type: str
    message_type_code: int
    domain: int
    source_clock_id: str
    source_port: int
    sequence_id: int
    correction_raw: int
    correction_ns: float
    origin_timestamp_ns: Optional[int]
    length: int
    hex_frame: str
    note: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "capture_seq": self.seq_no,
            "path_id": self.path_id,
            "recv_perf_ns": self.recv_perf_ns,
            "recv_wall": self.recv_wall,
            "message_type": self.message_type,
            "message_type_code": self.message_type_code,
            "domain": self.domain,
            "source_clock_id": self.source_clock_id,
            "source_port": self.source_port,
            "sequence_id": self.sequence_id,
            "correction_raw": self.correction_raw,
            "correction_ns": round(self.correction_ns, 6),
            "origin_timestamp_ns": self.origin_timestamp_ns,
            "length": self.length,
            "hex": self.hex_frame,
            "note": self.note,
        }


@dataclass
class PathPairResult:
    """一个配对键在某一条出口路径上的转发与驻留核算结果。"""

    path_id: str
    sync_egress_perf_ns: Optional[int] = None
    sync_egress_wall: Optional[str] = None
    residence_ns: Optional[int] = None
    follow_egress_perf_ns: Optional[int] = None
    follow_egress_wall: Optional[str] = None
    correction_before_raw: Optional[int] = None
    correction_before_ns: Optional[float] = None
    residence_added_ns: Optional[int] = None
    correction_after_raw: Optional[int] = None
    correction_after_ns: Optional[float] = None
    follow_forwarded: bool = False
    follow_not_expected: bool = False  # 配对超时确认缺 Follow: 本路不会再有 Follow 发出
    note: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "path_id": self.path_id,
            "sync_egress_wall": self.sync_egress_wall,
            "sync_egress_perf_ns": self.sync_egress_perf_ns,
            "residence_ns": self.residence_ns,
            "residence_ms": (round(self.residence_ns / 1e6, 6) if self.residence_ns is not None else None),
            "follow_egress_wall": self.follow_egress_wall,
            "follow_egress_perf_ns": self.follow_egress_perf_ns,
            "correction_before_ns": (
                round(self.correction_before_ns, 6) if self.correction_before_ns is not None else None
            ),
            "residence_added_ns": self.residence_added_ns,
            "correction_after_ns": (
                round(self.correction_after_ns, 6) if self.correction_after_ns is not None else None
            ),
            "correction_after_raw": self.correction_after_raw,
            "follow_forwarded": self.follow_forwarded,
            "follow_not_expected": self.follow_not_expected,
            "note": self.note,
        }


@dataclass
class PairRecord:
    key: PairKey
    created_wall: str
    created_perf_ns: int
    sync_ingress_perf_ns: Optional[int] = None
    sync_ingress_wall: Optional[str] = None
    follow_ingress_perf_ns: Optional[int] = None
    follow_ingress_wall: Optional[str] = None
    order: Optional[str] = None  # sync-first | follow-first
    status: str = "pending"  # awaiting-follow | awaiting-sync | paired | timeout
    missing: Optional[str] = None  # follow | sync
    paired_wall: Optional[str] = None
    timeout_s: float = 2.0
    sync_summary: Optional[dict] = None
    follow_summary: Optional[dict] = None
    follow_msg: Optional[PtpMessage] = None  # 保留原始 Follow_Up 帧, 供先到缓存/超时处理
    paths: dict[str, PathPairResult] = field(default_factory=dict)
    watchdog_task: Any = None  # asyncio.Task, 不序列化
    retired: bool = False  # 已退出查询历史; 仍供在途转发核算, 回收前不得参与新配对
    reclaimed: bool = False  # 已最终回收(配对与两路转发均结束)
    retired_wall: Optional[str] = None
    evict_seq: int = 0  # 退出历史的序号(同一淘汰批次内按创建先后排序)

    def is_terminal(self) -> bool:
        """配对已结束: 已配对, 或已超时记缺帧。"""
        return self.status in ("paired", "timeout")

    def all_paths_forwarded(self) -> bool:
        """每条出口路径上需要发的帧都已发完(Follow 已发, 或已确认不会再有 Follow)。"""
        return bool(self.paths) and all(
            p.follow_forwarded or p.follow_egress_perf_ns is not None or p.follow_not_expected
            for p in self.paths.values()
        )

    def ready_to_reclaim(self) -> bool:
        """退出历史后, 配对与两路转发都结束即可回收。"""
        return self.retired and self.is_terminal() and self.all_paths_forwarded()

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key.to_dict(),
            "created_wall": self.created_wall,
            "sync_ingress_wall": self.sync_ingress_wall,
            "follow_ingress_wall": self.follow_ingress_wall,
            "order": self.order,
            "status": self.status,
            "missing": self.missing,
            "paired_wall": self.paired_wall,
            "timeout_s": self.timeout_s,
            "sync": self.sync_summary,
            "follow_up": self.follow_summary,
            "paths": [self.paths[p].to_dict() for p in sorted(self.paths)],
        }


@dataclass
class Event:
    seq: int
    wall: str
    kind: str
    message: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"seq": self.seq, "wall": self.wall, "kind": self.kind, "message": self.message, "data": self.data}


class JsonlAuditLog:
    def __init__(self, path: str):
        self.path = path
        self._fh = None
        if path:
            p = Path(path)
            p.parent.mkdir(parents=True, exist_ok=True)
            self._fh = p.open("a", encoding="utf-8")

    def write(self, kind: str, message: str, **data: Any) -> None:
        if self._fh is None:
            return
        try:
            self._fh.write(json.dumps({"wall": wall_now(), "kind": kind, "message": message, "data": data},
                                      ensure_ascii=False) + "\n")
            self._fh.flush()
        except OSError:
            pass

    def close(self) -> None:
        if self._fh is not None:
            try:
                self._fh.close()
            except OSError:
                pass


class Store:
    def __init__(self, settings: Any):
        self.settings = settings
        # pairs 同时容纳"查询历史"与"已退出历史但在途转发尚未结束"的记录;
        # 是否可被配对查询以 PairRecord.retired 区分, 而不是直接删除记录。
        self.pairs: dict[str, PairRecord] = {}
        # 仅保留仍在查询历史中的键(旧 -> 新); 淘汰只在这里做, 不用 deque maxlen 隐式丢键
        self.pair_order: Deque[str] = deque()
        # 已退出查询历史的记录(键 -> 记录), 供在途 worker 核算; 回收后删除
        self.retired: dict[str, PairRecord] = {}
        self._evict_seq = 0
        self.captured: dict[str, Deque[CapturedPacket]] = {
            pc.path_id: deque(maxlen=settings.captured_per_path) for pc in settings.paths
        }
        self.events: Deque[Event] = deque(maxlen=500)
        self.audit = JsonlAuditLog(settings.event_log_path)
        self._event_seq = 0
        self._capture_seq = {pc.path_id: 0 for pc in settings.paths}
        self.auto_seq = 0
        self.stats = {
            "ingress_sync": 0,
            "ingress_follow_up": 0,
            "parse_errors": 0,
            "paired": 0,
            "timeout": 0,
            "egress_sync": 0,
            "egress_follow_up": 0,
            "egress_errors": 0,
            "captured": 0,
            "pair_retired": 0,
            "pair_reclaimed": 0,
        }

    # ---- events / audit -------------------------------------------------
    def add_event(self, kind: str, message: str, **data: Any) -> Event:
        self._event_seq += 1
        ev = Event(self._event_seq, wall_now(), kind, message, data)
        self.events.append(ev)
        self.audit.write(kind, message, **data)
        return ev

    # ---- pairs ----------------------------------------------------------
    def get_pair(self, key: PairKey) -> Optional[PairRecord]:
        """配对查询: 只返回仍在查询历史中的记录; 已退出历史的不再参与查询/新配对。"""
        rec = self.pairs.get(str(key))
        if rec is None or rec.retired or rec.reclaimed:
            return None
        return rec

    def find_record(self, key_str: str) -> Optional[PairRecord]:
        """按键取记录(含已退出历史、等待回收的); 仅供引擎内部转发核算使用。"""
        return self.pairs.get(key_str)

    def get_or_create_pair(self, key: PairKey) -> PairRecord:
        kid = str(key)
        rec = self.pairs.get(kid)
        if rec is not None and not rec.retired and not rec.reclaimed:
            return rec
        if rec is not None:
            # 同名键的旧记录已退出历史(在途回收中): 新报文属于新的一轮配对, 旧记录不再复用
            rec = None
        rec = PairRecord(
            key=key,
            created_wall=wall_now(),
            created_perf_ns=perf_now(),
            timeout_s=self.settings.pair_timeout_s,
            paths={pc.path_id: PathPairResult(pc.path_id) for pc in self.settings.paths},
        )
        self.pairs[kid] = rec
        self.pair_order.append(kid)
        self._evict_pairs()
        return rec

    def _evict_pairs(self) -> None:
        """查询历史只保留最近创建的 PAIRS_KEEP 条; 超出的记录退出历史但暂不销毁。

        退出历史的记录:
          * 不再被 get_pair / list_pairs 查到, 也不参与新配对;
          * 看门狗继续运行, 另一帧在原期限内到达仍照常配对, 逾期照记缺帧;
          * 在途的两路 worker 仍可凭键找到它做驻留修正;
          * 配对与两路转发都结束后由 reclaim_retired() 回收。
        """
        while len(self.pair_order) > self.settings.pairs_keep:
            old = self.pair_order.popleft()
            rec = self.pairs.get(old)
            if rec is None or rec.retired:
                continue
            rec.retired = True
            rec.retired_wall = wall_now()
            self._evict_seq += 1
            rec.evict_seq = self._evict_seq
            self.retired[old] = rec
            self.stats["pair_retired"] += 1
            self.add_event(
                "pair-retired",
                f"配对记录退出查询历史(保留上限 {self.settings.pairs_keep}): {old}, "
                f"状态={rec.status}; 在途转发与配对看门狗继续有效, 完成后回收",
                key=old,
                status=rec.status,
            )

    def list_pairs(self, limit: int = 100, status: Optional[str] = None) -> list[PairRecord]:
        ids = list(self.pair_order)  # 旧 -> 新(仅查询历史中的键)
        ids.reverse()  # 新 -> 旧
        out: list[PairRecord] = []
        for kid in ids:
            rec = self.pairs.get(kid)
            if rec is None or rec.retired:
                continue
            if status and rec.status != status:
                continue
            out.append(rec)
            if len(out) >= limit:
                break
        return out

    def list_retired(self) -> list[PairRecord]:
        """已退出历史、等待在途工作结束后回收的记录(按淘汰先后)。"""
        return sorted(self.retired.values(), key=lambda r: r.evict_seq)

    def reclaim_retired(self) -> list[str]:
        """回收已结束的退出历史记录: 配对已结束且两路转发都完成。

        返回本次实际回收的键列表。回收时取消残留看门狗(正常已在配对/超时后置空)。
        """
        reclaimed: list[str] = []
        for kid, rec in list(self.retired.items()):
            if not rec.ready_to_reclaim():
                continue
            if rec.watchdog_task is not None:
                rec.watchdog_task.cancel()
                rec.watchdog_task = None
            rec.reclaimed = True
            self.retired.pop(kid, None)
            # 最后一个同名键才从总表删除, 避免删掉重新创建的新记录
            if self.pairs.get(kid) is rec:
                self.pairs.pop(kid, None)
            self.stats["pair_reclaimed"] += 1
            reclaimed.append(kid)
            self.add_event(
                "pair-reclaimed",
                f"退出历史的配对记录已回收(配对与两路转发均结束): {kid}",
                key=kid,
                status=rec.status,
            )
        return reclaimed

    # ---- captures -------------------------------------------------------
    def add_capture(self, path_id: str, msg: PtpMessage, note: Optional[str] = None) -> CapturedPacket:
        self._capture_seq[path_id] += 1
        cap = CapturedPacket(
            seq_no=self._capture_seq[path_id],
            path_id=path_id,
            recv_perf_ns=perf_now(),
            recv_wall=wall_now(),
            message_type=msg.message_type_name,
            message_type_code=msg.message_type,
            domain=msg.domain,
            source_clock_id=msg.clock_id,
            source_port=msg.source_port,
            sequence_id=msg.sequence_id,
            correction_raw=msg.correction_raw,
            correction_ns=msg.correction_ns,
            origin_timestamp_ns=(
                msg.origin_seconds * 1_000_000_000 + msg.origin_nanos
                if msg.origin_seconds is not None and msg.origin_nanos is not None
                else None
            ),
            length=len(msg.raw),
            hex_frame=msg.raw.hex(),
            note=note,
        )
        self.captured[path_id].append(cap)
        self.stats["captured"] += 1
        return cap

    def list_captured(self, path_id: str, limit: int = 100, sequence_id: Optional[int] = None) -> list[CapturedPacket]:
        buf = self.captured.get(path_id)
        if buf is None:
            return []
        items = list(buf)
        if sequence_id is not None:
            items = [c for c in items if c.sequence_id == sequence_id]
        items.reverse()  # 最新在前
        return items[:limit]

    # ---- reset ----------------------------------------------------------
    def reset(self) -> None:
        for rec in self.pairs.values():
            if rec.watchdog_task is not None:
                rec.watchdog_task.cancel()
        self.pairs.clear()
        self.pair_order.clear()
        self.retired.clear()
        for buf in self.captured.values():
            buf.clear()
        self.events.clear()
        self._event_seq = 0
        self._capture_seq = {pid: 0 for pid in self._capture_seq}
        self.auto_seq = 0
        for k in self.stats:
            self.stats[k] = 0
        self.add_event("reset", "运行态记录已清空(保留端口/暂缓/延迟配置)")
