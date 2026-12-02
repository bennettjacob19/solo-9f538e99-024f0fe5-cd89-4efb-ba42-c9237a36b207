#!/usr/bin/env python3
"""小保留上限(PAIRS_KEEP)专项演示: 配对历史淘汰、缺帧记录与两路 UDP 实收。

对正在运行的演练台(建议用 docker-compose.demo.yml, PAIRS_KEEP=8)执行四组动作并断言:

  D1 历史淘汰   : 连续注入 > PAIRS_KEEP 对, 核对查询历史只剩最近 K 条,
                  最早的记录产生 pair-retired 事件、不进 /api/pairs 查询
  D2 期限内补帧 : 先注入一对中较早的一帧并等其退出历史, 在配对超时前补发另一帧,
                  退出历史的记录仍照常配对, 两路 UDP 实收且 Follow 已加驻留
  D3 逾期缺帧   : 只发 Sync 并等其退出历史, 超过配对期限后产生 pair-timeout/missing=follow
  D4 暂缓恢复   : hold B 路并连续发包写满历史, A 路照常实收; resume 后 B 补出,
                  被淘汰记录的旧 Follow_Up 仍带本路驻留(绝不原样发出), 完成后 pair-reclaimed

只用标准库; 输出人类可读结果 + JSON 报告; 任一断言失败退出码 1。

用法:
  python scripts/run_eviction_demo.py --base-url http://127.0.0.1:8000 \
      --report data/verify-report-demo.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Optional


class DemoRunner:
    def __init__(self, base_url: str, report_path: Path):
        self.base_url = base_url.rstrip("/")
        self.report_path = report_path
        self.checks: list[dict[str, Any]] = []
        self.scenarios: dict[str, Any] = {}

    # ------------------------------------------------------------ http
    def request(self, method: str, path: str, body: Optional[dict] = None, timeout: float = 15) -> Any:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(f"HTTP {exc.code} {method} {path}: {detail[:400]}") from exc

    def get(self, path: str) -> Any:
        return self.request("GET", path)

    def post(self, path: str, body: Optional[dict] = None) -> Any:
        return self.request("POST", path, body if body is not None else {})

    def put(self, path: str, body: dict) -> Any:
        return self.request("PUT", path, body)

    def check(self, name: str, ok: bool, detail: str = "", **metrics: Any) -> bool:
        rec = {"name": name, "ok": bool(ok), "detail": detail, "metrics": metrics}
        self.checks.append(rec)
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
        return bool(ok)

    def wait_until(self, pred: Callable[[], bool], timeout: float = 10.0, interval: float = 0.15) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if pred():
                    return True
            except Exception:
                pass
            time.sleep(interval)
        try:
            return pred()
        except Exception:
            return False

    def wait_health(self, timeout: float = 30.0) -> bool:
        return self.wait_until(
            lambda: self.get("/healthz").get("status") == "ok", timeout=timeout, interval=0.5
        )

    # ------------------------------------------------------------ helpers
    def pair(self, seq: int) -> Optional[dict]:
        try:
            return self.get(f"/api/pair?sequence_id={seq}")
        except RuntimeError:
            return None

    def captured(self, path_id: str, seq: int) -> list[dict]:
        r = self.get(f"/api/paths/{path_id}/captured?limit=200&sequence_id={seq}")
        return list(reversed(r["packets"]))  # 时间正序

    def wait_captured_types(self, path_id: str, seq: int, types: list[str], timeout: float = 10.0) -> list[dict]:
        ok = self.wait_until(
            lambda: [c["message_type"] for c in self.captured(path_id, seq)] == types, timeout=timeout
        )
        caps = self.captured(path_id, seq)
        if not ok:
            raise RuntimeError(f"{path_id} seq={seq} 实收 {[c['message_type'] for c in caps]} != {types}")
        return caps

    def events(self, kind: Optional[str] = None, limit: int = 400) -> list[dict]:
        suffix = f"&kind={kind}" if kind else ""
        return self.get(f"/api/events?limit={limit}{suffix}")["events"]

    def events_for(self, kind: str, seq: int) -> list[dict]:
        token = f"seq{seq}"
        return [e for e in self.events(kind) if e.get("data", {}).get("key", "").endswith(token)]

    def wait_path_drained(self, path_id: str, timeout: float = 30.0) -> bool:
        suffix = "/api/paths"
        def pred() -> bool:
            for p in self.get(suffix)["paths"]:
                if p["path_id"] == path_id:
                    return p["queue_depth"] == 0
            return False
        return self.wait_until(pred, timeout=timeout, interval=0.25)

    # ------------------------------------------------------------ scenarios
    def run(self) -> int:
        print(f"== 小保留上限演示目标: {self.base_url} ==")
        if not self.wait_health():
            print("服务健康检查失败, 请先启动演练台(docker compose -f docker-compose.yml "
                  "-f docker-compose.demo.yml up --build)")
            return 2
        cfg = self.get("/api/config")
        keep = int(cfg.get("pairs_keep") or 0)
        timeout_s = float(cfg.get("pair_timeout_s") or 2.0)
        print(f"   healthz ok; PAIRS_KEEP={keep}, pair_timeout_s={timeout_s}")
        if keep <= 0 or keep > 64:
            print(f"   提示: 当前 PAIRS_KEEP={keep} 偏大, 建议用 docker-compose.demo.yml(=8) 观察淘汰")
        keep = max(keep, 1)

        self.post("/api/reset")
        self.put("/api/config", {"pair_timeout_s": timeout_s, "timeout_action": "drop"})
        self.post("/api/paths/path-a/control", {"held": False, "delay_ms": 0})
        self.post("/api/paths/path-b/control", {"held": False, "delay_ms": 0})
        time.sleep(0.2)

        self.scenarios["D1_history_eviction"] = self.d1_eviction(keep)
        self.scenarios["D2_late_frame_within_deadline"] = self.d2_late_pair(keep)
        self.scenarios["D3_overdue_missing_frame"] = self.d3_missing(keep)
        self.scenarios["D4_hold_resume_after_eviction"] = self.d4_hold_resume(keep)

        self.write_report()
        failed = [c for c in self.checks if not c["ok"]]
        print(f"\n== 汇总: {len(self.checks) - len(failed)}/{len(self.checks)} 项断言通过 ==")
        if failed:
            for c in failed:
                print(f"  FAIL: {c['name']} -- {c['detail']}")
            return 1
        print("小保留上限演示全部通过。报告: " + str(self.report_path))
        return 0

    def d1_eviction(self, keep: int) -> dict:
        print("\n== D1 历史淘汰: 连续注入超过保留上限, 查询只留最近 K 条 ==")
        base = 3000
        total = keep + 4
        for i in range(total):
            self.post("/api/drill/burst", {"order": "sync-first", "sequence_id": base + i,
                                           "gap_ms": 5, "correction_ns": 100.0})
        oldest = base
        newest = base + total - 1
        # 等最早记录出现 pair-retired 事件
        self.wait_until(lambda: bool(self.events_for("pair-retired", oldest)), timeout=10)
        visible = self.get("/api/pairs?limit=2000")["pairs"]
        visible_seqs = [p["key"]["sequence_id"] for p in visible]
        retired_ev = self.events_for("pair-retired", oldest)
        # 最早记录查询不到(已退出历史)
        self.check("D1 最早记录已退出查询历史(/api/pair 404)", self.pair(oldest) is None,
                   f"seq={oldest}")
        self.check("D1 查询历史条数不超过 PAIRS_KEEP", len(visible_seqs) <= keep,
                   f"可见 {len(visible_seqs)} 条, keep={keep}")
        self.check("D1 查询历史保留的是最近创建的记录", newest in visible_seqs and oldest not in visible_seqs,
                   f"可见序号={visible_seqs}")
        self.check("D1 产生 pair-retired 事件且不再参与查询", bool(retired_ev),
                   retired_ev[0]["message"][:90] if retired_ev else "无")
        return {"keep": keep, "injected": total, "visible_seqs": visible_seqs}

    def d2_late_pair(self, keep: int) -> dict:
        print("\n== D2 期限内补帧: 记录退出历史后, 另一帧在原期限内到达仍照常配对 ==")
        seq = 3200
        # 只发 Sync, 再用后续流量把它挤出查询历史
        self.post("/api/drill/sync-only", {"sequence_id": seq})
        for i in range(1, keep + 2):
            self.post("/api/drill/burst", {"sequence_id": seq + 100 + i, "gap_ms": 3})
        self.wait_until(lambda: bool(self.events_for("pair-retired", seq)), timeout=10)
        self.check("D2 该 Sync 已退出查询历史", self.pair(seq) is None, f"seq={seq}")
        # 在配对期限内补发 Follow_Up
        self.post("/api/drill/follow-only", {"sequence_id": seq, "correction_ns": 100.0})
        paired = []
        self.wait_until(lambda: bool(self.events_for("paired", seq)), timeout=8)
        paired = self.events_for("paired", seq)
        self.check("D2 退出历史后期限内补帧仍配对成功", bool(paired),
                   paired[0]["message"] if paired else "未配对")
        if paired:
            self.check("D2 配对事件标记发生在退出历史之后(retired=true)",
                       paired[-1].get("data", {}).get("retired") is True)
        udp_ok = True
        for pid in ("path-a", "path-b"):
            caps = self.wait_captured_types(pid, seq, ["Sync", "Follow_Up"])
            follow = caps[-1]
            corrected = follow["correction_ns"] > 100.0  # 原修正 100ns + 驻留
            udp_ok &= corrected
            self.check(f"D2 {pid} UDP 实收 Sync+Follow 且 Follow 已加驻留", corrected,
                       f"下游 correction={follow['correction_ns']}ns")
        return {"seq": seq, "udp_two_paths_corrected": udp_ok}

    def d3_missing(self, keep: int) -> dict:
        print("\n== D3 逾期缺帧: 退出历史不影响看门狗, 逾期在事件中记缺帧 ==")
        seq = 3400
        self.post("/api/drill/sync-only", {"sequence_id": seq})
        for i in range(1, keep + 2):
            self.post("/api/drill/burst", {"sequence_id": seq + 100 + i, "gap_ms": 3})
        self.wait_until(lambda: bool(self.events_for("pair-retired", seq)), timeout=10)
        # 等配对超时(看门狗对退出历史的记录仍生效)
        self.wait_until(lambda: bool(self.events_for("pair-timeout", seq)),
                        timeout=float(self.get("/api/config")["pair_timeout_s"]) + 8.0)
        timeout_ev = self.events_for("pair-timeout", seq)
        ok_event = bool(timeout_ev) and timeout_ev[-1].get("data", {}).get("missing") == "follow"
        self.check("D3 逾期后产生 pair-timeout 且 missing=follow", ok_event,
                   timeout_ev[0]["message"] if timeout_ev else "无超时事件")
        # 缺 Follow: 两路只有 Sync 实收
        for pid in ("path-a", "path-b"):
            caps = self.captured(pid, seq)
            self.check(f"D3 {pid} 仅实收 1 帧 Sync、无 Follow",
                       [c["message_type"] for c in caps] == ["Sync"],
                       f"实收={[c['message_type'] for c in caps]}")
        return {"seq": seq, "timeout_event": bool(timeout_ev)}

    def d4_hold_resume(self, keep: int) -> dict:
        print("\n== D4 暂缓一路 + 历史写满: 恢复后旧 Follow 仍带驻留, 另一路照常 ==")
        seq = 3600
        total = keep + 3
        self.post("/api/paths/path-b/hold", {"held": True})
        time.sleep(0.15)
        for i in range(total):
            self.post("/api/drill/burst", {"sequence_id": seq + i, "gap_ms": 5,
                                           "correction_ns": 100.0})
        oldest = seq
        self.wait_until(lambda: bool(self.events_for("pair-retired", oldest)), timeout=10)
        # A 路在 B 暂缓期间照常两路之一实收
        caps_a = self.wait_captured_types("path-a", oldest, ["Sync", "Follow_Up"])
        self.check("D4 B 暂缓期间 A 路照常 UDP 实收且修正完整",
                   caps_a[-1]["correction_ns"] > 100.0,
                   f"A Follow correction={caps_a[-1]['correction_ns']}ns")
        caps_b_held = self.captured("path-b", oldest)
        self.check("D4 B 暂缓期间零实收(报文积压)", caps_b_held == [],
                   f"B 实收帧数={len(caps_b_held)}")
        self.check("D4 被淘汰记录已退出查询历史", self.pair(oldest) is None)
        # 恢复 B: 旧 Follow_Up 必须带本路驻留, 不能原样发出
        self.post("/api/paths/path-b/resume")
        self.check("D4 恢复后 B 路积压队列最终排空", self.wait_path_drained("path-b", timeout=30),
                   "backlog drained")
        all_corrected = True
        for i in range(total):
            s = seq + i
            caps_b = self.wait_captured_types("path-b", s, ["Sync", "Follow_Up"], timeout=15)
            corrected = caps_b[-1]["correction_ns"] > 100.0
            all_corrected &= corrected
            if not corrected:
                print(f"    seq={s} B 路 Follow correction={caps_b[-1]['correction_ns']} (漏加驻留!)")
        self.check("D4 恢复后全部(含已淘汰)记录的 B 路 Follow 均已加驻留, 无原样发出",
                   all_corrected, f"共 {total} 对")
        # 在途转发结束后退出历史的记录被回收
        self.wait_until(lambda: bool(self.events_for("pair-reclaimed", oldest)), timeout=12)
        reclaim_ev = self.events_for("pair-reclaimed", oldest)
        self.check("D4 配对与两路转发结束后记录被回收(pair-reclaimed)", bool(reclaim_ev),
                   reclaim_ev[0]["message"][:80] if reclaim_ev else "未回收")
        stats = self.get("/healthz")["stats"]
        self.check("D4 统计含 pair_retired/pair_reclaimed 计数",
                   stats.get("pair_retired", 0) > 0 and stats.get("pair_reclaimed", 0) > 0,
                   f"retired={stats.get('pair_retired')}, reclaimed={stats.get('pair_reclaimed')}")
        self.post("/api/paths/path-b/hold", {"held": False})
        return {"seq_base": seq, "pairs": total, "all_b_follow_corrected": all_corrected,
                "stats": {k: stats.get(k) for k in ("pair_retired", "pair_reclaimed")}}

    def write_report(self) -> None:
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        report = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "base_url": self.base_url,
            "config": self.get("/api/config"),
            "total_checks": len(self.checks),
            "passed": sum(1 for c in self.checks if c["ok"]),
            "failed": sum(1 for c in self.checks if not c["ok"]),
            "checks": self.checks,
            "scenarios": self.scenarios,
            "stats": self.get("/healthz")["stats"],
        }
        self.report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告已写入 {self.report_path}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    ap.add_argument("--report", default=os.getenv(
        "REPORT_PATH", str(Path(__file__).resolve().parent.parent / "data" / "verify-report-demo.json")))
    args = ap.parse_args()
    runner = DemoRunner(args.base_url, Path(args.report))
    try:
        return runner.run()
    except Exception as exc:
        print(f"\n演示脚本异常: {type(exc).__name__}: {exc}")
        try:
            runner.write_report()
        except Exception:
            pass
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
