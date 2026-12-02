"""引擎级测试: 真实 asyncio UDP 环回 + 两路队列/配对/暂缓/延迟/超时。

所有端口由内核分配(端口 0), 不依赖 Docker 或外部服务。
"""

from __future__ import annotations

import asyncio
import socket
import time
import unittest

from app.config import PathConfig, Settings
from app.engine import TransparentClock
from app.ptp import PairKey, build_follow_up, build_sync


def make_settings(pair_timeout_s: float = 0.5, pairs_keep: int = 500) -> Settings:
    return Settings(
        http_host="127.0.0.1",
        http_port=0,
        ingress_bind="127.0.0.1",
        ingress_port=0,
        ingress_target_host="127.0.0.1",
        pair_timeout_s=pair_timeout_s,
        timeout_action="drop",
        event_log_path="",
        captured_per_path=300,
        pairs_keep=pairs_keep,
        paths=(
            PathConfig("path-a", "A路", "127.0.0.1", 0, 0),
            PathConfig("path-b", "B路", "127.0.0.1", 0, 0),
        ),
    )


async def wait_until(pred, timeout: float = 6.0, interval: float = 0.02) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
    return pred()


class EngineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = make_settings()
        self.engine = TransparentClock(self.settings)
        await self.engine.start()
        self.clock = "020000fffe000001"
        self.key = lambda seq: PairKey(0, self.clock, 1, seq)  # noqa: E731

    async def asyncTearDown(self) -> None:
        await self.engine.stop()

    def _rec(self, seq: int):
        return self.engine.store.get_pair(self.key(seq))

    async def _wait_status(self, seq: int, status: str, timeout: float = 6.0):
        def pred() -> bool:
            rec = self._rec(seq)
            return rec is not None and rec.status == status
        ok = await wait_until(pred, timeout=timeout)
        rec = self._rec(seq)
        self.assertTrue(ok, f"seq={seq} 等待状态 {status} 超时, 当前={rec.status if rec else None}")
        return rec

    async def _wait_paired(self, seq: int, timeout: float = 6.0):
        return await self._wait_status(seq, "paired", timeout=timeout)

    async def _wait_caps(self, path_id: str, seq: int, types: list[str], timeout: float = 6.0):
        def pred() -> bool:
            caps = list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))
            return [c.message_type for c in caps] == types
        self.assertTrue(await wait_until(pred, timeout),
                        f"{path_id} seq={seq} 实收未达 {types}: "
                        f"{[c.message_type for c in self.engine.store.list_captured(path_id, sequence_id=seq)]}")
        return list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))

    # ------------------------------------------------------------------ tests
    async def test_01_sync_first_correction_chain(self) -> None:
        seq = 1001
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10, correction_ns=2500.0)
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "sync-first")
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])
            pr = rec.paths[pid]
            self.assertIsNotNone(pr.residence_ns)
            self.assertLess(pr.residence_ns, 100_000_000)  # 无人工延迟 < 100ms
            # 新修正 = 原修正 + 驻留(定点 raw 精确关系)
            self.assertEqual(pr.correction_after_raw,
                             pr.correction_before_raw + pr.residence_ns * 65536)
            # 下游实测 Follow 修正值与引擎核算一致
            follow_cap = [c for c in caps if c.message_type == "Follow_Up"][0]
            self.assertAlmostEqual(follow_cap.correction_ns, pr.correction_after_ns, places=3)
            self.assertAlmostEqual(follow_cap.correction_ns, 2500.0 + pr.residence_ns, places=3)

    async def test_02_follow_first_reorder(self) -> None:
        seq = 1002
        await self.engine.inject_burst(order="follow-first", gap_ms=25, sequence_id=seq)
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "follow-first")
        kinds = {e.kind for e in self.engine.store.events}
        self.assertIn("follow-buffered", kinds)
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])
            self.assertEqual([c.message_type for c in caps], ["Sync", "Follow_Up"])
            pr = rec.paths[pid]
            self.assertTrue(pr.follow_forwarded)
            self.assertGreater(pr.correction_after_ns, 0.0)  # 驻留已补入

    async def test_03_sync_only_timeout_records_missing_follow(self) -> None:
        seq = 1003
        await self.engine.inject_single("sync", sequence_id=seq)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "follow")
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync"], timeout=3.0)
            self.assertEqual(len(caps), 1)

    async def test_04_follow_only_timeout_drops_orphan(self) -> None:
        seq = 1004
        await self.engine.inject_single("follow", sequence_id=seq, correction_ns=777.0)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "sync")
        await asyncio.sleep(0.2)
        for pid in ("path-a", "path-b"):
            self.assertEqual(self.engine.store.list_captured(pid, sequence_id=seq), [])
            self.assertFalse(rec.paths[pid].follow_forwarded)

    async def test_05_hold_one_path_other_keeps_forwarding(self) -> None:
        seq = 1005
        self.engine.set_held("path-b", True)
        await asyncio.sleep(0.1)
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10)
        rec = await self._wait_paired(seq)
        # A 路照常收齐
        caps_a = await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
        self.assertEqual(len(caps_a), 2)
        # B 路持续暂缓约 0.35s: 零实收且 Sync 未出口
        await asyncio.sleep(0.35)
        self.assertEqual(self.engine.store.list_captured("path-b", sequence_id=seq), [])
        self.assertIsNone(rec.paths["path-b"].sync_egress_perf_ns)
        self.assertIsNotNone(rec.paths["path-a"].residence_ns)
        self.assertLess(rec.paths["path-a"].residence_ns, 100_000_000)
        # 恢复后 B 补出, 驻留包含暂缓时长
        self.engine.set_held("path-b", False)
        caps_b = await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"], timeout=6.0)
        self.assertEqual([c.message_type for c in caps_b], ["Sync", "Follow_Up"])
        self.assertGreaterEqual(rec.paths["path-b"].residence_ns, 250_000_000)
        self.engine.set_held("path-b", False)

    async def test_06_single_port_delay_is_counted_in_residence(self) -> None:
        seq = 1006
        self.engine.set_delay_ms("path-a", 80)
        try:
            await self.engine.inject_burst(sequence_id=seq, gap_ms=10)
            rec = await self._wait_paired(seq)
            await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
            await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"])
            pa = rec.paths["path-a"]
            pb = rec.paths["path-b"]
            self.assertGreaterEqual(pa.residence_ns, 70_000_000)
            self.assertLess(pa.residence_ns, 500_000_000)
            self.assertLess(pb.residence_ns, 150_000_000)
            self.assertGreater(pa.residence_ns - pb.residence_ns, 50_000_000)
        finally:
            self.engine.set_delay_ms("path-a", 0)

    async def test_07_external_udp_socket_ingress(self) -> None:
        """用测试侧独立 UDP socket 直接打引擎入站口(跨 socket 真实 UDP)。"""
        seq = 1007
        addr = self.engine._ingress_addr
        self.assertIsNotNone(addr)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.sendto(build_sync(sequence_id=seq), addr)
            await asyncio.sleep(0.05)
            sock.sendto(build_follow_up(sequence_id=seq, correction_ns=12.0), addr)
        finally:
            sock.close()
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "sync-first")
        for pid in ("path-a", "path-b"):
            await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])

    async def test_08_reset_clears_runtime(self) -> None:
        seq = 1008
        await self.engine.inject_burst(sequence_id=seq)
        await self._wait_paired(seq)
        self.engine.reset_runtime()
        self.assertEqual(len(self.engine.store.pairs), 0)
        for pid in ("path-a", "path-b"):
            self.assertEqual(len(self.engine.store.captured[pid]), 0)
        self.assertEqual(self.engine.store.stats["paired"], 0)
        # reset 后仍可继续服务
        seq2 = 1009
        await self.engine.inject_burst(sequence_id=seq2)
        await self._wait_paired(seq2)

    async def test_09_eviction_keeps_recent_pairs_and_hides_retired(self) -> None:
        """查询历史只保留最近 PAIRS_KEEP 条; 退出历史的记录不再进入查询, 但不被销毁。"""
        engine = TransparentClock(make_settings(pairs_keep=3))
        await engine.start()
        try:
            # 暂缓 B 路: 退出历史的记录因 B 路在途而保留在 retired 中, 可稳定观测
            engine.set_held("path-b", True)
            await asyncio.sleep(0.1)
            for seq in range(1100, 1105):
                await engine.inject_burst(sequence_id=seq, gap_ms=2)
                await asyncio.sleep(0.03)
            await asyncio.sleep(0.2)
            # 查询面只看见最近 3 条(新 -> 旧)
            visible = [r.key.sequence_id for r in engine.store.list_pairs(limit=100)]
            self.assertEqual(visible, [1104, 1103, 1102])
            self.assertIsNone(engine.store.get_pair(self.key(1100)))
            # 旧记录退出历史后仍可被内部转发核算找到(含驻留核算所需的全部状态)
            retired_ids = sorted(r.key.sequence_id for r in engine.store.list_retired())
            self.assertEqual(retired_ids, [1100, 1101])
            for seq in (1100, 1101):
                rec = engine.store.find_record(str(self.key(seq)))
                self.assertIsNotNone(rec)
                self.assertTrue(rec.retired)
                self.assertFalse(rec.reclaimed)
            self.assertGreaterEqual(engine.store.stats["pair_retired"], 2)
            self.assertIn("pair-retired", {e.kind for e in engine.store.events})
            # 恢复 B 路: 在途转发结束后退出历史的记录被回收, 查询历史仍只剩最近 3 条
            engine.set_held("path-b", False)
            await wait_until(lambda: engine.store.retired == {})
            self.assertIsNone(engine.store.find_record(str(self.key(1100))))
            self.assertGreaterEqual(engine.store.stats["pair_reclaimed"], 2)
            self.assertEqual(
                [r.key.sequence_id for r in engine.store.list_pairs(limit=100)],
                [1104, 1103, 1102],
            )
            self.assertIn("pair-reclaimed", {e.kind for e in engine.store.events})
        finally:
            await engine.stop()

    async def test_10_evicted_held_path_follow_still_gets_residence(self) -> None:
        """一路暂缓期间历史写满: 恢复后旧 Follow_Up 仍按本路 Sync 驻留修正, 另一路照常。"""
        engine = TransparentClock(make_settings(pairs_keep=3))
        await engine.start()
        try:
            engine.set_held("path-b", True)
            await asyncio.sleep(0.1)
            seqs = list(range(1200, 1205))  # keep=3 -> 1200/1201/1202 退出查询历史
            for seq in seqs:
                await engine.inject_burst(sequence_id=seq, gap_ms=3, correction_ns=100.0)
                await asyncio.sleep(0.04)
            await asyncio.sleep(0.3)  # A 路全部 drain
            # A 路(未暂缓)在 B 暂缓期间照常转发, 且修正链完整(原修正 100ns + 驻留)
            for seq in seqs:
                caps_a = await self._wait_caps_on(engine, "path-a", seq, ["Sync", "Follow_Up"])
                follow = caps_a[-1]
                self.assertEqual(follow.message_type, "Follow_Up")
                self.assertGreater(follow.correction_ns, 100.0)
                rec_a = engine.store.find_record(str(self.key(seq)))
                if rec_a is not None:
                    pa = rec_a.paths["path-a"]
                    self.assertAlmostEqual(follow.correction_ns, pa.correction_after_ns, places=3)
            # 被淘汰记录确实已退出查询历史
            self.assertIsNone(engine.store.get_pair(self.key(seqs[0])))
            self.assertTrue(engine.store.find_record(str(self.key(seqs[0]))).retired)
            engine.set_held("path-b", False)
            for seq in seqs:
                caps_b = await self._wait_caps_on(engine, "path-b", seq, ["Sync", "Follow_Up"])
                # 关键断言: 恢复后补出的旧 Follow_Up 绝不能原样发出(漏加驻留)
                self.assertGreater(caps_b[-1].correction_ns, 100.0)
                rec = engine.store.find_record(str(self.key(seq)))
                if rec is not None:  # 可能已被回收
                    pb = rec.paths["path-b"]
                    self.assertTrue(pb.follow_forwarded)
                    self.assertEqual(pb.correction_after_raw,
                                     pb.correction_before_raw + pb.residence_ns * 65536)
            await wait_until(lambda: all(
                engine.store.find_record(str(self.key(s))) is None for s in seqs[:3]))
        finally:
            await engine.stop()

    async def test_11_retired_record_late_frame_pairs_and_overdue_records_missing(self) -> None:
        """退出历史后: 另一帧在原期限内到达照常配对; 逾期在事件中记缺帧。"""
        engine = TransparentClock(make_settings(pair_timeout_s=0.5, pairs_keep=3))
        await engine.start()
        try:
            # (a) 只发 Sync, 记录被挤出查询历史; 期限内迟到的 Follow_Up 仍配对
            seq = 1300
            await engine.inject_single("sync", sequence_id=seq)
            await asyncio.sleep(0.05)
            for i in range(1, 5):
                await engine.inject_burst(sequence_id=seq + i, gap_ms=2)
                await asyncio.sleep(0.03)
            rec = engine.store.find_record(str(self.key(seq)))
            self.assertIsNotNone(rec)
            self.assertTrue(rec.retired)  # 已退出查询历史
            self.assertIsNone(engine.store.get_pair(self.key(seq)))
            await engine.inject_single("follow", sequence_id=seq, correction_ns=100.0)
            await asyncio.sleep(0.2)
            paired = [e for e in engine.store.events
                      if e.kind == "paired" and e.data.get("key") == str(self.key(seq))]
            self.assertTrue(paired and paired[-1].data.get("retired") is True)
            for pid in ("path-a", "path-b"):
                caps = await self._wait_caps_on(engine, pid, seq, ["Sync", "Follow_Up"])
                self.assertGreater(caps[-1].correction_ns, 100.0)  # 迟到配对也补了驻留
            await wait_until(lambda: engine.store.find_record(str(self.key(seq))) is None)

            # (b) 彻底缺席另一帧: 退出历史不影响看门狗, 逾期仍记 missing
            seq2 = 1400
            await engine.inject_single("sync", sequence_id=seq2)
            await asyncio.sleep(0.05)
            for i in range(1, 5):
                await engine.inject_burst(sequence_id=seq2 + i, gap_ms=2)
                await asyncio.sleep(0.03)
            self.assertTrue(engine.store.find_record(str(self.key(seq2))).retired)

            def timed_out_event() -> bool:
                return bool([
                    e for e in engine.store.events
                    if e.kind == "pair-timeout" and e.data.get("key") == str(self.key(seq2))
                ])

            self.assertTrue(await wait_until(timed_out_event, timeout=3.0))
            ev = [e for e in engine.store.events
                  if e.kind == "pair-timeout" and e.data.get("key") == str(self.key(seq2))]
            self.assertTrue(ev and ev[-1].data.get("missing") == "follow")
            # 缺 Follow 的超时记录在事件记录后即可回收(本路不会再有 Follow)
            await wait_until(lambda: engine.store.find_record(str(self.key(seq2))) is None, timeout=3.0)
        finally:
            await engine.stop()

    async def _wait_caps_on(self, engine: TransparentClock, path_id: str, seq: int,
                            types: list[str], timeout: float = 6.0):
        def pred() -> bool:
            caps = list(reversed(engine.store.list_captured(path_id, sequence_id=seq)))
            return [c.message_type for c in caps] == types
        self.assertTrue(await wait_until(pred, timeout),
                        f"{path_id} seq={seq} 实收未达 {types}")
        return list(reversed(engine.store.list_captured(path_id, sequence_id=seq)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
