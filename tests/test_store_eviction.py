"""Store 配对历史淘汰与回收的单元测试(不依赖网络)。"""

import unittest

from app.config import PathConfig, Settings
from app.ptp import PairKey
from app.store import Store


def make_settings(pairs_keep: int = 3) -> Settings:
    return Settings(
        http_host="127.0.0.1",
        http_port=0,
        ingress_bind="127.0.0.1",
        ingress_port=0,
        ingress_target_host="127.0.0.1",
        pair_timeout_s=2.0,
        timeout_action="drop",
        event_log_path="",
        captured_per_path=50,
        pairs_keep=pairs_keep,
        paths=(
            PathConfig("path-a", "A路", "127.0.0.1", 0, 0),
            PathConfig("path-b", "B路", "127.0.0.1", 0, 0),
        ),
    )


def key(seq: int) -> PairKey:
    return PairKey(0, "020000fffe000001", 1, seq)


class StoreEvictionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = Store(make_settings())

    def test_query_history_keeps_only_recent_records(self) -> None:
        recs = [self.store.get_or_create_pair(key(i)) for i in range(5)]
        # 查询历史严格只有最近 3 条, 且按新 -> 旧返回
        visible = self.store.list_pairs(limit=100)
        self.assertEqual([r.key.sequence_id for r in visible], [4, 3, 2])
        # 最早两条退出查询但对象未销毁
        self.assertIsNone(self.store.get_pair(key(0)))
        self.assertIsNone(self.store.get_pair(key(1)))
        self.assertTrue(self.store.find_record(str(key(0))).retired)
        self.assertEqual(sorted(r.key.sequence_id for r in self.store.list_retired()), [0, 1])
        self.assertEqual(self.store.stats["pair_retired"], 2)
        self.assertEqual(len(self.store.pair_order), 3)

    def test_retired_record_reclaimed_only_after_pairing_and_forwarding(self) -> None:
        rec = self.store.get_or_create_pair(key(7))
        # 写满历史把 rec 挤出去
        for i in range(1, 5):
            self.store.get_or_create_pair(key(7 + i))
        self.assertTrue(rec.retired)
        # 未终结: 不回收
        self.assertEqual(self.store.reclaim_retired(), [])
        # 配对终结但两路 Follow 未发: 仍不回收
        rec.status = "paired"
        self.assertEqual(self.store.reclaim_retired(), [])
        # 两路都转发完成后才回收
        for pr in rec.paths.values():
            pr.follow_forwarded = True
        reclaimed = self.store.reclaim_retired()
        self.assertEqual(reclaimed, [str(key(7))])
        self.assertIsNone(self.store.find_record(str(key(7))))
        self.assertEqual(self.store.stats["pair_reclaimed"], 1)
        self.assertNotIn(str(key(7)), self.store.retired)

    def test_timeout_record_without_follow_is_reclaimable(self) -> None:
        rec = self.store.get_or_create_pair(key(9))
        for i in range(1, 5):
            self.store.get_or_create_pair(key(9 + i))
        # 缺 Follow 的超时: 看门狗会把各路标记为 follow_not_expected, 终结即满足回收条件
        rec.status = "timeout"
        rec.missing = "follow"
        self.assertEqual(rec.all_paths_forwarded(), False)
        for pr in rec.paths.values():
            pr.follow_not_expected = True
        self.assertEqual(rec.all_paths_forwarded(), True)
        self.assertEqual(self.store.reclaim_retired(), [str(key(9))])

    def test_reset_clears_retired(self) -> None:
        for i in range(6):
            self.store.get_or_create_pair(key(20 + i))
        self.assertGreater(len(self.store.retired), 0)
        self.store.reset()
        self.assertEqual(self.store.pairs, {})
        self.assertEqual(self.store.retired, {})
        self.assertEqual(len(self.store.pair_order), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
