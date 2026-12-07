"""dictblock 测试套件(stdlib unittest)。

覆盖: 并发读写、字典升级后旧块可读、读者缺字典、限流迁移、
冷块去留决策、崩溃恢复(部分替换/进度续跑)、WAL 回放、成本报告。
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dictblock import (
    BlockStore,
    DictUnavailable,
    InvalidBlockId,
    MigrationActiveError,
    RewritePolicy,
    StoreConfig,
    compute_cost_report,
    train_dict,
)
from dictblock.errors import CorruptionError
from dictblock.migration import STATE_DONE, STATE_REWRITING
from dictblock.util import TokenBucket

LOG_TEMPLATES = [
    "2026-12-08T01:{m:02d}:{s:02d}Z INFO  user=u{u} action=login  ip=10.0.{a}.{b} session={x:08x} agent=mozilla/5.0",
    "2026-12-08T01:{m:02d}:{s:02d}Z WARN  user=u{u} action=logout ip=10.0.{a}.{b} session={x:08x} agent=mozilla/5.0",
    "2026-12-08T01:{m:02d}:{s:02d}Z ERROR user=u{u} action=pay    ip=10.0.{a}.{b} session={x:08x} code=insufficient_funds",
]


def log_data(i: int, lines: int = 30) -> bytes:
    """可压缩的日志型数据(字典可显著提速)。"""
    out = []
    for j in range(lines):
        t = LOG_TEMPLATES[(i + j) % len(LOG_TEMPLATES)]
        out.append(t.format(m=(i + j) % 60, s=j % 60, u=1000 + i, a=i % 255, b=j % 255, x=i * 131 + j))
    return "\n".join(out).encode()


def rand_data(n: int = 2048) -> bytes:
    return os.urandom(n)


def fast_config(**kw) -> StoreConfig:
    kw.setdefault("sync_writes", False)
    kw.setdefault("checkpoint_ops", 1000)
    return StoreConfig(**kw)


class TempDirMixin(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dictblock-test-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def open_store(self, **kw):
        return BlockStore.open(self.dir, fast_config(**kw))


# ---------------------------------------------------------------- 工具

class TokenBucketTests(unittest.TestCase):
    def test_burst_then_rate_limited(self):
        b = TokenBucket(rate_per_sec=1000, burst=100)
        t0 = time.monotonic()
        self.assertTrue(b.consume(100))          # 突发立即放行
        self.assertTrue(b.consume(100))          # 需再攒 100 令牌 ≈ 0.1s
        elapsed = time.monotonic() - t0
        self.assertGreaterEqual(elapsed, 0.08)
        self.assertLess(elapsed, 1.0)

    def test_cancel(self):
        b = TokenBucket(rate_per_sec=1, burst=1)
        ev = threading.Event()
        ev.set()
        self.assertFalse(b.consume(10**9, cancel=ev))

    def test_set_rate(self):
        b = TokenBucket(rate_per_sec=1, burst=1)
        b.set_rate(10**9)
        t0 = time.monotonic()
        self.assertTrue(b.consume(1000))
        self.assertLess(time.monotonic() - t0, 1.0)


# ---------------------------------------------------------------- 基本读写

class BasicStoreTests(TempDirMixin):
    def test_put_get_overwrite_delete(self):
        s = self.open_store()
        s.put("a", b"hello")
        self.assertEqual(s.get("a"), b"hello")
        s.put("a", b"world")                    # 覆盖
        self.assertEqual(s.get("a"), b"world")
        self.assertTrue(s.delete("a"))
        with self.assertRaises(KeyError):
            s.get("a")
        self.assertFalse(s.delete("a"))
        s.close()

    def test_invalid_block_id(self):
        s = self.open_store()
        with self.assertRaises(InvalidBlockId):
            s.put("bad/id", b"x")
        with self.assertRaises(InvalidBlockId):
            s.put("", b"x")
        s.close()

    def test_persistence_across_reopen(self):
        s = self.open_store()
        for i in range(50):
            s.put(f"b{i:03d}", log_data(i))
        s.close()
        s2 = self.open_store()
        for i in range(50):
            self.assertEqual(s2.get(f"b{i:03d}"), log_data(i))
        s2.close()

    def test_wal_replay_after_crash(self):
        # sync_writes=True 且永不检查点: 崩溃后全靠 WAL 回放
        s = BlockStore.open(self.dir, StoreConfig(sync_writes=True, checkpoint_ops=10**9))
        for i in range(40):
            s.put(f"b{i:03d}", log_data(i))
        manifest = os.path.join(self.dir, "index", "manifest.json")
        self.assertFalse(os.path.exists(manifest))
        s._simulate_crash()
        s2 = BlockStore.open(self.dir, StoreConfig(sync_writes=True))
        for i in range(40):
            self.assertEqual(s2.get(f"b{i:03d}"), log_data(i))
        s2.close()

    def test_missing_block_file_is_corruption(self):
        s = self.open_store()
        e = s.put("victim", log_data(1))
        s.close()
        os.unlink(os.path.join(self.dir, "blocks", e.file_name))
        with self.assertRaises(CorruptionError):
            BlockStore.open(self.dir, fast_config())

    def test_orphan_files_cleaned_on_open(self):
        s = self.open_store()
        s.put("x", b"v1")
        s.put("x", b"v2")                       # gen0 文件应已被删
        s.close()
        blocks = os.path.join(self.dir, "blocks")
        # 模拟两种"部分替换"残骸: 未删掉的旧文件 + 写完但未入索引的新文件
        for name, payload in [("x.0.blk", b"stale"), ("x.9.blk", b"half-written"), ("ghost.0.blk", b"ghost")]:
            with open(os.path.join(blocks, name), "wb") as f:
                f.write(payload)
        with open(os.path.join(self.dir, "dicts", "d9999.zdict"), "wb") as f:
            f.write(b"orphan-dict")
        s2 = self.open_store()
        self.assertEqual(s2.get("x"), b"v2")
        self.assertEqual(sorted(os.listdir(blocks)), ["x.1.blk"])
        self.assertNotIn("d9999.zdict", os.listdir(os.path.join(self.dir, "dicts")))
        s2.close()


# ---------------------------------------------------------------- 并发

class ConcurrencyTests(TempDirMixin):
    def test_concurrent_writes_and_reads(self):
        s = self.open_store()
        n_writers, per_writer = 4, 60
        expected = {}
        written = []
        lock = threading.Lock()
        stop = threading.Event()
        errors = []

        def writer(w):
            try:
                for i in range(per_writer):
                    bid = f"w{w}-{i:04d}"
                    data = log_data(w * 1000 + i)
                    s.put(bid, data)
                    with lock:
                        expected[bid] = data
                        written.append(bid)
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        def reader():
            import random

            rnd = random.Random()
            try:
                while not stop.is_set():
                    with lock:
                        bid = rnd.choice(written) if written else None
                    if bid is None:
                        time.sleep(0.001)
                        continue
                    with lock:
                        want = expected[bid]
                    got = s.get(bid)
                    if got != want:
                        errors.append(AssertionError(f"{bid}: 内容不一致"))
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        writers = [threading.Thread(target=writer, args=(w,)) for w in range(n_writers)]
        readers = [threading.Thread(target=reader) for _ in range(6)]
        for t in readers + writers:
            t.start()
        for t in writers:
            t.join()
        stop.set()
        for t in readers:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(expected), n_writers * per_writer)
        for bid, want in expected.items():
            self.assertEqual(s.get(bid), want)
        s.close()

    def test_reads_during_migration(self):
        s = self.open_store()
        s.upgrade_dictionary(b"seed-dict " * 256)   # 建立 d1
        ids = [f"m{i:04d}" for i in range(150)]
        data = {bid: log_data(i) for i, bid in enumerate(ids)}
        for bid in ids:
            s.put(bid, data[bid])
        s.upgrade_dictionary(train_dict(log_data(i) for i in range(50)))
        errors = []
        done = threading.Event()

        def reader():
            try:
                while not done.is_set():
                    for bid in ids:
                        if s.get(bid) != data[bid]:
                            errors.append(AssertionError(f"{bid} 内容不一致"))
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        rs = [threading.Thread(target=reader) for _ in range(4)]
        for t in rs:
            t.start()
        p = s.wait_for_migration(timeout=60)
        done.set()
        for t in rs:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(p.state, STATE_DONE)
        for bid in ids:
            self.assertEqual(s.get(bid), data[bid])
        s.close()


# ---------------------------------------------------------------- 字典升级与读者

class DictUpgradeTests(TempDirMixin):
    def test_old_blocks_readable_after_upgrade(self):
        s = self.open_store()
        s.put("legacy", log_data(1))                  # 无字典时代
        s.upgrade_dictionary(b"dict-one " * 128)      # d1
        s.wait_for_migration(timeout=60)
        s.put("with-d1", log_data(2))
        s.upgrade_dictionary(train_dict(log_data(i) for i in range(20)))  # d2
        s.wait_for_migration(timeout=60)
        s.put("with-d2", log_data(3))
        self.assertEqual(s.get("legacy"), log_data(1))
        self.assertEqual(s.get("with-d1"), log_data(2))
        self.assertEqual(s.get("with-d2"), log_data(3))
        s.close()

    def test_upgrade_while_migration_active_rejected(self):
        s = self.open_store(migration_rate_bytes_per_sec=1024, migration_burst_bytes=512)
        for i in range(20):
            s.put(f"b{i}", log_data(i))
        s.upgrade_dictionary(b"d1 " * 128)
        with self.assertRaises(MigrationActiveError):
            s.upgrade_dictionary(b"d2 " * 128)
        s.resume_migration(rate_bytes_per_sec=10**9)
        s.wait_for_migration(timeout=60)
        s.close()

    def test_reader_may_lack_dictionary(self):
        s = self.open_store()
        s.upgrade_dictionary(train_dict(log_data(i) for i in range(20)))
        ids = [f"r{i}" for i in range(10)]
        for i, bid in enumerate(ids):
            s.put(bid, log_data(i))
        snap = s.export_index_snapshot()

        class GatedSource:
            """模拟"字典还在同步途中"的通道。"""

            def __init__(self, real):
                self.real = real
                self.released = threading.Event()
                self.fetches = []

            def fetch(self, dict_id):
                self.fetches.append(dict_id)
                if not self.released.is_set():
                    return None
                return self.real.fetch(dict_id)

        from dictblock import LocalDictSource

        gated = GatedSource(LocalDictSource(s.dict_registry))

        def block_reader(fname):
            with open(os.path.join(self.dir, "blocks", fname), "rb") as f:
                return f.read()
        reader = BlockStore.reader_from_snapshot(snap, block_reader, gated)

        active_id = s.dict_registry.active().dict_id
        self.assertEqual(reader.required_dicts(), {active_id})
        # 索引在手、字典未到: 读失败但明确告诉我们缺哪个字典
        with self.assertRaises(DictUnavailable) as ctx:
            reader.get("r0")
        self.assertEqual(ctx.exception.dict_id, active_id)
        # 字典到达后: 可读, 且同版本字典只取一次(读者级缓存)
        gated.released.set()
        gated.fetches.clear()
        for i, bid in enumerate(ids):
            self.assertEqual(reader.get(bid), log_data(i))
        self.assertEqual(gated.fetches.count(active_id), 1)
        s.close()


# ---------------------------------------------------------------- 迁移

class MigrationTests(TempDirMixin):
    def _store_with_d1(self, **kw):
        s = self.open_store(**kw)
        s.upgrade_dictionary(b"irrelevant-dict-content " * 128)  # d1, 与数据无关
        return s

    def test_throttle_bounds_rewrite_traffic(self):
        rate, burst = 32 * 1024, 16 * 1024
        s = BlockStore.open(
            self.dir,
            fast_config(
                migration_rate_bytes_per_sec=rate,
                migration_burst_bytes=burst,
            ),
        )
        s.upgrade_dictionary(b"d1 " * 128)
        for i in range(60):
            s.put(f"t{i:03d}", rand_data(4096))     # 不可压缩, 每块 ~4KiB
        t0 = time.monotonic()
        s.upgrade_dictionary(b"d2 " * 128)
        time.sleep(1.2)
        p = s.migration_progress()
        elapsed = time.monotonic() - t0
        consumed = p.bytes_read + p.bytes_written
        # 令牌桶上界: 消耗 <= 突发 + 速率*时间 (留 0.3s 调度余量)
        self.assertLessEqual(consumed, burst + rate * (elapsed + 0.3) + 8192)
        self.assertGreater(p.bytes_read, 0)
        self.assertEqual(p.state, STATE_REWRITING)  # 限流下不可能已完成
        s.resume_migration(rate_bytes_per_sec=512 * 1024 * 1024)
        p = s.wait_for_migration(timeout=60)
        self.assertEqual(p.state, STATE_DONE)
        self.assertEqual(p.blocks_rewritten, 60)
        s.close()

    def test_cold_blocks_keep_old_dict_forever(self):
        s = self._store_with_d1()
        d1 = s.dict_registry.active().dict_id
        hot_ids, cold_gain_ids, cold_keep_ids = [], [], []
        for i in range(10):
            s.put(f"hot-{i}", rand_data(1024))
            hot_ids.append(f"hot-{i}")
        for i in range(10):
            s.put(f"cold-gain-{i}", log_data(i))    # 新字典可大幅压缩
            cold_gain_ids.append(f"cold-gain-{i}")
        for i in range(10):
            s.put(f"cold-keep-{i}", rand_data(1024))  # 随机数据, 字典无收益
            cold_keep_ids.append(f"cold-keep-{i}")
        # 把冷块的最近活动时间改到很久以前(白盒: 模拟时间流逝)
        for bid in cold_gain_ids + cold_keep_ids:
            e = s._index.get(bid)
            s._index.put(replace(e, written_ms=0, last_read_ms=0))
        # 热块: 真实读一次
        for bid in hot_ids:
            s.get(bid)

        d2_bytes = train_dict(log_data(i) for i in range(100))
        policy = RewritePolicy(cold_after_ms=60_000, min_savings_ratio=0.05)
        s.upgrade_dictionary(d2_bytes, policy=policy)
        p = s.wait_for_migration(timeout=60)
        self.assertEqual(p.state, STATE_DONE)
        d2 = s.dict_registry.active().dict_id
        self.assertNotEqual(d1, d2)

        # 热块与"冷但有收益"块已改写; "冷且无收益"块永久保留 d1
        for bid in hot_ids + cold_gain_ids:
            self.assertEqual(s._index.get(bid).dict_id, d2, bid)
        for bid in cold_keep_ids:
            self.assertEqual(s._index.get(bid).dict_id, d1, bid)
        self.assertEqual(p.blocks_kept, len(cold_keep_ids))

        # d1 被冷块钉住: 不能回收; 决策集可查询
        kept = s.cold_blocks_on_old_dicts()
        self.assertEqual(set(kept.get(d1, [])), set(cold_keep_ids))
        referenced = {m.dict_id for m in s.dict_registry.list()}
        self.assertIn(d1, referenced)
        # 内容始终正确
        for i, bid in enumerate(cold_keep_ids):
            self.assertEqual(len(s.get(bid)), 1024)
        s.close()

    def test_delete_and_overwrite_during_migration(self):
        # 迁移进行中并发删除/覆盖: 迁移应正常完成, 不误判损坏
        s = self.open_store(migration_rate_bytes_per_sec=64 * 1024, migration_burst_bytes=16 * 1024)
        s.upgrade_dictionary(b"d1 " * 128)
        ids = [f"d{i:03d}" for i in range(80)]
        for i, bid in enumerate(ids):
            s.put(bid, log_data(i))
        s.upgrade_dictionary(train_dict(log_data(i) for i in range(30)))
        time.sleep(0.2)  # 让迁移跑起来
        for bid in ids[:10]:
            s.delete(bid)
        for i, bid in enumerate(ids[10:20]):
            s.put(bid, log_data(9999 + i))  # 覆盖: 新内容直接用新字典
        s.resume_migration(rate_bytes_per_sec=256 * 1024 * 1024)
        p = s.wait_for_migration(timeout=60)
        self.assertEqual(p.state, STATE_DONE)
        for bid in ids[:10]:
            with self.assertRaises(KeyError):
                s.get(bid)
        for i, bid in enumerate(ids[10:20]):
            self.assertEqual(s.get(bid), log_data(9999 + i))
        for i, bid in enumerate(ids[20:], start=20):
            self.assertEqual(s.get(bid), log_data(i))
        s.close()

    def test_crash_mid_migration_and_resume(self):
        cfg = StoreConfig(
            sync_writes=True,
            checkpoint_ops=10**6,
            autostart_migration=True,
            migration_rate_bytes_per_sec=8 * 1024,
            migration_burst_bytes=4 * 1024,
        )
        s = BlockStore.open(self.dir, cfg)
        s.upgrade_dictionary(b"d1-content " * 64)
        ids = [f"c{i:03d}" for i in range(60)]
        data = {bid: log_data(i) for i, bid in enumerate(ids)}
        for bid in ids:
            s.put(bid, data[bid])
        s.upgrade_dictionary(train_dict(log_data(i) for i in range(30)))
        time.sleep(0.6)                              # 让迁移推进一点
        s._simulate_crash()                          # 崩溃: 无检查点

        # 恢复 1: 进度还在, 状态为未完成, 数据全部可读
        s2 = BlockStore.open(self.dir, StoreConfig(sync_writes=True, autostart_migration=False))
        p = s2.migration_progress()
        self.assertIsNotNone(p)
        self.assertEqual(p.state, STATE_REWRITING)
        for bid in ids:
            self.assertEqual(s2.get(bid), data[bid])
        s2.close()

        # 恢复 2: 部分替换的残骸被清理
        blocks = os.path.join(self.dir, "blocks")
        with open(os.path.join(blocks, "c000.99.blk"), "wb") as f:
            f.write(b"partial-replace")
        s3 = BlockStore.open(self.dir, StoreConfig(sync_writes=True, autostart_migration=False))
        self.assertNotIn("c000.99.blk", os.listdir(blocks))
        # 恢复 3: 续跑迁移至完成, 全程数据正确
        s3.resume_migration(rate_bytes_per_sec=256 * 1024 * 1024)
        p = s3.wait_for_migration(timeout=60)
        self.assertEqual(p.state, STATE_DONE)
        for bid in ids:
            self.assertEqual(s3.get(bid), data[bid])
        s3.close()

        # 恢复 4: 完成状态本身也持久化
        s4 = BlockStore.open(self.dir, StoreConfig(sync_writes=True, autostart_migration=False))
        self.assertEqual(s4.migration_progress().state, STATE_DONE)
        for bid in ids:
            self.assertEqual(s4.get(bid), data[bid])
        s4.close()


# ---------------------------------------------------------------- 成本报告

class CostReportTests(TempDirMixin):
    def test_cost_report_compares_strategies(self):
        s = self.open_store()
        s.upgrade_dictionary(b"d1 " * 256)
        for i in range(20):
            s.put(f"hot-{i}", log_data(i))
        for i in range(10):
            s.put(f"cold-{i}", rand_data(1024))
            e = s._index.get(f"cold-{i}")
            s._index.put(replace(e, written_ms=0, last_read_ms=0))
        s.upgrade_dictionary(
            train_dict(log_data(i) for i in range(50)),
            policy=RewritePolicy(cold_after_ms=60_000, min_savings_ratio=0.05),
        )
        s.wait_for_migration(timeout=60)

        report = compute_cost_report(s)
        d1_size = next(d["size"] for d in report.dicts if d["state"] == "retired")
        # 保留策略: 空间 = 旧字典保留 + 陈旧压缩差距; 冷缓存读有字典拉取放大
        self.assertGreaterEqual(
            report.retain_old_dicts.space_detail["dict_retention_bytes"], d1_size
        )
        self.assertGreater(
            report.retain_old_dicts.read_amplification["cold_cache_extra_bytes_per_read"], 0
        )
        # 重写策略: 稳态零额外空间, 一次性迁移 IO > 0(还剩冷块可改写)
        self.assertEqual(report.rewrite_all.space_overhead_bytes, 0)
        self.assertGreater(report.rewrite_all.write_amplification["migration_io_bytes"], 0)
        self.assertGreater(report.measured_ratio, 0)
        text = report.pretty()
        self.assertIn("字典升级成本报告", text)
        self.assertIn("保留旧字典", text)
        self.assertIn("压缩重写", text)
        s.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
