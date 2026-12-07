"""端到端演示: 字典升级 -> 限流后台迁移 -> 崩溃 -> 恢复续跑 -> 成本报告。

运行: python3 examples/demo.py [数据目录]
"""

from __future__ import annotations

import os
import shutil
import sys
import time
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dictblock import (
    BlockStore,
    RewritePolicy,
    StoreConfig,
    compute_cost_report,
    train_dict,
)

LOG_TEMPLATES = [
    "2026-12-08T01:{m:02d}:{s:02d}Z INFO  user=u{u} action=login  ip=10.0.{a}.{b} session={x:08x} agent=mozilla/5.0",
    "2026-12-08T01:{m:02d}:{s:02d}Z WARN  user=u{u} action=logout ip=10.0.{a}.{b} session={x:08x} agent=mozilla/5.0",
    "2026-12-08T01:{m:02d}:{s:02d}Z ERROR user=u{u} action=pay    ip=10.0.{a}.{b} session={x:08x} code=insufficient_funds",
]


def log_data(i: int, lines: int = 40) -> bytes:
    out = []
    for j in range(lines):
        t = LOG_TEMPLATES[(i + j) % len(LOG_TEMPLATES)]
        out.append(t.format(m=(i + j) % 60, s=j % 60, u=1000 + i, a=i % 255, b=j % 255, x=i * 131 + j))
    return "\n".join(out).encode()


def main() -> None:
    root = sys.argv[1] if len(sys.argv) > 1 else "demo-data"
    shutil.rmtree(root, ignore_errors=True)

    cfg = StoreConfig(
        sync_writes=True,
        migration_rate_bytes_per_sec=1.5 * 1024 * 1024,  # 迁移限流 1.5 MiB/s
        migration_burst_bytes=256 * 1024,
    )
    s = BlockStore.open(root, cfg)

    print("== 1. 初始写入 ==")
    s.upgrade_dictionary(b"naive-dict-v1 " * 512)  # d1: 一个粗糙的旧字典
    d1 = s.dict_registry.active().dict_id
    hot_ids = [f"hot-{i:04d}" for i in range(600)]
    cold_log_ids = [f"cold-log-{i:04d}" for i in range(200)]
    cold_rand_ids = [f"cold-rand-{i:04d}" for i in range(100)]
    for i, bid in enumerate(hot_ids):
        s.put(bid, log_data(i))
    for i, bid in enumerate(cold_log_ids):
        s.put(bid, log_data(10_000 + i))
    for bid in cold_rand_ids:
        s.put(bid, os.urandom(4096))  # 随机数据: 任何字典都压不动
    # 模拟时间流逝: 冷块很久没被访问
    for bid in cold_log_ids + cold_rand_ids:
        e = s._index.get(bid)
        s._index.put(replace(e, written_ms=0, last_read_ms=0))
    for bid in hot_ids[:50]:  # 热块有真实读取
        s.get(bid)
    print(f"写入 {len(hot_ids) + len(cold_log_ids) + len(cold_rand_ids)} 块, 字典 {d1}")

    print("\n== 2. 训练新字典并升级, 后台限流迁移 ==")
    new_dict = train_dict(log_data(i) for i in range(200))
    policy = RewritePolicy(cold_after_ms=3600_000, min_savings_ratio=0.05)
    s.upgrade_dictionary(new_dict, policy=policy, note="trained-on-logs")
    d2 = s.dict_registry.active().dict_id
    print(f"新字典 {d2} ({len(new_dict)} B), 旧字典 {d1} 转为 retired")

    # 迁移推进到约 40% 时模拟崩溃
    target = int(len(hot_ids) * 0.4)
    while True:
        p = s.migration_progress()
        if p.blocks_rewritten >= target:
            break
        time.sleep(0.05)
    print(f"迁移进行中: 已改写 {p.blocks_rewritten} 块 -> 模拟进程崩溃!")
    s._simulate_crash()

    print("\n== 3. 重启: 从部分替换中恢复 ==")
    s = BlockStore.open(root, StoreConfig(sync_writes=True, autostart_migration=False))
    p = s.migration_progress()
    print(f"恢复进度: state={p.state} pass={p.pass_no} 已改写={p.blocks_rewritten} "
          f"已读={p.bytes_read / 1024:.0f} KiB 已写={p.bytes_written / 1024:.0f} KiB")
    bad = sum(1 for bid in hot_ids[:100] if s.get(bid) != log_data(int(bid.split("-")[1])))
    print(f"抽验 100 个热块内容: {'全部正确' if bad == 0 else f'{bad} 个错误!'}")
    s.resume_migration(rate_bytes_per_sec=64 * 1024 * 1024)  # 空闲窗口, 提速收尾
    p = s.wait_for_migration(timeout=120)
    print(f"迁移完成: 改写 {p.blocks_rewritten} 块, 永久保留旧字典 {p.blocks_kept} 块, "
          f"迁移 IO 读 {p.bytes_read / 1024 / 1024:.2f} MiB / 写 {p.bytes_written / 1024 / 1024:.2f} MiB")

    print("\n== 4. 冷块去留决策 ==")
    kept = s.cold_blocks_on_old_dicts()
    kept_ids = set(kept.get(d1, []))
    print(f"永久保留旧字典 {d1} 的冷块: {len(kept_ids)} 个 "
          f"(全部是随机数据块: {kept_ids == set(cold_rand_ids)})")
    print(f"旧字典 {d1} 仍被引用, 必须保留; 新字典 {d2} 为 active")
    ratio = p.measured_ratio
    print(f"实测压缩率(新/旧): {ratio:.3f}")

    print("\n== 5. 两种策略的空间与读放大开销 ==")
    report = compute_cost_report(s)
    print(report.pretty())

    s.close()
    print(f"\n数据目录: {root}/")


if __name__ == "__main__":
    main()
